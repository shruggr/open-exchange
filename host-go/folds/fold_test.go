package folds_test

// host/folds/fold.test.ts restated (the same inputs, the same expected outputs) over the Go analytics store: the hops
// stay in EVENT order, nothing re-sorts them; the candles come from the per-minute tallies; /trades newest first in
// event order with a place cursor; /stats' 24 h from the tallies; /pools/at walks a pool's events in order and stops
// at the first with at > t; /pools/history filters each row on its own at; the store across a restart. (The two
// cases that go through Pools.appRead — series=market, /amm/lp/fees — are in pools/pools_test.go.)

import (
	"fmt"
	"math/big"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	skevents "github.com/shruggr/skein/host-go/events"
	"github.com/shruggr/skein/host-go/index"

	"github.com/shruggr/open-exchange/host-go/analytics"
	"github.com/shruggr/open-exchange/host-go/events"
	"github.com/shruggr/open-exchange/host-go/folds"
)

var (
	TOKEN = strings.Repeat("ee", 32) + "_0"
	POOL  = strings.Repeat("aa", 32) + "_0"
)

const (
	T0  = 1_793_000_040_000 // a minute's start (a multiple of 60 000)
	DAY = folds.DayMs
)

func tx(c string) string { return strings.Repeat(c, 64) }

func row(typ, txid string, at float64, swaps float64, x ...any) *events.Obj {
	o := events.O("type", typ, "txid", txid, "tokenId", TOKEN, "poolId", POOL, "outpoint", txid+"_0", "bsvReserve", 1000+swaps,
		"tokenReserve", 5000-swaps, "lpPubKey", "02"+strings.Repeat("11", 32), "liquidityFeeBps", 30.0, "validationFeeBps", 0.0,
		"commissionBps", 0.0, "validatorIdentityKey", "02"+strings.Repeat("22", 32), "at", at, "swaps", swaps)
	for i := 0; i+1 < len(x); i += 2 {
		o.Set(x[i].(string), x[i+1])
	}
	return o
}

func buy(sats, tokens float64) []any {
	return []any{"side", "buy", "amountIn", sats, "amountOut", tokens, "feeLp", 0.0, "feeValidator", 0.0, "feeCommission", 0.0}
}
func sell(tokens, sats float64) []any {
	return []any{"side", "sell", "amountIn", tokens, "amountOut", sats, "feeLp", 0.0, "feeValidator", 0.0, "feeCommission", 0.0}
}
func revert(txid string, at float64, standsAt string) *events.Obj {
	o := events.O("type", "revert", "txid", txid, "tokenId", TOKEN, "poolId", POOL, "at", at)
	if standsAt != "" {
		o.Set("outpoint", standsAt+"_0")
	}
	return o
}

type fold struct {
	t *testing.T
	a *analytics.Analytics
}

func mk(t *testing.T) *fold {
	a, err := analytics.Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { a.Close() })
	return &fold{t, a}
}

func (f *fold) take(rec *events.Obj, place string) {
	if _, err := f.a.Take(TOKEN, rec, place); err != nil {
		f.t.Fatal(err)
	}
}

func px(sats, tokens int64) string { return fmt.Sprintf("%d/%d", sats, tokens) }
func ps(p folds.Price) string      { return p.Sats.String() + "/" + p.Tokens.String() }

func cq(tf string, from, to float64) url.Values {
	return url.Values{"tf": {tf}, "from": {fmt.Sprint(int64(from))}, "to": {fmt.Sprint(int64(to))}}
}

func candles(t *testing.T, a folds.Store, q url.Values) []*folds.Candle {
	cs, err := folds.Candles(a, TOKEN, q)
	if err != nil {
		t.Fatal(err)
	}
	return cs
}

func candleText(c *folds.Candle) string {
	return fmt.Sprintf("t=%d o=%s h=%s l=%s c=%s vs=%s vt=%s n=%d", int64(c.T), ps(c.O), ps(c.H), ps(c.L), ps(c.C), c.VolumeSats, c.VolumeTokens, int(c.N))
}

func keys(t *testing.T, a folds.Store, lo, hi float64) []float64 {
	ms, err := folds.Window(a, TOKEN, lo, hi)
	if err != nil {
		t.Fatal(err)
	}
	out := []float64{}
	for _, m := range ms {
		out = append(out, m.T)
	}
	return out
}

func eq(t *testing.T, what string, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s:\n got  %v\n want %v", what, got, want)
	}
}

const maxSafe = 9007199254740991

func TestTwoSwapsInOneMinute(t *testing.T) {
	f := mk(t)
	f.take(row("deploy", tx("a"), T0-120_000, 0), "1.0.t")
	// The first to arrive carries the LATER at within the minute.
	f.take(row("swap", tx("b"), T0+50_000, 1, buy(300, 10)...), "2.0.t")  // 30 sats / token
	f.take(row("swap", tx("c"), T0+10_000, 2, sell(10, 100)...), "3.0.t") // 10 sats / token
	m := candles(t, f.a, cq("1m", T0, T0+60_000))
	eq(t, "the candle", candleText(m[0]), fmt.Sprintf("t=%d o=%s h=%s l=%s c=%s vs=400 vt=20 n=2", int64(T0), px(300, 10), px(300, 10), px(100, 10), px(100, 10)))
	ms, _ := folds.Window(f.a, TOKEN, T0, T0+60_000)
	eq(t, "buys, sells", []float64{ms[0].Buys, ms[0].Sells}, []float64{1, 1})
	eq(t, "trades", []string{ms[0].Trades[0].Txid, ms[0].Trades[1].Txid}, []string{tx("b"), tx("c")})
}

func TestRollbackOfTheMinutesHigh(t *testing.T) {
	f := mk(t)
	f.take(row("deploy", tx("a"), T0-120_000, 0), "1.0.t")
	f.take(row("swap", tx("b"), T0+1_000, 1, buy(200, 10)...), "2.0.t")  // 20
	f.take(row("swap", tx("c"), T0+2_000, 2, buy(500, 10)...), "3.0.t")  // 50: the high
	f.take(row("swap", tx("d"), T0+3_000, 3, buy(300, 10)...), "4.0.t")  // 30: the close
	f.take(row("swap", tx("e"), T0+60_000, 4, buy(400, 10)...), "5.0.t") // the next minute, alone
	two := candles(t, f.a, cq("1m", T0, T0+120_000))
	eq(t, "h, n", []string{ps(two[0].H), fmt.Sprint(two[0].N), ps(two[1].H), fmt.Sprint(two[1].N)}, []string{px(500, 10), "3", px(400, 10), "1"})

	f.take(revert(tx("c"), T0+4_000, tx("b")), "6.0.t")
	m := candles(t, f.a, cq("1m", T0, T0+60_000))
	eq(t, "worked out again", candleText(m[0]), fmt.Sprintf("t=%d o=%s h=%s l=%s c=%s vs=500 vt=20 n=2", int64(T0), px(200, 10), px(300, 10), px(200, 10), px(300, 10)))

	f.take(revert(tx("e"), T0+61_000, tx("d")), "7.0.t")
	eq(t, "the only trade's minute removed", len(candles(t, f.a, cq("1m", T0+60_000, T0+120_000))), 0)
	eq(t, "keys", keys(t, f.a, 0, maxSafe), []float64{T0})

	// Mined later after all: a new event with a new at, tallied as new in its own minute.
	f.take(row("swap", tx("e"), T0+185_000, 4, buy(400, 10)...), "8.0.t")
	eq(t, "keys", keys(t, f.a, 0, maxSafe), []float64{T0, T0 + 180_000})
	eq(t, "candles", len(candles(t, f.a, cq("1m", T0, T0+240_000))), 2)
	s, _ := folds.InstanceStats(f.a, TOKEN, T0)
	eq(t, "trades", s.Value("trades"), 3.0)
}

func noHeight(string) *float64 { return nil }

func tradeTxids(t *testing.T, a folds.Store, q url.Values) ([]string, any) {
	r, err := folds.Trades(a, TOKEN, q, noHeight)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, x := range r.Value("trades").([]any) {
		out = append(out, x.(*events.Obj).Value("txid").(string))
	}
	return out, r.Value("next")
}

func TestHistoryStampedTradeAfterALiveOne(t *testing.T) {
	f := mk(t)
	LIVE, OLD := float64(T0+7*DAY), float64(T0)
	f.take(row("deploy", tx("a"), OLD-60_000, 0), "1.0.t")
	f.take(row("swap", tx("b"), LIVE+5_000, 1, buy(300, 10)...), "2.0.t")
	live := candles(t, f.a, cq("1m", LIVE, LIVE+60_000))
	f.take(row("swap", tx("c"), OLD+5_000, 2, buy(100, 10)...), "3.0.t") // older at, later event
	f.take(row("swap", tx("d"), OLD+6_000, 3, buy(200, 10)...), "4.0.t")
	eq(t, "keys", keys(t, f.a, 0, maxSafe), []float64{OLD, LIVE})
	eq(t, "the live minute unchanged", candleText(candles(t, f.a, cq("1m", LIVE, LIVE+60_000))[0]), candleText(live[0]))
	day := func(x float64) float64 { return x - float64(int64(x)%DAY) }
	d := candles(t, f.a, cq("1d", day(OLD), LIVE+60_000))
	eq(t, "days", []string{fmt.Sprint(int64(d[0].T), d[0].N), fmt.Sprint(int64(d[1].T), d[1].N)}, []string{fmt.Sprint(int64(day(OLD)), 2), fmt.Sprint(int64(day(LIVE)), 1)})

	all, next := tradeTxids(t, f.a, url.Values{})
	eq(t, "newest EVENT first", all, []string{tx("d"), tx("c"), tx("b")})
	eq(t, "next", next, nil)
	p1, n1 := tradeTxids(t, f.a, url.Values{"limit": {"2"}})
	eq(t, "page 1", p1, []string{tx("d"), tx("c")})
	eq(t, "next", n1, "3.0.t")
	p2, n2 := tradeTxids(t, f.a, url.Values{"limit": {"2"}, "before": {n1.(string)}})
	eq(t, "page 2", p2, []string{tx("b")})
	eq(t, "next", n2, nil)
	old, _ := tradeTxids(t, f.a, url.Values{"from": {fmt.Sprint(int64(OLD))}, "to": {fmt.Sprint(int64(OLD + 60_000))}})
	eq(t, "from / to on each row's own at", old, []string{tx("d"), tx("c")})
}

func TestCandlesComposedIntoBuckets(t *testing.T) {
	f := mk(t)
	f.take(row("deploy", tx("a"), T0-60_000, 0), "1.0.t")
	f.take(row("swap", tx("b"), T0+10_000, 1, buy(100, 10)...), "2.0.t")
	f.take(row("swap", tx("c"), T0+40_000, 2, buy(200, 10)...), "3.0.t")
	f.take(row("swap", tx("d"), T0+70_000, 3, buy(600, 10)...), "4.0.t")
	f.take(row("swap", tx("e"), T0+130_000, 4, buy(50, 10)...), "5.0.t")
	five := float64(T0 - 240_000)
	cs := candles(t, f.a, cq("5m", five, five+600_000))
	eq(t, "5m", []string{fmt.Sprint(int64(cs[0].T), cs[0].N, ps(cs[0].O), ps(cs[0].C)), fmt.Sprint(int64(cs[1].T), cs[1].N, ps(cs[1].O), ps(cs[1].C))},
		[]string{fmt.Sprint(int64(five), 2, px(100, 10), px(200, 10)), fmt.Sprint(int64(five+300_000), 2, px(600, 10), px(50, 10))})
	hour := float64(T0 - 2_040_000)
	h := candles(t, f.a, cq("1h", hour, hour+3_600_000))
	eq(t, "1h", candleText(h[0]), fmt.Sprintf("t=%d o=%s h=%s l=%s c=%s vs=950 vt=40 n=4", int64(hour), px(100, 10), px(600, 10), px(50, 10), px(50, 10)))
	eq(t, "1d", len(candles(t, f.a, cq("1d", hour, hour+3_600_000))), 1)
	cut := candles(t, f.a, cq("1m", T0+20_000, T0+125_000))
	eq(t, "the edges cut", []string{fmt.Sprint(int64(cut[0].T), cut[0].N, ps(cut[0].O)), fmt.Sprint(int64(cut[1].T), cut[1].N, ps(cut[1].O))},
		[]string{fmt.Sprint(int64(T0), 1, px(200, 10)), fmt.Sprint(int64(T0+60_000), 1, px(600, 10))})
	eq(t, "empty", len(candles(t, f.a, cq("1m", T0+11_000, T0+39_000))), 0)
	eq(t, "minuteOf", folds.MinuteOf(T0+59_999), float64(T0))
	if _, err := folds.Candles(f.a, TOKEN, cq("1m", 0, T0)); err == nil {
		t.Error("the cap: no BadQuery")
	} else if _, ok := err.(folds.BadQuery); !ok {
		t.Errorf("the cap: %v", err)
	}
}

func statsOf(t *testing.T, a folds.Store, now float64) *events.Obj {
	s, err := folds.InstanceStats(a, TOKEN, now)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestStats(t *testing.T) {
	f := mk(t)
	now := float64(T0 + 30_000)
	f.take(row("deploy", tx("a"), now-2*DAY, 0), "1.0.t")
	f.take(row("swap", tx("b"), now-DAY, 1, buy(100, 10)...), "2.0.t")   // at now − 24 h: excluded
	f.take(row("swap", tx("c"), now-DAY+1, 2, buy(200, 10)...), "3.0.t") // included
	f.take(row("swap", tx("d"), now, 3, sell(10, 300)...), "4.0.t")      // at now: included
	f.take(row("swap", tx("e"), now+1, 4, buy(400, 10)...), "5.0.t")     // the future: excluded
	f.take(row("swap", tx("f"), now-5_000, 5, buy(500, 0)...), "6.0.t")  // no tokens: counts in trades only
	f.take(row("swap", tx("g"), now-3*DAY, 6, buy(700, 10)...), "7.0.t") // the last EVENT, an older at
	s := events.Stringify(statsOf(t, f.a, now))
	eq(t, "stats", s, fmt.Sprintf(`{"tokenId":"%s","lastTradePrice":{"sats":700,"tokens":10},"volume24hSats":500,"volume24hTokens":20,"buys24h":1,"sells24h":1,"lastTradeAt":%d,"volumeSats":1700,"volumeTokens":50,"trades":6}`, TOKEN, int64(now-3*DAY)))

	f.take(revert(tx("g"), now, tx("f")), "8.0.t")
	f.take(revert(tx("d"), now, tx("c")), "9.0.t")
	s = events.Stringify(statsOf(t, f.a, now))
	eq(t, "after the rollbacks", s, fmt.Sprintf(`{"tokenId":"%s","lastTradePrice":null,"volume24hSats":200,"volume24hTokens":10,"buys24h":1,"sells24h":0,"lastTradeAt":%d,"volumeSats":700,"volumeTokens":30,"trades":4}`, TOKEN, int64(now-5_000)))
}

func TestPoolsAtAndHistory(t *testing.T) {
	f := mk(t)
	f.take(row("deploy", tx("a"), 1000, 0), "1.0.t")
	f.take(row("swap", tx("b"), 3000, 1, buy(100, 10)...), "2.0.t") // step-stamped (or a block with a late header)
	f.take(row("swap", tx("c"), 2000, 2, buy(100, 10)...), "3.0.t") // its child, block-stamped earlier
	at := func(tm float64) []any {
		rows, err := folds.PoolsAt(f.a, TOKEN, tm)
		if err != nil {
			t.Fatal(err)
		}
		out := []any{}
		for _, r := range rows {
			out = append(out, r.(*events.Obj).Value("swaps"))
		}
		return out
	}
	eq(t, "999", at(999), []any{})
	eq(t, "1000", at(1000), []any{0.0})
	eq(t, "2500: the walk stops at b", at(2500), []any{0.0})
	eq(t, "2999", at(2999), []any{0.0})
	eq(t, "3000", at(3000), []any{2.0})

	hist := func(q url.Values) ([]string, any) {
		r, err := folds.PoolHistory(f.a, TOKEN, q, nil)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, e := range r.Value("events").([]any) {
			out = append(out, e.(*events.Obj).Value("txid").(string))
		}
		return out, r.Value("next")
	}
	all, _ := hist(url.Values{})
	eq(t, "all", all, []string{tx("a"), tx("b"), tx("c")})
	to, _ := hist(url.Values{"pool": {POOL}, "to": {"3000"}})
	eq(t, "to", to, []string{tx("a"), tx("c")})
	from, _ := hist(url.Values{"pool": {POOL}, "from": {"2500"}})
	eq(t, "from", from, []string{tx("b")})
	p1, n1 := hist(url.Values{"limit": {"2"}})
	eq(t, "page 1", p1, []string{tx("a"), tx("b")})
	eq(t, "next", n1, "2.0.t")
	p2, n2 := hist(url.Values{"limit": {"2"}, "after": {n1.(string)}})
	eq(t, "page 2", p2, []string{tx("c")})
	eq(t, "next", n2, nil)
}

func TestOldFormatTradesCursorRefused(t *testing.T) {
	f := mk(t)
	f.take(row("deploy", tx("a"), T0, 0), "1.0.t")
	f.take(row("swap", tx("b"), T0+1, 1, buy(100, 10)...), "2.0.t")
	hexOf := func(s string) string { return fmt.Sprintf("%x", s) }
	for _, before := range []string{hexOf(fmt.Sprintf("%d:2.0.t", int64(T0))), hexOf(fmt.Sprintf("%d:%s", int64(T0), tx("b"))), "zz"} {
		if _, err := folds.Trades(f.a, TOKEN, url.Values{"before": {before}}, noHeight); err == nil {
			t.Errorf("before %s: not refused", before)
		} else if _, ok := err.(folds.BadQuery); !ok {
			t.Errorf("before %s: %v", before, err)
		}
	}
}

func TestRevertWithNoOutpoint(t *testing.T) {
	f := mk(t)
	f.take(row("deploy", tx("a"), T0, 0), "1.0.t")
	live, _ := f.a.LivePools(TOKEN)
	eq(t, "listed", len(live), 1)
	f.take(revert(tx("a"), T0+1, ""), "2.0.t")
	hops, _ := f.a.Hops(TOKEN)
	live, _ = f.a.LivePools(TOKEN)
	now, _ := f.a.PoolsNow(TOKEN)
	eq(t, "all gone", []int{len(hops), len(live), len(now)}, []int{0, 0, 0})
}

// ---------------------------------------------------------------- the store across a restart (fold.test.ts)

const thread = "bafyreigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi"

func at(s int) string { return fmt.Sprintf("%d.0.%s", s, thread) }

func ev(s int, rec *events.Obj) skevents.Delivered {
	return skevents.Delivered{ID: at(s), Event: folds.HopEvent, Data: events.Stringify(rec)}
}

// fakeStreams is fold.test.ts fakeRouter: an index whose subscribe honours `after`; asked the queries, sent the
// events handed over, live the last stream.
type fakeStreams struct {
	index []skevents.Delivered
	asked []index.EventsQuery
	sent  int
	live  func(skevents.Delivered)
}

func (s *fakeStreams) Read(string, index.EventsQuery) ([]skevents.Delivered, error) { return nil, nil }
func (s *fakeStreams) Subscribe(_ string, q index.EventsQuery, send func(skevents.Delivered), _ func()) (func(), error) {
	s.asked = append(s.asked, q)
	for _, d := range s.index {
		p, _ := skevents.PlaceOf(d.ID)
		if q.After == nil || p.S > q.After.S || (p.S == q.After.S && p.I > q.After.I) {
			s.sent++
			send(d)
		}
	}
	s.live = send
	return func() {}, nil
}

func TestRestartResumesAfterTheStoredPlace(t *testing.T) {
	file := filepath.Join(t.TempDir(), analytics.File)
	idx := []skevents.Delivered{
		ev(1, row("deploy", tx("a"), T0, 0)),
		ev(2, row("swap", tx("b"), T0+1_000, 1, buy(100, 10)...)),
		ev(3, row("swap", tx("c"), T0+2_000, 2, buy(200, 10)...)),
	}
	one := &fakeStreams{index: idx}
	a, err := analytics.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	if err := folds.New(one, func(string) {}, a).Ensure(TOKEN); err != nil {
		t.Fatal(err)
	}
	eq(t, "nothing stored: from place zero", one.asked[0].After == nil, true)
	head, _, _ := a.Head(TOKEN)
	eq(t, "head", head, at(3))
	hops, _ := a.Hops(TOKEN)
	eq(t, "hops", len(hops), 3)
	a.Close()

	// While stopped: one more swap, and a revert of b (the pool stands at c).
	idx = append(idx, ev(4, row("swap", tx("d"), T0+3_000, 3, buy(300, 10)...)), ev(5, revert(tx("b"), T0+4_000, tx("c"))))
	two := &fakeStreams{index: idx}
	if a, err = analytics.Open(file); err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	fs := folds.New(two, func(string) {}, a)
	var fed []*folds.Hop
	fs.OnHop = func(_ string, h *folds.Hop) { fed = append(fed, h) }
	if err := fs.Ensure(TOKEN); err != nil {
		t.Fatal(err)
	}
	eq(t, "after", []int64{two.asked[0].After.S, two.asked[0].After.I}, []int64{3, 0})
	eq(t, "only the two events after the stored place", two.sent, 2)
	eq(t, "the catch-up is not news", len(fed), 0)
	hops, _ = a.Hops(TOKEN)
	eq(t, "hops", txids(hops), []string{tx("a"), tx("c"), tx("d")})
	head, _, _ = a.Head(TOKEN)
	eq(t, "head", head, at(5))
	now, _ := a.PoolsNow(TOKEN)
	eq(t, "pools now", []string{now[0].Kind, now[0].Outpoint}, []string{"revert", tx("c") + "_0"})
	standing, _ := a.Standing(TOKEN, tx("b"))
	eq(t, "b standing", standing, false)
	s, _ := folds.InstanceStats(a, TOKEN, T0+5_000)
	eq(t, "trades", s.Value("trades"), 2.0)

	// Live: into the store and to the feed.
	two.live(ev(6, row("swap", tx("e"), T0+5_000, 4, sell(10, 50)...)))
	eq(t, "fed", txids(fed), []string{tx("e")})
	head, _, _ = a.Head(TOKEN)
	eq(t, "head", head, at(6))
	hops, _ = a.Hops(TOKEN)
	eq(t, "hops", len(hops), 4)
}

func txids(hs []*folds.Hop) []string {
	out := []string{}
	for _, h := range hs {
		out = append(out, h.Txid)
	}
	return out
}

// TestHopOfBigAndOdd: the record's numbers as hop.ts reads them (a bigint past 2^53 kept; a string of digits; a
// number truncated; anything else 0).
func TestHopOfBigAndOdd(t *testing.T) {
	rec, err := events.Parse(`{"type":"swap","txid":"t","poolId":"p","bsvReserve":1152921504606846977,"tokenReserve":"123","amountIn":-5.9,"amountOut":"1e3","feeLp":true,"at":12345678901234567890,"side":"x","outpoint":""}`, events.RecordMode)
	if err != nil {
		t.Fatal(err)
	}
	h := folds.HopOf(rec.(*events.Obj), "1.0.t")
	b, _ := new(big.Int).SetString("1152921504606846977", 10)
	eq(t, "bsvReserve", h.BsvReserve.String(), b.String())
	eq(t, "tokenReserve", h.TokenReserve.String(), "123")
	eq(t, "amountIn", h.AmountIn.String(), "-5")
	eq(t, "amountOut", h.AmountOut.String(), "0")
	eq(t, "feeLp", h.FeeLp.String(), "0")
	eq(t, "at", h.At, 12345678901234567890.0)
	eq(t, "side, outpoint", []string{h.Side, h.Outpoint}, []string{"", ""})
}
