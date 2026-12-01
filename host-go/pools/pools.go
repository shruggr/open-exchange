// Package pools is the Open Exchange's pool reads and pool event feeds (pools.ts): answered by the HOST through the
// front's AppRead — the routes that join what only the host holds (the beats it keeps per topic, every enabled token
// instance) to a token instance's pools, and the reads the host folds from each token instance's `amm/hop` events
// into its analytics store (folds, analytics):
//
//	at swap (the bare host):   /amm/events (SSE), /amm/pools, /amm/stats, /amm/positions, /amm/lp/fees, /amm/spends
//	at a token instance:       /amm/events (SSE), /amm/pools, /amm/stats, /amm/candles, /amm/trades, /amm/pools/at,
//	                           /amm/pools/history
//
// Every JSON answer `Cache-Control: public, max-age=5`, its bytes the TypeScript host's (the reads feed a front end
// and a trading bot). Anything else: nil (the instance answers).
package pools

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/shruggr/skein/host-go/cbor"
	"github.com/shruggr/skein/host-go/compose"
	"github.com/shruggr/skein/host-go/front"
	"github.com/shruggr/skein/host-go/index"

	"github.com/shruggr/open-exchange/host-go/events"
	"github.com/shruggr/open-exchange/host-go/folds"
)

// Swap is the exchange instance's handle (exchange.ts SWAP).
const Swap = "swap"

var reTokenID = regexp.MustCompile(`^[0-9a-f]{64}_\d+$`)

// The routes (pools.ts).
const (
	app               = "amm"
	PoolsRoute        = "/" + app + "/pools"
	StatsRoute        = "/" + app + "/stats"
	PositionsRoute    = "/" + app + "/positions"
	SpendsRoute       = "/" + app + "/spends"
	CandlesRoute      = "/" + app + "/candles"
	EventsRoute       = "/" + app + "/events"
	TradesRoute       = "/" + app + "/trades"
	PoolsAtRoute      = "/" + app + "/pools/at"
	PoolsHistoryRoute = "/" + app + "/pools/history"
	LpFeesRoute       = "/" + app + "/lp/fees"
	PoolEvent         = "pool"
	cache             = "public, max-age=5"
	hourMs            = 3_600_000
)

// Beat is a liveness beat as the reads use it (liveness.ts LiveBeat: the sender's key hex, the beat's body, the peer
// it came from).
type Beat struct {
	Sender string
	Body   []byte
	From   string
}

// Host is what the reads ask of the host (the Router's members pools.ts uses).
type Host interface {
	// Streams is the event index (router.events).
	Streams() events.Streams
	// Enabled is router.o.db.list("enabled") — the handles, in host.db's order.
	Enabled() []string
	// Dispatch is router.dispatch (in process): a GET or POST at the host's own origin.
	Dispatch(ctx context.Context, method, target string, headers map[string]string, body []byte) (front.Response, error)
	// Identity is (await router.hydrate(handle)).identity.
	Identity(handle string) (string, error)
	// Live is router.p2p?.live.live(handle, topic) ?? []: the beats live on topic.
	Live(handle, topic string) []Beat
}

// Pools is pools.ts Pools.
type Pools struct {
	host  Host
	say   func(string)
	Folds *folds.Folds
	Store folds.Store
	// Now is Date.now() (tests pin it).
	Now func() float64
	// KeepAlive is Pools.KEEPALIVE_MS: an SSE comment sent this often on every open feed (15 s).
	KeepAlive time.Duration

	mu        sync.Mutex
	feeds     map[string]map[*subscriber]bool
	everyFeed map[*subscriber]bool
	ends      map[*subscriber]func()
}

// New is new Pools(router, say, decode, store): the folds made over the host's event streams, each hop taken live
// passed to the feeds.
func New(h Host, say func(string), store folds.Store) *Pools {
	p := &Pools{host: h, say: say, Store: store, Now: func() float64 { return float64(time.Now().UnixMilli()) }, KeepAlive: 15 * time.Second,
		feeds: map[string]map[*subscriber]bool{}, everyFeed: map[*subscriber]bool{}, ends: map[*subscriber]func(){}}
	p.Folds = folds.New(h.Streams(), say, store)
	p.Folds.OnHop = func(tokenID string, hop *folds.Hop) { p.PoolEvent(tokenID, hop.Row) }
	return p
}

// Follow is Pools.follow: every enabled token instance's hops followed now (the feeds hear them from the start), one
// token after the other in host.db's order.
func (p *Pools) Follow() {
	for _, id := range p.tokens() {
		_ = p.Folds.Ensure(id)
	}
}

// Stop is Pools.stop: the folds stop following; every open feed ends.
func (p *Pools) Stop() {
	p.Folds.Stop()
	p.mu.Lock()
	ends := make([]func(), 0, len(p.ends))
	for _, e := range p.ends {
		ends = append(ends, e)
	}
	p.ends = map[*subscriber]func(){}
	p.feeds = map[string]map[*subscriber]bool{}
	p.everyFeed = map[*subscriber]bool{}
	p.mu.Unlock()
	for _, e := range ends {
		e()
	}
}

// JSON is pools.ts toJson.
func JSON(v any) []byte { return []byte(events.Stringify(v)) }

func jsonAnswer(status int, v any, cacheControl bool) *front.Response {
	h := map[string]string{"content-type": "application/json"}
	if cacheControl {
		h["cache-control"] = cache
	}
	return &front.Response{Status: status, Headers: h, Body: JSON(v)}
}

func problem(status int, description string) *front.Response {
	code := "ERR_UNAVAILABLE"
	switch status {
	case 404:
		code = "ERR_NOT_FOUND"
	case 400:
		code = "ERR_BAD_REQUEST"
	}
	return jsonAnswer(status, events.O("status", "error", "code", code, "description", description), false)
}

// readError is pools.ts ReadError: an instance read that did not answer 200 (502).
type readError struct {
	status int
	msg    string
}

func (e readError) Error() string { return e.msg }

var reHex64 = regexp.MustCompile(`^[0-9a-f]{64}$`)
var reOutpoint = regexp.MustCompile(`^([0-9a-f]{64})[_.](\d+)$`)

// AppRead is Pools.appRead (front.AppRead; the composition asks it for GETs only): the token routes at a token
// instance; the joins and the origin feed at swap; anything else nil (forwarded).
func (p *Pools) AppRead(ctx context.Context, handle, route string, u *front.URL, _ front.Request) (*front.Response, error) {
	q := u.Query
	if handle == Swap {
		switch route {
		case EventsRoute:
			go p.Follow()
			return p.feed(""), nil
		case PoolsRoute:
			return jsonAnswer(200, p.allPools(ctx), true), nil
		case StatsRoute:
			ids, has := folds.Get(q, "ids")
			var want *string
			if has {
				want = &ids
			}
			return jsonAnswer(200, p.allStats(ctx, want), true), nil
		case PositionsRoute:
			pool, _ := folds.Get(q, "pool")
			if pool == "" {
				return problem(400, "want ?pool=<txid>_<vout>[,…]"), nil
			}
			return jsonAnswer(200, p.allPositions(ctx, pool), true), nil
		case LpFeesRoute:
			v, err := folds.LpFeesRead(p.Store, q)
			if bq, ok := err.(folds.BadQuery); ok {
				return problem(400, bq.Msg), nil
			}
			if err != nil {
				return nil, err
			}
			return jsonAnswer(200, v, true), nil
		case SpendsRoute:
			raw, _ := folds.Get(q, "outpoint")
			var ops []string
			for _, x := range strings.Split(raw, ",") {
				if x = strings.TrimFunc(x, folds.JSSpace); x != "" {
					ops = append(ops, x)
				}
			}
			if len(ops) == 0 {
				return problem(400, "want ?outpoint=<txid>.<vout>[,…]"), nil
			}
			return jsonAnswer(200, p.allSpends(ctx, ops), true), nil
		}
		return nil, nil
	}
	if !reTokenID.MatchString(handle) {
		return nil, nil
	}
	if route == EventsRoute {
		r := p.feed(handle)
		go func() { _ = p.Folds.Ensure(handle) }()
		return r, nil
	}
	r, err := p.tokenRead(ctx, handle, route, q)
	if err != nil {
		switch e := err.(type) {
		case folds.BadQuery:
			return problem(400, e.Msg), nil
		case folds.NotFound:
			return problem(404, e.Msg), nil
		case readError:
			return problem(e.status, e.msg), nil
		}
		return problem(503, err.Error()), nil
	}
	return r, nil
}

func (p *Pools) tokenRead(ctx context.Context, handle, route string, q url.Values) (*front.Response, error) {
	switch route {
	case PoolsRoute:
		v, err := p.TokenPools(ctx, handle)
		if err != nil {
			return nil, err
		}
		return jsonAnswer(200, v, true), nil
	case StatsRoute:
		v, err := p.TokenStats(ctx, handle)
		if err != nil {
			return nil, err
		}
		return jsonAnswer(200, v, true), nil
	case CandlesRoute:
		if s, has := folds.Get(q, "series"); !has || s == "fill" {
			if err := p.Folds.Ensure(handle); err != nil {
				return nil, err
			}
			cs, err := folds.Candles(p.Store, handle, q)
			if err != nil {
				return nil, err
			}
			return jsonAnswer(200, folds.CandlesJS(cs), true), nil
		}
		return problem(400, "series: fill"), nil
	case TradesRoute:
		if err := p.Folds.Ensure(handle); err != nil {
			return nil, err
		}
		h := func(txid string) *float64 { return p.Folds.HeightOf(handle, txid) }
		if txid, has := folds.Get(q, "txid"); has {
			if !reHex64.MatchString(txid) {
				return problem(400, "want ?txid=<txid>: 64 hex characters"), nil
			}
			// The recognizer's answer for one Swap: the latest `amm/output/<txid>.0` row (its continuation), standing.
			var hop *folds.Hop
			if rows, err := p.host.Streams().Read(handle, index.EventsQuery{Name: "amm/output/" + txid + ".0", Latest: true}); err == nil && len(rows) > 0 {
				d := rows[len(rows)-1]
				if rec, err := events.RecordOf(d); err == nil {
					hop = folds.HopOf(rec, d.ID)
				}
			}
			if hop != nil && hop.Kind == "swap" && hop.Txid == txid {
				ok, err := p.Store.Standing(handle, txid)
				if err != nil {
					return nil, err
				}
				if ok {
					return jsonAnswer(200, folds.TradeRow(hop, h(txid)), true), nil
				}
			}
			return problem(404, "no trade for this txid"), nil
		}
		v, err := folds.Trades(p.Store, handle, q, h)
		if err != nil {
			return nil, err
		}
		return jsonAnswer(200, v, true), nil
	case PoolsAtRoute:
		t, has := folds.Get(q, "t")
		if !has || !reAllDigits.MatchString(t) {
			return problem(400, "want ?t=<ms>"), nil
		}
		if err := p.Folds.Ensure(handle); err != nil {
			return nil, err
		}
		v, err := folds.PoolsAt(p.Store, handle, folds.JSNumberOf(t))
		if err != nil {
			return nil, err
		}
		return jsonAnswer(200, v, true), nil
	case PoolsHistoryRoute:
		op, hasOp := folds.Get(q, "outpoint")
		if err := p.Folds.Ensure(handle); err != nil {
			return nil, err
		}
		var start *folds.Start
		if hasOp {
			// A wallet's pool output `<txid>_<vout>` (the recognizer names outputs `<txid>.<vout>`): its pool and the
			// place of the standing hop that made it.
			m := reOutpoint.FindStringSubmatch(op)
			if m == nil {
				return problem(400, "outpoint: <txid>_<vout>"), nil
			}
			pool, place, ok, err := p.Store.MadeBy(handle, m[1]+"_"+m[2])
			if err != nil {
				return nil, err
			}
			if ok {
				start = &folds.Start{PoolID: pool, Place: place}
			}
		}
		v, err := folds.PoolHistory(p.Store, handle, q, start)
		if err != nil {
			return nil, err
		}
		return jsonAnswer(200, v, true), nil
	}
	return nil, nil
}

var reAllDigits = regexp.MustCompile(`^\d+$`)

// ---------------------------------------------------------------- the reads

// instanceRead is an in-process request of the instance's own (`/@<handle>/amm/<path>`): its JSON answer (JSON.parse).
func (p *Pools) instanceRead(ctx context.Context, handle, method, path string) (any, error) {
	a, err := p.host.Dispatch(ctx, method, "/@"+handle+"/"+app+"/"+path, map[string]string{}, []byte{})
	if err != nil {
		return nil, err
	}
	text := DecodeUTF8(a.Body)
	if a.Status != 200 {
		return nil, readError{502, fmt.Sprintf("%s /@%s/%s/%s: %d %s", method, handle, app, path, a.Status, sliceUTF16(text, 200))}
	}
	return events.Parse(text, events.Plain)
}

// beating is the validators beating on the token's topic now: identity → {peerId, minLegSats?} (the beat body's terms).
func (p *Pools) beating(id string) (keys []string, vals map[string]*events.Obj) {
	vals = map[string]*events.Obj{}
	for _, b := range p.host.Live(id, "tm_color_"+id+"-live") {
		identity := jsLower(b.Sender)
		var min any = events.Undefined{}
		if v, err := cbor.Decode(b.Body); err == nil {
			if o, ok := v.(map[string]any); ok {
				if t, ok := o["terms"].(map[string]any); ok {
					min = jsOfCbor(t["minLegSats"])
				}
			}
		}
		val := events.O("identity", identity, "peerId", b.From)
		switch min.(type) {
		case float64, *big.Int:
			val.Set("minLegSats", min)
		}
		if _, had := vals[identity]; !had {
			keys = append(keys, identity)
		}
		vals[identity] = val
	}
	return keys, vals
}

// jsOfCbor is a decoded dag-cbor number as @ipld/dag-cbor hands it to JavaScript: an integer within 2^53 a number,
// past it a bigint; a float a number; anything else not a number (undefined here).
func jsOfCbor(v any) any {
	switch x := v.(type) {
	case int64:
		if x >= -events.MaxSafe && x <= events.MaxSafe {
			return float64(x)
		}
		return big.NewInt(x)
	case uint64:
		if x <= events.MaxSafe {
			return float64(x)
		}
		return new(big.Int).SetUint64(x)
	case *big.Int:
		return new(big.Int).Set(x)
	case float64:
		return x
	}
	return events.Undefined{}
}

// TokenPools is pools.ts tokenPools (P2): the token's live pools at or above its market's minimum commission whose
// validator is beating, the market, the validators.
func (p *Pools) TokenPools(ctx context.Context, id string) (*events.Obj, error) {
	pools, market, validators, err := p.tokenPools(ctx, id)
	if err != nil {
		return nil, err
	}
	return events.O("market", market, "validators", validators, "pools", pools), nil
}

func (p *Pools) tokenPools(ctx context.Context, id string) ([]any, *events.Obj, []any, error) {
	if err := p.Folds.Ensure(id); err != nil {
		return nil, nil, nil, err
	}
	listed, err := folds.LivePoolRows(p.Store, id)
	if err != nil {
		return nil, nil, nil, err
	}
	terms, err := p.instanceRead(ctx, id, "GET", "terms")
	if err != nil {
		return nil, nil, nil, err
	}
	identityKey, err := p.host.Identity(id)
	if err != nil {
		return nil, nil, nil, err
	}
	market := events.O("identityKey", identityKey)
	if t, ok := terms.(*events.Obj); ok {
		if m, ok := t.Value("market").(*events.Obj); ok {
			if v, ok := m.Get("minCommissionBps"); ok {
				market.Set("minCommissionBps", v)
			}
		}
	}
	min := numJS(market.Value("minCommissionBps"))
	keys, live := p.beating(id)
	pools := []any{}
	for _, r := range listed {
		v := ""
		if s, ok := r.Value("validatorIdentityKey").(string); ok {
			v = jsLower(s)
		}
		val := live[v]
		if val == nil {
			continue
		}
		if isFinite(min) && !(numJS(r.Value("commissionBps")) >= min) {
			continue
		}
		row := events.O("poolId", jsString(r.Value("poolId")))
		if s, ok := r.Value("lpPubKey").(string); ok {
			row.Set("lpPubKey", s)
		}
		row.Set("outpoint", jsString(r.Value("outpoint")))
		row.Set("bsvReserve", r.Value("bsvReserve"))
		row.Set("tokenReserve", r.Value("tokenReserve"))
		row.Set("liquidityFeeBps", r.Value("liquidityFeeBps"))
		row.Set("validationFeeBps", r.Value("validationFeeBps"))
		row.Set("commissionBps", r.Value("commissionBps"))
		row.Set("validatorIdentityKey", v)
		row.Set("validatorPeerId", val.Value("peerId"))
		row.Set("swaps", r.Value("swaps"))
		if l, ok := r.Value("lifetime").(*events.Obj); ok {
			row.Set("lifetime", l)
		}
		pools = append(pools, row)
	}
	vs := make([]any, len(keys))
	for i, k := range keys {
		vs[i] = live[k]
	}
	return pools, market, vs, nil
}

// tokens is the enabled token instances (host.db), as the reconcile names them: handles of the token id's shape.
func (p *Pools) tokens() []string {
	var out []string
	for _, h := range p.host.Enabled() {
		if reTokenID.MatchString(h) {
			out = append(out, h)
		}
	}
	return out
}

// allPools is P1: every enabled token's pools, each row with its tokenId; a token whose read fails is left out (logged).
func (p *Pools) allPools(ctx context.Context) []any {
	out := []any{}
	for _, id := range p.tokens() {
		pools, _, _, err := p.tokenPools(ctx, id)
		if err != nil {
			p.say(fmt.Sprintf("%s: pools: left out of /amm/pools: %s", id, err.Error()))
			continue
		}
		for _, r := range pools {
			out = append(out, events.O("tokenId", id).Assign(r.(*events.Obj)))
		}
	}
	return out
}

// midAt is the mid price of the pools listed at t (every listed pool, whatever its validator; the fold), or nil.
func (p *Pools) midAt(id string, t float64) (*Price, error) {
	if err := p.Folds.Ensure(id); err != nil {
		return nil, err
	}
	rows, err := folds.PoolsAt(p.Store, id, t)
	if err != nil {
		return nil, err
	}
	states := make([]PoolState, len(rows))
	for i, r := range rows {
		states[i] = poolState(r.(*events.Obj))
	}
	pp, err := PriceOf(states, PriceShareBps)
	if err != nil || pp == nil {
		return nil, err
	}
	return &pp.Mid, nil
}

// TokenStats is pools.ts tokenStats: the instance's row merged with the listed pools and their price (MergeStats).
// The TypeScript host works the four parts out at once (Promise.all) and answers the first to fail: here each is
// worked out (the listed pools' read of the instance happens whatever the others gave, as there), then the first
// error in the order the TypeScript host's would fail first (the fold, the instance part, the two past mids — no
// await between the fold and them — then the listed pools, after the instance's read).
func (p *Pools) TokenStats(ctx context.Context, id string) (*events.Obj, error) {
	now := p.Now()
	if err := p.Folds.Ensure(id); err != nil {
		return nil, err
	}
	row, errRow := folds.InstanceStats(p.Store, id, now)
	then1h, err1h := p.midAt(id, jsMax(0, now-hourMs))
	then24h, err24h := p.midAt(id, jsMax(0, now-24*hourMs))
	pools, _, _, errPools := p.tokenPools(ctx, id)
	for _, err := range []error{errRow, err1h, err24h, errPools} {
		if err != nil {
			return nil, err
		}
	}
	return MergeStats(row, pools, then1h, then24h)
}

// allStats is the host-wide stats: each enabled token's (ids: those enabled tokens only, in its order).
func (p *Pools) allStats(ctx context.Context, ids *string) []any {
	enabled := p.tokens()
	want := enabled
	if ids != nil {
		want = nil
		on := map[string]bool{}
		for _, e := range enabled {
			on[e] = true
		}
		for _, x := range strings.Split(*ids, ",") {
			if x = strings.TrimFunc(x, folds.JSSpace); on[x] {
				want = append(want, x)
			}
		}
	}
	out := []any{}
	for _, id := range want {
		s, err := p.TokenStats(ctx, id)
		if err != nil {
			p.say(fmt.Sprintf("%s: stats: left out of /amm/stats: %s", id, err.Error()))
			continue
		}
		out = append(out, s)
	}
	return out
}

// allPositions is the host-wide positions: each enabled token's /positions?pool= rows, each with its tokenId.
func (p *Pools) allPositions(ctx context.Context, pool string) []any {
	out := []any{}
	for _, id := range p.tokens() {
		rows, err := p.instanceRead(ctx, id, "GET", "positions?pool="+EncodeURIComponent(pool))
		if err != nil {
			p.say(fmt.Sprintf("%s: positions: left out of /amm/positions: %s", id, err.Error()))
			continue
		}
		if arr, ok := rows.([]any); ok {
			for _, r := range arr {
				out = append(out, events.O("tokenId", id).Assign(spreadOf(r)))
			}
		}
	}
	return out
}

// allSpends is the host-wide spends: per outpoint, the first enabled token whose /spends names a spender.
func (p *Pools) allSpends(ctx context.Context, outpoints []string) []any {
	out := make([]*events.Obj, len(outpoints))
	for i, o := range outpoints {
		out[i] = events.O("outpoint", o)
	}
	enc := make([]string, len(outpoints))
	for i, o := range outpoints {
		enc[i] = EncodeURIComponent(o)
	}
	for _, id := range p.tokens() {
		a, err := p.instanceRead(ctx, id, "GET", "spends?outpoint="+strings.Join(enc, ","))
		if err != nil {
			p.say(fmt.Sprintf("%s: spends: left out of /amm/spends: %s", id, err.Error()))
			continue
		}
		rows, ok := a.([]any)
		if !ok {
			rows = []any{a}
		}
		for i, s := range rows {
			if i >= len(out) {
				break
			}
			r := out[i]
			spent := r.Value("spentBy")
			if truthy(spent) {
				continue
			}
			if so, ok := s.(*events.Obj); ok {
				if by, ok := so.Value("spentBy").(string); ok {
					r.Set("tokenId", id)
					r.Set("spentBy", by)
				}
			}
		}
	}
	res := make([]any, len(out))
	for i, o := range out {
		res[i] = o
	}
	return res
}

// ---------------------------------------------------------------- the stats

// poolState is pools.ts poolState: a pool row (a listed pool, a /pools/at row) as the engine's PoolState.
func poolState(r *events.Obj) PoolState {
	return PoolState{
		Outpoint: jsString(r.Value("outpoint")), BsvReserve: bigJS(r.Value("bsvReserve")), TokenReserve: bigJS(r.Value("tokenReserve")),
		LiquidityFeeBps: bigJS(r.Value("liquidityFeeBps")), ValidationFeeBps: bigJS(r.Value("validationFeeBps")),
		CommissionBps: bigJS(r.Value("commissionBps")), ValidatorIdentityKey: jsString(r.Value("validatorIdentityKey")),
	}
}

// ChangeBps is pools.ts changeBps: the change from then to now in bps, truncated toward zero.
func ChangeBps(then, now Price) *big.Int {
	n := new(big.Int).Sub(mul(now.Sats, then.Tokens), mul(then.Sats, now.Tokens))
	d := mul(then.Sats, now.Tokens)
	if d.Sign() == 0 {
		return new(big.Int)
	}
	return quo(mul(n, big.NewInt(10_000)), d)
}

// MergeStats is pools.ts mergeStats: a token's stats row — the instance's row with tvlSats, tvlTokens and pools the
// sums and the count over the listed pools, price / buyPrice / sellPrice = priceOf(pools)'s mid / buy / sell (null
// with none), change1h / change24h from the mids then1h / then24h to price (null when either is none). The fields in
// the order the TypeScript host writes them (the instance's first, the rest of its row after `trades`).
func MergeStats(row *events.Obj, pools []any, then1h, then24h *Price) (*events.Obj, error) {
	sats, tokens := new(big.Int), new(big.Int)
	states := make([]PoolState, len(pools))
	for i, x := range pools {
		r := x.(*events.Obj)
		sats.Add(sats, bigJS(r.Value("bsvReserve")))
		tokens.Add(tokens, bigJS(r.Value("tokenReserve")))
		states[i] = poolState(r)
	}
	now, err := PriceOf(states, PriceShareBps)
	if err != nil {
		return nil, err
	}
	change := func(then *Price) any {
		if now == nil || then == nil {
			return nil
		}
		return ChangeBps(*then, now.Mid)
	}
	out := events.O("tokenId", row.Value("tokenId"), "lastTradePrice", row.Value("lastTradePrice"),
		"change1h", change(then1h), "change24h", change(then24h),
		"volume24hSats", row.Value("volume24hSats"), "volume24hTokens", row.Value("volume24hTokens"),
		"buys24h", row.Value("buys24h"), "sells24h", row.Value("sells24h"), "lastTradeAt", row.Value("lastTradeAt"),
		"tvlSats", sats, "tvlTokens", tokens, "pools", float64(len(pools)),
		"volumeSats", row.Value("volumeSats"), "volumeTokens", row.Value("volumeTokens"), "trades", row.Value("trades"))
	named := map[string]bool{"tokenId": true, "lastTradePrice": true, "volume24hSats": true, "volume24hTokens": true, "buys24h": true,
		"sells24h": true, "lastTradeAt": true, "volumeSats": true, "volumeTokens": true, "trades": true}
	for _, k := range row.Keys() {
		if !named[k] {
			out.Set(k, row.Value(k))
		}
	}
	if now == nil {
		out.Set("price", nil)
		out.Set("buyPrice", nil)
		out.Set("sellPrice", nil)
	} else {
		out.Set("price", now.Mid.JS())
		out.Set("buyPrice", now.Buy.JS())
		out.Set("sellPrice", now.Sell.JS())
	}
	return out, nil
}

// ---------------------------------------------------------------- JavaScript's conversions, as pools.ts meets them

// bigJS is pools.ts big: BigInt(v), 0 when it throws.
func bigJS(v any) *big.Int {
	switch x := v.(type) {
	case *big.Int:
		return new(big.Int).Set(x)
	case float64:
		if b, err := bigIntOf(x); err == nil {
			return b
		}
		return new(big.Int)
	case bool:
		if x {
			return big.NewInt(1)
		}
		return new(big.Int)
	case string:
		return stringToBigInt(x)
	case []any:
		return stringToBigInt(jsString(x))
	case events.Bytes:
		return stringToBigInt(jsString(x))
	}
	return new(big.Int) // undefined, null, an object: BigInt throws
}

// stringToBigInt is BigInt(string): trimmed; "" 0; 0x/0o/0b; a signed decimal; anything else throws (→ 0).
func stringToBigInt(s string) *big.Int {
	t := strings.TrimFunc(s, folds.JSSpace)
	if t == "" {
		return new(big.Int)
	}
	if len(t) > 2 && t[0] == '0' {
		base := 0
		switch t[1] {
		case 'x', 'X':
			base = 16
		case 'o', 'O':
			base = 8
		case 'b', 'B':
			base = 2
		}
		if base != 0 {
			if strings.ContainsAny(t[2:], "_+-") {
				return new(big.Int)
			}
			if b, ok := new(big.Int).SetString(t[2:], base); ok {
				return b
			}
			return new(big.Int)
		}
	}
	d := t
	if d[0] == '+' || d[0] == '-' {
		d = d[1:]
	}
	if d == "" || !reAllDigits.MatchString(d) {
		return new(big.Int)
	}
	b, _ := new(big.Int).SetString(t, 10)
	return b
}

// numJS is pools.ts num: a number; a bigint as Number(); a non-blank string as Number(); else NaN.
func numJS(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case *big.Int:
		return toNumber(x)
	case string:
		if strings.TrimFunc(x, folds.JSSpace) != "" {
			return folds.JSNumberOf(x)
		}
	}
	return math.NaN()
}

// jsString is String(v).
func jsString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case nil:
		return "null"
	case events.Undefined:
		return "undefined"
	case bool:
		if x {
			return "true"
		}
		return "false"
	case float64:
		switch {
		case math.IsNaN(x):
			return "NaN"
		case math.IsInf(x, 1):
			return "Infinity"
		case math.IsInf(x, -1):
			return "-Infinity"
		}
		return events.NumberString(x)
	case *big.Int:
		return x.String()
	case []any:
		parts := make([]string, len(x))
		for i, e := range x {
			switch e.(type) {
			case nil, events.Undefined:
			default:
				parts[i] = jsString(e)
			}
		}
		return strings.Join(parts, ",")
	case events.Bytes:
		parts := make([]string, len(x))
		for i, c := range x {
			parts[i] = fmt.Sprint(c)
		}
		return strings.Join(parts, ",")
	}
	return "[object Object]"
}

func truthy(v any) bool {
	switch x := v.(type) {
	case nil, events.Undefined:
		return false
	case bool:
		return x
	case float64:
		return x != 0 && !math.IsNaN(x)
	case *big.Int:
		return x.Sign() != 0
	case string:
		return x != ""
	}
	return true
}

// spreadOf is `{...v}` of a JSON value: an object's own keys; a string's characters by UTF-16 index; an array's
// elements by index; nothing of a number, a boolean or null.
func spreadOf(v any) *events.Obj {
	o := events.NewObj()
	switch x := v.(type) {
	case *events.Obj:
		return x.Spread()
	case []any:
		for i, e := range x {
			o.Set(fmt.Sprint(i), e)
		}
	case string:
		for i, u := range utf16.Encode([]rune(x)) {
			o.Set(fmt.Sprint(i), unitString(u))
		}
	}
	return o
}

// unitString is one UTF-16 unit as a string (a surrogate alone as its WTF-8, as events.Stringify writes it back).
func unitString(u uint16) string {
	if !utf16.IsSurrogate(rune(u)) {
		return string(rune(u))
	}
	return string([]byte{0xE0 | byte(u>>12), 0x80 | byte((u>>6)&0x3F), 0x80 | byte(u&0x3F)})
}

// jsLower is String.prototype.toLowerCase (Go's, and JavaScript's one context-free special case İ → i̇).
func jsLower(s string) string {
	return strings.ToLower(strings.ReplaceAll(s, "İ", "i̇"))
}

// EncodeURIComponent is JavaScript's encodeURIComponent (A–Z a–z 0–9 - _ . ! ~ * ' ( ) kept; UTF-8 %XX otherwise).
func EncodeURIComponent(s string) string {
	const keep = "-_.!~*'()"
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || strings.IndexByte(keep, c) >= 0 {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

// DecodeUTF8 is new TextDecoder().decode(bytes): a leading BOM dropped, each maximal invalid subpart one U+FFFD (the
// WHATWG UTF-8 decoder).
func DecodeUTF8(b []byte) string {
	if len(b) >= 3 && b[0] == 0xEF && b[1] == 0xBB && b[2] == 0xBF {
		b = b[3:]
	}
	if utf8.Valid(b) {
		return string(b)
	}
	var out strings.Builder
	need, seen := 0, 0
	lower, upper := byte(0x80), byte(0xBF)
	var cp rune
	for i := 0; i < len(b); {
		c := b[i]
		if need == 0 {
			i++
			switch {
			case c <= 0x7F:
				out.WriteByte(c)
			case c >= 0xC2 && c <= 0xDF:
				need, cp = 1, rune(c&0x1F)
			case c >= 0xE0 && c <= 0xEF:
				if c == 0xE0 {
					lower = 0xA0
				}
				if c == 0xED {
					upper = 0x9F
				}
				need, cp = 2, rune(c&0x0F)
			case c >= 0xF0 && c <= 0xF4:
				if c == 0xF0 {
					lower = 0x90
				}
				if c == 0xF4 {
					upper = 0x8F
				}
				need, cp = 3, rune(c&0x07)
			default:
				out.WriteRune(utf8.RuneError)
			}
			continue
		}
		if c < lower || c > upper {
			need, seen, cp = 0, 0, 0
			lower, upper = 0x80, 0xBF
			out.WriteRune(utf8.RuneError)
			continue // the byte is looked at again
		}
		lower, upper = 0x80, 0xBF
		cp = cp<<6 | rune(c&0x3F)
		seen++
		i++
		if seen == need {
			out.WriteRune(cp)
			need, seen, cp = 0, 0, 0
		}
	}
	if need != 0 {
		out.WriteRune(utf8.RuneError)
	}
	return out.String()
}

// sliceUTF16 is s.slice(0, n) by UTF-16 code unit (a pair cut in half leaves its lone high surrogate, as WTF-8).
func sliceUTF16(s string, n int) string {
	units := 0
	for i, r := range s {
		w := 1
		if r >= 0x10000 {
			w = 2
		}
		if units+w > n {
			if w == 2 && units+1 == n {
				hi, _ := utf16.EncodeRune(r)
				return s[:i] + string([]byte{0xE0 | byte(hi>>12), 0x80 | byte((hi>>6)&0x3F), 0x80 | byte(hi&0x3F)})
			}
			return s[:i]
		}
		units += w
	}
	return s
}

// ---------------------------------------------------------------- the composed host

// composed is the Host of a composed Go host (compose.Host): its event streams, host.db's enabled rows, the front's
// in-process dispatch at its own origin, the instance's identity, the beats its libp2p host keeps (none without).
type composed struct{ h *compose.Host }

// Composed is the reads' Host over a composed Go host.
func Composed(h *compose.Host) Host { return composed{h} }

func (c composed) Streams() events.Streams { return c.h.Streams }

func (c composed) Enabled() []string {
	var out []string
	for _, r := range c.h.Rows("enabled") {
		out = append(out, r.Handle)
	}
	return out
}

func (c composed) Dispatch(ctx context.Context, method, target string, headers map[string]string, body []byte) (front.Response, error) {
	o, err := url.Parse(c.h.Origin())
	if err != nil {
		return front.Response{}, err
	}
	u, err := front.ParseURL(o.Host, target)
	if err != nil {
		return front.Response{}, err
	}
	return c.h.Front.Dispatch(ctx, front.Request{Method: method, URL: u, Headers: headers, Body: body}, nil), nil
}

func (c composed) Identity(handle string) (string, error) {
	l, err := c.h.Hydrate(handle)
	if err != nil {
		return "", err
	}
	return l.Identity, nil
}

func (c composed) Live(handle, topic string) []Beat {
	if c.h.P2P == nil {
		return nil
	}
	var out []Beat
	for _, b := range c.h.P2P.Live(handle, topic) {
		out = append(out, Beat{Sender: b.SenderHex(), Body: b.Body, From: b.From})
	}
	return out
}
