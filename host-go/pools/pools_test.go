package pools_test

// host/pools.test.ts and the two cases of host/folds/fold.test.ts that go through Pools.appRead, restated with the same
// inputs and expected outputs.

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	skevents "github.com/shruggr/skein/host-go/events"
	"github.com/shruggr/skein/host-go/front"

	"github.com/shruggr/open-exchange/host-go/analytics"
	"github.com/shruggr/open-exchange/host-go/events"
	"github.com/shruggr/open-exchange/host-go/pools"
)

func emptyHost() *fakeHost {
	return &fakeHost{streams: &fakeStreams{events: map[string][]skevents.Delivered{}, subs: map[string][]*fakeSub{}}}
}

// pools.test.ts: a feed written to a real HTTP connection the way the front writes an AppRead stream (headers,
// flush, each chunk) sends an SSE comment at once, with no event, and a keep-alive comment on its interval; the
// connection closing clears the timer and the subscriber.
func TestFeedCommentAtOnceAndKeepAlive(t *testing.T) {
	a, _ := analytics.Open(":memory:")
	defer a.Close()
	p := pools.New(emptyHost(), func(string) {}, a)
	p.KeepAlive = 200 * time.Millisecond
	forgotten := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, _ := front.ParseURL("127.0.0.1", r.URL.RequestURI())
		resp, _ := p.AppRead(r.Context(), pools.Swap, pools.EventsRoute, u, front.Request{Method: "GET", URL: u})
		for k, v := range resp.Headers {
			w.Header().Set(k, v)
		}
		w.Header().Set("access-control-allow-origin", "*")
		w.WriteHeader(resp.Status)
		w.(http.Flusher).Flush()
		var mu sync.Mutex
		ch := make(chan string, 16)
		forget := resp.Stream(func(c string) { mu.Lock(); ch <- c; mu.Unlock() }, func() {})
		defer func() { forget(); close(forgotten) }()
		for {
			select {
			case <-r.Context().Done():
				return
			case c := <-ch:
				fmt.Fprint(w, c)
				w.(http.Flusher).Flush()
			}
		}
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	t0 := time.Now()
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/amm/events", nil)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if ct := res.Header.Get("content-type"); ct != "text/event-stream" {
		t.Errorf("content-type %q", ct)
	}
	rd := bufio.NewReader(res.Body)
	first, _ := rd.ReadString('\n')
	blank, _ := rd.ReadString('\n')
	if first+blank != ": connected\n\n" {
		t.Errorf("first bytes %q", first+blank)
	}
	if time.Since(t0) >= 150*time.Millisecond {
		t.Errorf("the first bytes came after %s, not before any keep-alive", time.Since(t0))
	}
	for {
		l, err := rd.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if l == ": keep-alive\n" {
			break
		}
	}
	cancel()
	res.Body.Close()
	select {
	case <-forgotten:
	case <-time.After(5 * time.Second):
		t.Fatal("the connection's close did not reach the feed")
	}
	if n := p.Subscribers(""); n != 0 {
		t.Errorf("%d subscribers left", n)
	}
	if n := p.OpenFeeds(); n != 0 {
		t.Errorf("%d feeds left to end", n)
	}
}

func appRead(t *testing.T, p *pools.Pools, handle, target string) (int, map[string]any) {
	u, err := front.ParseURL("x", target)
	if err != nil {
		t.Fatal(err)
	}
	route := u.Pathname
	if strings.HasPrefix(route, "/@"+handle) {
		route = route[len(handle)+2:]
	}
	r, err := p.AppRead(context.Background(), handle, route, u, front.Request{Method: "GET", URL: u})
	if err != nil || r == nil {
		t.Fatalf("%s: %v %v", target, r, err)
	}
	var body map[string]any
	_ = json.Unmarshal(r.Body, &body)
	return r.Status, body
}

// fold.test.ts: series=market is an unknown series (400).
func TestSeriesMarketRefused(t *testing.T) {
	a, _ := analytics.Open(":memory:")
	defer a.Close()
	p := pools.New(emptyHost(), func(string) {}, a)
	tok := strings.Repeat("ee", 32) + "_0"
	st, body := appRead(t, p, tok, "/@"+tok+"/amm/candles?series=market&tf=1m&from=0&to=60000")
	if st != 400 || body["code"] != "ERR_BAD_REQUEST" {
		t.Errorf("%d %v", st, body)
	}
}

// fold.test.ts /amm/lp/fees: buy in sats, sell in tokens; the period from ≤ at < to; pools across two tokens;
// byPool; the empty shape; 400s.
func TestLpFees(t *testing.T) {
	TOKEN, TOKEN2 := strings.Repeat("ee", 32)+"_0", strings.Repeat("dd", 32)+"_1"
	PA, PB, PC, PX := strings.Repeat("aa", 32)+"_0", strings.Repeat("bb", 32)+"_0", strings.Repeat("cc", 32)+"_1", strings.Repeat("99", 32)+"_0"
	const T0 = 1_793_000_040_000
	tx := func(c string) string { return strings.Repeat(c, 64) }
	a, _ := analytics.Open(":memory:")
	defer a.Close()
	take := func(tok, place, typ, txid string, at float64, x ...any) {
		o := events.O("type", typ, "txid", txid, "tokenId", tok, "poolId", PA, "outpoint", txid+"_0", "bsvReserve", 1000.0, "tokenReserve", 5000.0,
			"lpPubKey", "02"+strings.Repeat("11", 32), "liquidityFeeBps", 30.0, "validationFeeBps", 0.0, "commissionBps", 0.0,
			"validatorIdentityKey", "02"+strings.Repeat("22", 32), "at", at, "swaps", 0.0)
		for i := 0; i+1 < len(x); i += 2 {
			o.Set(x[i].(string), x[i+1])
		}
		if _, err := a.Take(tok, o, place); err != nil {
			t.Fatal(err)
		}
	}
	big := "1152921504606846977" // 2^60 + 1
	bigV, _ := events.Parse(big, events.Big)
	take(TOKEN, "1.0.t", "deploy", tx("1"), T0)
	take(TOKEN, "2.0.t", "swap", tx("2"), T0+1_000, "side", "buy", "amountIn", 1000.0, "amountOut", 10.0, "feeLp", 3.0)
	take(TOKEN, "3.0.t", "swap", tx("3"), T0+2_000, "side", "sell", "amountIn", 10.0, "amountOut", 1000.0, "feeLp", 7.0)
	take(TOKEN, "4.0.t", "swap", tx("4"), T0+3_000, "side", "buy", "amountIn", 500.0, "amountOut", 5.0, "feeLp", 2.0, "poolId", PB)
	take(TOKEN2, "1.0.t", "swap", tx("5"), T0+4_000, "side", "sell", "amountIn", 10.0, "amountOut", 100.0, "feeLp", bigV, "tokenId", TOKEN2, "poolId", PC)
	take(TOKEN2, "2.0.t", "swap", tx("6"), T0+5_000, "side", "buy", "amountIn", 100.0, "amountOut", 10.0, "feeLp", 11.0, "tokenId", TOKEN2, "poolId", PC)
	p := pools.New(emptyHost(), func(string) {}, a)
	read := func(qs string) (int, string) {
		u, _ := front.ParseURL("x", "/amm/lp/fees?"+qs)
		r, err := p.AppRead(context.Background(), pools.Swap, pools.LpFeesRoute, u, front.Request{Method: "GET", URL: u})
		if err != nil {
			t.Fatal(err)
		}
		return r.Status, string(r.Body)
	}
	st, all := read(fmt.Sprintf("pool=%s,%s,%s,%s", PA, PB, PC, PX))
	want := fmt.Sprintf(`{"from":null,"to":null,"sats":"16","tokens":[{"tokenId":"%s","amount":"7"},{"tokenId":"%s","amount":"%s"}],"swaps":5,"pools":3,"byPool":[{"poolId":"%s","tokenId":"%s","sats":"3","tokens":"7","swaps":2},{"poolId":"%s","tokenId":"%s","sats":"2","tokens":"0","swaps":1},{"poolId":"%s","tokenId":"%s","sats":"11","tokens":"%s","swaps":2}]}`,
		TOKEN, TOKEN2, big, PA, TOKEN, PB, TOKEN, PC, TOKEN2, big)
	if st != 200 || all != want {
		t.Errorf("all:\n got  %d %s\n want %s", st, all, want)
	}
	_, win := read(fmt.Sprintf("pool=%s,%s&from=%d&to=%d", PA, PC, T0+1_000, T0+5_000))
	if want := fmt.Sprintf(`{"from":%d,"to":%d,"sats":"3","tokens":[{"tokenId":"%s","amount":"7"},{"tokenId":"%s","amount":"%s"}],"swaps":3,"pools":2,`, T0+1_000, T0+5_000, TOKEN, TOKEN2, big); !strings.HasPrefix(win, want) {
		t.Errorf("the window: %s", win)
	}
	_, late := read(fmt.Sprintf("pool=%s&from=%d", PA, T0+1_001))
	if want := fmt.Sprintf(`"sats":"0","tokens":[{"tokenId":"%s","amount":"7"}],"swaps":1,`, TOKEN); !strings.Contains(late, want) {
		t.Errorf("late: %s", late)
	}
	if _, none := read(fmt.Sprintf("pool=%s&from=0&to=1", PX)); none != `{"from":0,"to":1,"sats":"0","tokens":[],"swaps":0,"pools":0,"byPool":[]}` {
		t.Errorf("the empty shape: %s", none)
	}
	for _, qs := range []string{"", "pool=", "pool=abc", fmt.Sprintf("pool=%s,%s.0", PA, tx("a")), fmt.Sprintf("pool=%s&from=x", PA), fmt.Sprintf("pool=%s&to=1.5", PA)} {
		st, body := read(qs)
		if st != 400 || !strings.Contains(body, `"code":"ERR_BAD_REQUEST"`) {
			t.Errorf("%q: %d %s", qs, st, body)
		}
	}
}
