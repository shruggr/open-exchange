package relay

// host/relay.test.ts, case for case (its 14 tests), over the same stub host and the same inputs (the TypeScript
// test's swapTx and request bodies, made by host-go/fixtures/relay-vectors.ts: scenarios T1-T14), each asserting what
// the TypeScript test asserts. TestVectorsRelay compares the same runs with the TypeScript relay's byte for byte; the
// HTTP tests at the end carry the requests over a real HTTP server.

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shruggr/skein/host-go/cbor"
)

const token = "abababababababababababababababababababababababababababababababab_0"

func pageAnswer(t *testing.T, o outcomeOf) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(o.out.Body, &m); err != nil {
		t.Fatalf("the page's answer is not JSON: %s", o.out.Body)
	}
	return m
}

func pathsOf(s []vSent) []string {
	out := []string{}
	for _, r := range s {
		out = append(out, r.Method+" "+strings.Replace(r.Path, "/@"+token, "", 1))
	}
	return out
}

func requestOf(t *testing.T, v vScenario) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(unhex(t, v.Body), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func run(t *testing.T, name string) (vScenario, outcomeOf) {
	v := scenario(t, name)
	return v, runScenario(t, v, stubOf(t, v))
}

// relay.test.ts 1: the request (Q1, unsigned) — plain HTTP by P2PHost.fetch from the token instance's node to the
// validator's peer: POST /@<tokenId>/amm/validator/swap, content-type application/cbor, body dag-cbor {funding, swap,
// pool}, no BRC-104.
func TestCase01Request(t *testing.T) {
	v, o := run(t, "T1")
	if len(o.sent) != 1 {
		t.Fatalf("sent %d", len(o.sent))
	}
	r := o.sent[0]
	if r.Method != "POST" || r.Path != "/@"+token+"/amm/validator/swap" {
		t.Errorf("%s %s", r.Method, r.Path)
	}
	if !reflect.DeepEqual(r.Headers, map[string]string{"content-type": "application/cbor"}) {
		t.Errorf("headers %v: no x-bsv-auth-* (no relay signature)", r.Headers)
	}
	d, err := cbor.Decode(unhex(t, r.Body))
	if err != nil {
		t.Fatal(err)
	}
	body := d.(map[string]any)
	if len(body) != 3 || body["funding"] == nil || body["swap"] == nil || body["pool"] == nil {
		t.Errorf("keys %v", body)
	}
	req := requestOf(t, v)
	if !bytes.Equal(body["funding"].([]byte), dagBytes(req["funding"])) {
		t.Error("the funding as the page gave it")
	}
	if !bytes.Equal(body["swap"].([]byte), dagBytes(req["swap"])) {
		t.Error("the raw unsigned swap, not a BEEF ending in it")
	}
	if body["pool"] != strings.Repeat("22", 32)+"_0" {
		t.Errorf("pool %v", body["pool"])
	}
	if !reflect.DeepEqual(o.calls, []string{"fetch " + token + " QmPeerV POST /@" + token + "/amm/validator/swap"}) {
		t.Errorf("a reply with no BEEF: nothing taken in (%q)", o.calls)
	}
}

// relay.test.ts 2: the swap's id — the first 16 bytes of sha256("amm-swap-relay" ‖ sha256(swap)), the same vector as
// skein-amm amm-validator's swapId.
func TestCase02SwapID(t *testing.T) {
	if got := SwapIDHex([]byte{0x01, 0x00}); got != "bfb034080e961663efdcdfedaa68b604" {
		t.Errorf("SwapID(0x0100) = %s", got)
	}
}

// relay.test.ts 3: a relayed accepted swap is answered once this host's broadcast of it is taken; the hold before the
// take-in at /amm/sync.
func TestCase03HeldUntilTaken(t *testing.T) {
	v := scenario(t, "T3")
	s := stubOf(t, v)
	s.takenCh = make(chan Taken, 1)
	s.held = make(chan struct{})
	var out outcomeOf
	done := make(chan struct{})
	go func() { out = runScenario(t, v, s); close(done) }()
	<-s.held
	select {
	case <-done:
		t.Fatal("answered before this host's broadcast was taken")
	case <-time.After(30 * time.Millisecond):
	}
	s.mu.Lock()
	calls := append([]string{}, s.calls...)
	s.mu.Unlock()
	T := scenarioTxid(t, v)
	want := []string{"fetch " + token + " QmPeerV POST /@" + token + "/amm/validator/swap", "hold " + token + " " + T, "takeIn " + token + " /amm/sync 010203"}
	if !reflect.DeepEqual(calls, want) {
		t.Errorf("the hold registered, then the BEEF delivered to this instance's sync row:\n %q", calls)
	}
	s.takenCh <- Taken{Taken: true}
	<-done
	a := pageAnswer(t, out)
	if a["ok"] != true || a["txid"] != T {
		t.Errorf("the validator's reply as it is: %v", a)
	}
}

// scenarioTxid: the swap's txid in a scenario's request.
func scenarioTxid(t *testing.T, v vScenario) string {
	tx, err := ParseTx(dagBytes(requestOf(t, v)["swap"]))
	if err != nil {
		t.Fatal(err)
	}
	return tx.TxID
}

// relay.test.ts 4: a relayed swap Arcade refuses as invalid → {ok: false, reason: rejected, detail: Arcade's reason}.
func TestCase04Rejected(t *testing.T) {
	_, o := run(t, "T4")
	if a := pageAnswer(t, o); !reflect.DeepEqual(a, map[string]any{"ok": false, "reason": "rejected", "detail": "fee is too low"}) {
		t.Errorf("%v", a)
	}
}

// relay.test.ts 5: a refusal (no signed transaction: nothing broadcast) is answered at once, its BEEF taken in.
func TestCase05RefusalAtOnce(t *testing.T) {
	_, o := run(t, "T5")
	if a := pageAnswer(t, o); a["reason"] != "pool_spent" {
		t.Errorf("%v", a)
	}
	want := []string{"fetch " + token + " QmPeerV POST /@" + token + "/amm/validator/swap", "takeIn " + token + " /amm/sync 01"}
	if !reflect.DeepEqual(o.calls, want) {
		t.Errorf("no hold: %q", o.calls)
	}
}

// relay.test.ts 6: the local validator (this host's node) by Router.dispatch — the same request, its reply (held
// already by skein's handler) answered as it is: no take-in, no second hold.
func TestCase06Local(t *testing.T) {
	_, o := run(t, "T6")
	if a := pageAnswer(t, o); a["ok"] != true {
		t.Errorf("%v", a)
	}
	if !reflect.DeepEqual(o.calls, []string{"dispatch POST /@" + token + "/amm/validator/swap"}) {
		t.Errorf("%q", o.calls)
	}
	if !reflect.DeepEqual(o.sent[0].Headers, map[string]string{"content-type": "application/cbor"}) {
		t.Errorf("%v", o.sent[0].Headers)
	}
}

// relay.test.ts 7 (Q4): the answer lost after the validator took the request → its outcome READ (200): the reply,
// nothing sent again.
func TestCase07LostAnswerRead(t *testing.T) {
	v, o := run(t, "T7")
	T := scenarioTxid(t, v)
	a := pageAnswer(t, o)
	if a["ok"] != true || a["txid"] != T {
		t.Errorf("%v", a)
	}
	if len(o.sent) != 2 {
		t.Fatalf("the request once, then the read: no resend (%d)", len(o.sent))
	}
	read := o.sent[1]
	if read.Method != "GET" || len(read.Headers) != 0 {
		t.Errorf("the read is plain (role anyone): %+v", read)
	}
	if read.Path != "/@"+token+"/amm/validator/outcome?swap="+SwapIDHex(dagBytes(requestOf(t, v)["swap"])) {
		t.Errorf("keyed by the swap's id: %s", read.Path)
	}
	f := "fetch " + token + " QmPeerV "
	want := []string{f + "POST /@" + token + "/amm/validator/swap", f + "GET " + read.Path, "hold " + token + " " + T, "takeIn " + token + " /amm/sync 010203"}
	if !reflect.DeepEqual(o.calls, want) {
		t.Errorf("%q", o.calls)
	}
}

// relay.test.ts 8 (Q4): the request never reached the validator → its outcome READ (404 unknown) → the SAME request
// sent once more.
func TestCase08NeverReachedResent(t *testing.T) {
	_, o := run(t, "T8")
	if a := pageAnswer(t, o); a["reason"] != "pool_spent" {
		t.Errorf("%v", a)
	}
	if len(o.sent) != 3 || o.sent[1].Method != "GET" || !reflect.DeepEqual(o.sent[2], o.sent[0]) {
		t.Errorf("the same request, byte for byte: %+v", o.sent)
	}
}

// relay.test.ts 9 (Q4): unknown twice → unreachable after one resend; the validator's host gone (every dial refused) →
// unreachable at once, nothing resent.
func TestCase09UnknownTwiceAndGone(t *testing.T) {
	_, twice := run(t, "T9a")
	if a := pageAnswer(t, twice); a["reason"] != "unreachable" || len(twice.sent) != 4 {
		t.Errorf("send, read, send again, read: no third send (%v, %d)", a, len(twice.sent))
	}
	_, gone := run(t, "T9b")
	a := pageAnswer(t, gone)
	if a["reason"] != "unreachable" || !regexp.MustCompile(`the dial was refused`).MatchString(a["detail"].(string)) || len(gone.sent) != 2 {
		t.Errorf("the request and the read only (%v, %d)", a, len(gone.sent))
	}
}

// relay.test.ts 10: a door refusal of the request (the validator's check: 400 ERR_BEEF) is answered as unreachable with
// the validator's host's reason, nothing read or resent.
func TestCase10DoorRefusal(t *testing.T) {
	_, o := run(t, "T10")
	a := pageAnswer(t, o)
	if a["reason"] != "unreachable" || a["detail"] != "the validator's host: 400 ERR_BEEF: the funding does not validate" || len(o.sent) != 1 {
		t.Errorf("%v %d", a, len(o.sent))
	}
}

// relay.test.ts 11 (staged, another node): a token transaction this host's overlay holds and the validator's does
// not → its own BEEF to the validator host's bare /submit with X-Topics tm_color_<token>, held there, THEN the swap.
func TestCase11StagedDelivered(t *testing.T) {
	v, o := run(t, "T11")
	F := stagedTxid(t, v)
	if a := pageAnswer(t, o); a["reason"] != "pool_spent" {
		t.Errorf("the swap sent after the delivery: %v", a)
	}
	want := []string{"GET /amm/holds?txid=" + F, "POST /submit", "GET /amm/holds?txid=" + F, "POST /amm/validator/swap"}
	if !reflect.DeepEqual(pathsOf(o.sent), want) {
		t.Errorf("%q", pathsOf(o.sent))
	}
	if o.sent[1].Body != "beef01" {
		t.Errorf("this host's own BEEF of it (its holds read's beef): %s", o.sent[1].Body)
	}
	if !reflect.DeepEqual(o.sent[1].Headers, map[string]string{"content-type": "application/octet-stream", "x-topics": "tm_color_" + token}) {
		t.Errorf("an unsigned, content-proven submission to the token's topic: %v", o.sent[1].Headers)
	}
	var local []string
	for _, c := range o.calls {
		if strings.HasPrefix(c, "local") {
			local = append(local, c)
		}
	}
	if !reflect.DeepEqual(local, []string{"local GET /@" + token + "/amm/holds?txid=" + F}) {
		t.Errorf("%q", local)
	}
}

// stagedTxid: the one transaction a scenario's funding BEEF holds.
func stagedTxid(t *testing.T, v vScenario) string {
	txs, err := sortedBeef(dagBytes(requestOf(t, v)["funding"]))
	if err != nil || len(txs) != 1 {
		t.Fatalf("%v %d", err, len(txs))
	}
	return txs[0].txid
}

// relay.test.ts 12 (staged): the validator's overlay refuses it → the swap is NOT sent; the taker gets staged_refused
// naming the transaction.
func TestCase12StagedRefused(t *testing.T) {
	v, o := run(t, "T12")
	F := stagedTxid(t, v)
	a := pageAnswer(t, o)
	if a["ok"] != false || a["reason"] != "staged_refused" || !strings.HasPrefix(a["detail"].(string), F+": the validator's overlay refused it (409 ERR_SPENT") {
		t.Errorf("%v", a)
	}
	if !reflect.DeepEqual(pathsOf(o.sent), []string{"GET /amm/holds?txid=" + F, "POST /submit"}) {
		t.Errorf("no swap request: %q", pathsOf(o.sent))
	}
}

// relay.test.ts 13 (staged): held by the validator's overlay already → nothing submitted; a transaction this host's
// overlay does not hold (sats only) → never asked about.
func TestCase13StagedHeldOrSatsOnly(t *testing.T) {
	v, held := run(t, "T13a")
	F := stagedTxid(t, v)
	if !reflect.DeepEqual(pathsOf(held.sent), []string{"GET /amm/holds?txid=" + F, "POST /amm/validator/swap"}) {
		t.Errorf("%q", pathsOf(held.sent))
	}
	_, sats := run(t, "T13b")
	if !reflect.DeepEqual(pathsOf(sats.sent), []string{"POST /amm/validator/swap"}) {
		t.Errorf("%q", pathsOf(sats.sent))
	}
}

// relay.test.ts 14 (staged): the validator's node gone while asking → unreachable, the swap not sent; a validator on
// THIS node: nothing asked (the page submitted to this host).
func TestCase14StagedGoneOrLocal(t *testing.T) {
	_, gone := run(t, "T14a")
	if a := pageAnswer(t, gone); a["reason"] != "unreachable" || len(gone.sent) != 1 {
		t.Errorf("%v %d", a, len(gone.sent))
	}
	_, local := run(t, "T14b")
	if !reflect.DeepEqual(pathsOf(local.sent), []string{"POST /amm/validator/swap"}) {
		t.Errorf("%q", pathsOf(local.sent))
	}
	for _, c := range local.calls {
		if strings.HasPrefix(c, "local") {
			t.Errorf("asked here: %q", local.calls)
		}
	}
}

// ---------------------------------------------------------------- over a real HTTP server (the bytes on the wire)

// wire is a stub whose Fetch is a real HTTP request to an httptest server (the validator's node), and whose server
// records each request as it arrived and answers it from a script; an answer "drop" closes the connection without one.
type wire struct {
	*stub
	srv  *httptest.Server
	mu   sync.Mutex
	got  []vSent
	plan []string // per request: "drop" or a scenario answer index
}

func newWire(t *testing.T, v vScenario) *wire {
	w := &wire{stub: stubOf(t, v)}
	answers := append([]vAns{}, v.Answers...)
	w.srv = httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		h := map[string]string{}
		for k := range r.Header {
			switch lk := strings.ToLower(k); lk {
			case "user-agent", "accept-encoding", "content-length":
			default:
				h[lk] = r.Header.Get(k)
			}
		}
		q := vSent{Method: r.Method, Path: r.URL.RequestURI(), Headers: h}
		if len(b) > 0 {
			q.Body = hex.EncodeToString(b)
		}
		w.mu.Lock()
		w.got = append(w.got, q)
		a := answers[0]
		answers = answers[1:]
		w.mu.Unlock()
		if a.Error != "" {
			c, buf, err := rw.(http.Hijacker).Hijack()
			if err == nil {
				_ = buf.Flush()
				c.Close()
			}
			return
		}
		body, _ := hex.DecodeString(a.Body)
		rw.Header().Set("content-type", a.Type)
		rw.WriteHeader(a.Status)
		_, _ = rw.Write(body)
	}))
	t.Cleanup(w.srv.Close)
	return w
}

// Fetch: the request as the relay built it, sent over HTTP/1.1 to the server (its path-only URL on the server's host).
func (w *wire) Fetch(ctx context.Context, h, peer string, req *http.Request) (*http.Response, error) {
	w.call("fetch " + h + " " + peer + " " + req.Method + " " + req.URL.RequestURI())
	u, _ := url.Parse(w.srv.URL)
	req.URL.Scheme, req.URL.Host = u.Scheme, u.Host
	return w.srv.Client().Do(req)
}

// TestWireRequests: the staged delivery and the swap request as they arrive at the validator's node over HTTP —
// paths, headers (content-type, x-topics) and bodies equal to the TypeScript relay's (T11).
func TestWireRequests(t *testing.T) {
	v := scenario(t, "T11")
	w := newWire(t, v)
	r := New(w, nil)
	out, err := r.Swap(context.Background(), token, unhex(t, v.Body))
	if err != nil {
		t.Fatal(err)
	}
	if string(out.Body) != v.Out.Body {
		t.Errorf("the page's answer %s, TS %s", out.Body, v.Out.Body)
	}
	if !reflect.DeepEqual(w.got, v.Sent) {
		t.Errorf("on the wire\n go %+v\n ts %+v", w.got, v.Sent)
	}
}

// TestWireLostAnswer: the first request's connection closed with no answer (a real broken call) → the outcome read
// over HTTP → its reply answered, nothing sent again (T7's answers; the hold taken).
func TestWireLostAnswer(t *testing.T) {
	v := scenario(t, "T7")
	w := newWire(t, v)
	var logs []string
	r := New(w, func(l string) { logs = append(logs, l) })
	out, err := r.Swap(context.Background(), token, unhex(t, v.Body))
	if err != nil {
		t.Fatal(err)
	}
	if string(out.Body) != v.Out.Body {
		t.Errorf("the page's answer %s, TS %s", out.Body, v.Out.Body)
	}
	if len(w.got) != 2 || w.got[0].Method != "POST" || w.got[1].Method != "GET" || !strings.Contains(w.got[1].Path, "/amm/validator/outcome?swap=") {
		t.Errorf("%+v", w.got)
	}
	if len(logs) == 0 || !strings.Contains(logs[0], "the validator's answer was lost (") || !strings.HasSuffix(logs[0], "): read by its outcome") {
		t.Errorf("%q", logs)
	}
}

// TestWireCancelled: the page's request closed while the validator holds the call → the call cancelled, the page
// answered unreachable "cancelled", no outcome read sent after it.
func TestWireCancelled(t *testing.T) {
	v := scenario(t, "T1")
	s := stubOf(t, v)
	release := make(chan struct{})
	var got []string
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = append(got, r.Method+" "+r.URL.Path)
		mu.Unlock()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)
	w := &wire{stub: s, srv: srv}
	r := New(w, nil)
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(100 * time.Millisecond); cancel() }()
	out, err := r.Swap(ctx, token, unhex(t, v.Body))
	if err != nil {
		t.Fatal(err)
	}
	var a map[string]any
	_ = json.Unmarshal(out.Body, &a)
	if a["reason"] != "unreachable" || !strings.Contains(a["detail"].(string), "cancelled") {
		t.Errorf("%v", a)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != 1 {
		t.Errorf("only the request: %q", got)
	}
}
