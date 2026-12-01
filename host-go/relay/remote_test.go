package relay_test

// The remote half on composed Go hosts: the validator on ANOTHER node over a direct libp2p connection (real HTTP on
// /http/1.1, compose's Fetch from the token instance's node): the request's bytes as the TypeScript relay's; a request
// dropped before it was sent → the outcome read (404) → sent once more; an answer dropped after → the read → sent
// once more; the staged pre-delivery asking nothing for a transaction this host's overlay does not hold; the
// validator's host stopped → unreachable at once, never fatal.

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shruggr/open-exchange/host-go/relay"
)

// tap: H's outbound peer requests (compose.Config.Wrap): each recorded; a fault on the next swap request — dropped
// before it is sent, or its answer dropped after.
type tap struct {
	mu     sync.Mutex
	seen   []string
	bodies []string
	fault  string // "", "before", "after"
}

var errDropped = errors.New("the test dropped it")

func (p *tap) wrap(next http.RoundTripper) http.RoundTripper {
	return rt(func(req *http.Request) (*http.Response, error) {
		var body []byte
		if req.Body != nil {
			body, _ = io.ReadAll(req.Body)
			req.Body.Close()
			req.Body = io.NopCloser(bytes.NewReader(body))
		}
		p.mu.Lock()
		p.bodies = append(p.bodies, hex.EncodeToString(body))
		line := req.Method + " " + req.URL.RequestURI() + " " + req.Header.Get("content-type") + " " + req.Header.Get("x-topics")
		p.seen = append(p.seen, line)
		f := ""
		if strings.HasSuffix(req.URL.Path, relay.ValidatorSwapPath) {
			f, p.fault = p.fault, ""
		}
		p.mu.Unlock()
		if f == "before" {
			return nil, errDropped
		}
		res, err := next.RoundTrip(req)
		if f == "after" && err == nil {
			io.Copy(io.Discard, res.Body)
			res.Body.Close()
			return nil, errDropped
		}
		return res, err
	})
}

func (p *tap) take() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.seen
	p.seen, p.bodies = nil, nil
	return s
}

type rt func(*http.Request) (*http.Response, error)

func (f rt) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestComposedRemote(t *testing.T) {
	v := open(t, strings.Repeat("7f", 32), nil)
	tp := &tap{}
	h := open(t, strings.Repeat("6b", 32), tp.wrap)
	vp := v.h.P2P.PeerID(B)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := h.h.P2P.Connect(ctx, B, vp, v.h.P2P.Addrs(B)); err != nil {
		t.Fatalf("connect: %v", err)
	}
	swapPath := "/@" + B + relay.ValidatorSwapPath
	tp.take()

	// The request over the direct connection: the TypeScript relay's bytes (T1's request, the same inputs), refused
	// at the validator's door (its funding not a BEEF) → unreachable with the validator's host's reason.
	body, want := scenarioBody(t, "T1", vp)
	st, a := swapVia(t, h, body)
	d, _ := a["detail"].(string)
	if st != 200 || a["reason"] != "unreachable" || !strings.HasPrefix(d, "the validator's host: 400 ERR_BEEF") {
		t.Fatalf("remote: %d %v", st, a)
	}
	tp.mu.Lock()
	bodies := tp.bodies
	tp.mu.Unlock()
	seen := tp.take()
	if len(seen) != 1 || seen[0] != "POST "+swapPath+" application/cbor " || len(bodies) != 1 || bodies[0] != want["body"] {
		t.Errorf("the request over the connection: %q, its body the TypeScript relay's: %v", seen, len(bodies) == 1 && bodies[0] == want["body"])
	}

	// Dropped before it was sent: the outcome read (404: the validator never took it) → the same request once more.
	tp.mu.Lock()
	tp.fault = "before"
	tp.mu.Unlock()
	_, a = swapVia(t, h, body)
	seen = tp.take()
	outcome := "GET /@" + B + relay.OutcomePath + "?swap=" + relay.SwapIDHex(swapOf(t, body)) + "  "
	if len(seen) != 3 || seen[0] != "POST "+swapPath+" application/cbor " || seen[1] != outcome || seen[2] != seen[0] || a["reason"] != "unreachable" {
		t.Errorf("dropped before: %q %v", seen, a)
	}
	if !h.logs.has("its outcome unknown (404): sent once more") {
		t.Errorf("the relay's line: %q", h.logs.l)
	}
	// Its answer dropped after: the read (404: a door refusal files no outcome) → sent once more → the door's answer.
	tp.mu.Lock()
	tp.fault = "after"
	tp.mu.Unlock()
	_, a = swapVia(t, h, body)
	seen = tp.take()
	if len(seen) != 3 || seen[1] != outcome || a["reason"] != "unreachable" || !strings.HasPrefix(a["detail"].(string), "the validator's host: 400 ERR_BEEF") {
		t.Errorf("dropped after: %q %v", seen, a)
	}

	// The staged pre-delivery: the funding as a BEEF (T11's) whose one transaction this host's overlay does not hold —
	// nothing asked of the validator, the swap sent.
	body11, _ := scenarioBody(t, "T11", vp)
	_, a = swapVia(t, h, body11)
	seen = tp.take()
	if len(seen) != 1 || !strings.HasPrefix(seen[0], "POST "+swapPath) || a["reason"] != "unreachable" {
		t.Errorf("staged, not held here: %q %v", seen, a)
	}

	// The validator's host stopped: unreachable at once (the request and the read both fail), the relaying host alive.
	v.stop()
	start := time.Now()
	_, a = swapVia(t, h, body)
	took := time.Since(start)
	d, _ = a["detail"].(string)
	if a["reason"] != "unreachable" || !strings.Contains(d, "(the outcome read: ") || took > 15*time.Second {
		t.Errorf("the validator's host stopped: %v (%s)", a, took)
	}
	t.Logf("the validator's host stopped → unreachable in %s: %s", took.Round(time.Millisecond), d)
	if res, err := http.Get(h.url + "/.well-known/skein-host"); err != nil || res.StatusCode != 200 {
		t.Errorf("the relaying host after: %v", err)
	}
}
