package relay

// The TypeScript relay's Relay.swap runs (testdata/relay-vectors.json "relay"), replayed with the Go relay over the
// same stub host, and @bsv/sdk's BEEF reading and toDagJson: compared byte for byte.

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/shruggr/skein/host-go/cbor"
	"github.com/shruggr/skein/host-go/front"
	"github.com/shruggr/skein/host-go/wallet"
)

// ---------------------------------------------------------------- the stub host (relay.test.ts host())

// stub answers each HTTP request to the validator's node (Fetch to a peer, Dispatch to this node) by its answers in
// turn (an Error: the call broke); records every request and call; answers this host's own holds read by holdsHere.
type stub struct {
	t           *testing.T
	token       string
	local       bool
	answers     []vAns
	holdsHere   map[string]json.RawMessage
	holdsStatus int
	taken       Taken
	takenCh     chan Taken // set: the hold answered from here (the test releases it)
	submit      [3]string
	walletFails bool
	wallet      *wallet.Wallet

	mu    sync.Mutex
	sent  []vSent
	calls []string
	held  chan struct{}
}

func (s *stub) call(c string) {
	s.mu.Lock()
	s.calls = append(s.calls, c)
	s.mu.Unlock()
}

func (s *stub) next(q vSent) (vAns, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, q)
	if len(s.answers) == 0 {
		return vAns{}, errors.New("the stub has no answer left")
	}
	a := s.answers[0]
	s.answers = s.answers[1:]
	if a.Error != "" {
		return vAns{}, errors.New(a.Error)
	}
	return a, nil
}

func (s *stub) Enabled(h string) bool { return h == s.token }

func (s *stub) Wallet(string) (*wallet.Wallet, error) {
	if s.walletFails {
		return nil, errors.New("the instance is not loaded")
	}
	return s.wallet, nil
}

func (s *stub) PeerID(string) (string, bool) {
	if s.local {
		return "QmPeerV", true
	}
	return "QmPeerX", true
}

func (s *stub) Dispatch(_ context.Context, method, target string, headers map[string]string, body []byte) (front.Response, error) {
	u, err := url.Parse(target)
	if err != nil {
		return front.Response{}, err
	}
	if u.Path == "/@"+s.token+HoldsPath && !s.local {
		s.call("local " + method + " " + target)
		v, ok := s.holdsHere[u.Query().Get("txid")]
		if !ok {
			v = json.RawMessage("{}")
		}
		st := s.holdsStatus
		if st == 0 {
			st = 200
		}
		return front.Response{Status: st, Headers: map[string]string{}, Body: v}, nil
	}
	s.call("dispatch " + method + " " + target)
	q := vSent{Method: method, Path: target, Headers: headers}
	if len(body) > 0 {
		q.Body = hex.EncodeToString(body)
	}
	a, err := s.next(q)
	if err != nil {
		return front.Response{}, err
	}
	b, _ := hex.DecodeString(a.Body)
	return front.Response{Status: a.Status, Headers: map[string]string{"content-type": a.Type}, Body: b}, nil
}

func (s *stub) Fetch(_ context.Context, h, peer string, req *http.Request) (*http.Response, error) {
	path := req.URL.RequestURI()
	s.call("fetch " + h + " " + peer + " " + req.Method + " " + path)
	headers := map[string]string{}
	for k := range req.Header {
		headers[strings.ToLower(k)] = req.Header.Get(k)
	}
	q := vSent{Method: req.Method, Path: path, Headers: headers}
	if req.Body != nil {
		b, _ := io.ReadAll(req.Body)
		if len(b) > 0 {
			q.Body = hex.EncodeToString(b)
		}
	}
	a, err := s.next(q)
	if err != nil {
		return nil, err
	}
	b, _ := hex.DecodeString(a.Body)
	return &http.Response{StatusCode: a.Status, Header: http.Header{"Content-Type": {a.Type}}, Body: io.NopCloser(bytes.NewReader(b))}, nil
}

func (s *stub) SubmitBeef(h, path string, beef []byte) (string, string, string) {
	s.call("takeIn " + h + " " + path + " " + hex.EncodeToString(beef))
	if s.submit[0] == "" {
		return "accept", "", ""
	}
	return s.submit[0], s.submit[1], s.submit[2]
}

func (s *stub) Hold(_ context.Context, h, txid string) <-chan Taken {
	s.call("hold " + h + " " + txid)
	if s.held != nil {
		close(s.held)
	}
	if s.takenCh != nil {
		return s.takenCh
	}
	ch := make(chan Taken, 1)
	ch <- s.taken
	return ch
}

func stubOf(t *testing.T, v vScenario) *stub {
	s := &stub{t: t, token: "abababababababababababababababababababababababababababababababab_0", local: v.Local, answers: append([]vAns{}, v.Answers...),
		holdsHere: v.HoldsHere, holdsStatus: v.HoldsStatus, submit: [3]string{v.Submit.Verdict, v.Submit.Reason, v.Submit.Code},
		walletFails: v.WalletFails, wallet: tokenWallet(t)}
	switch {
	case v.Taken.Gone:
		s.taken = Taken{Gone: true}
	case v.Taken.Taken != nil && !*v.Taken.Taken:
		s.taken = Taken{Reason: v.Taken.Reason}
	default:
		s.taken = Taken{Taken: true}
	}
	return s
}

func scenario(t *testing.T, prefix string) vScenario {
	t.Helper()
	for _, s := range vecs(t).Relay {
		if strings.HasPrefix(s.Name, prefix+" ") {
			return s
		}
	}
	t.Fatalf("no scenario %s", prefix)
	return vScenario{}
}

type outcomeOf struct {
	out   front.Response
	sent  []vSent
	calls []string
	logs  []string
}

func runScenario(t *testing.T, v vScenario, s *stub) outcomeOf {
	t.Helper()
	var logs []string
	var mu sync.Mutex
	r := New(s, func(l string) { mu.Lock(); logs = append(logs, l); mu.Unlock() })
	out, err := r.Swap(context.Background(), v.Token, unhex(t, v.Body))
	if err != nil {
		t.Fatalf("%s: %v", v.Name, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return outcomeOf{out: out, sent: append([]vSent{}, s.sent...), calls: append([]string{}, s.calls...), logs: logs}
}

// equalTS: the Go relay's outcome equals the TypeScript relay's, field for field and byte for byte.
func equalTS(t *testing.T, v vScenario, o outcomeOf) {
	t.Helper()
	if o.out.Status != v.Out.Status || string(o.out.Body) != v.Out.Body || !reflect.DeepEqual(o.out.Headers, v.Out.Headers) {
		t.Errorf("%s: the page's answer\n go %d %v %s\n ts %d %v %s", v.Name, o.out.Status, o.out.Headers, o.out.Body, v.Out.Status, v.Out.Headers, v.Out.Body)
	}
	if len(o.sent) != len(v.Sent) {
		t.Errorf("%s: %d requests sent, TS %d\n go %+v\n ts %+v", v.Name, len(o.sent), len(v.Sent), o.sent, v.Sent)
	} else {
		for i := range v.Sent {
			if !reflect.DeepEqual(o.sent[i], v.Sent[i]) {
				t.Errorf("%s: request %d\n go %+v\n ts %+v", v.Name, i, o.sent[i], v.Sent[i])
			}
		}
	}
	if !reflect.DeepEqual(nonNil(o.calls), nonNil(v.Calls)) {
		t.Errorf("%s: calls\n go %q\n ts %q", v.Name, o.calls, v.Calls)
	}
	if !reflect.DeepEqual(nonNil(o.logs), nonNil(v.Logs)) {
		t.Errorf("%s: log lines\n go %q\n ts %q", v.Name, o.logs, v.Logs)
	}
}

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

// TestVectorsRelay: every scenario of the TypeScript relay, replayed.
func TestVectorsRelay(t *testing.T) {
	for _, v := range vecs(t).Relay {
		t.Run(v.Name, func(t *testing.T) {
			equalTS(t, v, runScenario(t, v, stubOf(t, v)))
		})
	}
}

func TestVectorsBeef(t *testing.T) {
	for _, b := range vecs(t).Beefs {
		got, err := sortedBeef(unhex(t, b.Beef))
		if b.Error != "" {
			if err == nil {
				t.Errorf("%s: Go reads %d entries, TS refused (%s)", b.Name, len(got), b.Error)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: Go refused (%v), TS read it", b.Name, err)
			continue
		}
		if len(got) != len(b.Order) {
			t.Errorf("%s: %d entries, TS %d", b.Name, len(got), len(b.Order))
			continue
		}
		for i, o := range b.Order {
			g := got[i]
			if g.txid != o.TxID || g.txidOnly != o.TxIDOnly || (g.bump == nil) != (o.Bump == nil) || g.bump != nil && *g.bump != *o.Bump {
				t.Errorf("%s: entry %d Go %s %v %v, TS %+v", b.Name, i, g.txid, g.txidOnly, g.bump, o)
			}
		}
	}
}

func TestVectorsDagJSON(t *testing.T) {
	for _, d := range vecs(t).DagJSON {
		v, err := cbor.Decode(unhex(t, d.Cbor))
		if err != nil {
			t.Fatal(err)
		}
		if got := dagJSON(v); got != d.JSON {
			t.Errorf("toDagJson\n go %s\n ts %s", got, d.JSON)
		}
	}
}
