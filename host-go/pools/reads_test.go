package pools_test

// The reads against the TypeScript host's own answers (testdata/reads/worlds.json, made by
// fixtures/reads-vectors.ts running host/pools.ts, host/folds/* and host/analytics.ts unchanged): every world's
// requests answered by the Go reads over the same events, instance answers, beats, enabled rows and clock — each
// answer's status, headers and body byte for byte; the feeds' chunks; the lines said; the instance reads asked (in
// order); the analytics file's rows at the end.

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	skevents "github.com/shruggr/skein/host-go/events"
	"github.com/shruggr/skein/host-go/front"
	"github.com/shruggr/skein/host-go/index"

	"github.com/shruggr/open-exchange/host-go/analytics"
	"github.com/shruggr/open-exchange/host-go/events"
	"github.com/shruggr/open-exchange/host-go/pools"
)

type delivered struct {
	ID    string `json:"id"`
	Event string `json:"event"`
	Data  string `json:"data"`
}

type beat struct{ Sender, From, Body string }

type pair struct {
	Handle string
	D      delivered
}

func (p *pair) UnmarshalJSON(b []byte) error {
	var raw []json.RawMessage
	if err := json.Unmarshal(b, &raw); err != nil || len(raw) != 2 {
		return fmt.Errorf("a [handle, delivered] pair: %s", b)
	}
	if err := json.Unmarshal(raw[0], &p.Handle); err != nil {
		return err
	}
	return json.Unmarshal(raw[1], &p.D)
}

type world struct {
	Name     string                 `json:"name"`
	Now      float64                `json:"now"`
	Enabled  []string               `json:"enabled"`
	Identity map[string]string      `json:"identity"`
	Events   map[string][]delivered `json:"events"`
	Answers  map[string]struct {
		Status int    `json:"status"`
		Body   string `json:"body"`
	} `json:"answers"`
	Beats    *map[string][]beat `json:"beats"`
	Requests [][2]string        `json:"requests"`
	Live     []pair             `json:"live"`
	After    [][2]string        `json:"after"`
}

type answer struct {
	Handle    string            `json:"handle"`
	Target    string            `json:"target"`
	Undefined bool              `json:"undefined"`
	Status    int               `json:"status"`
	Headers   map[string]string `json:"headers"`
	Body      *string           `json:"body"`
	Stream    bool              `json:"stream"`
}

type result struct {
	World   world    `json:"world"`
	Answers []answer `json:"answers"`
	Feeds   []struct {
		Target string   `json:"target"`
		Chunks []string `json:"chunks"`
	} `json:"feeds"`
	Lines  []string               `json:"lines"`
	Asked  []string               `json:"asked"`
	Tables map[string][][]*string `json:"tables"`
}

// fakeStreams is the fixture's router.events over a world: read by name or prefix, after, latest per name;
// subscribe sends the read, then each pushed event that matches.
type fakeStreams struct {
	mu     sync.Mutex
	events map[string][]skevents.Delivered
	subs   map[string][]*fakeSub
}

type fakeSub struct {
	q    index.EventsQuery
	send func(skevents.Delivered)
}

func matches(q index.EventsQuery, name string) bool {
	if q.Prefix {
		return strings.HasPrefix(name, q.Name)
	}
	return name == q.Name
}

func (s *fakeStreams) Read(h string, q index.EventsQuery) ([]skevents.Delivered, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.read(h, q), nil
}

func (s *fakeStreams) read(h string, q index.EventsQuery) []skevents.Delivered {
	var l []skevents.Delivered
	for _, d := range s.events[h] {
		if !matches(q, d.Event) {
			continue
		}
		if q.After != nil {
			p, _ := skevents.PlaceOf(d.ID)
			if !(p.S > q.After.S || (p.S == q.After.S && p.I > q.After.I)) {
				continue
			}
		}
		l = append(l, d)
	}
	if q.Latest {
		var order []string
		by := map[string]skevents.Delivered{}
		for _, d := range l {
			if _, ok := by[d.Event]; ok {
				for i, n := range order {
					if n == d.Event {
						order = append(order[:i:i], order[i+1:]...)
						break
					}
				}
			}
			order = append(order, d.Event)
			by[d.Event] = d
		}
		l = nil
		for _, n := range order {
			l = append(l, by[n])
		}
	}
	return l
}

func (s *fakeStreams) Subscribe(h string, q index.EventsQuery, send func(skevents.Delivered), end func()) (func(), error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range s.read(h, q) {
		send(d)
	}
	x := &fakeSub{q: q, send: send}
	s.subs[h] = append(s.subs[h], x)
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		for i, y := range s.subs[h] {
			if y == x {
				s.subs[h] = append(s.subs[h][:i:i], s.subs[h][i+1:]...)
				break
			}
		}
	}, nil
}

func (s *fakeStreams) push(h string, d skevents.Delivered) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events[h] = append(s.events[h], d)
	for _, x := range s.subs[h] {
		if matches(x.q, d.Event) {
			x.send(d)
		}
	}
}

type fakeHost struct {
	w       world
	streams *fakeStreams
	mu      sync.Mutex
	asked   []string
}

func (h *fakeHost) Streams() events.Streams { return h.streams }
func (h *fakeHost) Enabled() []string       { return h.w.Enabled }
func (h *fakeHost) Identity(handle string) (string, error) {
	if id, ok := h.w.Identity[handle]; ok {
		return id, nil
	}
	return "02" + strings.Repeat("00", 32), nil
}
func (h *fakeHost) Live(handle, _ string) []pools.Beat {
	if h.w.Beats == nil {
		return nil
	}
	var out []pools.Beat
	for _, b := range (*h.w.Beats)[handle] {
		body, _ := hex.DecodeString(b.Body)
		out = append(out, pools.Beat{Sender: b.Sender, From: b.From, Body: body})
	}
	return out
}
func (h *fakeHost) Dispatch(_ context.Context, method, target string, _ map[string]string, _ []byte) (front.Response, error) {
	u, err := front.ParseURL("127.0.0.1:1", target)
	if err != nil {
		return front.Response{}, err
	}
	key := method + " " + u.Pathname + u.Search
	h.mu.Lock()
	h.asked = append(h.asked, key)
	h.mu.Unlock()
	if a, ok := h.w.Answers[key]; ok {
		b, _ := base64.StdEncoding.DecodeString(a.Body)
		return front.Response{Status: a.Status, Headers: map[string]string{}, Body: b}, nil
	}
	return front.Response{Status: 404, Headers: map[string]string{}, Body: []byte(`{"status":"error","code":"ERR_NOT_FOUND","description":"no ` + u.Pathname + `"}`)}, nil
}

func loadWorlds(t *testing.T) []result {
	b, err := os.ReadFile(filepath.Join("..", "testdata", "reads", "worlds.json"))
	if err != nil {
		t.Fatal(err)
	}
	var rs []result
	if err := json.Unmarshal(b, &rs); err != nil {
		t.Fatal(err)
	}
	return rs
}

func toDelivered(ds []delivered) []skevents.Delivered {
	out := make([]skevents.Delivered, len(ds))
	for i, d := range ds {
		out[i] = skevents.Delivered{ID: d.ID, Event: d.Event, Data: d.Data}
	}
	return out
}

// TestReadsEqualTypeScript: every world, every answer, byte for byte.
func TestReadsEqualTypeScript(t *testing.T) {
	for _, r := range loadWorlds(t) {
		t.Run(r.World.Name, func(t *testing.T) { runWorld(t, r) })
	}
}

func runWorld(t *testing.T, r result) {
	w := r.World
	evs := map[string][]skevents.Delivered{}
	for h, l := range w.Events {
		evs[h] = toDelivered(l)
	}
	st := &fakeStreams{events: evs, subs: map[string][]*fakeSub{}}
	host := &fakeHost{w: w, streams: st}
	file := filepath.Join(t.TempDir(), analytics.File)
	store, err := analytics.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	var lmu sync.Mutex
	var lines []string
	p := pools.New(host, func(l string) { lmu.Lock(); lines = append(lines, l); lmu.Unlock() }, store)
	p.Now = func() float64 { return w.Now }
	p.KeepAlive = time.Hour
	type feed struct {
		target string
		mu     sync.Mutex
		chunks []string
		forget func()
	}
	var feeds []*feed
	ctx := context.Background()
	var got []answer
	do := func(handle, target string) answer {
		u, err := front.ParseURL("127.0.0.1:1", target)
		if err != nil {
			t.Fatal(err)
		}
		route := u.Pathname
		if strings.HasPrefix(route, "/@"+handle) {
			route = route[len(handle)+2:]
		}
		a, err := p.AppRead(ctx, handle, route, u, front.Request{Method: "GET", URL: u, Headers: map[string]string{}})
		if err != nil {
			t.Fatalf("%s: %v", target, err)
		}
		if a == nil {
			return answer{Handle: handle, Target: target, Undefined: true}
		}
		if a.Stream != nil {
			f := &feed{target: target}
			f.forget = a.Stream(func(c string) { f.mu.Lock(); f.chunks = append(f.chunks, c); f.mu.Unlock() },
				func() { f.mu.Lock(); f.chunks = append(f.chunks, "<end>"); f.mu.Unlock() })
			feeds = append(feeds, f)
			if handle == pools.Swap {
				p.Follow()
			} else {
				_ = p.Folds.Ensure(handle)
			}
			return answer{Handle: handle, Target: target, Status: a.Status, Headers: a.Headers, Stream: true}
		}
		body := string(a.Body)
		return answer{Handle: handle, Target: target, Status: a.Status, Headers: a.Headers, Body: &body}
	}
	for _, q := range w.Requests {
		got = append(got, do(q[0], q[1]))
	}
	for _, l := range w.Live {
		st.push(l.Handle, skevents.Delivered{ID: l.D.ID, Event: l.D.Event, Data: l.D.Data})
	}
	for _, q := range w.After {
		got = append(got, do(q[0], q[1]))
	}
	for _, f := range feeds {
		f.forget()
	}
	p.Stop()
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	if len(got) != len(r.Answers) {
		t.Fatalf("%d answers, want %d", len(got), len(r.Answers))
	}
	bad := 0
	for i, want := range r.Answers {
		g := got[i]
		same := g.Undefined == want.Undefined && g.Status == want.Status && g.Stream == want.Stream && equalHeaders(g.Headers, want.Headers) &&
			((g.Body == nil) == (want.Body == nil)) && (g.Body == nil || *g.Body == *want.Body)
		if !same {
			bad++
			if bad <= 5 {
				t.Errorf("%s (handle %s):\n go: %d %v %s\n ts: %d %v %s", want.Target, want.Handle, g.Status, g.Headers, deref(g.Body), want.Status, want.Headers, deref(want.Body))
			}
		}
	}
	if bad > 0 {
		t.Errorf("%d of %d answers differ", bad, len(r.Answers))
	}
	if len(feeds) != len(r.Feeds) {
		t.Errorf("%d feeds, want %d", len(feeds), len(r.Feeds))
	} else {
		for i, f := range feeds {
			if f.target != r.Feeds[i].Target || strings.Join(f.chunks, "\x00") != strings.Join(r.Feeds[i].Chunks, "\x00") {
				t.Errorf("feed %s:\n go: %q\n ts: %q", r.Feeds[i].Target, f.chunks, r.Feeds[i].Chunks)
			}
		}
	}
	if strings.Join(lines, "\n") != strings.Join(r.Lines, "\n") {
		t.Errorf("lines:\n go: %q\n ts: %q", lines, r.Lines)
	}
	if strings.Join(host.asked, "\n") != strings.Join(r.Asked, "\n") {
		t.Errorf("instance reads asked:\n go: %q\n ts: %q", host.asked, r.Asked)
	}
	tables := DumpTables(t, file)
	for _, name := range []string{"hops", "pools_now", "heads"} {
		g, _ := json.Marshal(tables[name])
		w, _ := json.Marshal(r.Tables[name])
		if string(g) != string(w) {
			t.Errorf("analytics %s:\n go: %s\n ts: %s", name, g, w)
		}
	}
	t.Logf("%d answers, %d feeds, %d lines, %d instance reads, rows %d/%d/%d: equal", len(got), len(feeds), len(lines), len(host.asked),
		len(tables["hops"]), len(tables["pools_now"]), len(tables["heads"]))
}

func deref(s *string) string {
	if s == nil {
		return "<none>"
	}
	return *s
}

func equalHeaders(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// DumpTables is the fixture's dump of analytics.sqlite: each row's columns as text (typeof where the fixture asks it).
func DumpTables(t *testing.T, file string) map[string][][]*string {
	db, err := sql.Open("sqlite3", "file:"+file+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	q := map[string]string{
		"hops":      "SELECT token_id, s, typeof(s), i, typeof(i), place, kind, txid, pool_id, outpoint, at, typeof(at), side, row FROM hops ORDER BY token_id, s, i",
		"pools_now": "SELECT token_id, pool_id, place, kind, outpoint, row FROM pools_now ORDER BY token_id, pool_id",
		"heads":     "SELECT token_id, place FROM heads ORDER BY token_id",
	}
	out := map[string][][]*string{}
	for name, sq := range q {
		rows, err := db.Query(sq)
		if err != nil {
			t.Fatal(err)
		}
		cols, _ := rows.Columns()
		out[name] = [][]*string{}
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			row := make([]*string, len(cols))
			for i, v := range vals {
				var s string
				switch x := v.(type) {
				case nil:
					continue
				case int64:
					s = fmt.Sprint(x)
				case float64:
					s = events.NumberString(x)
				case []byte:
					s = string(x)
				case string:
					s = x
				default:
					s = fmt.Sprint(x)
				}
				row[i] = &s
			}
			out[name] = append(out[name], row)
		}
		rows.Close()
	}
	return out
}
