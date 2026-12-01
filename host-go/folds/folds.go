package folds

// The host's following of the token instances (folds/index.ts; the analytics store from David 2026-11-12):
// Ensure(tokenId) subscribes to the instance's `amm/hop` events AFTER the last place the store took from it (none
// stored: from place zero) — the events since then replayed, then live — and each event goes into the store (Store.Take,
// one transaction with the head). The stream's end (the instance stopped) drops the subscription, and the next read
// follows it again from the stored place. Nothing about swaps in memory.

import (
	"fmt"
	"net/url"
	"sync"

	skevents "github.com/shruggr/skein/host-go/events"
	"github.com/shruggr/skein/host-go/index"

	"github.com/shruggr/open-exchange/host-go/events"
)

// BadQuery is trades.ts BadQuery: a read's query refused (400, its message).
type BadQuery struct{ Msg string }

func (e BadQuery) Error() string { return e.Msg }

// NotFound is pool-history.ts NotFound (404, its message).
type NotFound struct{ Msg string }

func (e NotFound) Error() string { return e.Msg }

// TradesQuery and HistoryQuery are analytics.ts's (each bound optional: nil).
type TradesQuery struct {
	Before   *string
	From, To *float64
	Pool     *string
	Limit    float64
}
type HistoryQuery struct {
	After    *string
	From, To *float64
	Pool     *string
	Limit    float64
}

// TokenHop is a hop with its token (analytics.ts poolSwaps).
type TokenHop struct {
	TokenID string
	Hop     *Hop
}

// Store is what the folds read and write (analytics.ts Analytics; analytics.Analytics is one).
type Store interface {
	Head(tokenID string) (string, bool, error)
	Take(tokenID string, rec *events.Obj, place string) (*Hop, error)
	Standing(tokenID, txid string) (bool, error)
	Trades(tokenID string, q TradesQuery) ([]*Hop, error)
	History(tokenID string, q HistoryQuery) ([]*Hop, error)
	SwapsByMinute(tokenID string, lo, hi float64) ([]*Hop, error)
	LastSwap(tokenID string) (*Hop, error)
	Swaps(tokenID string, poolID *string) ([]*Hop, error)
	MadeBy(tokenID, outpoint string) (poolID, place string, ok bool, err error)
	LivePools(tokenID string) ([]*Hop, error)
	PoolsNow(tokenID string) ([]*Hop, error)
	Hops(tokenID string) ([]*Hop, error)
	PoolsAt(tokenID string, t float64) ([]*Hop, error)
	PoolSwaps(poolIDs []string, from, to *float64) ([]TokenHop, error)
}

// Streams is what following needs of the host's event streams (OX1's events.Streams).
type Streams = events.Streams

type slot struct {
	done chan struct{}
	err  error

	mu     sync.Mutex
	live   bool
	n      int
	forget func()
}

// Folds is folds/index.ts Folds.
type Folds struct {
	streams Streams
	say     func(string)
	Store   Store
	// OnHop: each hop taken live, with its token (the pool feeds). Called with the streams' lock held.
	OnHop func(tokenID string, h *Hop)

	mu    sync.Mutex
	folds map[string]*slot
}

// New is new Folds(router, say, store).
func New(s Streams, say func(string), store Store) *Folds {
	return &Folds{streams: s, say: say, Store: store, folds: map[string]*slot{}}
}

// Ensure is Folds.ensure: the token instance followed into the store (caught up), following it first when it is
// not followed yet. A caller while the catch-up runs waits for it.
func (f *Folds) Ensure(tokenID string) error {
	f.mu.Lock()
	if s, ok := f.folds[tokenID]; ok {
		f.mu.Unlock()
		<-s.done
		return s.err
	}
	s := &slot{done: make(chan struct{})}
	f.folds[tokenID] = s
	f.mu.Unlock()
	s.err = f.follow(tokenID, s)
	if s.err != nil {
		f.mu.Lock()
		delete(f.folds, tokenID)
		f.mu.Unlock()
		f.say(fmt.Sprintf("%s: not followed: %s", tokenID, s.err.Error()))
	}
	close(s.done)
	return s.err
}

func (f *Folds) follow(tokenID string, s *slot) error {
	head, has, err := f.Store.Head(tokenID)
	if err != nil {
		return err
	}
	q := index.EventsQuery{Name: HopEvent}
	if has {
		if p, ok := skevents.PlaceOf(head); ok {
			q.After = &index.Place{S: p.S, I: p.I, Thread: p.Thread}
		}
	}
	var failed error
	forget, err := f.streams.Subscribe(tokenID, q, func(d skevents.Delivered) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.forget == nil && s.live {
			return // dropped (a take failed): nothing more is taken
		}
		if failed != nil {
			return
		}
		rec, err := events.RecordOf(d)
		var h *Hop
		if err == nil {
			h, err = f.Store.Take(tokenID, rec, d.ID)
		}
		if err != nil {
			// Not taken: the head stays at the last event the store took; the following is dropped, and the
			// next read follows again from there (the store never points past what it saved).
			if !s.live {
				failed = fmt.Errorf("%s at %s not taken: %w", HopEvent, d.ID, err)
				return
			}
			f.say(fmt.Sprintf("%s: %s at %s not taken: %s — following dropped, the next read follows again from the stored place", tokenID, HopEvent, d.ID, err.Error()))
			stop := s.forget
			s.forget = nil
			go func() {
				if stop != nil {
					stop()
				}
				f.drop(tokenID, s)
			}()
			return
		}
		if s.live {
			if h != nil && f.OnHop != nil {
				f.OnHop(tokenID, h)
			}
		} else {
			s.n++
		}
	}, func() { f.drop(tokenID, s) })
	if err != nil {
		return err
	}
	if failed != nil {
		forget()
		return failed
	}
	s.mu.Lock()
	s.live, s.forget = true, forget
	n := s.n
	s.mu.Unlock()
	after := "place zero"
	if has {
		after = head
	}
	f.say(fmt.Sprintf("%s: %d events caught up after %s, following %s", tokenID, n, after, HopEvent))
	return nil
}

func (f *Folds) drop(tokenID string, s *slot) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.folds[tokenID] == s {
		delete(f.folds, tokenID)
	}
}

// HeightOf is Folds.heightOf: a transaction's block height, from its latest `chain/tx/<txid>` on the token
// instance when it says mined; else nil.
func (f *Folds) HeightOf(tokenID, txid string) *float64 {
	rows, err := f.streams.Read(tokenID, index.EventsQuery{Name: "chain/tx/" + txid, Latest: true})
	if err != nil || len(rows) == 0 {
		return nil
	}
	rec, err := events.RecordOf(rows[len(rows)-1])
	if err != nil {
		return nil
	}
	if st, _ := rec.Value("status").(string); st != "mined" {
		return nil
	}
	if h, ok := rec.Value("height").(float64); ok {
		return &h
	}
	return nil
}

// Stop is Folds.stop: stop following every token.
func (f *Folds) Stop() {
	f.mu.Lock()
	all := f.folds
	f.folds = map[string]*slot{}
	f.mu.Unlock()
	for _, s := range all {
		s.mu.Lock()
		stop := s.forget
		s.forget = nil
		s.mu.Unlock()
		if stop != nil {
			stop()
		}
	}
}

// Get is URLSearchParams.get: the first value, or false (null).
func Get(q url.Values, k string) (string, bool) {
	v, ok := q[k]
	if !ok || len(v) == 0 {
		return "", false
	}
	return v[0], true
}

// intParam is the reads' `int(k)`: absent → nil; not digits → BadQuery "<k>: an integer"; else Number(v).
func intParam(q url.Values, k string) (*float64, error) {
	v, ok := Get(q, k)
	if !ok {
		return nil, nil
	}
	if !reAllDigits.MatchString(v) {
		return nil, BadQuery{k + ": an integer"}
	}
	n := JSNumberOf(v)
	return &n, nil
}
