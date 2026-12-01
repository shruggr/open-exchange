package pools

// The pool event feeds (pools.ts feed / poolEvent): GET /@<tokenId>/amm/events and GET <origin>/amm/events, Server-Sent
// Events: each message `event: pool`, `data: {"tokenId": …, …row}` — a hop the fold takes live, its row as the
// recognizer emitted it; the token feed that token's, the origin feed every enabled token's. Nothing is sent on connect
// but a comment, nothing is kept, nothing is replayed: a connection is a subscriber in a set, removed when it closes.

import (
	"sync"
	"time"

	"github.com/shruggr/skein/host-go/front"

	"github.com/shruggr/open-exchange/host-go/events"
)

// subscriber is a feed's connection: one message out.
type subscriber struct{ send func(string) }

// PoolEvent is Pools.poolEvent: a hop folded live passed to its token's feed and the origin feed.
func (p *Pools) PoolEvent(tokenID string, row *events.Obj) {
	chunk := "event: " + PoolEvent + "\ndata: " + events.Stringify(events.O("tokenId", tokenID).Assign(row)) + "\n\n"
	p.mu.Lock()
	defer p.mu.Unlock()
	for s := range p.feeds[tokenID] {
		s.send(chunk)
	}
	for s := range p.everyFeed {
		s.send(chunk)
	}
}

// feed is Pools.feed: an answer held open, the connection a subscriber in the token's set ("" the origin's) until it
// closes. An SSE comment is sent at once (a proxy passes the headers on only with the first body byte) and then every
// KeepAlive; the timer stops when the connection closes or the host ends it.
func (p *Pools) feed(tokenID string) *front.Response {
	return &front.Response{
		Status:  200,
		Headers: map[string]string{"content-type": "text/event-stream", "cache-control": "no-cache", "connection": "keep-alive"},
		Body:    []byte{},
		Stream: func(send func(string), end func()) func() {
			s := &subscriber{send: send}
			stop := make(chan struct{})
			var once sync.Once
			halt := func() { once.Do(func() { close(stop) }) }
			p.mu.Lock()
			send(": connected\n\n")
			if tokenID == "" {
				p.everyFeed[s] = true
			} else {
				set := p.feeds[tokenID]
				if set == nil {
					set = map[*subscriber]bool{}
					p.feeds[tokenID] = set
				}
				set[s] = true
			}
			p.ends[s] = func() { halt(); end() }
			p.mu.Unlock()
			go func() {
				t := time.NewTicker(p.KeepAlive)
				defer t.Stop()
				for {
					select {
					case <-stop:
						return
					case <-t.C:
						p.mu.Lock()
						send(": keep-alive\n\n")
						p.mu.Unlock()
					}
				}
			}()
			return func() {
				halt()
				p.mu.Lock()
				delete(p.everyFeed, s)
				if set := p.feeds[tokenID]; set != nil {
					delete(set, s)
				}
				delete(p.ends, s)
				p.mu.Unlock()
			}
		},
	}
}

// Subscribers is the number of open feeds: the token's ("" the origin's).
func (p *Pools) Subscribers(tokenID string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if tokenID == "" {
		return len(p.everyFeed)
	}
	return len(p.feeds[tokenID])
}

// OpenFeeds is the number of feeds the host would end on Stop (pools.ts `ends`).
func (p *Pools) OpenFeeds() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.ends)
}
