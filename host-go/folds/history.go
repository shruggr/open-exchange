package folds

// /pools/history?from&to&pool&limit&after&outpoint (pool-history.ts): the standing hop rows oldest first in the
// instance's event order, from ≤ at < to (each row's own `at`), one pool or every pool; forward paging with `after` =
// an event place; `limit` ≤ 500; `next` the last row's place when more rows remain, else null; `outpoint=`: its
// pool, strictly after the place of the hop that made it (the caller reads it: start).

import (
	"net/url"

	"github.com/shruggr/open-exchange/host-go/events"
)

// MaxEvents is pool-history.ts MAX_EVENTS.
const MaxEvents = 500

// Start is the `outpoint=` row's pool and place.
type Start struct{ PoolID, Place string }

// PoolHistory is pool-history.ts poolHistory: {events, next}.
func PoolHistory(a Store, tokenID string, q url.Values, start *Start) (*events.Obj, error) {
	from, err := intParam(q, "from")
	if err != nil {
		return nil, err
	}
	to, err := intParam(q, "to")
	if err != nil {
		return nil, err
	}
	lp, err := intParam(q, "limit")
	if err != nil {
		return nil, err
	}
	limit := float64(MaxEvents)
	if lp != nil {
		limit = *lp
	}
	if limit == 0 || limit > MaxEvents {
		return nil, BadQuery{"limit: 1 to 500"}
	}
	var pool, after *string
	if v, ok := Get(q, "pool"); ok {
		if !rePoolID.MatchString(v) {
			return nil, BadQuery{"pool: <txid>_<vout>"}
		}
		pool = &v
	}
	if v, ok := Get(q, "after"); ok {
		if !PlaceRe.MatchString(v) {
			return nil, BadQuery{"after: an event place <s>.<i>.<thread> (skein 0.8.0)"}
		}
		after = &v
	}
	if _, ok := Get(q, "outpoint"); ok {
		if start == nil {
			return nil, NotFound{"no pool output at this outpoint"}
		}
		p, s := start.PoolID, start.Place
		pool, after = &p, &s
	}
	rows, err := a.History(tokenID, HistoryQuery{Limit: limit + 1, After: after, From: from, To: to, Pool: pool})
	if err != nil {
		return nil, err
	}
	page := rows
	if float64(len(page)) > limit {
		page = rows[:int(limit)]
	}
	evs := make([]any, len(page))
	for i, h := range page {
		evs[i] = h.Row
	}
	var next any
	if float64(len(rows)) > limit {
		next = page[len(page)-1].Place
	}
	return events.O("events", evs, "next", next), nil
}
