package folds

// The live pool rows (folds/pools.ts; amm-lookup 0.48.1's {tokenId} answer: the pool fields and `lifetime`), from the
// analytics store (each pool's latest hop, pools_now) — what the pool reads join with the beats and the market minimum.

import "github.com/shruggr/open-exchange/host-go/events"

// LivePoolRows is folds/pools.ts livePoolRows.
func LivePoolRows(a Store, tokenID string) ([]*events.Obj, error) {
	hops, err := a.LivePools(tokenID)
	if err != nil {
		return nil, err
	}
	out := make([]*events.Obj, len(hops))
	for i, h := range hops {
		l, err := PoolLifetimeOf(a, tokenID, h.PoolID)
		if err != nil {
			return nil, err
		}
		o := PoolFields(h)
		o.Set("lifetime", l.JS())
		out[i] = o
	}
	return out, nil
}
