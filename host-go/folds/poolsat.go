package folds

// /pools/at?t= (pools-at.ts; amm-lookup 0.48.1 poolsAt): every pool listed at t — each pool's state after the last
// hop of its history standing at t (a deploy's or a swap's; a close or a rescind: not listed), the walk over a pool's
// hops in event order stopping at its first hop with at > t; in pool id order. One query on the store.

// PoolsAt is pools-at.ts poolsAt: the rows as the read answers them.
func PoolsAt(a Store, tokenID string, t float64) ([]any, error) {
	hops, err := a.PoolsAt(tokenID, t)
	if err != nil {
		return nil, err
	}
	out := make([]any, len(hops))
	for i, h := range hops {
		out[i] = PoolFields(h)
	}
	return out, nil
}
