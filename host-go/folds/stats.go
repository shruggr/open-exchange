package folds

// The instance part of /stats (stats.ts; amm-lookup 0.48.1 stats, D4): the last fill, the 24 h volumes and buy / sell
// counts, the lifetime counters — from the event log, no re-sort: the last trade is the LAST swap event (whatever its
// `at`); the 24 h figures (now − 24 h < at ≤ now) are the minute tallies of that day, the two edge minutes tallied from
// their trades inside the window; the counters summed from the standing swaps. The host adds tvl, pools, price and
// its changes (pools.MergeStats).

import (
	"math/big"

	"github.com/shruggr/open-exchange/host-go/events"
)

// DayMs is stats.ts DAY_MS.
const DayMs = 86_400_000

// InstanceStats is stats.ts instanceStats.
func InstanceStats(a Store, tokenID string, now float64) (*events.Obj, error) {
	last, err := a.LastSwap(tokenID)
	if err != nil {
		return nil, err
	}
	v24s, v24t, buys, sells := new(big.Int), new(big.Int), 0.0, 0.0
	start := jsMax(0, now-DayMs)
	ms, err := Window(a, tokenID, start+1, now+1)
	if err != nil {
		return nil, err
	}
	for _, m := range ms {
		v24s, v24t = add(v24s, m.VolumeSats), add(v24t, m.VolumeTokens)
		buys += m.Buys
		sells += m.Sells
	}
	vs, vt, trades := new(big.Int), new(big.Int), 0.0
	all, err := a.Swaps(tokenID, nil)
	if err != nil {
		return nil, err
	}
	for _, h := range all {
		trades++
		if p, ok := FillPrice(h); ok {
			vs, vt = add(vs, p.Sats), add(vt, p.Tokens)
		}
	}
	var lastPrice, lastAt any
	if last != nil {
		if p, ok := FillPrice(last); ok {
			lastPrice = p.JS()
		}
		lastAt = last.At
	}
	return events.O("tokenId", tokenID, "lastTradePrice", lastPrice, "volume24hSats", v24s, "volume24hTokens", v24t,
		"buys24h", buys, "sells24h", sells, "lastTradeAt", lastAt, "volumeSats", vs, "volumeTokens", vt, "trades", trades), nil
}
