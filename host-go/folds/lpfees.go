package folds

// GET <origin>/amm/lp/fees?pool=<poolId>,<poolId>&from=<ms>&to=<ms> (lp-fees.ts; David 2026-11-12): the LP fees of the
// named pools' swaps, summed from the analytics store (any token the host has rows for). A swap is placed by its `at`:
// from ≤ at < to, each bound optional (absent: echoed null). Amounts as exact decimal strings.
//
//	{from, to, sats, tokens: [{tokenId, amount}], swaps, pools, byPool: [{poolId, tokenId, sats, tokens, swaps}]}

import (
	"math/big"
	"net/url"
	"regexp"
	"strings"

	"github.com/shruggr/open-exchange/host-go/events"
)

var rePoolID = regexp.MustCompile(`^[0-9a-f]{64}_\d+$`)

// LpFeesRead is lp-fees.ts lpFeesRead.
func LpFeesRead(a Store, q url.Values) (*events.Obj, error) {
	raw, _ := Get(q, "pool")
	var ids []string
	seen := map[string]bool{}
	for _, x := range strings.Split(raw, ",") {
		x = strings.TrimFunc(x, JSSpace)
		if x == "" || seen[x] {
			continue
		}
		seen[x] = true
		ids = append(ids, x)
	}
	if len(ids) == 0 {
		return nil, BadQuery{"want ?pool=<txid>_<vout>[,…]"}
	}
	for _, id := range ids {
		if !rePoolID.MatchString(id) {
			return nil, BadQuery{"pool: <txid>_<vout> (" + id + ")"}
		}
	}
	from, err := intParam(q, "from")
	if err != nil {
		return nil, err
	}
	to, err := intParam(q, "to")
	if err != nil {
		return nil, err
	}
	rows, err := a.PoolSwaps(ids, from, to)
	if err != nil {
		return nil, err
	}
	type pool struct {
		tokenID string
		hops    []*Hop
	}
	byID := map[string]*pool{}
	for _, r := range rows {
		p := byID[r.Hop.PoolID]
		if p == nil {
			p = &pool{tokenID: r.TokenID}
			byID[r.Hop.PoolID] = p
		}
		p.hops = append(p.hops, r.Hop)
	}
	sats, swaps := new(big.Int), 0.0
	var tokenOrder []string
	tokens := map[string]*big.Int{}
	byPool := []any{}
	for _, poolID := range ids {
		p := byID[poolID]
		if p == nil {
			continue
		}
		s, t, n := LpFees(p.hops)
		sats = add(sats, s)
		swaps += n
		if _, ok := tokens[p.tokenID]; !ok {
			tokenOrder = append(tokenOrder, p.tokenID)
			tokens[p.tokenID] = new(big.Int)
		}
		tokens[p.tokenID] = add(tokens[p.tokenID], t)
		byPool = append(byPool, events.O("poolId", poolID, "tokenId", p.tokenID, "sats", s.String(), "tokens", t.String(), "swaps", n))
	}
	tl := []any{}
	for _, id := range tokenOrder {
		tl = append(tl, events.O("tokenId", id, "amount", tokens[id].String()))
	}
	return events.O("from", optNum(from), "to", optNum(to), "sats", sats.String(), "tokens", tl, "swaps", swaps,
		"pools", float64(len(byPool)), "byPool", byPool), nil
}

func optNum(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}
