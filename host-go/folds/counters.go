package folds

// The pool lifetime counters (counters.ts; amm-lookup 0.47.0 PoolCounters), summed on read from the pool's standing
// swaps in the analytics store, exact.

import (
	"math/big"

	"github.com/shruggr/open-exchange/host-go/events"
)

// PoolLifetime is counters.ts PoolLifetime.
type PoolLifetime struct {
	SatsIn, SatsOut, TokensIn, TokensOut, LpSats, LpTokens, ValidatorSats, ValidatorTokens, CommissionSats, CommissionTokens *big.Int
	LastTradeAt                                                                                                              *float64
}

// JS is the `lifetime` a pool row carries.
func (p PoolLifetime) JS() *events.Obj {
	var last any
	if p.LastTradeAt != nil {
		last = *p.LastTradeAt
	}
	return events.O("satsIn", p.SatsIn, "satsOut", p.SatsOut, "tokensIn", p.TokensIn, "tokensOut", p.TokensOut, "lpSats", p.LpSats,
		"lpTokens", p.LpTokens, "validatorSats", p.ValidatorSats, "validatorTokens", p.ValidatorTokens, "commissionSats", p.CommissionSats,
		"commissionTokens", p.CommissionTokens, "lastTradeAt", last)
}

func add(a, b *big.Int) *big.Int { return new(big.Int).Add(a, b) }

// PoolLifetimeOf is counters.ts poolLifetime: a buy's amounts and fees in sats in, a sell's in tokens.
func PoolLifetimeOf(a Store, tokenID, poolID string) (PoolLifetime, error) {
	z := func() *big.Int { return new(big.Int) }
	p := PoolLifetime{z(), z(), z(), z(), z(), z(), z(), z(), z(), z(), nil}
	hops, err := a.Swaps(tokenID, &poolID)
	if err != nil {
		return p, err
	}
	for _, h := range hops {
		if h.Side == "buy" {
			p.SatsIn, p.TokensOut = add(p.SatsIn, h.AmountIn), add(p.TokensOut, h.AmountOut)
			p.LpSats, p.ValidatorSats, p.CommissionSats = add(p.LpSats, h.FeeLp), add(p.ValidatorSats, h.FeeValidator), add(p.CommissionSats, h.FeeCommission)
		} else {
			p.TokensIn, p.SatsOut = add(p.TokensIn, h.AmountIn), add(p.SatsOut, h.AmountOut)
			p.LpTokens, p.ValidatorTokens, p.CommissionTokens = add(p.LpTokens, h.FeeLp), add(p.ValidatorTokens, h.FeeValidator), add(p.CommissionTokens, h.FeeCommission)
		}
		at := h.At
		if p.LastTradeAt != nil {
			at = jsMax(*p.LastTradeAt, h.At)
		}
		p.LastTradeAt = &at
	}
	return p, nil
}

// LpFees is counters.ts lpFees: a pool's LP fees over its swaps — a buy's in sats, a sell's (or a side-less swap's)
// in tokens.
func LpFees(hops []*Hop) (sats, tokens *big.Int, swaps float64) {
	sats, tokens = new(big.Int), new(big.Int)
	for _, h := range hops {
		if h.Kind != "swap" {
			continue
		}
		swaps++
		if h.Side == "buy" {
			sats = add(sats, h.FeeLp)
		} else {
			tokens = add(tokens, h.FeeLp)
		}
	}
	return
}
