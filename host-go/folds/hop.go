// Package folds is the host's folds of the token instances' `amm/hop` events (host/folds, 0.21.0; over the analytics
// store, 2026-11-12): the hop as the folds read it, the following into the store, and the reads worked out from the
// store — candles, the pool counters, LP fees, /pools/history, /pools/at, the live pool rows, the instance part of
// /stats, /trades. The store is what Store says (analytics.Analytics is one); nothing about swaps is kept in memory.
package folds

// One pool hop as the host's folds read it (hop.ts). The AMM recognizer emits a hop per admitted deploy / swap /
// close / rescind, and a revert when a hop's transaction is later rejected, under `amm/hop` (every hop, log order).
// THIS FILE IS THE ONE PLACE the recognizer's record field names are read (as hop.ts is on the TypeScript side).

import (
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"

	"github.com/shruggr/open-exchange/host-go/events"
)

// HopEvent is the event name the folds follow: every hop of the token instance, in log order.
const HopEvent = "amm/hop"

// Price is a price: `sats` per `tokens` (base units), exact.
type Price struct{ Sats, Tokens *big.Int }

// JS is {sats, tokens}.
func (p Price) JS() *events.Obj { return events.O("sats", p.Sats, "tokens", p.Tokens) }

// Hop is hop.ts Hop. Numbers are doubles as the TypeScript host's (hop.ts num); amounts exact.
type Hop struct {
	Kind, Txid, PoolID string
	Outpoint           string // "": none
	BsvReserve         *big.Int
	TokenReserve       *big.Int
	LpPubKey           *string // nil: null
	LiquidityFeeBps    float64
	ValidationFeeBps   float64
	CommissionBps      float64
	ValidatorIdentity  string
	At                 float64
	Swaps              float64
	Side               string // "buy" | "sell" | "": none
	AmountIn           *big.Int
	AmountOut          *big.Int
	FeeLp              *big.Int
	FeeValidator       *big.Int
	FeeCommission      *big.Int
	CommissionPkh      string // "": none
	PayoutPkh          string // "": none
	// Place is the row's place in the instance's event index (`<s>.<i>.<thread>`).
	Place string
	// Row is the record as the recognizer emitted it, less the emit's own `event` and `app`.
	Row *events.Obj
}

var kinds = map[string]bool{"deploy": true, "swap": true, "close": true, "rescind": true, "revert": true}

// hop.ts big: a bigint as it is; a finite number truncated; a string of digits; else 0.
func bigOf(x any) *big.Int {
	switch v := x.(type) {
	case *big.Int:
		return new(big.Int).Set(v)
	case float64:
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			i, _ := new(big.Float).SetFloat64(math.Trunc(v)).Int(nil)
			return i
		}
	case string:
		if reAllDigits.MatchString(v) {
			i, _ := new(big.Int).SetString(v, 10)
			return i
		}
	}
	return new(big.Int)
}

var reAllDigits = regexp.MustCompile(`^\d+$`)

// hop.ts num: a number as it is; a bigint as Number(); else 0.
func numOf(x any) float64 {
	switch v := x.(type) {
	case float64:
		return v
	case *big.Int:
		f, _ := new(big.Float).SetInt(v).Float64()
		return f
	}
	return 0
}

func textOf(x any) (string, bool) {
	s, ok := x.(string)
	return s, ok
}

// HopOf is hop.ts hopOf: a hop from its record, or nil when the record is not one.
func HopOf(rec *events.Obj, place string) *Hop {
	kind, _ := textOf(rec.Value("type"))
	txid, _ := textOf(rec.Value("txid"))
	poolID, _ := textOf(rec.Value("poolId"))
	if kind == "" || !kinds[kind] || txid == "" || poolID == "" {
		return nil
	}
	row := rec.Spread()
	row.Delete("event")
	row.Delete("app")
	h := &Hop{
		Kind: kind, Txid: txid, PoolID: poolID,
		BsvReserve: bigOf(rec.Value("bsvReserve")), TokenReserve: bigOf(rec.Value("tokenReserve")),
		LiquidityFeeBps: numOf(rec.Value("liquidityFeeBps")), ValidationFeeBps: numOf(rec.Value("validationFeeBps")),
		CommissionBps: numOf(rec.Value("commissionBps")),
		At:            numOf(rec.Value("at")), Swaps: numOf(rec.Value("swaps")),
		AmountIn: bigOf(rec.Value("amountIn")), AmountOut: bigOf(rec.Value("amountOut")),
		FeeLp: bigOf(rec.Value("feeLp")), FeeValidator: bigOf(rec.Value("feeValidator")), FeeCommission: bigOf(rec.Value("feeCommission")),
		Place: place, Row: row,
	}
	if s, _ := textOf(rec.Value("outpoint")); s != "" {
		h.Outpoint = s
	}
	if s, ok := textOf(rec.Value("lpPubKey")); ok {
		h.LpPubKey = &s
	}
	h.ValidatorIdentity, _ = textOf(rec.Value("validatorIdentityKey"))
	if s, _ := textOf(rec.Value("side")); s == "buy" || s == "sell" {
		h.Side = s
	}
	if s, _ := textOf(rec.Value("commissionPkh")); s != "" {
		h.CommissionPkh = s
	}
	if s, _ := textOf(rec.Value("payoutPkh")); s != "" {
		h.PayoutPkh = s
	}
	return h
}

// PlaceRe is hop.ts PLACE: a place's text `<s>.<i>.<thread>`.
var PlaceRe = regexp.MustCompile(`^\d+\.\d+\.[a-z0-9]+$`)

// SI is an event place's step and index as numbers (analytics.ts si: Number of each part).
func SI(place string) (float64, float64) {
	p := strings.Split(place, ".")
	at := func(i int) float64 {
		if i >= len(p) {
			return math.NaN()
		}
		return JSNumberOf(p[i])
	}
	return at(0), at(1)
}

// JSNumberOf is Number(s) of a string: whitespace trimmed, "" → 0, decimal or 0x/0o/0b, Infinity; else NaN.
func JSNumberOf(s string) float64 {
	t := strings.TrimFunc(s, JSSpace)
	if t == "" {
		return 0
	}
	if len(t) > 2 && t[0] == '0' {
		base := 0
		switch t[1] {
		case 'x', 'X':
			base = 16
		case 'o', 'O':
			base = 8
		case 'b', 'B':
			base = 2
		}
		if base != 0 {
			b, ok := new(big.Int).SetString(t[2:], base)
			if !ok || strings.ContainsAny(t[2:], "_+-") {
				return math.NaN()
			}
			f, _ := new(big.Float).SetInt(b).Float64()
			return f
		}
	}
	switch t {
	case "Infinity", "+Infinity":
		return math.Inf(1)
	case "-Infinity":
		return math.Inf(-1)
	}
	if !reDecimal.MatchString(t) {
		return math.NaN()
	}
	f, _ := strconv.ParseFloat(t, 64)
	return f
}

var reDecimal = regexp.MustCompile(`^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$`)

// JSSpace is JavaScript's WhiteSpace and LineTerminator (String.prototype.trim).
func JSSpace(r rune) bool {
	switch r {
	case '\t', '\n', '\v', '\f', '\r', ' ', 0xA0, 0x1680, 0x2028, 0x2029, 0x202F, 0x205F, 0x3000, 0xFEFF:
		return true
	}
	return r >= 0x2000 && r <= 0x200A
}

// FillPrice is hop.ts priceOf: a swap's price from its amounts by side (a buy paid amountIn sats for amountOut
// tokens); false with no tokens, or not a swap with a side.
func FillPrice(h *Hop) (Price, bool) {
	if h.Kind != "swap" || h.Side == "" {
		return Price{}, false
	}
	p := Price{Sats: h.AmountOut, Tokens: h.AmountIn}
	if h.Side == "buy" {
		p = Price{Sats: h.AmountIn, Tokens: h.AmountOut}
	}
	if p.Tokens.Sign() == 0 {
		return Price{}, false
	}
	return p, true
}

// PriceLt is x < y by cross multiplication.
func PriceLt(x, y Price) bool {
	return new(big.Int).Mul(x.Sats, y.Tokens).Cmp(new(big.Int).Mul(y.Sats, x.Tokens)) < 0
}

// PoolFields is hop.ts poolFields: the pool fields a /pools/at row and a pools row carry.
func PoolFields(h *Hop) *events.Obj {
	o := events.O("poolId", h.PoolID)
	if h.Outpoint != "" {
		o.Set("outpoint", h.Outpoint)
		o.Set("bsvReserve", h.BsvReserve)
		o.Set("tokenReserve", h.TokenReserve)
	}
	o.Set("lpPubKey", strOrNull(h.LpPubKey))
	o.Set("liquidityFeeBps", h.LiquidityFeeBps)
	o.Set("validationFeeBps", h.ValidationFeeBps)
	o.Set("commissionBps", h.CommissionBps)
	o.Set("validatorIdentityKey", h.ValidatorIdentity)
	o.Set("at", h.At)
	o.Set("swaps", h.Swaps)
	return o
}

func strOrNull(s *string) any {
	if s == nil {
		return nil
	}
	return *s
}
