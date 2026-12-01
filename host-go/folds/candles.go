package folds

// The candle tallies and /candles?tf&from&to (candles.ts; the host's, read from the analytics store, nothing in
// memory). Per token: one tally per minute that has trades (the minute from the trade's own `at`), worked out on read
// from the standing swaps in EVENT order (open = the first event, close = the last). /candles (the fill series): the
// swaps with from ≤ at < to, one candle per non-empty bucket of tf ms (aligned to multiples of tf since the epoch),
// oldest first; a bucket is its minutes added up in time order; the two edge minutes tallied from their trades inside
// the window. More than 5000 buckets: refused.

import (
	"math"
	"math/big"
	"net/url"

	"github.com/shruggr/open-exchange/host-go/events"
)

// TF is candles.ts TF.
var TF = map[string]float64{"1m": 60_000, "5m": 300_000, "15m": 900_000, "1h": 3_600_000, "4h": 14_400_000, "1d": 86_400_000}

// objectProto: the names `TF[name]` finds on Object.prototype (a function or __proto__: truthy, NaN in arithmetic).
var objectProto = map[string]bool{"constructor": true, "__defineGetter__": true, "__defineSetter__": true, "hasOwnProperty": true,
	"__lookupGetter__": true, "__lookupSetter__": true, "isPrototypeOf": true, "propertyIsEnumerable": true, "toString": true,
	"valueOf": true, "__proto__": true, "toLocaleString": true}

const (
	MaxBuckets = 5000
	MinuteMs   = 60_000
)

// Candle is candles.ts Candle.
type Candle struct {
	T                        float64
	O, H, L, C               Price
	VolumeSats, VolumeTokens *big.Int
	N                        float64
}

// JS is {t, o, h, l, c, volumeSats, volumeTokens, n}.
func (c *Candle) JS() *events.Obj {
	return events.O("t", c.T, "o", c.O.JS(), "h", c.H.JS(), "l", c.L.JS(), "c", c.C.JS(), "volumeSats", c.VolumeSats, "volumeTokens", c.VolumeTokens, "n", c.N)
}

// Minute is one minute's tally: its candle, its buy and sell counts, its trades in arrival order.
type Minute struct {
	Candle
	Buys, Sells float64
	Trades      []*Hop
}

// MinuteOf is the minute a time falls in (at − at % 60000, JavaScript's %).
func MinuteOf(at float64) float64 { return at - math.Mod(at, MinuteMs) }

// TallyOf is candles.ts tallyOf: the tally of priced swaps in arrival order under minute t; nil when none.
func TallyOf(trades []*Hop, t float64) *Minute {
	var m *Minute
	for _, h := range trades {
		p, ok := FillPrice(h)
		if !ok {
			continue
		}
		if m == nil {
			m = &Minute{Candle: Candle{T: t, O: p, H: p, L: p, C: p, VolumeSats: new(big.Int), VolumeTokens: new(big.Int)}}
		}
		if PriceLt(m.H, p) {
			m.H = p
		}
		if PriceLt(p, m.L) {
			m.L = p
		}
		m.C = p
		m.VolumeSats = new(big.Int).Add(m.VolumeSats, p.Sats)
		m.VolumeTokens = new(big.Int).Add(m.VolumeTokens, p.Tokens)
		m.N++
		if h.Side == "buy" {
			m.Buys++
		} else {
			m.Sells++
		}
		m.Trades = append(m.Trades, h)
	}
	return m
}

// Window is candles.ts window: the minutes holding swaps with lo ≤ at < hi, in the store's order (by minute of
// `at`, then event place), each tallied from its swaps inside the window in event order.
func Window(a Store, tokenID string, lo, hi float64) ([]*Minute, error) {
	hops, err := a.SwapsByMinute(tokenID, lo, hi)
	if err != nil {
		return nil, err
	}
	var out []*Minute
	var group []*Hop
	t, has := 0.0, false
	for _, h := range hops {
		m := MinuteOf(h.At)
		if has && m != t {
			if x := TallyOf(group, t); x != nil {
				out = append(out, x)
			}
			group = nil
		}
		t, has = m, true
		group = append(group, h)
	}
	if has {
		if x := TallyOf(group, t); x != nil {
			out = append(out, x)
		}
	}
	return out, nil
}

// Candles is candles.ts candles.
func Candles(a Store, tokenID string, q url.Values) ([]*Candle, error) {
	bad := BadQuery{"want ?tf=1m|5m|15m|1h|4h|1d&from=<ms>&to=<ms>"}
	name, _ := Get(q, "tf")
	tf, ok := TF[name]
	if !ok && objectProto[name] {
		tf, ok = math.NaN(), true
	}
	from, hasFrom := Get(q, "from")
	to, hasTo := Get(q, "to")
	if !ok || !hasFrom || from == "" || !hasTo || to == "" || !reAllDigits.MatchString(from) || !reAllDigits.MatchString(to) || JSNumberOf(to) < JSNumberOf(from) {
		return nil, bad
	}
	lo, hi := JSNumberOf(from), JSNumberOf(to)
	start := lo - math.Mod(lo, tf)
	if math.Ceil((hi-start)/tf) > MaxBuckets {
		return nil, BadQuery{"the window spans more than 5000 buckets"}
	}
	ms, err := Window(a, tokenID, lo, hi)
	if err != nil {
		return nil, err
	}
	out := []*Candle{}
	for _, m := range ms {
		t := m.T - math.Mod(m.T, tf)
		if n := len(out); n > 0 && out[n-1].T == t {
			c := out[n-1]
			if PriceLt(c.H, m.H) {
				c.H = m.H
			}
			if PriceLt(m.L, c.L) {
				c.L = m.L
			}
			c.C = m.C
			c.VolumeSats = new(big.Int).Add(c.VolumeSats, m.VolumeSats)
			c.VolumeTokens = new(big.Int).Add(c.VolumeTokens, m.VolumeTokens)
			c.N += m.N
		} else {
			out = append(out, &Candle{T: t, O: m.O, H: m.H, L: m.L, C: m.C, VolumeSats: m.VolumeSats, VolumeTokens: m.VolumeTokens, N: m.N})
		}
	}
	return out, nil
}

// CandlesJS is the answer's JSON value: the candles as an array.
func CandlesJS(cs []*Candle) []any {
	out := make([]any, len(cs))
	for i, c := range cs {
		out[i] = c.JS()
	}
	return out
}
