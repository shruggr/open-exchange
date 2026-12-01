package folds

// /trades (trades.ts; the host's from 0.21.0): `?txid=` one row (pools: the latest amm/output/<txid>.0, 404 none);
// else ?from&to&limit(≤500)&before=<place>&pool=, the page newest EVENT first, `next` the last row's place when the
// page is full. A row: txid, poolId, lpPubKey, side, amountIn, amountOut, feeLp, feeValidator, feeCommission,
// bsvReserve, tokenReserve, payoutPkh, at, height (the block height its chain/tx/<txid> names when mined, else null).

import (
	"math"
	"net/url"

	"github.com/shruggr/open-exchange/host-go/events"
)

const (
	MaxTrades     = 500
	DefaultTrades = 100
)

// TradeRow is trades.ts tradeRow.
func TradeRow(h *Hop, height *float64) *events.Obj {
	var side any = events.Undefined{}
	if h.Side != "" {
		side = h.Side
	}
	var ht any
	if height != nil {
		ht = *height
	}
	return events.O("txid", h.Txid, "poolId", h.PoolID, "lpPubKey", strOrNull(h.LpPubKey), "side", side,
		"amountIn", h.AmountIn, "amountOut", h.AmountOut, "feeLp", h.FeeLp, "feeValidator", h.FeeValidator, "feeCommission", h.FeeCommission,
		"bsvReserve", h.BsvReserve, "tokenReserve", h.TokenReserve, "payoutPkh", h.PayoutPkh, "at", h.At, "height", ht)
}

// HeightOf is a transaction's height (Folds.HeightOf); nil: null.
type HeightOf func(txid string) *float64

// Trades is trades.ts trades: {trades, next}.
func Trades(a Store, tokenID string, q url.Values, heightOf HeightOf) (*events.Obj, error) {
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
	limit := float64(DefaultTrades)
	if lp != nil {
		limit = *lp
	}
	if limit == 0 || limit > MaxTrades {
		return nil, BadQuery{"limit: 1 to 500"}
	}
	var pool, before *string
	if v, ok := Get(q, "pool"); ok {
		if !rePoolID.MatchString(v) {
			return nil, BadQuery{"pool: <txid>_<vout>"}
		}
		pool = &v
	}
	if v, ok := Get(q, "before"); ok {
		if !PlaceRe.MatchString(v) {
			return nil, BadQuery{"before: an event place <s>.<i>.<thread> (a page's `next`)"}
		}
		before = &v
	}
	rows, err := a.Trades(tokenID, TradesQuery{Limit: limit, Before: before, From: from, To: to, Pool: pool})
	if err != nil {
		return nil, err
	}
	out := make([]any, len(rows))
	for i, h := range rows {
		out[i] = TradeRow(h, heightOf(h.Txid))
	}
	var next any
	if float64(len(rows)) == limit {
		next = rows[len(rows)-1].Place
	}
	return events.O("trades", out, "next", next), nil
}

// jsMax is Math.max of two numbers (NaN wins; +0 over −0).
func jsMax(a, b float64) float64 {
	if math.IsNaN(a) || math.IsNaN(b) {
		return math.NaN()
	}
	if a == 0 && b == 0 {
		if math.Signbit(a) {
			return b
		}
		return a
	}
	if b > a {
		return b
	}
	return a
}
