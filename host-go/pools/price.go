package pools

// The engine's price of a token's pools (@dcasegr/amm-engine 0.55.1 price.js `priceOf`, and what it calls: allocation.js
// `planSplit`, pricing.js `computeSwap` / `acceptedSwap`, planner.js `withoutMinimums`), ported line by line: the same
// IEEE-754 doubles where the engine plans in `number` (a heuristic: Go's float64 operations, math.Sqrt and
// math.Floor are JavaScript's), the same exact integers where it settles in BigInt (big.Int, truncating division as
// BigInt's), the same sort (V8's TimSort for the short arrays a token's pools make). Vectors: testdata/price.json
// (fixtures/price-vectors.ts runs the engine itself).

import (
	"math"
	"math/big"
	"sort"
	"unicode/utf16"

	"github.com/shruggr/open-exchange/host-go/events"
)

// PriceShareBps is PRICE_SHARE_BPS: the reference size of the price quote, in basis points of the pooled reserves.
var PriceShareBps = big.NewInt(100)

// PoolState is the engine's PoolState (the fields priceOf reads). MinLegSats nil: absent.
type PoolState struct {
	Outpoint             string
	BsvReserve           *big.Int
	TokenReserve         *big.Int
	LiquidityFeeBps      *big.Int
	ValidationFeeBps     *big.Int
	CommissionBps        *big.Int
	ValidatorIdentityKey string
	MinLegSats           *big.Int
}

// Price is `sats` per `tokens`, exact.
type Price struct{ Sats, Tokens *big.Int }

// JS is the price as the reads write it: {sats, tokens}.
func (p Price) JS() *events.Obj { return events.O("sats", p.Sats, "tokens", p.Tokens) }

// PricePair is the engine's PricePair: what a reference buy pays, a reference sell receives, and their midpoint.
type PricePair struct{ Buy, Sell, Mid Price }

// ErrBigInt is the RangeError BigInt(x) throws for a number that is not an integer (its message, as V8 writes it).
type ErrBigInt struct{ X float64 }

func (e ErrBigInt) Error() string {
	return "The number " + numberText(e.X) + " cannot be converted to a BigInt because it is not an integer"
}

func numberText(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	}
	return events.NumberString(f)
}

// PriceOf is price.js priceOf(pools, shareBps): null (nil) with no pool, or when a side has no leg. An error is what
// the engine throws (a BigInt of NaN, when no pool has a spot price).
func PriceOf(pools []PoolState, shareBps *big.Int) (*PricePair, error) {
	if len(pools) == 0 {
		return nil, nil
	}
	free := make([]PoolState, len(pools))
	for i, p := range pools {
		p.MinLegSats = nil // withoutMinimums
		free[i] = p
	}
	bsv, tok := new(big.Int), new(big.Int)
	for _, p := range free {
		bsv.Add(bsv, p.BsvReserve)
		tok.Add(tok, p.TokenReserve)
	}
	refSats := maxOne(quo(mul(bsv, shareBps), big.NewInt(10000)))
	refTokens := maxOne(quo(mul(tok, shareBps), big.NewInt(10000)))
	buyLegs, err := PlanSplit(free, BsvToToken, refSats, new(big.Int), 0)
	if err != nil {
		return nil, err
	}
	sellLegs, err := PlanSplit(free, TokenToBsv, refTokens, new(big.Int), 0)
	if err != nil {
		return nil, err
	}
	if len(buyLegs) == 0 || len(sellLegs) == 0 {
		return nil, nil
	}
	buy := Price{new(big.Int), new(big.Int)}
	for _, l := range buyLegs {
		buy.Sats.Add(buy.Sats, l.AmountIn)
		buy.Tokens.Add(buy.Tokens, l.AmountOut)
	}
	sell := Price{new(big.Int), new(big.Int)}
	for _, l := range sellLegs {
		sell.Sats.Add(sell.Sats, l.AmountOut)
		sell.Tokens.Add(sell.Tokens, l.AmountIn)
	}
	mid := Price{
		Sats:   new(big.Int).Add(mul(buy.Sats, sell.Tokens), mul(sell.Sats, buy.Tokens)),
		Tokens: mul(mul(big.NewInt(2), buy.Tokens), sell.Tokens),
	}
	return &PricePair{Buy: buy, Sell: sell, Mid: mid}, nil
}

func maxOne(x *big.Int) *big.Int {
	if x.Cmp(big.NewInt(1)) < 0 {
		return big.NewInt(1)
	}
	return x
}

func mul(a, b *big.Int) *big.Int { return new(big.Int).Mul(a, b) }

// quo is BigInt division: truncated toward zero.
func quo(a, b *big.Int) *big.Int { return new(big.Int).Quo(a, b) }

// Direction is which asset is sold.
type Direction int

const (
	BsvToToken Direction = iota
	TokenToBsv
)

// Leg is the engine's Leg.
type Leg struct {
	Outpoint                                  string
	AmountIn                                  *big.Int
	LiquidityFee, ValidationFee, Commission   *big.Int
	AmountOut, NewBsvReserve, NewTokenReserve *big.Int
}

// toNumber is Number(bigint): the nearest double (ties to even).
func toNumber(x *big.Int) float64 {
	f, _ := new(big.Float).SetInt(x).Float64()
	return f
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

type poolMath struct {
	pool                                    PoolState
	inputReserve, outputReserve, k, m, spot float64
}

func toPoolMath(pool PoolState, d Direction) poolMath {
	bsv := toNumber(pool.BsvReserve)
	tok := toNumber(pool.TokenReserve)
	in, out := bsv, tok
	if d == TokenToBsv {
		in, out = tok, bsv
	}
	feeBps := toNumber(pool.LiquidityFeeBps) + toNumber(pool.ValidationFeeBps) + toNumber(pool.CommissionBps)
	m := jsMax(0, (10000-feeBps)/10000)
	k := in * out
	spot := 0.0
	if in > 0 {
		spot = (m * out) / in
	}
	return poolMath{pool: pool, inputReserve: in, outputReserve: out, k: k, m: m, spot: spot}
}

func isFinite(f float64) bool { return !math.IsNaN(f) && !math.IsInf(f, 0) }

func netAt(pm poolMath, shadow float64) float64 {
	if shadow <= 0 || pm.k <= 0 || pm.m <= 0 || !isFinite(shadow) {
		return math.Inf(1)
	}
	net := math.Sqrt((pm.m*pm.k)/shadow) - pm.inputReserve
	if net > 0 {
		return net
	}
	return 0
}

func amountInAt(pm poolMath, shadow float64) float64 {
	if pm.m <= 0 {
		return 0
	}
	return netAt(pm, shadow) / pm.m
}

func totalAmountInAt(pms []poolMath, shadow float64) float64 {
	sum := 0.0
	for _, pm := range pms {
		sum += amountInAt(pm, shadow)
	}
	return sum
}

func outputAt(pm poolMath, net float64) float64 {
	if net <= 0 {
		return 0
	}
	return (net * pm.outputReserve) / (pm.inputReserve + net)
}

const epsilon = 2.220446049250313e-16 // Number.EPSILON

func solveShadowPrice(pms []poolMath, target float64) float64 {
	if len(pms) == 0 || target <= 0 {
		return math.Inf(1)
	}
	// Math.max(...spots): NaN if any is NaN; −Infinity of none (not reached: pms is not empty).
	maxSpot := math.Inf(-1)
	for _, p := range pms {
		maxSpot = jsMax(maxSpot, p.spot)
	}
	if !isFinite(maxSpot) || maxSpot <= 0 {
		return math.Inf(1)
	}
	hi := maxSpot
	lo := maxSpot / 2
	guard := 0
	for totalAmountInAt(pms, lo) < target && guard < 400 {
		lo = lo / 2
		guard++
		if lo < epsilon {
			break
		}
	}
	for i := 0; i < 100; i++ {
		mid := (lo + hi) / 2
		if totalAmountInAt(pms, mid) > target {
			lo = mid
		} else {
			hi = mid
		}
	}
	return (lo + hi) / 2
}

func totalOutputForTarget(pms []poolMath, target float64) float64 {
	if target <= 0 || len(pms) == 0 {
		return 0
	}
	price := solveShadowPrice(pms, target)
	out := 0.0
	for _, pm := range pms {
		out += outputAt(pm, netAt(pm, price))
	}
	return out
}

func fixedCostInOutputUnits(pm poolMath, d Direction, minerFeeSats *big.Int) float64 {
	sats := toNumber(minerFeeSats)
	if d == TokenToBsv {
		return sats
	}
	bsv := toNumber(pm.pool.BsvReserve)
	tok := toNumber(pm.pool.TokenReserve)
	if bsv <= 0 {
		return math.Inf(1)
	}
	return sats * (tok / bsv)
}

// bigIntOf is BigInt(x) of a number: exact for an integer; a RangeError otherwise.
func bigIntOf(x float64) (*big.Int, error) {
	if !isFinite(x) || x != math.Trunc(x) {
		return nil, ErrBigInt{x}
	}
	i, _ := new(big.Float).SetFloat64(x).Int(nil)
	return i, nil
}

func roundAllocation(pms []poolMath, shares []float64, target *big.Int) ([]*big.Int, error) {
	total := 0.0
	for _, s := range shares {
		total += s
	}
	zeros := func() []*big.Int {
		out := make([]*big.Int, len(pms))
		for i := range out {
			out[i] = new(big.Int)
		}
		return out
	}
	if total <= 0 || target.Sign() <= 0 {
		return zeros(), nil
	}
	targetNum := toNumber(target)
	scaled := make([]float64, len(shares))
	for i, s := range shares {
		scaled[i] = (s / total) * targetNum
	}
	floors := make([]*big.Int, len(scaled))
	used := new(big.Int)
	for i, s := range scaled {
		f, err := bigIntOf(jsMax(0, math.Floor(s)))
		if err != nil {
			return nil, err
		}
		floors[i] = f
		used.Add(used, f)
	}
	remainder := new(big.Int).Sub(target, used)
	type ord struct {
		i        int
		frac     float64
		outpoint string
	}
	order := make([]ord, len(scaled))
	for i, s := range scaled {
		order[i] = ord{i, s - math.Floor(s), pms[i].pool.Outpoint}
	}
	jsSort(order, func(a, b ord) float64 {
		if d := b.frac - a.frac; d != 0 && !math.IsNaN(d) {
			return d
		}
		return float64(cmpUTF16(a.outpoint, b.outpoint))
	})
	result := make([]*big.Int, len(floors))
	for i, f := range floors {
		result[i] = new(big.Int).Set(f)
	}
	idx := 0
	for remainder.Sign() > 0 && idx < len(order) {
		t := order[idx].i
		result[t].Add(result[t], big.NewInt(1))
		remainder.Sub(remainder, big.NewInt(1))
		idx++
	}
	if remainder.Sign() > 0 && len(result) > 0 {
		result[0].Add(result[0], remainder)
	}
	return result, nil
}

// PlanSplit is allocation.js planSplit(pools, direction, amountIn, {minerFeeSats}, maxSources) (maxSources 0: none).
func PlanSplit(pools []PoolState, d Direction, amountIn, minerFeeSats *big.Int, maxSources int) ([]Leg, error) {
	candidates := pools
	for {
		legs, underMin, err := splitOnce(candidates, d, amountIn, minerFeeSats, maxSources)
		if err != nil {
			return nil, err
		}
		if len(underMin) == 0 {
			return legs, nil
		}
		var next []PoolState
		for _, p := range candidates {
			if !underMin[p.Outpoint] {
				next = append(next, p)
			}
		}
		candidates = next
	}
}

func splitOnce(pools []PoolState, d Direction, amountIn, minerFeeSats *big.Int, maxSources int) ([]Leg, map[string]bool, error) {
	underMin := map[string]bool{}
	if len(pools) == 0 || amountIn.Sign() <= 0 {
		return nil, underMin, nil
	}
	sorted := make([]poolMath, len(pools))
	for i, p := range pools {
		sorted[i] = toPoolMath(p, d)
	}
	jsSort(sorted, func(a, b poolMath) float64 {
		if x := b.spot - a.spot; x != 0 && !math.IsNaN(x) {
			return x
		}
		if cmpUTF16(a.pool.Outpoint, b.pool.Outpoint) < 0 {
			return -1
		}
		return 1
	})
	targetNum := toNumber(amountIn)
	bestN := 1
	prevOut := totalOutputForTarget(sorted[:1], targetNum)
	limit := len(sorted)
	if maxSources > 0 && maxSources < limit {
		limit = maxSources
	}
	for n := 2; n <= limit; n++ {
		out := totalOutputForTarget(sorted[:n], targetNum)
		gain := out - prevOut
		cost := fixedCostInOutputUnits(sorted[n-1], d, minerFeeSats)
		if gain > cost {
			bestN = n
			prevOut = out
		} else {
			break
		}
	}
	active := sorted[:bestN]
	price := solveShadowPrice(active, targetNum)
	shares := make([]float64, len(active))
	for i, pm := range active {
		shares[i] = amountInAt(pm, price)
	}
	allocation, err := roundAllocation(active, shares, amountIn)
	if err != nil {
		return nil, nil, err
	}
	for pass := 0; pass < len(active); pass++ {
		changed := false
		for i := range active {
			amt := allocation[i]
			if amt.Sign() <= 0 {
				continue
			}
			if acceptedSwap(active[i].pool, d, amt) == nil {
				bestJ := -1
				for j := range active {
					if j == i {
						continue
					}
					if bestJ == -1 || allocation[j].Cmp(allocation[bestJ]) > 0 ||
						(allocation[j].Cmp(allocation[bestJ]) == 0 && cmpUTF16(active[j].pool.Outpoint, active[bestJ].pool.Outpoint) < 0) {
						bestJ = j
					}
				}
				if bestJ == -1 {
					break
				}
				allocation[bestJ] = new(big.Int).Add(allocation[bestJ], amt)
				allocation[i] = new(big.Int)
				changed = true
			}
		}
		if !changed {
			break
		}
	}
	var legs []Leg
	for i, pm := range active {
		amt := allocation[i]
		if amt.Sign() <= 0 {
			continue
		}
		r := acceptedSwap(pm.pool, d, amt)
		if r == nil {
			if computeSwap(pm.pool, d, amt) != nil {
				underMin[pm.pool.Outpoint] = true
			}
			continue
		}
		legs = append(legs, Leg{Outpoint: pm.pool.Outpoint, AmountIn: amt, LiquidityFee: r.liquidityFee, ValidationFee: r.validationFee,
			Commission: r.commission, AmountOut: r.amountOut, NewBsvReserve: r.newBsv, NewTokenReserve: r.newToken})
	}
	jsSort(legs, func(a, b Leg) float64 { return float64(cmpUTF16(a.Outpoint, b.Outpoint)) })
	return legs, underMin, nil
}

type swapResult struct {
	liquidityFee, validationFee, commission, net, amountOut, newBsv, newToken *big.Int
}

// feeAmount is ceil(amountIn * bps / 10000) as the contract computes it ((a·b + 9999) / 10000, BigInt division).
func feeAmount(amountIn, bps *big.Int) *big.Int {
	return quo(new(big.Int).Add(mul(amountIn, bps), big.NewInt(9999)), big.NewInt(10000))
}

func computeSwap(pool PoolState, d Direction, amountIn *big.Int) *swapResult {
	if amountIn.Sign() <= 0 {
		return nil
	}
	lf := feeAmount(amountIn, pool.LiquidityFeeBps)
	vf := feeAmount(amountIn, pool.ValidationFeeBps)
	cm := feeAmount(amountIn, pool.CommissionBps)
	net := new(big.Int).Sub(amountIn, lf)
	net.Sub(net, vf)
	net.Sub(net, cm)
	if net.Sign() <= 0 {
		return nil
	}
	var out, nb, nt *big.Int
	if d == TokenToBsv {
		out = quo(mul(net, pool.BsvReserve), new(big.Int).Add(pool.TokenReserve, net))
		nb = new(big.Int).Sub(pool.BsvReserve, out)
		nt = new(big.Int).Add(pool.TokenReserve, net)
	} else {
		out = quo(mul(net, pool.TokenReserve), new(big.Int).Add(pool.BsvReserve, net))
		nb = new(big.Int).Add(pool.BsvReserve, net)
		nt = new(big.Int).Sub(pool.TokenReserve, out)
	}
	if out.Sign() <= 0 {
		return nil
	}
	return &swapResult{lf, vf, cm, net, out, nb, nt}
}

func acceptedSwap(pool PoolState, d Direction, amountIn *big.Int) *swapResult {
	r := computeSwap(pool, d, amountIn)
	if r == nil {
		return nil
	}
	legSats := amountIn
	if d != BsvToToken {
		legSats = r.amountOut
	}
	min := pool.MinLegSats
	if min == nil {
		min = new(big.Int)
	}
	if legSats.Cmp(min) < 0 {
		return nil
	}
	return r
}

// cmpUTF16 compares two strings as JavaScript's < does (by UTF-16 code unit).
func cmpUTF16(a, b string) int {
	if a == b {
		return 0
	}
	x, y := utf16.Encode([]rune(a)), utf16.Encode([]rune(b))
	for i := 0; i < len(x) && i < len(y); i++ {
		if x[i] != y[i] {
			if x[i] < y[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(x) < len(y):
		return -1
	case len(x) > len(y):
		return 1
	}
	return 0
}

// jsSort is Array.prototype.sort(cmp) as V8 does it (third_party/v8/builtins/array-sort.tq): a comparison of NaN
// counts as 0; an array shorter than 64 is one run — CountAndMakeRun, then BinaryInsertionSort — so the order equals
// V8's call for call, whatever the comparator. Longer arrays (not a token's pools) are sorted stably, which equals
// V8's whenever the comparator is consistent.
func jsSort[T any](a []T, cmp func(x, y T) float64) {
	n := len(a)
	if n < 2 {
		return
	}
	c := func(x, y T) float64 {
		v := cmp(x, y)
		if math.IsNaN(v) {
			return 0
		}
		return v
	}
	if n >= 64 {
		sort.SliceStable(a, func(i, j int) bool { return c(a[i], a[j]) < 0 })
		return
	}
	// CountAndMakeRun(0, n)
	run := 2
	if n > 1 {
		desc := c(a[1], a[0]) < 0
		prev := a[1]
		for i := 2; i < n; i++ {
			o := c(a[i], prev)
			if desc {
				if o >= 0 {
					break
				}
			} else if o < 0 {
				break
			}
			prev = a[i]
			run++
		}
		if desc {
			for i, j := 0, run-1; i < j; i, j = i+1, j-1 {
				a[i], a[j] = a[j], a[i]
			}
		}
	}
	// BinaryInsertionSort(0, run, n)
	for start := run; start < n; start++ {
		left, right := 0, start
		pivot := a[start]
		for left < right {
			mid := left + ((right - left) >> 1)
			if c(pivot, a[mid]) < 0 {
				right = mid
			} else {
				left = mid + 1
			}
		}
		for p := start; p > left; p-- {
			a[p] = a[p-1]
		}
		a[left] = pivot
	}
}
