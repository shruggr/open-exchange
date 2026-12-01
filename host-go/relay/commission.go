package relay

// The commission rule (relay.ts :92-262; skein-amm programs/amm-p2p/README.md "The commission rule"): input 0's
// unlocking script a Rúnar Swap call (13 pushes, the method 0), output 0 the pool's continuation; its CommissionBps > 0
// → the call's commissionPkh (push 6) must be hash160 of the token instance's own key for [1, "amm commission"], key ID
// the pool outpoint the swap spends (`<txid>_<vout>` of input 0), counterparty anyone, forSelf. Nothing else is
// checked: everything else is the validator's. And the reading it needs: a raw transaction as @bsv/sdk 2.8.11's
// Transaction.fromBinary reads it (its refusals' texts are the page's: "swap: not a transaction: <text>"), the script
// pushes as skein-amm's src/pool.zig and skein-1color's brc162 read them.

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	hash "github.com/bsv-blockchain/go-sdk/primitives/hash"
	"github.com/shruggr/skein/host-go/wallet"
)

// CommissionProtocol is the commission key's protocol (skein-amm amm-p2p interface.zig `commission_protocol`).
var CommissionProtocol = wallet.Protocol{Level: 1, Name: "amm commission"}

// swapPushes: a Swap call's pushes (src/pool.zig `swap_pushes`): `_codePart, validatorSig, nextValidatorPubKey,
// amountIn, bsvIn, userPkh, commissionPkh, tokenChangePkh, tokenChange, _changePKH, _changeAmount, txPreimage,
// methodIndex`.
const swapPushes = 13

// ---------------------------------------------------------------- the reader (@bsv/sdk ReaderUint8Array)

// errRead, errVarInt, errTooLarge: @bsv/sdk's reader texts.
var (
	errRead     = errors.New("ReaderUint8Array read exceeds available data")
	errVarInt   = errors.New("non-canonical varInt")
	errTooLarge = errors.New("number too large to retain precision - use readVarIntBn")
)

const maxSafeInteger = 1<<53 - 1

type reader struct {
	b   []byte
	pos int
}

func (r *reader) take(n uint64) ([]byte, error) {
	if n > uint64(len(r.b)-r.pos) {
		return nil, errRead
	}
	s := r.b[r.pos : r.pos+int(n)]
	r.pos += int(n)
	return s, nil
}

func (r *reader) u8() (uint64, error) {
	b, err := r.take(1)
	if err != nil {
		return 0, err
	}
	return uint64(b[0]), nil
}

func (r *reader) u32() (uint64, error) {
	b, err := r.take(4)
	if err != nil {
		return 0, err
	}
	return uint64(binary.LittleEndian.Uint32(b)), nil
}

// reverse32: readReverse(32) as hex (a txid as text).
func (r *reader) reverse32() (string, error) {
	b, err := r.take(32)
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(reversed(b)), nil
}

// varint is readVarIntNumStrict(false).
func (r *reader) varint() (uint64, error) {
	p, err := r.u8()
	if err != nil || p < 0xfd {
		return p, err
	}
	switch p {
	case 0xfd:
		b, err := r.take(2)
		if err != nil {
			return 0, err
		}
		v := uint64(binary.LittleEndian.Uint16(b))
		if v < 0xfd {
			return 0, errVarInt
		}
		return v, nil
	case 0xfe:
		v, err := r.u32()
		if err != nil {
			return 0, err
		}
		if v <= 0xffff {
			return 0, errVarInt
		}
		return v, nil
	}
	b, err := r.take(8)
	if err != nil {
		return 0, err
	}
	v := binary.LittleEndian.Uint64(b)
	if v <= math.MaxUint32 {
		return 0, errVarInt
	}
	if v > maxSafeInteger {
		return 0, errTooLarge
	}
	return v, nil
}

func reversed(b []byte) []byte {
	out := make([]byte, len(b))
	for i := range b {
		out[len(b)-1-i] = b[i]
	}
	return out
}

func hash256(b []byte) []byte { return hash.Sha256d(b) }

// ---------------------------------------------------------------- a raw transaction (@bsv/sdk Transaction.fromBinary)

// Input is a transaction input as read: the outpoint it spends (SourceTXID as text, reversed from the wire) and its
// unlocking script's bytes.
type Input struct {
	SourceTXID string
	Vout       uint64
	Unlocking  []byte
}

// Output is a transaction output as read.
type Output struct {
	Satoshis uint64
	Locking  []byte
}

// Tx is a raw transaction as read (Transaction.fromBinary): its inputs and outputs, and its txid.
type Tx struct {
	Inputs  []Input
	Outputs []Output
	TxID    string
}

// ParseTx is @bsv/sdk 2.8.11's Transaction.fromBinary: the version, the inputs, the outputs (satoshis a safe integer:
// "Number can only safely store up to 53 bits"), the lock time, and nothing after it ("Serialized transaction contains
// trailing data"); its refusals' texts are the library's.
func ParseTx(raw []byte) (*Tx, error) {
	r := &reader{b: raw}
	if _, err := r.u32(); err != nil {
		return nil, err
	}
	n, err := r.varint()
	if err != nil {
		return nil, err
	}
	t := &Tx{}
	for i := uint64(0); i < n; i++ {
		txid, err := r.reverse32()
		if err != nil {
			return nil, err
		}
		vout, err := r.u32()
		if err != nil {
			return nil, err
		}
		l, err := r.varint()
		if err != nil {
			return nil, err
		}
		s, err := r.take(l)
		if err != nil {
			return nil, err
		}
		if _, err := r.u32(); err != nil {
			return nil, err
		}
		t.Inputs = append(t.Inputs, Input{SourceTXID: txid, Vout: vout, Unlocking: s})
	}
	no, err := r.varint()
	if err != nil {
		return nil, err
	}
	for i := uint64(0); i < no; i++ {
		b, err := r.take(8)
		if err != nil {
			return nil, err
		}
		sats := binary.LittleEndian.Uint64(b)
		if sats > maxSafeInteger {
			return nil, errors.New("Number can only safely store up to 53 bits")
		}
		l, err := r.varint()
		if err != nil {
			return nil, err
		}
		s, err := r.take(l)
		if err != nil {
			return nil, err
		}
		t.Outputs = append(t.Outputs, Output{Satoshis: sats, Locking: s})
	}
	if _, err := r.u32(); err != nil {
		return nil, err
	}
	if r.pos < len(raw) {
		return nil, errors.New("Serialized transaction contains trailing data")
	}
	t.TxID = hex.EncodeToString(reversed(hash256(raw)))
	return t, nil
}

// ---------------------------------------------------------------- script reading (skein-1color brc162, skein-amm src/pool.zig)

type push struct {
	op   byte
	data []byte
	next int
}

// readPush is relay.ts readPush: the push at pos, or false.
func readPush(s []byte, pos int) (push, bool) {
	if pos >= len(s) {
		return push{}, false
	}
	op := s[pos]
	at := pos + 1
	var n uint64
	switch {
	case op == 0x00:
		n = 0
	case op >= 0x01 && op <= 0x4b:
		n = uint64(op)
	case op == 0x4c:
		if at+1 > len(s) {
			return push{}, false
		}
		n = uint64(s[at])
		at++
	case op == 0x4d:
		if at+2 > len(s) {
			return push{}, false
		}
		n = uint64(s[at]) | uint64(s[at+1])<<8
		at += 2
	case op == 0x4e:
		if at+4 > len(s) {
			return push{}, false
		}
		n = uint64(s[at]) | uint64(s[at+1])<<8 | uint64(s[at+2])<<16 | uint64(s[at+3])<<24
		at += 4
	case op == 0x4f || op >= 0x51 && op <= 0x60:
		return push{op: op, data: []byte{}, next: at}, true
	default:
		return push{}, false
	}
	if n > uint64(len(s)-at) {
		return push{}, false
	}
	return push{op: op, data: s[at : at+int(n)], next: at + int(n)}, true
}

// canonicalNum is relay.ts canonicalNum (src/pool.zig `canonicalNum`): a minimal script number, or false.
func canonicalNum(p push) (*big.Int, bool) {
	switch {
	case p.op == 0x00:
		return big.NewInt(0), true
	case p.op == 0x4f:
		return big.NewInt(-1), true
	case p.op >= 0x51 && p.op <= 0x60:
		return big.NewInt(int64(p.op) - 0x50), true
	case p.op < 0x01 || p.op > 0x08:
		return nil, false
	}
	b := p.data
	last := b[len(b)-1]
	if last&0x7f == 0 && (len(b) == 1 || b[len(b)-2]&0x80 == 0) {
		return nil, false
	}
	mag := new(big.Int)
	for i := range b {
		v := b[i]
		if i == len(b)-1 {
			v &= 0x7f
		}
		mag.Or(mag, new(big.Int).Lsh(big.NewInt(int64(v)), uint(8*i)))
	}
	neg := last&0x80 != 0
	if !neg && mag.Cmp(big.NewInt(1)) >= 0 && mag.Cmp(big.NewInt(16)) <= 0 || neg && mag.Cmp(big.NewInt(1)) == 0 {
		return nil, false
	}
	if neg {
		mag.Neg(mag)
	}
	return mag, true
}

// numOf is relay.ts numOf (src/pool.zig `numOf`): a non-negative script number, minimal or not, or false.
func numOf(p push) (*big.Int, bool) {
	switch {
	case p.op == 0x00:
		return big.NewInt(0), true
	case p.op >= 0x51 && p.op <= 0x60:
		return big.NewInt(int64(p.op) - 0x50), true
	case p.op < 0x01 || p.op > 0x09:
		return nil, false
	}
	b := p.data
	if b[len(b)-1]&0x80 != 0 {
		return nil, false
	}
	if len(b) > 8 && b[8] != 0 {
		return nil, false
	}
	v := new(big.Int)
	for i := 0; i < len(b) && i < 8; i++ {
		v.Or(v, new(big.Int).Lsh(big.NewInt(int64(b[i])), uint(8*i)))
	}
	return v, true
}

// SwapCall is what a Swap call's unlocking script carries for the commission rule.
type SwapCall struct {
	AmountIn      *big.Int
	CommissionPkh []byte
}

// SwapCallOf is relay.ts swapCallOf (src/pool.zig `methodOf` 0 + `parseSwapCall`): the Swap call input 0's unlocking
// script carries, or false.
func SwapCallOf(script []byte) (SwapCall, bool) {
	var pushes []push
	for pos := 0; pos < len(script); {
		p, ok := readPush(script, pos)
		if !ok {
			return SwapCall{}, false
		}
		pushes = append(pushes, p)
		pos = p.next
	}
	if len(pushes) != swapPushes {
		return SwapCall{}, false
	}
	if m, ok := canonicalNum(pushes[swapPushes-1]); !ok || m.Sign() != 0 {
		return SwapCall{}, false
	}
	amountIn, ok := numOf(pushes[3])
	if !ok || len(pushes[6].data) != 20 {
		return SwapCall{}, false
	}
	return SwapCall{AmountIn: amountIn, CommissionPkh: pushes[6].data}, true
}

var poolTemplate = func() []byte {
	b, err := hex.DecodeString(PoolTemplateHex)
	if err != nil {
		panic(err)
	}
	return b
}()

// PoolFees are a pool output's fee rates.
type PoolFees struct{ LpFeeBps, ValidatorFeeBps, CommissionBps *big.Int }

// PoolFeesOf is relay.ts poolFeesOf: a pool output's fee rates — its 1Color value prefix, then the Pool code with the
// constructor args at the slots (src/pool.zig `parse`, the code part; brc162 `decode`'s value role); false when it is
// not one.
func PoolFeesOf(script []byte) (PoolFees, bool) {
	// <push id (32 bytes)> <push amount> OP_2DROP [<payload> OP_DROP] <lock>
	id, ok := readPush(script, 0)
	if !ok || id.op != 0x20 {
		return PoolFees{}, false
	}
	amt, ok := readPush(script, id.next)
	if !ok {
		return PoolFees{}, false
	}
	pos := amt.next
	if pos >= len(script) || script[pos] != 0x6d {
		return PoolFees{}, false
	}
	pos++
	if pl, ok := readPush(script, pos); ok && pl.next < len(script) && script[pl.next] == 0x75 {
		pos = pl.next + 1
	}
	lock := script[pos:]
	fees := map[int]*big.Int{}
	tpos, at := 0, 0
	for _, s := range PoolSlots {
		seg := poolTemplate[tpos:s.Offset]
		if len(lock)-at < len(seg) || !bytes.Equal(lock[at:at+len(seg)], seg) {
			return PoolFees{}, false
		}
		at += len(seg)
		tpos = s.Offset + 1
		p, ok := readPush(lock, at)
		if !ok {
			return PoolFees{}, false
		}
		at = p.next
		if s.Param == ParamAssetID {
			if p.op != 0x20 {
				return PoolFees{}, false
			}
			continue
		}
		if s.Param != ParamLpFeeBps && s.Param != ParamValidatorFeeBps && s.Param != ParamCommissionBps {
			return PoolFees{}, false
		}
		v, ok := canonicalNum(p)
		if !ok {
			return PoolFees{}, false
		}
		if f, had := fees[s.Param]; had && f.Cmp(v) != 0 {
			return PoolFees{}, false
		}
		fees[s.Param] = v
	}
	tail := poolTemplate[tpos:]
	if len(lock)-at < len(tail) || !bytes.Equal(lock[at:at+len(tail)], tail) {
		return PoolFees{}, false
	}
	lp, ok1 := fees[ParamLpFeeBps]
	val, ok2 := fees[ParamValidatorFeeBps]
	com, ok3 := fees[ParamCommissionBps]
	if !ok1 || !ok2 || !ok3 {
		return PoolFees{}, false
	}
	return PoolFees{LpFeeBps: lp, ValidatorFeeBps: val, CommissionBps: com}, true
}

// feeOf is the contract's fee (src/pool.zig `feeOf`): ⌈amount · bps / 10 000⌉ (bigint division, toward zero).
func feeOf(amount, bps *big.Int) *big.Int {
	n := new(big.Int).Mul(amount, bps)
	n.Add(n, big.NewInt(9999))
	return n.Quo(n, big.NewInt(10000))
}

// Refusal is a refusal of the host's own: the page's {ok: false, reason, detail}.
type Refusal struct{ Reason, Detail string }

// CommissionRule is relay.ts commissionRule: nil when the swap may be relayed; else the refusal.
func CommissionRule(swap *Tx, ours []byte) *Refusal {
	missing := func(detail string) *Refusal { return &Refusal{Reason: "commission_missing", Detail: detail} }
	var call SwapCall
	ok := false
	if len(swap.Inputs) > 0 {
		call, ok = SwapCallOf(swap.Inputs[0].Unlocking)
	}
	if !ok {
		return missing("input 0 is not a Rúnar call of the pool's Swap: the commission cannot be shown")
	}
	var cont PoolFees
	ok = false
	if len(swap.Outputs) > 0 {
		cont, ok = PoolFeesOf(swap.Outputs[0].Locking)
	}
	if !ok {
		return missing("output 0 is not the pool's continuation: the commission cannot be shown")
	}
	if cont.CommissionBps.Sign() < 0 {
		return missing("commissionBps is negative")
	}
	if feeOf(call.AmountIn, cont.CommissionBps).Sign() > 0 && !bytes.Equal(call.CommissionPkh, ours) {
		return missing(fmt.Sprintf("the commission pays %s, not %s", hex.EncodeToString(call.CommissionPkh), hex.EncodeToString(ours)))
	}
	return nil
}

// CommissionKeyID is relay.ts commissionKeyId: the commission key ID of a swap — the outpoint its input 0 spends (the
// pool), `<txid>_<vout>` (skein-amm src/pool.zig `keyId`).
func CommissionKeyID(swap *Tx) (string, error) {
	if len(swap.Inputs) == 0 {
		return "", errors.New("the swap has no input 0 (the pool)")
	}
	return fmt.Sprintf("%s_%d", swap.Inputs[0].SourceTXID, swap.Inputs[0].Vout), nil
}

// CommissionPkhFor is relay.ts commissionPkhFor: hash160 of the commission key for keyID under the market's identity
// key, as anyone derives it (BRC-42, the anyone key as the counterparty). The token instance's own wallet gives the same
// key (CommissionPkh: its PublicKey for [1, "amm commission"], keyID, anyone, forSelf).
func CommissionPkhFor(identityKey, keyID string) ([]byte, error) {
	one, _ := ec.PrivateKeyFromBytes([]byte{1})
	pub, err := wallet.New(one, wallet.Options{}).PublicKey(CommissionProtocol, keyID, identityKey, false)
	if err != nil {
		return nil, err
	}
	return hash160Hex(pub)
}

// CommissionPkh: hash160 of a wallet's own commission key for keyID ([1, "amm commission"], anyone, forSelf).
func CommissionPkh(w *wallet.Wallet, keyID string) ([]byte, error) {
	pub, err := w.PublicKey(CommissionProtocol, keyID, "anyone", true)
	if err != nil {
		return nil, err
	}
	return hash160Hex(pub)
}

func hash160Hex(pub string) ([]byte, error) {
	b, err := hex.DecodeString(pub)
	if err != nil {
		return nil, err
	}
	return hash.Hash160(b), nil
}
