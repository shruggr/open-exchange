package relay

// The staged token transactions (relay.ts deliverStaged, localHolds, remoteHolds, remoteSubmit; planner's ruling
// 2026-11-30, David: "Why are we submitting more than one hierarchical piece from a beef to the overlay all at once
// instead of them being submitted separately?"). Before a swap goes to a validator on ANOTHER node: each UNMINED
// transaction of the funding BEEF (no BUMP, not txid-only), parents first, that THIS host's overlay for the token holds
// is asked of the validator's overlay; not held there, this host's own Atomic BEEF of it goes to the validator host's
// public /submit with X-Topics tm_color_<tokenId> — as its OWN submission — and must then be held there. One refused:
// no swap is sent; the taker gets the reason naming it.
//
// The order is @bsv/sdk 2.8.11's (what relay.ts runs): Beef.fromBinary (the first BEEF in the bytes; each BUMP read and
// checked by MerklePath's constructor, legal offsets not required, the roots validated), then Beef.sortTxs.

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math/bits"
	"regexp"
	"sort"
	"strconv"
)

var reHex = regexp.MustCompile(`^[0-9a-f]+$`)

// deliverStaged is relay.ts deliverStaged: nil when every staged transaction the funding depends on is held by the
// validator's overlay (delivered when it was not); else the taker's answer — staged_refused (the validator's overlay
// did not take it, or this host cannot give its BEEF) or unreachable (the node did not answer), naming the transaction.
// An error is this host's own dispatch failing (relay.ts lets it throw).
func (r *Relay) deliverStaged(ctx context.Context, tokenID, peerID string, funding []byte) (*Refusal, error) {
	txs, err := sortedBeef(funding)
	if err != nil {
		return nil, nil // not a BEEF: the validator's check answers it
	}
	for _, t := range txs {
		if t.txidOnly || t.bump != nil {
			continue
		}
		txid := t.txid
		mine, held, err := r.localHolds(ctx, tokenID, txid)
		if err != nil {
			return nil, err
		}
		if !held {
			continue
		}
		theirs, unreachable := r.remoteHolds(ctx, tokenID, peerID, txid)
		if unreachable != "" {
			return &Refusal{"unreachable", "asking the validator's overlay for the staged " + txid + ": " + unreachable}, nil
		}
		if theirs {
			continue
		}
		if mine == nil {
			return &Refusal{"staged_refused", txid + ": this host's overlay holds it but cannot give its BEEF (an ancestor its chain state does not hold)"}, nil
		}
		status, code, description, hasDescription, unreachable := r.remoteSubmit(ctx, tokenID, peerID, mine)
		if unreachable != "" {
			return &Refusal{"unreachable", "submitting the staged " + txid + " to the validator's overlay: " + unreachable}, nil
		}
		if status != 200 && code != "ERR_JUDGED" {
			d := fmt.Sprintf("%s: the validator's overlay refused it (%d", txid, status)
			if code != "" {
				d += " " + code
			}
			if hasDescription {
				d += ": " + description
			}
			return &Refusal{"staged_refused", d + ")"}, nil
		}
		now, unreachable := r.remoteHolds(ctx, tokenID, peerID, txid)
		if unreachable != "" {
			return &Refusal{"unreachable", "asking the validator's overlay for the staged " + txid + ": " + unreachable}, nil
		}
		if !now {
			return &Refusal{"staged_refused", fmt.Sprintf("%s: submitted to the validator's overlay (%d), which does not hold it (not admitted)", txid, status)}, nil
		}
		r.log(fmt.Sprintf("%s: the staged %s… delivered to the validator's overlay (%s) before the swap", tokenID, txid[:8], peerID))
	}
	return nil, nil
}

// localHolds is relay.ts localHolds: this host's overlay's holds read for the token (in process) — held, and its BEEF
// when the answer gives one.
func (r *Relay) localHolds(ctx context.Context, tokenID, txid string) ([]byte, bool, error) {
	a, err := r.h.Dispatch(ctx, "GET", "/@"+tokenID+HoldsPath+"?txid="+txid, map[string]string{}, nil)
	if err != nil {
		return nil, false, err
	}
	if a.Status != 200 {
		return nil, false, nil
	}
	v, ok := parseJSON(a.Body)
	if !ok {
		return nil, false, nil
	}
	m, _ := v.(map[string]any)
	if _, ok := m["txid"].(string); !ok {
		return nil, false, nil
	}
	if s, ok := m["beef"].(string); ok && reHex.MatchString(s) {
		return nodeHex(s), true, nil
	}
	return nil, true, nil
}

// nodeHex is Buffer.from(s, "hex") of a string of lowercase hex digits: an odd last digit dropped.
func nodeHex(s string) []byte {
	b, _ := hex.DecodeString(s[:len(s)/2*2])
	return b
}

// remoteHolds is relay.ts remoteHolds: the validator's overlay's holds read for txid (plain HTTP, GET
// /@<tokenId>/amm/holds?txid=) — held, or why it is unreachable.
func (r *Relay) remoteHolds(ctx context.Context, tokenID, peerID, txid string) (bool, string) {
	g, err := r.send(ctx, tokenID, peerID, false, sent{Method: "GET", Path: "/@" + tokenID + HoldsPath + "?txid=" + txid, Headers: map[string]string{}})
	if err != nil {
		return false, err.Error()
	}
	if g.Status != 200 {
		return false, "the holds read answered " + strconv.Itoa(g.Status)
	}
	v, ok := parseJSON(g.Body)
	if !ok {
		return false, "the holds read answered no JSON"
	}
	m, _ := v.(map[string]any)
	_, held := m["txid"].(string)
	return held, ""
}

// remoteSubmit is relay.ts remoteSubmit: a BEEF POSTed to the validator host's public /submit, X-Topics the token's
// topic (unsigned, content-proven) → its status and refusal, or why it is unreachable.
func (r *Relay) remoteSubmit(ctx context.Context, tokenID, peerID string, beef []byte) (int, string, string, bool, string) {
	g, err := r.send(ctx, tokenID, peerID, false, sent{Method: "POST", Path: SubmitPath, Headers: map[string]string{"content-type": "application/octet-stream", "x-topics": TokenTopic(tokenID)}, Body: beef})
	if err != nil {
		return 0, "", "", false, err.Error()
	}
	code, description, hasDescription := refusalOf(g.Body)
	return g.Status, code, description, hasDescription, ""
}

// ---------------------------------------------------------------- the BEEF (@bsv/sdk 2.8.11 Beef.fromBinary, sortTxs)

const (
	beefV1     = 4022206465
	beefV2     = 4022206466
	atomicBeef = 0x01010101
)

// beefTx is a BeefTx as read: its txid, txid-only or not, its BUMP index (nil: none), its input txids (unique, in
// first-seen order).
type beefTx struct {
	txid       string
	txidOnly   bool
	bump       *uint64
	inputTxids []string
}

// sortedBeef is Beef.fromBinary(funding) then sortTxs(): the transactions in the order the relay walks them.
func sortedBeef(b []byte) ([]beefTx, error) {
	txs, err := readBeef(b)
	if err != nil {
		return nil, err
	}
	return sortTxs(txs), nil
}

// readBeef is Beef.fromReader over the bytes (trailing bytes ignored: fromBinary is the prefix parser).
func readBeef(b []byte) ([]beefTx, error) {
	r := &reader{b: b}
	version, err := r.u32()
	if err != nil {
		return nil, err
	}
	if version == atomicBeef {
		if _, err := r.take(32); err != nil {
			return nil, err
		}
		if version, err = r.u32(); err != nil {
			return nil, err
		}
	}
	if version != beefV1 && version != beefV2 {
		return nil, fmt.Errorf("Serialized BEEF must start with %d or %d but starts with %d", beefV1, beefV2, version)
	}
	nb, err := r.varint()
	if err != nil {
		return nil, err
	}
	for i := uint64(0); i < nb; i++ {
		if err := readMerklePath(r); err != nil {
			return nil, err
		}
	}
	nt, err := r.varint()
	if err != nil {
		return nil, err
	}
	var txs []beefTx
	for i := uint64(0); i < nt; i++ {
		t, err := readBeefTx(r, version)
		if err != nil {
			return nil, err
		}
		txs = append(txs, t)
	}
	return txs, nil
}

// readBeefTx is BeefTx.fromReader.
func readBeefTx(r *reader, version uint64) (beefTx, error) {
	var bump *uint64
	if version == beefV2 {
		format, err := r.u8()
		if err != nil {
			return beefTx{}, err
		}
		if format == 2 { // TXID_ONLY
			txid, err := r.reverse32()
			if err != nil {
				return beefTx{}, err
			}
			return beefTx{txid: txid, txidOnly: true}, nil
		}
		if format == 1 { // RAWTX_AND_BUMP_INDEX
			v, err := r.varint()
			if err != nil {
				return beefTx{}, err
			}
			bump = &v
		}
		t, err := scanRawTx(r)
		t.bump = bump
		return t, err
	}
	t, err := scanRawTx(r)
	if err != nil {
		return t, err
	}
	has, err := r.u8()
	if err != nil {
		return t, err
	}
	if has != 0 {
		v, err := r.varint()
		if err != nil {
			return t, err
		}
		t.bump = &v
	}
	return t, nil
}

// scanRawTx is BeefTx.js scanRawTransaction: a raw transaction's extent, its txid and input txids.
func scanRawTx(r *reader) (beefTx, error) {
	start := r.pos
	var t beefTx
	if _, err := r.take(4); err != nil {
		return t, errors.New("Serialized transaction exceeds available BEEF data")
	}
	n, err := r.varint()
	if err != nil {
		return t, err
	}
	seen := map[string]bool{}
	for i := uint64(0); i < n; i++ {
		src, err := r.reverse32()
		if err != nil {
			return t, err
		}
		if !seen[src] {
			seen[src] = true
			t.inputTxids = append(t.inputTxids, src)
		}
		if _, err := r.take(4); err != nil {
			return t, err
		}
		l, err := r.varint()
		if err != nil {
			return t, err
		}
		if _, err := r.take(l + 4); err != nil {
			return t, err
		}
	}
	no, err := r.varint()
	if err != nil {
		return t, err
	}
	for i := uint64(0); i < no; i++ {
		if _, err := r.take(8); err != nil {
			return t, err
		}
		l, err := r.varint()
		if err != nil {
			return t, err
		}
		if _, err := r.take(l); err != nil {
			return t, err
		}
	}
	if _, err := r.take(4); err != nil {
		return t, err
	}
	t.txid = hex.EncodeToString(reversed(hash256(r.b[start:r.pos])))
	return t, nil
}

// sortTxs is Beef.sortTxs: the transactions with missing inputs, then those that depend on them (not valid), then
// the txid-only ones, then the proven ones and the rest in dependency order (the legacy repeated-scan order: a parent
// that appears after its child advances the child a round).
func sortTxs(txs []beefTx) []beefTx {
	byTxid := map[string]*beefTx{}
	valid := map[string]bool{}
	var result, txidOnly, queue []*beefTx
	for i := range txs {
		t := &txs[i]
		byTxid[t.txid] = t
		switch {
		case t.bump != nil:
			valid[t.txid] = true
			result = append(result, t)
		case t.txidOnly && len(t.inputTxids) == 0:
			valid[t.txid] = true
			txidOnly = append(txidOnly, t)
		default:
			queue = append(queue, t)
		}
	}
	var missing, remaining []*beefTx
	for _, t := range queue {
		has := false
		for _, in := range t.inputTxids {
			if byTxid[in] == nil {
				has = true
			}
		}
		if has {
			missing = append(missing, t)
		} else {
			remaining = append(remaining, t)
		}
	}
	queue = remaining
	candidates := map[string]bool{}
	original := map[string]int{}
	for i, t := range queue {
		candidates[t.txid] = true
		original[t.txid] = i
	}
	indegree := map[string]int{}
	dependents := map[string][]*beefTx{}
	round := map[string]int{}
	for _, t := range queue {
		d := 0
		for _, in := range t.inputTxids {
			if valid[in] {
				continue
			}
			d++
			if candidates[in] {
				dependents[in] = append(dependents[in], t)
			}
		}
		indegree[t.txid] = d
		round[t.txid] = 0
	}
	var ready []*beefTx
	for _, t := range queue {
		if indegree[t.txid] == 0 {
			ready = append(ready, t)
		}
	}
	processed := map[string]bool{}
	for i := 0; i < len(ready); i++ {
		t := ready[i]
		if processed[t.txid] {
			continue
		}
		processed[t.txid] = true
		for _, dep := range dependents[t.txid] {
			next := round[t.txid]
			if original[t.txid] > original[dep.txid] {
				next++
			}
			if next > round[dep.txid] {
				round[dep.txid] = next
			}
			indegree[dep.txid]--
			if indegree[dep.txid] == 0 {
				ready = append(ready, dep)
			}
		}
	}
	var byRound [][]*beefTx
	for _, t := range queue {
		if !processed[t.txid] {
			continue
		}
		k := round[t.txid]
		for len(byRound) <= k {
			byRound = append(byRound, nil)
		}
		byRound[k] = append(byRound[k], t)
	}
	for _, b := range byRound {
		result = append(result, b...)
	}
	var notValid []*beefTx
	for _, t := range queue {
		if !processed[t.txid] {
			notValid = append(notValid, t)
		}
	}
	out := make([]beefTx, 0, len(txs))
	for _, part := range [][]*beefTx{missing, notValid, txidOnly, result} {
		for _, t := range part {
			out = append(out, *t)
		}
	}
	return out
}

// ---------------------------------------------------------------- a BUMP (@bsv/sdk 2.8.11 MerklePath.fromReader(br, false))

type leaf struct {
	offset    uint64
	hash      string
	duplicate bool
}

type mpath struct {
	path      [][]leaf
	source    []map[uint64]leaf
	leafCache map[string]*leaf
	nodeCache map[string]string
	maxOffset uint64
}

var errMismatch = errors.New("Mismatched roots")

func hashPair(left, right string) string {
	b, _ := hex.DecodeString(left + right)
	return hex.EncodeToString(reversed(hash256(reversed(b))))
}

func sibling(o uint64) uint64 {
	if o%2 == 0 {
		return o + 1
	}
	return o - 1
}

func atHeight(o uint64, h int) uint64 {
	if h >= 64 {
		return 0
	}
	return o >> uint(h)
}

func nodeKey(h int, o uint64) string { return strconv.Itoa(h) + ":" + strconv.FormatUint(o, 10) }

// readMerklePath reads one BUMP and checks it as the constructor does (1..54 levels; level 0 not empty; no offset
// twice at a height; every level-0 leaf computing the same root).
func readMerklePath(r *reader) error {
	if _, err := r.varint(); err != nil {
		return err
	}
	th, err := r.u8()
	if err != nil {
		return err
	}
	path := make([][]leaf, th)
	for h := 0; h < int(th); h++ {
		n, err := r.varint()
		if err != nil {
			return err
		}
		for ; n > 0; n-- {
			off, err := r.varint()
			if err != nil {
				return err
			}
			flags, err := r.u8()
			if err != nil {
				return err
			}
			if flags&1 == 1 {
				path[h] = append(path[h], leaf{offset: off, duplicate: true})
			} else {
				hs, err := r.reverse32()
				if err != nil {
					return err
				}
				path[h] = append(path[h], leaf{offset: off, hash: hs})
			}
		}
		lv := path[h]
		sort.SliceStable(lv, func(i, j int) bool { return lv[i].offset < lv[j].offset })
	}
	if len(path) == 0 || len(path) > 54 {
		return errors.New("Merkle Path must contain between 1 and 54 levels")
	}
	m := &mpath{path: path, leafCache: map[string]*leaf{}, nodeCache: map[string]string{}}
	for h, lv := range path {
		if len(lv) == 0 && h == 0 {
			return fmt.Errorf("Empty level at height: %d", h)
		}
		src := map[uint64]leaf{}
		for _, l := range lv {
			if _, dup := src[l.offset]; dup {
				return fmt.Errorf("Duplicate offset: %d, at height: %d", l.offset, h)
			}
			src[l.offset] = l
		}
		m.source = append(m.source, src)
	}
	for _, l := range path[0] {
		if l.offset > m.maxOffset {
			m.maxOffset = l.offset
		}
	}
	var root string
	for i, l := range path[0] {
		c, err := m.root(l)
		if err != nil {
			return err
		}
		if i == 0 {
			root = c
		} else if root != c {
			return errMismatch
		}
	}
	return nil
}

// find is cachedFindLeaf: the leaf at (height, offset), or computed from the level below; nil when there is none.
func (m *mpath) find(height int, offset uint64) *leaf {
	k := nodeKey(height, offset)
	if v, ok := m.leafCache[k]; ok {
		return v
	}
	if height < len(m.source) {
		if v, ok := m.source[height][offset]; ok {
			m.leafCache[k] = &v
			return &v
		}
	}
	if height == 0 {
		m.leafCache[k] = nil
		return nil
	}
	h, l := height-1, offset*2
	if l > maxSafeInteger {
		return nil
	}
	left := m.find(h, l)
	if left == nil || left.hash == "" {
		m.leafCache[k] = nil
		return nil
	}
	right := m.find(h, l+1)
	if right == nil || right.hash == "" {
		if right != nil && right.duplicate || len(m.path) == 1 && l == atHeight(m.maxOffset, h) {
			lf := &leaf{offset: offset, hash: hashPair(left.hash, left.hash)}
			m.leafCache[k] = lf
			return lf
		}
		m.leafCache[k] = nil
		return nil
	}
	hs := hashPair(right.hash, left.hash)
	if right.duplicate {
		hs = hashPair(left.hash, left.hash)
	}
	lf := &leaf{offset: offset, hash: hs}
	m.leafCache[k] = lf
	return lf
}

// root is computeRootCached for a level-0 leaf (a duplicate one: the first leaf with a hash).
func (m *mpath) root(start leaf) (string, error) {
	txid := start.hash
	if start.duplicate || txid == "" {
		txid = ""
		for _, l := range m.path[0] {
			if l.hash != "" {
				txid = l.hash
				break
			}
		}
		if txid == "" {
			return "", errors.New("Transaction ID is undefined")
		}
	}
	var index uint64
	for _, l := range m.path[0] {
		if l.hash == txid {
			index = l.offset
			break
		}
	}
	if len(m.path) == 1 && len(m.path[0]) == 1 {
		return txid, nil
	}
	tree := len(m.path)
	if b := bits.Len64(m.maxOffset); b > tree {
		tree = b
	}
	work := txid
	for h := 0; h < tree; h++ {
		nk := nodeKey(h, atHeight(index, h))
		if cached, ok := m.nodeCache[nk]; ok {
			if cached != work {
				return "", errMismatch
			}
			r, ok := m.nodeCache[nodeKey(tree, 0)]
			if !ok {
				return "", errMismatch
			}
			return r, nil
		}
		m.nodeCache[nk] = work
		off := sibling(atHeight(index, h))
		lf := m.find(h, off)
		switch {
		case lf == nil:
			if len(m.path) == 1 && atHeight(index, h) == atHeight(m.maxOffset, h) {
				work = hashPair(work, work)
				continue
			}
			return "", fmt.Errorf("Missing hash for index %d at height %d", index, h)
		case lf.duplicate:
			work = hashPair(work, work)
		case off%2 == 1:
			work = hashPair(lf.hash, work)
		default:
			work = hashPair(work, lf.hash)
		}
	}
	m.nodeCache[nodeKey(tree, 0)] = work
	return work, nil
}
