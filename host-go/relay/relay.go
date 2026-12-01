// Package relay is the swap relay (host/relay.ts on Go; plan-go-host-g3-g5.md G5(b)). The HOST is the relay: a swap
// being forwarded is an attempt, so nothing of it is logged on the taker's side (David Case 2026-11-06: "the instance
// logs FACTS, never ATTEMPTS"); the only entry there is the overlay submission of the transaction the validator returned.
//
//	POST /@<tokenId>/amm/swap      a plain route (no BRC-104 session, as /submit is plain)
//	body    {funding, swap, pool, validator, peerId}      JSON; bytes as DAG-JSON bytes ({"/": {"bytes": <base64>}})
//	          funding    the taker's funding transactions, the wallet's Atomic BEEF (its ancestry with it)
//	          swap       the raw swap, the validator's signature slot OP_0
//	          pool       the pool outpoint it spends, <txid>_<vout>
//	          validator  the pool's ValidatorIdentity, 33 bytes (checked for its shape; not sent: the request is unsigned)
//	          peerId     the validator's libp2p peer ID (the pools route's validatorPeerId)
//	answer  200 the validator's reply as it is (DAG-JSON):   {ok: true, tx, txid, beef?} | {ok: false, reason, detail?, pool?, beef?}
//	        200 the host's own:  {ok: false, reason: "commission_missing" | "staged_refused" | "unreachable" | "rejected", detail}
//	        400 / 404 / 503 {status: "error", code, description}   a body that is not the shape, no such token here, the
//	                             commission key not to be had (nothing relayed)
//
// The steps, in order, nothing written anywhere until the last (relay.ts :22-59, David's answers in
// plan-ox-port-answers.md): 1. the commission rule (commission.go); 2. the validator's request — PLAIN HTTP, no BRC-104,
// no sender ("the partial transaction is signed by the swapper, so why do we care who the relay is?"): POST
// /@<tokenId>/amm/validator/swap, content-type application/cbor, body dag-cbor {funding, swap, pool}; before it, to a
// validator on ANOTHER node, every staged token transaction the funding depends on delivered to its overlay, each its
// own submission, oldest first (staged.go); 3. carried as ordinary HTTP — to a peer over a direct connection (the token
// instance's node, compose's Fetch), to this node through its own handler (front.Dispatch); a LOST ANSWER recovered by
// a READ of the outcome by the swap's id, the request sent again only when the read says unknown (outcome.go); 4. a
// reply's BEEF from another node delivered to the token instance's sync row; 5. the page answered — one carrying a
// signed transaction once THIS host's broadcast of it is taken by Arcade (rule 10).
//
// THE PAGE'S CONNECTION IS THE ONLY TIMER: the attempt lives exactly as long as the page's request (ctx). No retries,
// no re-offer, no host timers, nothing resumes after a restart.
package relay

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/shruggr/skein/host-go/cbor"
	"github.com/shruggr/skein/host-go/compose"
	"github.com/shruggr/skein/host-go/door"
	"github.com/shruggr/skein/host-go/front"
	"github.com/shruggr/skein/host-go/wallet"
)

var (
	reTokenID  = regexp.MustCompile(`^[0-9a-f]{64}_[0-9]+$`)
	reOutpoint = regexp.MustCompile(`^[0-9a-f]{64}_(0|[1-9][0-9]{0,9})$`)
	reBase64   = regexp.MustCompile(`^[A-Za-z0-9+/]*={0,2}$`)
)

const (
	// SwapRoute is the host's swap route, at the token instance (`/@<tokenId>/amm/swap`).
	SwapRoute = "/amm/swap"
	// TokenApp is the token instance's app (skein-amm): its validator's rows and its overlay's sync row.
	TokenApp = "amm"
	// ValidatorSwapPath is the validator's swap request row (skein-amm next: request, role anyone — unsigned —, check
	// amm.amm-validator.swapCheck).
	ValidatorSwapPath = "/" + TokenApp + "/validator/swap"
	// OutcomePath is the validator's outcome read (skein-amm next: read, role anyone, ?swap=<the swap's id, 32 hex>; 404 unknown).
	OutcomePath = "/" + TokenApp + "/validator/outcome"
	// SubmitPath is the host's public submit (the bare host's, routed by X-Topics to the topic's instance).
	SubmitPath = "/submit"
	// HoldsPath is the overlay's holds read (`?txid=` → {} or {txid, tx, via, outpoint?, beef?: <Atomic BEEF hex>}).
	HoldsPath = "/" + TokenApp + "/holds"
	// SyncPath is the token instance's sync row (the overlay's; the validator's BEEF is delivered there).
	SyncPath = "/" + TokenApp + "/sync"
)

// TokenTopic is the token's topic (the X-Topics of a submission to it).
func TokenTopic(tokenID string) string { return "tm_color_" + tokenID }

// Taken is this host's broadcast of a transaction: taken by Arcade, refused as invalid (Reason), or the page gone first.
type Taken struct {
	Taken, Gone bool
	Reason      string
}

// Host is what the relay asks of the host (relay.ts RelayHost: skein's Router and P2PHost; Compose is the composed
// Go host's, the tests' stubs theirs).
type Host interface {
	// Enabled: handle is an instance here and enabled (relay.ts: db.get(tokenId).status === "enabled").
	Enabled(handle string) bool
	// Wallet is the instance's own wallet (Router.hydrate(handle).wallet).
	Wallet(handle string) (*wallet.Wallet, error)
	// PeerID is handle's peer ID on this host's libp2p (P2PHost.peerId); false: this host runs none.
	PeerID(handle string) (string, bool)
	// Dispatch is a request to this host's own handler, in process (Router.dispatch of `${origin}${target}`).
	Dispatch(ctx context.Context, method, target string, headers map[string]string, body []byte) (front.Response, error)
	// Fetch is an ordinary HTTP request to peer from handle's node over a direct connection (P2PHost.fetch).
	Fetch(ctx context.Context, handle, peer string, req *http.Request) (*http.Response, error)
	// SubmitBeef hands beef to handle's row at path (Router.submitBeef): its verdict, reason and code.
	SubmitBeef(handle, path string, beef []byte) (verdict, reason, code string)
	// Hold registers, now, a hold on this host's broadcast of txid (Router.broadcastTaken); its outcome on the channel
	// (ctx done first: Gone).
	Hold(ctx context.Context, handle, txid string) <-chan Taken
}

// Relay is the swap relay over a host.
type Relay struct {
	h   Host
	log func(line string)
}

// New is the relay over h; log takes its lines (relay.ts RelayHost.log).
func New(h Host, log func(line string)) *Relay {
	if log == nil {
		log = func(string) {}
	}
	return &Relay{h: h, log: log}
}

// Route is relay.ts route, as front.AppRead: `POST /@<tokenId>/amm/swap`, or nil when the request is not this route's.
// ctx is the page's request (its close the attempt's only timer).
func (r *Relay) Route(ctx context.Context, handle, route string, _ *front.URL, req front.Request) (*front.Response, error) {
	if route != SwapRoute || req.Method != "POST" {
		return nil, nil
	}
	a, err := r.Swap(ctx, handle, req.Body)
	if err != nil {
		return nil, err
	}
	return &a, nil
}

// Swap is relay.ts swap: one swap relayed — the commission rule, the request, the call, the validator's BEEF into
// this overlay, the answer.
func (r *Relay) Swap(ctx context.Context, tokenID string, raw []byte) (front.Response, error) {
	if !reTokenID.MatchString(tokenID) || !r.h.Enabled(tokenID) {
		return problem(404, "ERR_NOT_FOUND", "no enabled token "+tokenID+" on this exchange"), nil
	}
	keys, body, ok := parseObject(raw)
	if !ok {
		return problem(400, "ERR_BAD_REQUEST", "the body is not JSON {funding, swap, pool, validator, peerId}"), nil
	}
	if body == nil {
		return problem(400, "ERR_BAD_REQUEST", "the body is not {funding, swap, pool, validator, peerId}"), nil
	}
	for _, k := range keys {
		switch k {
		case "funding", "swap", "pool", "validator", "peerId":
		default:
			return problem(400, "ERR_BAD_REQUEST", k+": not in the shape {funding, swap, pool, validator, peerId}"), nil
		}
	}
	funding, swapRaw, validator := dagBytes(body["funding"]), dagBytes(body["swap"]), dagBytes(body["validator"])
	pool, _ := body["pool"].(string)
	_, poolIsText := body["pool"].(string)
	peerID, _ := body["peerId"].(string)
	if len(funding) == 0 {
		return problem(400, "ERR_BAD_REQUEST", "funding: want bytes (the funding transaction's Atomic BEEF)"), nil
	}
	if len(swapRaw) == 0 {
		return problem(400, "ERR_BAD_REQUEST", "swap: want bytes (the raw swap)"), nil
	}
	if !poolIsText || !reOutpoint.MatchString(pool) {
		return problem(400, "ERR_BAD_REQUEST", "pool: want <txid>_<vout>"), nil
	}
	if len(validator) != 33 || validator[0] != 2 && validator[0] != 3 {
		return problem(400, "ERR_BAD_REQUEST", "validator: want 33 bytes, a compressed identity key"), nil
	}
	if peerID == "" {
		return problem(400, "ERR_BAD_REQUEST", "peerId: want the validator's libp2p peer ID"), nil
	}
	swap, err := ParseTx(swapRaw)
	if err != nil {
		return problem(400, "ERR_BAD_REQUEST", "swap: not a transaction: "+err.Error()), nil
	}
	// (relay.ts :328 also refuses a swap whose re-serialisation differs from the bytes given; @bsv/sdk 2.8.11 keeps the
	// bytes it read, and ParseTx refuses trailing bytes, so the two are always equal here.)

	// 1. The commission rule (the one check that is the exchange's).
	ours, err := r.commissionPkh(tokenID, swap)
	if err != nil {
		return problem(503, "ERR_UNAVAILABLE", "this exchange's commission key: "+err.Error()), nil
	}
	if refused := CommissionRule(swap, ours); refused != nil {
		r.log(fmt.Sprintf("%s: swap on %s: refused, nothing relayed (%s: %s)", tokenID, pool, refused.Reason, refused.Detail))
		return ownRefusal(refused.Reason, refused.Detail), nil
	}

	// 2. The request: plain HTTP, unsigned (the swapper's signatures are in the swap); its outcome keyed by the swap's id.
	local := r.isLocal(tokenID, peerID)
	id := SwapID(swapRaw)
	reqBody, err := cbor.Encode(SwapRequestBody(funding, swapRaw, pool))
	if err != nil {
		return front.Response{}, err
	}
	request := sent{Method: "POST", Path: "/@" + tokenID + ValidatorSwapPath, Headers: map[string]string{"content-type": "application/cbor"}, Body: reqBody}

	// 2b. A validator on ANOTHER node: every staged token transaction the funding depends on delivered to its overlay
	//     first, or the swap is not sent.
	if !local {
		staged, err := r.deliverStaged(ctx, tokenID, peerID, funding)
		if err != nil {
			return front.Response{}, err
		}
		if staged != nil {
			r.log(fmt.Sprintf("%s: swap on %s to %s: not sent (%s: %s)", tokenID, pool, peerID, staged.Reason, staged.Detail))
			return ownRefusal(staged.Reason, staged.Detail), nil
		}
	}

	// 3. Carried: HTTP to the peer over the direct connection, or to this node's own handler; a lost answer read.
	reply, unreachable, err := r.carry(ctx, tokenID, peerID, local, request, id)
	if err != nil {
		return front.Response{}, err
	}
	if reply == nil {
		r.log(fmt.Sprintf("%s: swap on %s to %s: %s", tokenID, pool, peerID, unreachable))
		return ownRefusal("unreachable", unreachable), nil
	}

	// 4. Its BEEF into this instance (another node's state): this host broadcasts what it takes in. A signed
	//    transaction's hold on that broadcast is registered first (no status between is missed).
	txid := SignedTxID(reply)
	var held <-chan Taken
	if beef, ok := reply["beef"].([]byte); !local && ok && len(beef) > 0 {
		if txid != "" {
			held = r.h.Hold(ctx, tokenID, txid)
		}
		r.takeIn(tokenID, beef)
	}
	// 5. The page answered: a signed swap once this host's broadcast of it is taken by Arcade (or refused as invalid).
	if held != nil {
		t := <-held
		if t.Gone {
			return ownRefusal("unreachable", "the request closed before this host's broadcast was taken"), nil
		}
		if !t.Taken {
			r.log(fmt.Sprintf("%s: swap on %s via %s: %s… refused by Arcade (%s)", tokenID, pool, peerID, txid[:8], t.Reason))
			return ownRefusal("rejected", t.Reason), nil
		}
	}
	via := peerID
	if local {
		via = "this node's validator"
	}
	if okv, _ := reply["ok"].(bool); okv {
		r.log(fmt.Sprintf("%s: swap on %s via %s: accepted %s…", tokenID, pool, via, jsSlice(jsString(reply, "txid"), 8)))
	} else {
		r.log(fmt.Sprintf("%s: swap on %s via %s: refused %s", tokenID, pool, via, jsString(reply, "reason")))
	}
	return answer(200, []byte(dagJSON(reply))), nil
}

// SwapRequestBody is relay.ts swapRequestBody: the validator's swap request's body (skein-amm next;
// plan-ox-port-answers Q1), dag-cbor {funding, swap, pool} — the funding BEEF as the page gave it (its proof: the
// validator's row's check validates it), the raw unsigned swap, the pool.
func SwapRequestBody(funding, swap []byte, pool string) map[string]any {
	return map[string]any{"funding": funding, "swap": swap, "pool": pool}
}

// SignedTxID is relay.ts signedTxid: the txid of the signed transaction a validator's reply carries (`tx`: an accepted
// swap), else "" (a refusal).
func SignedTxID(reply map[string]any) string {
	tx, ok := reply["tx"].([]byte)
	if !ok || len(tx) == 0 {
		return ""
	}
	t, err := ParseTx(tx)
	if err != nil {
		return ""
	}
	return t.TxID
}

// commissionPkh is relay.ts commissionPkh: hash160 of the token instance's own key for this swap's commission (its
// signer: [1, "amm commission"], the pool outpoint, anyone, forSelf).
func (r *Relay) commissionPkh(tokenID string, swap *Tx) ([]byte, error) {
	keyID, err := CommissionKeyID(swap)
	if err != nil {
		return nil, err
	}
	w, err := r.h.Wallet(tokenID)
	if err != nil {
		return nil, err
	}
	return CommissionPkh(w, keyID)
}

// isLocal is relay.ts isLocal: whether peerID is this host's own node for the token instance (one node per key).
func (r *Relay) isLocal(tokenID, peerID string) bool {
	p, ok := r.h.PeerID(tokenID)
	return ok && p == peerID
}

// takeIn is relay.ts takeIn: the validator's BEEF into the token instance, delivered to its sync row (the chain stage
// records it, the overlay judges what its topic has not). A refusal is logged (409 ERR_JUDGED: judged already, taken).
func (r *Relay) takeIn(tokenID string, beef []byte) {
	verdict, reason, code := r.h.SubmitBeef(tokenID, SyncPath, beef)
	if verdict != "accept" && code != "ERR_JUDGED" {
		line := tokenID + ": the validator's BEEF into this instance: " + verdict
		if code != "" {
			line += " " + code
		}
		if reason != "" {
			line += ": " + reason
		}
		r.log(line)
	}
}

// ---------------------------------------------------------------- the page's answers (relay.ts answer, problem)

// answer is relay.ts answer: status, JSON, no-store.
func answer(status int, body []byte) front.Response {
	return front.Response{Status: status, Headers: map[string]string{"content-type": "application/json", "cache-control": "no-store"}, Body: body}
}

func problem(status int, code, description string) front.Response {
	return answer(status, door.Stringify(door.Obj{{K: "status", V: "error"}, {K: "code", V: code}, {K: "description", V: description}}))
}

// ownRefusal: the host's own {ok: false, reason, detail}.
func ownRefusal(reason, detail string) front.Response {
	return answer(200, door.Stringify(door.Obj{{K: "ok", V: false}, {K: "reason", V: reason}, {K: "detail", V: detail}}))
}

// dagJSON is relay.ts toDagJson of a reply cid.decode gave (a value as cbor.Decode gives it): JSON.stringify over a
// walk — bytes {"/": {"bytes": <base64, unpadded>}}, a CID {"/": <text>}, an integer as its decimal (a bigint by
// rawJSON); an object's keys in the order JavaScript gives the decoded object (array indices ascending, then the rest
// as the DAG-CBOR map has them: length-first, then bytewise).
func dagJSON(v any) string {
	var b strings.Builder
	writeJSON(&b, v)
	return b.String()
}

func writeJSON(b *strings.Builder, v any) {
	switch x := v.(type) {
	case nil:
		b.WriteString("null")
	case bool, string:
		b.Write(door.Stringify(x))
	case int64:
		b.WriteString(strconv.FormatInt(x, 10))
	case uint64:
		b.WriteString(strconv.FormatUint(x, 10))
	case *big.Int:
		b.WriteString(x.String())
	case float64:
		b.WriteString(cbor.JSNumber(x))
	case []byte:
		b.WriteString(`{"/":{"bytes":`)
		b.Write(door.Stringify(base64.RawStdEncoding.EncodeToString(x)))
		b.WriteString("}}")
	case cbor.CID:
		b.WriteString(`{"/":`)
		b.Write(door.Stringify(x.String()))
		b.WriteString("}")
	case []any:
		b.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				b.WriteByte(',')
			}
			writeJSON(b, e)
		}
		b.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.SliceStable(keys, func(i, j int) bool {
			a, c := keys[i], keys[j]
			if len(a) != len(c) {
				return len(a) < len(c)
			}
			return a < c
		})
		b.WriteByte('{')
		for i, k := range jsOrder(keys) {
			if i > 0 {
				b.WriteByte(',')
			}
			b.Write(door.Stringify(k))
			b.WriteByte(':')
			writeJSON(b, x[k])
		}
		b.WriteByte('}')
	default:
		b.WriteString("null")
	}
}

// arrayIndex: a key JavaScript orders first among an object's own keys (a canonical integer below 2^32 - 1).
func arrayIndex(k string) (uint64, bool) {
	if k == "" || len(k) > 1 && k[0] == '0' {
		return 0, false
	}
	n, err := strconv.ParseUint(k, 10, 32)
	if err != nil || n >= 1<<32-1 {
		return 0, false
	}
	return n, true
}

// jsOrder: keys in insertion order → JavaScript's own-key order (the array indices ascending first).
func jsOrder(keys []string) []string {
	var idx, rest []string
	for _, k := range keys {
		if _, ok := arrayIndex(k); ok {
			idx = append(idx, k)
		} else {
			rest = append(rest, k)
		}
	}
	sort.SliceStable(idx, func(i, j int) bool { a, _ := arrayIndex(idx[i]); c, _ := arrayIndex(idx[j]); return a < c })
	return append(idx, rest...)
}

// jsString is String(reply[k]) for the log lines ("undefined" when it is not there).
func jsString(m map[string]any, k string) string {
	v, ok := m[k]
	if !ok {
		return "undefined"
	}
	switch x := v.(type) {
	case nil:
		return "null"
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case float64:
		return cbor.JSNumber(x)
	}
	return fmt.Sprint(v)
}

// jsSlice is String.prototype.slice(0, n) (the texts here are ASCII).
func jsSlice(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}

// ---------------------------------------------------------------- the page's body (JSON.parse over TextDecoder)

// parseObject is JSON.parse(new TextDecoder().decode(raw)) of the page's body: false when it is not JSON; a nil map
// when it is JSON but not an object; else the object and its keys in Object.keys order.
func parseObject(raw []byte) ([]string, map[string]any, bool) {
	b := bytes.TrimPrefix(raw, []byte{0xef, 0xbb, 0xbf}) // TextDecoder drops a leading BOM
	if !json.Valid(b) {
		return nil, nil, false
	}
	d := json.NewDecoder(bytes.NewReader(b))
	t, err := d.Token()
	if err != nil {
		return nil, nil, false
	}
	if t != json.Delim('{') {
		return nil, nil, true
	}
	var keys []string
	m := map[string]any{}
	for d.More() {
		kt, err := d.Token()
		if err != nil {
			return nil, nil, false
		}
		k, _ := kt.(string)
		var v any
		if err := d.Decode(&v); err != nil {
			return nil, nil, false
		}
		if _, seen := m[k]; !seen {
			keys = append(keys, k)
		}
		m[k] = v
	}
	return jsOrder(keys), m, true
}

// dagBytes is relay.ts dagBytes: DAG-JSON bytes {"/": {"bytes": <base64>}} → the bytes (Buffer.from(b, "base64")),
// else nil.
func dagBytes(x any) []byte {
	m, _ := x.(map[string]any)
	slash, _ := m["/"].(map[string]any)
	s, ok := slash["bytes"].(string)
	if !ok || !reBase64.MatchString(s) {
		return nil
	}
	return nodeBase64(s)
}

// nodeBase64 is Node's Buffer.from(s, "base64") of a string of the base64 alphabet and up to two '=' at the end: the
// padding dropped, a lone last character ignored.
func nodeBase64(s string) []byte {
	s = strings.TrimRight(s, "=")
	if len(s)%4 == 1 {
		s = s[:len(s)-1]
	}
	b, err := base64.RawStdEncoding.DecodeString(s)
	if err != nil {
		return nil
	}
	return b
}

// ---------------------------------------------------------------- the composed host (compose.Host)

// Compose is Host over the composed Go host (skein's compose.Host; cli.ts gives relay.ts host.router).
type Compose struct{ H *compose.Host }

var _ Host = Compose{}

func (c Compose) Enabled(handle string) bool {
	row, ok := c.H.Row(handle)
	return ok && row.Status == "enabled"
}

func (c Compose) Wallet(handle string) (*wallet.Wallet, error) {
	l, err := c.H.Hydrate(handle)
	if err != nil {
		return nil, err
	}
	return l.Wallet, nil
}

func (c Compose) PeerID(handle string) (string, bool) {
	if c.H.P2P == nil {
		return "", false
	}
	return c.H.P2P.PeerID(handle), true
}

func (c Compose) Dispatch(ctx context.Context, method, target string, headers map[string]string, body []byte) (front.Response, error) {
	o, err := url.Parse(c.H.Origin())
	if err != nil {
		return front.Response{}, err
	}
	u, err := front.ParseURL(o.Host, target)
	if err != nil {
		return front.Response{}, err
	}
	if body == nil {
		body = []byte{}
	}
	return c.H.Front.Dispatch(ctx, front.Request{Method: method, URL: u, Headers: headers, Body: body}, nil), nil
}

func (c Compose) Fetch(ctx context.Context, handle, peer string, req *http.Request) (*http.Response, error) {
	return c.H.Fetch(ctx, handle, peer, req)
}

func (c Compose) SubmitBeef(handle, path string, beef []byte) (string, string, string) {
	v := c.H.SubmitBeef(handle, path, beef)
	return v.Verdict, v.Reason, v.Code
}

// Hold is Router.broadcastTaken: a host with no Arcade never broadcasts, so the hold is never released (its line said).
func (c Compose) Hold(ctx context.Context, handle, txid string) <-chan Taken {
	ch := make(chan Taken, 1)
	go func() {
		if c.H.Broadcast == nil {
			if c.H.Config.Log != nil {
				c.H.Config.Log(handle, jsSlice(txid, 8)+": an answer held on this host's broadcast, and this host has no Arcade: never released")
			}
			<-ctx.Done()
			ch <- Taken{Gone: true}
			return
		}
		taken, reason, ok := c.H.Broadcast.Taken(ctx, txid)
		switch {
		case !ok:
			ch <- Taken{Gone: true}
		case taken:
			ch <- Taken{Taken: true}
		default:
			ch <- Taken{Reason: reason}
		}
	}()
	return ch
}

func hexOf(b []byte) string { return hex.EncodeToString(b) }
