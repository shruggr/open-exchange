// Package exchange is the Open Exchange host's reactions (host/exchange.ts; shruggr/open-exchange#1, shruggr/skein#164).
// The swap instance records root's decisions as facts and emits each as an event under the swap app's name, one
// name per item (followed from swap's event index — Watch); the host — this — materializes them. Nothing answers
// back: swap's log is the fact, the host's instance table is derived state, rebuilt from swap's heads at every
// start (Reconcile).
//
//	amm/token/<tokenId> {state: enabled, tokenId, beef, terms?, market?}   no instance <tokenId>: one from the image
//	                       `token`, born owned by the host's key, routed by [tm_color_<id>, ls_color_<id>,
//	                       ls_amm_<id>], created DISABLED; the deploy fed in as the event amm/deploy {kind: "deploy",
//	                       beef} (its row's check hands the BEEF to the chain app's validate; the chain stage records
//	                       it; the step registers the token's topic and lookups), then the deploy BEEF delivered to
//	                       the instance's /amm/sync (the registered topic judges it), then started (enabled, routed by
//	                       its three names), then `terms` and `market` as root's requests to /amm/validator and
//	                       /amm/market; refused at its check → the instance left disabled (no instance removal; an
//	                       enable with a good BEEF feeds it). An instance there already: started if stopped, its
//	                       deploy fed in if it has no token yet.
//	amm/token/<tokenId> {state: disabled, tokenId}   the instance stopped (disabled; off its libp2p node). Not removed.
//	amm/token-terms/<tokenId> {tokenId, terms}       root's terms for one token: sent to its instance as root's `terms`
//	                       request to /amm/validator (a map, or null = market only). No instance: said, nothing else.
//	amm/claim {claimant}   the first wallet's claim on swap: the role amm.admin granted to the claimant on swap by
//	                       root's request to /kernel/grant (the host's key is root on swap: swap is born owned by it);
//	                       the claimant configures (/amm/configure, role amm.admin), it is not root. Already granted:
//	                       nothing sent.
//	amm/discovery {on}     the instance `discovery` (made on the first run) started / stopped.
//
// At start, before the reconcile: the packaged swap app (the embedded swap image's apps/swap) installed into swap
// when its version differs from the installed one (UpdateSwap). The reconcile then rebuilds the instance table from
// swap's heads. (exchange.ts updateInstances — the token and discovery instances' apps by {url, hash} — is inert
// while the images name their apps by folder: not ported, plan-go-host-g3-g5.md G5(b).)
//
// Each reaction is idempotent and logged; they run one at a time, in the order handed over.
package exchange

import (
	"context"
	"io"
	"regexp"
	"strings"
	"sync"

	"github.com/shruggr/skein/host-go/compose"
	"github.com/shruggr/skein/host-go/images"
	"github.com/shruggr/skein/host-go/index"
	"github.com/shruggr/skein/host-go/wallet"

	"github.com/shruggr/open-exchange/host-go/events"
)

const (
	Swap      = "swap"
	Discovery = "discovery"
	// SwapApp is the swap app's name: the events are its (the record's `app`, the kernel's).
	SwapApp    = "amm"
	TokenImage = "token"
	// AdminRole is the role swap's claimant is granted (the swap app's role admin, which gates /amm/configure).
	AdminRole = SwapApp + ".admin"
	// GrantPath is the kernel's grant row (skein's default image: role root).
	GrantPath = "/kernel/grant"
)

// swap's event names (exchange.ts): one per item, the latest its state.
const (
	TokenEvent     = SwapApp + "/token/"
	TermsEvent     = SwapApp + "/token-terms/"
	DiscoveryEvent = SwapApp + "/discovery"
	ClaimEvent     = SwapApp + "/claim"
)

// DiscoveryTopics are discovery's overlay names (exchange.ts DISCOVERY_TOPICS).
var DiscoveryTopics = []string{"tm_color", "ls_color"}

var reKey = regexp.MustCompile(`^0[23][0-9a-f]{64}$`)

// Options are an Exchange's (exchange.ts ExchangeOptions).
type Options struct {
	Host *compose.Host
	// HostKey is the host's key (one-key mode): its identity (hex) owns every instance; HostWallet signs root's requests.
	HostKey    string
	HostWallet *wallet.Wallet
	// Rand: the root requests' nonces (nil: crypto/rand).
	Rand io.Reader
	Log  func(line string)
	// SwapApp is the packaged swap app as an install reads it (exchange.ts swapAppDir: the embedded swap image's
	// apps/swap, its objects as Records), installed into swap at start when its version differs (UpdateSwap).
	SwapApp *images.AppTree
	// Modules: where a bin/<x>.cid program's module may come from when the instance lacks it (exchange.ts: skein's
	// wasm directory's objects; here the embedded images' objects).
	Modules images.Objects
}

// Exchange is the host's reactions over a composed host.
type Exchange struct {
	o    Options
	mu   sync.Mutex
	tail chan struct{}
}

// New: an Exchange.
func New(o Options) *Exchange { return &Exchange{o: o} }

func (x *Exchange) say(line string) {
	if x.o.Log != nil {
		x.o.Log(line)
	}
}

// Watch is exchange.ts watch: swap's facts followed from swap's event index from NOW (the names under the swap
// app's own `amm/`; what is already there the reconcile reads). Returns the function that stops following.
func (x *Exchange) Watch() (func(), error) {
	return events.FollowNew(x.o.Host.Streams, Swap, index.EventsQuery{Name: SwapApp + "/", Prefix: true},
		x.Event, func() { x.say(Swap + ": its event stream ended (the instance stopped)") })
}

// Event is one of swap's facts by its name; queued (it never blocks).
func (x *Exchange) Event(name string, rec map[string]any) {
	x.enqueue(name, func() error {
		switch {
		case strings.HasPrefix(name, TokenEvent):
			state, present := rec["state"]
			switch state {
			case "disabled":
				return x.TokenDisabled(rec)
			case "enabled":
				return x.TokenEnabled(rec)
			}
			x.say("swap: " + name + ": state " + jsText(state, present) + ": no reaction")
		case strings.HasPrefix(name, TermsEvent):
			return x.TokenTerms(rec)
		case name == DiscoveryEvent:
			on, _ := rec["on"].(bool)
			return x.Discovery(on)
		case name == ClaimEvent:
			return x.Claimed(rec)
		}
		return nil
	})
}

// enqueue runs f after everything queued before it (exchange.ts enqueue); its error is a line `<what>: <error>`.
func (x *Exchange) enqueue(what string, f func() error) {
	x.mu.Lock()
	prev := x.tail
	mine := make(chan struct{})
	x.tail = mine
	x.mu.Unlock()
	go func() {
		defer close(mine)
		if prev != nil {
			<-prev
		}
		if err := f(); err != nil {
			x.say(what + ": " + err.Error())
		}
	}()
}

// Idle is exchange.ts idle: until every queued reaction has run.
func (x *Exchange) Idle(ctx context.Context) error {
	for {
		x.mu.Lock()
		t := x.tail
		x.mu.Unlock()
		if t == nil {
			return nil
		}
		select {
		case <-t:
		case <-ctx.Done():
			return ctx.Err()
		}
		x.mu.Lock()
		same := x.tail == t
		x.mu.Unlock()
		if same {
			return nil
		}
	}
}
