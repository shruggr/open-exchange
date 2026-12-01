// Package exchange is the Open Exchange host's reactions (host/exchange.ts; shruggr/open-exchange#1, shruggr/skein#164).
// The swap instance records root's decisions as facts and emits each as an event under the swap app's name, one
// name per item (followed from swap's event index — Watch); the host — this — materializes them. Nothing answers
// back: swap's log is the fact, the host's instance table is derived state, rebuilt from swap's heads at every
// start (Reconcile).
//
//	amm/claim {claimant}   the first wallet's claim on swap: the role amm.admin granted to the claimant on swap by
//	                       root's request to /kernel/grant (the host's key is root on swap: swap is born owned by it);
//	                       the claimant configures (/amm/configure, role amm.admin), it is not root. Already granted:
//	                       nothing sent.
//	amm/discovery {on}     the instance `discovery` (made on the first run) started / stopped.
//
// Built in this package so far (plan-go-host-g3-g5.md G5(e) OX1, and what milestone G5a's checks reach): the claim
// → grant, the reconcile's claim and discovery halves, the swap pages' version check. The token reactions
// (amm/token/…, amm/token-terms/…), the reconcile's token half and the swap app's install are OX2's: until then
// such a fact is said and not acted on.
//
// Each reaction is idempotent and logged; they run one at a time, in the order handed over.
package exchange

import (
	"context"
	"fmt"
	"io"
	"regexp"
	"strings"
	"sync"

	"github.com/shruggr/skein/host-go/compose"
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
	// SwapAppVersion is the packaged swap app's version (the embedded swap image's apps/swap).
	SwapAppVersion string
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
		case strings.HasPrefix(name, TokenEvent), strings.HasPrefix(name, TermsEvent):
			x.say(fmt.Sprintf("swap: %s: a token reaction, not in this build (OX2): not acted on", name))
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

