// open-exchange — the Open Exchange host as ONE executable (plan-go-host-g3-g5.md G5; host/cli.ts on Go): skein's
// Go host runtime (compose, the one entry skein-host also calls) plus Open Exchange's own host logic, with its
// images embedded (package embedded, packed at build time by scripts/pack).
//
//	open-exchange [run]     the host with swap's events wired; reconciled with swap at start. The first run makes
//	                        what is missing first: the key and host.env, swap and discovery (both owned by the host's
//	                        key; the first wallet to claim swap on Settings becomes its admin), discovery's tm_color /
//	                        ls_color registered (package firstrun)
//	open-exchange help
//	open-exchange version   this binary: Open Exchange's and skein's commits, the kernel's SHA-256, the images' CIDs
//	open-exchange setup     gone since 0.6.0 (the TypeScript host's refusal)
//
// Settings: $SKEIN_HOME/host.env (every SKEIN_* line; the environment wins), skein-host's (compose.FromVars). Open
// Exchange runs ONE key (SKEIN_KEY_FILE; plan-go-host-answers Q5): its identity owns every instance it makes; the
// exchange's admin is the wallet that claimed swap. Its images are the embedded ones (SKEIN_IMAGES_DIR is not read).
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"syscall"

	"github.com/shruggr/skein/host-go/compose"
	"github.com/shruggr/skein/host-go/control"
	"github.com/shruggr/skein/host-go/front"
	"github.com/shruggr/skein/host-go/images"
	"github.com/shruggr/skein/host-go/kernelwasm"

	"github.com/shruggr/open-exchange/host-go/analytics"
	"github.com/shruggr/open-exchange/host-go/embedded"
	"github.com/shruggr/open-exchange/host-go/exchange"
	"github.com/shruggr/open-exchange/host-go/firstrun"
	"github.com/shruggr/open-exchange/host-go/pools"
	"github.com/shruggr/open-exchange/host-go/relay"
	"github.com/shruggr/open-exchange/host-go/testops"
)

// version is set by scripts/build.sh (-ldflags "-X main.version=<Open Exchange commit>+<skein commit>").
var version = "dev"

const usage = `usage:
  open-exchange [run]                   the host (skein-host run's) with swap's events wired; reconciled with swap at start.
                                        The first run makes what is missing first: the key and host.env, the host skein,
                                        swap and discovery (both owned by the host's key; the first wallet to claim swap
                                        on Settings becomes its admin), discovery's tm_color / ls_color registered
  open-exchange version                 this binary: its commits, the kernel's SHA-256, the embedded images
settings: $SKEIN_HOME/host.env (every SKEIN_* line; the environment wins), as skein-host's. Nothing needs setting`

type env struct {
	vars     map[string]string
	out, err func(line string)
}

func main() {
	var mu sync.Mutex
	line := func(f *os.File) func(string) {
		return func(l string) {
			mu.Lock()
			defer mu.Unlock()
			fmt.Fprintln(f, l)
		}
	}
	os.Exit(cli(os.Args[1:], env{vars: compose.Environ(), out: line(os.Stdout), err: line(os.Stderr)}))
}

// cli is cli.ts main.
func cli(argv []string, given env) int {
	cmd, rest := "run", argv
	if len(argv) > 0 {
		cmd, rest = argv[0], argv[1:]
	}
	switch cmd {
	case "help", "-h", "--help":
		given.out(usage)
		return 0
	case "setup":
		given.err("open-exchange setup: gone since 0.6.0 — `open-exchange` (run) does it on its first run")
		return 2
	case "version":
		return printVersion(given)
	case "run":
		return run(rest, given)
	}
	given.err(usage)
	return 2
}

// settings is cli.ts settings: host.env under the environment; Open Exchange's images are its own (embedded).
func settings(given env) map[string]string {
	vars := compose.WithHostEnv(given.vars)
	if d := vars["SKEIN_IMAGES_DIR"]; d != "" {
		given.out("open-exchange: SKEIN_IMAGES_DIR " + d + " → the embedded images (Open Exchange's images are its own)")
	}
	return vars
}

// run is cli.ts run: the first run, then the exchange until SIGINT or SIGTERM.
func run(rest []string, given env) int {
	if len(rest) > 0 {
		given.err(usage)
		return 2
	}
	first, err := firstrun.Run(firstrun.Env{Vars: given.vars, Out: given.out, Err: given.err}, firstrun.Options{})
	if err != nil {
		given.err("open-exchange: " + err.Error())
		return 1
	}
	if first.Failed {
		return 1
	}
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	x, err := startExchange(settings(given), given)
	if err != nil {
		given.err("open-exchange: " + err.Error())
		return 2
	}
	if len(first.Made) > 0 {
		given.out(fmt.Sprintf("open-exchange: ready — open http://127.0.0.1:%d/, connect your wallet (Yours), and claim this exchange on Settings", x.host.Port()))
	}
	sig := <-stop
	name := "SIGTERM"
	if sig == syscall.SIGINT {
		name = "SIGINT"
	}
	given.out(name + ": stopping")
	if err := x.stop(); err != nil {
		given.err("open-exchange: " + err.Error())
		return 1
	}
	return 0
}

// running is cli.ts Running: the composed host and the exchange over it.
type running struct {
	host      *compose.Host
	exchange  *exchange.Exchange
	pools     *pools.Pools
	analytics *analytics.Analytics
	unwatch   func()
}

func (r *running) stop() error {
	if r.unwatch != nil {
		r.unwatch()
	}
	_ = r.exchange.Idle(context.Background())
	r.pools.Stop()
	err := r.host.Close()
	if e := r.analytics.Close(); err == nil {
		err = e
	}
	return err
}

var (
	reColorTopic  = regexp.MustCompile(`^(?:tm|ls)_color_(.+)$`)
	reTokenHandle = regexp.MustCompile(`^[0-9a-f]{64}_[0-9]+$`)
)

// colorTopic is the 1Color naming rule (plan-go-host-g1-g2.md misfit 1; the Node router's overlayTarget, checked
// first): `tm_color_<id>` / `ls_color_<id>` whose <id> is an enabled path-only (token) instance here → that instance.
func colorTopic(name string, enabled func(handle string) bool) (string, bool) {
	m := reColorTopic.FindStringSubmatch(name)
	if m == nil || !reTokenHandle.MatchString(m[1]) || !enabled(m[1]) {
		return "", false
	}
	return m[1], true
}

// startExchange is cli.ts startExchange: the host (compose: skein-host run's composition from the same settings)
// with the embedded images, the 1Color topic rule and Open Exchange's test ops, serving; swap's events followed;
// the swap pages' version checked and the instances reconciled with swap's heads (queued: exchange.Idle).
func startExchange(vars map[string]string, given env) (*running, error) {
	identity, wallet, _, err := firstrun.HostKey(vars, nil)
	if err != nil {
		return nil, err
	}
	// The packaged swap app: the embedded one; OX_SWAP_APP_DIR (plan-go-host-g3-g5.md G5(b) [P]; cli.ts startExchange's
	// `swapAppDir`, exchange.ts:240) names an app folder read instead (install.ts readApp: skein's images.ReadApp).
	var app *images.AppTree
	if dir := vars["OX_SWAP_APP_DIR"]; dir != "" {
		app, err = images.ReadApp(dir)
	} else {
		app, err = embedded.App(exchange.Swap, "../../apps/swap")
	}
	if err != nil {
		return nil, err
	}
	modules, _, err := embedded.Load()
	if err != nil {
		return nil, err
	}
	cfg, notes, err := compose.FromVars(vars)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.Home, 0o755); err != nil {
		return nil, err
	}
	for _, n := range notes {
		given.out("open-exchange: " + n)
	}
	// 2026-11-12: the host's analytics store, its own file beside host.db (package analytics).
	store, err := analytics.Open(filepath.Join(cfg.Home, analytics.File))
	if err != nil {
		return nil, err
	}
	var ops control.Ops
	var appRead front.AppRead // relay.Route (OX3)
	var pl *pools.Pools
	cfg.Images = embedded.Resolver()
	cfg.TopicResolver = colorTopic
	cfg.Ops = func(op string, line map[string]any) (any, error) { return ops(op, line) }
	// cli.ts:98-100: the application's reads — relay.route first, then the pool reads, GETs only (pools.ts).
	cfg.AppRead = func(ctx context.Context, handle, route string, u *front.URL, req front.Request) (*front.Response, error) {
		if r, err := appRead(ctx, handle, route, u, req); r != nil || err != nil {
			return r, err
		}
		if req.Method != "GET" {
			return nil, nil
		}
		return pl.AppRead(ctx, handle, route, u, req)
	}
	cfg.Log = func(source, line string) { given.out("[" + source + "] " + line) }
	h, err := compose.Open(cfg)
	if err != nil {
		store.Close()
		return nil, err
	}
	log := func(l string) { given.out("[open-exchange] " + l) }
	pl = pools.New(pools.Composed(h), log, store)
	x := exchange.New(exchange.Options{Host: h, HostKey: identity, HostWallet: wallet, Log: log, SwapApp: app, Modules: modules})
	ops = testops.Folds(testops.Ops(h, x), pl)
	appRead = relay.New(relay.Compose{H: h}, log).Route // AppRead = relay.Route then pools.AppRead (cli.ts:98-100)
	if err := h.Serve(context.Background()); err != nil {
		h.Close()
		store.Close()
		return nil, err
	}
	r := &running{host: h, exchange: x, pools: pl, analytics: store}
	if r.unwatch, err = x.Watch(); err != nil {
		given.err("open-exchange: swap's events NOT followed: " + err.Error())
	}
	given.out(fmt.Sprintf("open-exchange: router at http://127.0.0.1:%d · store %s · network %s", h.Port(), cfg.Store, cfg.Network))
	given.out(fmt.Sprintf("open-exchange: swap's events wired (amm/token, amm/token-terms, amm/discovery, amm/claim) · skein %s · images %s (embedded) · the host's key %s…",
		skeinVersion(), strings.Join(embedded.Names(), ", "), identity[:8]))
	// The token instances' folds replayed (pools.ts follow: each after its stored place).
	go pl.Follow()
	x.UpdateSwap()
	x.Reconcile()
	// exchange.ts updateInstances: inert while the images name their apps by folder (plan-ox-port-answers Q2:
	// "self-update of installed apps does nothing until release"); not ported (plan-go-host-g3-g5.md G5(b)).
	log("app updates: none until release")
	return r, nil
}

// skeinVersion: the skein commit this binary was built at (the part of version after "+").
func skeinVersion() string {
	if _, s, ok := strings.Cut(version, "+"); ok {
		return s
	}
	return version
}

// printVersion: Open Exchange's and skein's commits, the kernel's SHA-256, each embedded image's root and apps.
func printVersion(e env) int {
	k := kernelwasm.Bytes()
	sum := sha256.Sum256(k)
	e.out(fmt.Sprintf("open-exchange %s (%s/%s, %s)", version, runtime.GOOS, runtime.GOARCH, runtime.Version()))
	e.out(fmt.Sprintf("kernel sha256:%s %d bytes (embedded)", hex.EncodeToString(sum[:]), len(k)))
	objs, idx, err := embedded.Load()
	if err != nil {
		e.err("open-exchange version: " + err.Error())
		return 1
	}
	e.out(fmt.Sprintf("images: %d objects, %d bytes embedded", len(objs), len(embedded.Bundle)))
	for _, n := range embedded.Names() {
		im := idx[n]
		keys := make([]string, 0, len(im.Apps))
		for k := range im.Apps {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		line := "image " + n + " " + im.Root
		for _, k := range keys {
			line += " · " + k + " " + im.Apps[k]
		}
		e.out(line)
	}
	return 0
}
