package exchange_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/shruggr/skein/host-go/compose"
	"github.com/shruggr/skein/host-go/images"

	"github.com/shruggr/open-exchange/host-go/embedded"
	"github.com/shruggr/open-exchange/host-go/exchange"
	"github.com/shruggr/open-exchange/host-go/firstrun"
	"github.com/shruggr/open-exchange/host-go/testops"
)

// composed: a first run on a fresh home (regtest, no libp2p, no Arcade), then the host composed from the embedded
// images and an Exchange over it (not yet watching); idle runs the test op idle.
func composed(t *testing.T, log *lines) (*compose.Host, *exchange.Exchange, string, func(), func(*images.AppTree) *exchange.Exchange) {
	t.Helper()
	home := t.TempDir()
	if err := os.WriteFile(filepath.Join(home, "key"), []byte(strings.Repeat("6a", 32)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, "host.env"), []byte(strings.Join([]string{
		"SKEIN_KEY_FILE=" + filepath.Join(home, "key"), "SKEIN_STORE_SQLITE=" + filepath.Join(home, "store.sqlite"),
		"SKEIN_ROOT_INSTANCE=swap", "SKEIN_NETWORK=regtest", "SKEIN_ROUTER_PORT=0", "SKEIN_ARC_URL=off", "SKEIN_LIBP2P=off", "",
	}, "\n")), 0o600); err != nil {
		t.Fatal(err)
	}
	vars := map[string]string{"SKEIN_HOME": home}
	if r, err := firstrun.Run(firstrun.Env{Vars: vars, Out: func(string) {}, Err: func(l string) { t.Log(l) }}, firstrun.Options{}); err != nil || r.Failed {
		t.Fatalf("the first run: %v %+v", err, r)
	}
	all := compose.WithHostEnv(vars)
	identity, hw, _, err := firstrun.HostKey(all, nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg, _, err := compose.FromVars(all)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Images = embedded.Resolver()
	cfg.Log = func(source, line string) { log.add("[" + source + "] " + line) }
	h, err := compose.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	if err := h.Serve(context.Background()); err != nil {
		t.Fatal(err)
	}
	app, err := embedded.App("swap", "../../apps/swap")
	if err != nil {
		t.Fatal(err)
	}
	objs, _, _ := embedded.Load()
	x := exchange.New(exchange.Options{Host: h, HostKey: identity, HostWallet: hw, Log: log.add, SwapApp: app, Modules: objs})
	ops := testops.Ops(h, x)
	idle := func() {
		t.Helper()
		if _, err := ops("idle", map[string]any{"op": "idle"}); err != nil {
			t.Fatal(err)
		}
	}
	with := func(app *images.AppTree) *exchange.Exchange {
		return exchange.New(exchange.Options{Host: h, HostKey: identity, HostWallet: hw, Log: log.add, SwapApp: app, Modules: objs})
	}
	return h, x, identity, idle, with
}

// TestTokenReactions: swap's token facts as the host takes them, short of a deploy that validates (that is the
// acceptance's, against a chain): not a token id → ignored; enabled with no instance and no BEEF → not created; with
// a BEEF that is no deploy → the instance created from the image token (owned by the host's key, its three names),
// its deploy refused at its check, left DISABLED; enabled again with no BEEF → started, no token, said; disabled →
// stopped, then stopped already; terms to an unknown token → nothing sent; a state that is neither → no reaction;
// one reaction at a time, in order.
func TestTokenReactions(t *testing.T) {
	var log lines
	h, x, identity, idle, _ := composed(t, &log)
	id := strings.Repeat("ab", 32) + "_0"
	other := strings.Repeat("cd", 32) + "_1"

	x.Event(exchange.TokenEvent+"x", map[string]any{"state": "enabled", "tokenId": "x"})
	x.Event(exchange.TokenEvent+other, map[string]any{"state": "enabled", "tokenId": other})
	x.Event(exchange.TokenEvent+id, map[string]any{"state": "paused", "tokenId": id})
	x.Event(exchange.TermsEvent+other, map[string]any{"tokenId": other, "terms": nil})
	x.Event(exchange.TokenEvent+id, map[string]any{"state": "disabled", "tokenId": id})
	idle()
	for _, want := range []string{
		`token-enabled: "x" is not a token id: ignored`,
		"token-enabled " + other + ": no BEEF: not created",
		"swap: amm/token/" + id + ": state paused: no reaction",
		other + ": token-terms: no instance here: nothing sent",
		id + ": token-disabled: no instance here: nothing to stop",
	} {
		if !log.has(want) {
			t.Fatalf("no line %q in %q", want, log.l)
		}
	}
	if _, ok := h.Row(other); ok {
		t.Fatal("an instance made with no BEEF")
	}

	x.Event(exchange.TokenEvent+id, map[string]any{"state": "enabled", "tokenId": id, "beef": []byte{1, 2, 3},
		"terms": map[string]any{"lpFeeBps": int64(30), "validatorFeeBps": int64(5), "commissionBps": int64(25)}})
	idle()
	row, ok := h.Row(id)
	if !ok || row.Status != "disabled" {
		t.Fatalf("the instance after a refused deploy: %+v %v (%q)", row, ok, log.l)
	}
	topics, _ := json.Marshal(exchange.TokenTopics(id))
	if row.Topics == nil || *row.Topics != string(topics) || row.Identity == nil || *row.Identity != identity {
		t.Fatalf("the token instance's row: topics %v identity %v", row.Topics, row.Identity)
	}
	if !log.has("[router] created "+id) || !log.has(id+": its deploy refused at its check: 400") ||
		!log.has(id+": its deploy refused: the instance left DISABLED (an enable with a good BEEF feeds it)") || log.has(id+": terms") {
		t.Fatalf("a refused deploy: %q", log.l)
	}

	x.Event(exchange.TokenEvent+id, map[string]any{"state": "enabled", "tokenId": id})
	idle()
	if row, _ := h.Row(id); row.Status != "enabled" || !log.has(id+": running, no token, and no BEEF to feed it") {
		t.Fatalf("enabled again with no BEEF: %s (%q)", row.Status, log.l)
	}
	if r, _ := x.Holders(id, "root"); strings.Join(r, ",") != identity {
		t.Fatalf("root on the token instance (born owned) %v, want [the host's key]", r)
	}
	x.Event(exchange.TokenEvent+id, map[string]any{"state": "disabled", "tokenId": id})
	x.Event(exchange.TokenEvent+id, map[string]any{"state": "disabled", "tokenId": id})
	idle()
	if row, _ := h.Row(id); row.Status != "disabled" || log.count(id+": token-disabled: stopped") != 2 || !log.has(id+": token-disabled: stopped already") {
		t.Fatalf("disabled twice: %s (%q)", row.Status, log.l)
	}
	// The reconcile: swap lists no token (the events above were handed in, not swap's facts): nothing to do.
	x.Reconcile()
	idle()
	if !log.has("reconcile: 0 enabled, 0 disabled on swap; discovery off") {
		t.Fatalf("the reconcile: %q", log.l)
	}
	// discovery on, then off (swap's amm/discovery facts).
	x.Event(exchange.DiscoveryEvent, map[string]any{"on": true})
	x.Event(exchange.DiscoveryEvent, map[string]any{"on": true})
	x.Event(exchange.DiscoveryEvent, map[string]any{"on": false})
	idle()
	if !log.has("discovery-on: discovery started") || !log.has("discovery-on: running already") || log.count("discovery-off: discovery stopped") != 2 {
		t.Fatalf("discovery on/off: %q", log.l)
	}
}

// viewOf: an images.Objects as what ReadStoredApp reads.
type viewOf struct{ o images.Objects }

func (v viewOf) Bytes(c []byte) ([]byte, error) {
	b, ok, err := v.o.Get(c)
	if err == nil && !ok {
		err = fmt.Errorf("missing")
	}
	return b, err
}
func (v viewOf) Has(c []byte) (bool, error) { _, ok, err := v.o.Get(c); return ok, err }

// TestUpdateSwap: the swap app's self-update — a packaged app at another version (a copy of apps/swap with its
// version bumped and a file added) installed into swap as root's requests: amm/app names it, the new file is served
// at the bare host; then the package's own app again: installed back; then equal: said.
func TestUpdateSwap(t *testing.T) {
	var log lines
	h, x, _, idle, with := composed(t, &log)
	embeddedApp, err := embedded.App("swap", "../../apps/swap")
	if err != nil {
		t.Fatal(err)
	}
	v0 := embeddedApp.Checked.Version()
	dir := filepath.Join(t.TempDir(), "swap")
	if err := os.CopyFS(dir, os.DirFS("../../apps/swap")); err != nil {
		t.Fatal(err)
	}
	mf, err := os.ReadFile(filepath.Join(dir, "etc/app.json"))
	if err != nil {
		t.Fatal(err)
	}
	bumped := v0 + "-test"
	mf2 := strings.Replace(string(mf), `"version": "`+v0+`"`, `"version": "`+bumped+`"`, 1)
	if mf2 == string(mf) {
		t.Fatal("no version in etc/app.json")
	}
	if err := os.WriteFile(filepath.Join(dir, "etc/app.json"), []byte(mf2), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "www/accept.txt"), []byte("the bumped package\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// The copy as a tree (the loader's scan of a directory: this test's way to a tree; the binary's packaged app is
	// the embedded one).
	img, err := images.Load(images.Source{FS: os.DirFS(dir)})
	if err != nil {
		t.Fatal(err)
	}
	app, err := images.ReadStoredApp(viewOf{img.Objects}, img.Root)
	if err != nil {
		t.Fatal(err)
	}
	if app.Records, err = images.TreeObjects(img.Objects, img.Root); err != nil {
		t.Fatal(err)
	}
	up := with(app)
	up.UpdateSwap()
	if err := up.Idle(context.Background()); err != nil {
		t.Fatal(err)
	}
	idle()
	if v, _ := x.SwapVersion(); v != bumped || !log.has("swap: pages updated to "+bumped+" (from "+v0+"; ") {
		t.Fatalf("the bumped app: amm/app %s (%q)", v, log.l)
	}
	r, err := exchange.Dispatch(h, "GET", "/accept.txt")
	if err != nil || r.Status != 200 || string(r.Body) != "the bumped package\n" {
		t.Fatalf("GET /accept.txt: %d %q %v", r.Status, r.Body, err)
	}
	x.UpdateSwap()
	idle()
	if v, _ := x.SwapVersion(); v != v0 || !log.has("swap: pages updated to "+v0+" (from "+bumped+"; ") {
		t.Fatalf("the package's own app again: amm/app %s (%q)", v, log.l)
	}
	x.UpdateSwap()
	idle()
	if !log.has("swap: pages at " + v0 + " (the package's)") {
		t.Fatalf("equal: %q", log.l)
	}
}
