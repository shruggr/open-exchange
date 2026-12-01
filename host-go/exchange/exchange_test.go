package exchange_test

import (
	"context"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"

	"github.com/shruggr/skein/host-go/cbor"
	"github.com/shruggr/skein/host-go/compose"
	"github.com/shruggr/skein/host-go/control"
	"github.com/shruggr/skein/host-go/door"
	"github.com/shruggr/skein/host-go/keys"
	"github.com/shruggr/skein/host-go/signed"
	"github.com/shruggr/skein/host-go/wallet"

	"github.com/shruggr/open-exchange/host-go/embedded"
	"github.com/shruggr/open-exchange/host-go/exchange"
	"github.com/shruggr/open-exchange/host-go/firstrun"
	"github.com/shruggr/open-exchange/host-go/testops"
)

type lines struct {
	mu sync.Mutex
	l  []string
}

func (s *lines) add(l string) { s.mu.Lock(); s.l = append(s.l, l); s.mu.Unlock() }
func (s *lines) has(sub string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, l := range s.l {
		if strings.Contains(l, sub) {
			return true
		}
	}
	return false
}
func (s *lines) count(sub string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, l := range s.l {
		if strings.Contains(l, sub) {
			n++
		}
	}
	return n
}

func walletOf(t *testing.T, hexKey string) *wallet.Wallet {
	k, err := ec.PrivateKeyFromHex(hexKey)
	if err != nil {
		t.Fatal(err)
	}
	return keys.OneKey(k).Wallet("", nil)
}

// request: w's signed request to handle at path, body dag-cbor, handed to the instance (host.MessageLocal).
func request(t *testing.T, h *compose.Host, w *wallet.Wallet, handle, path string, body map[string]any) (int, error) {
	row, _ := h.Row(handle)
	rcpt, _ := hex.DecodeString(*row.Identity)
	rec, err := signed.Request(w, rcpt, signed.Payload("POST", path, body, "", nil), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := cbor.Encode(rec)
	if err != nil {
		t.Fatal(err)
	}
	_, ans, err := h.MessageLocal(handle, b)
	var r *door.Refused
	if errors.As(err, &r) {
		return r.Answer.Status, err
	}
	return ans.Status, err
}

// TestClaimGrant is the claim half of OX1 on a composed host born by the first run from the embedded images: the
// reconcile at start (swap's discovery off → discovery stopped; no claimant yet), the swap pages' version said;
// the admin's claim → the host's grant of amm.admin on swap (root's request to /kernel/grant), root stays [host];
// a second claim refused 409 and nothing granted; a stranger's /amm/configure and the host key's both refused 403;
// the reconcile again finds the grant held; the test op idle.
func TestClaimGrant(t *testing.T) {
	home := t.TempDir()
	host := strings.Repeat("6a", 32)
	if err := os.WriteFile(filepath.Join(home, "key"), []byte(host+"\n"), 0o600); err != nil {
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
	h, err := compose.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	if err := h.Serve(context.Background()); err != nil {
		t.Fatal(err)
	}
	var log lines
	app, err := embedded.App("swap", "../../apps/swap")
	if err != nil {
		t.Fatal(err)
	}
	x := exchange.New(exchange.Options{Host: h, HostKey: identity, HostWallet: hw, Log: log.add, SwapAppVersion: app.Checked.Version()})
	stop, err := x.Watch()
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	ops := testops.Ops(h, x)
	idle := func() {
		t.Helper()
		if _, err := ops("idle", map[string]any{"op": "idle"}); err != nil {
			t.Fatal(err)
		}
	}
	x.UpdateSwap()
	x.Reconcile()
	idle()
	if !log.has("swap: pages at "+app.Checked.Version()+" (the package's)") || !log.has("discovery-off: discovery stopped") || !log.has("reconcile: 0 enabled, 0 disabled on swap; discovery off") {
		t.Fatalf("at start: %q", log.l)
	}
	if row, _ := h.Row("discovery"); row.Status != "disabled" {
		t.Fatalf("discovery %s after the reconcile, want disabled", row.Status)
	}

	admin := walletOf(t, strings.Repeat("0f", 32))
	other := walletOf(t, strings.Repeat("0d", 32))
	if st, err := request(t, h, other, "swap", "/amm/configure", map[string]any{"fn": "defaults", "args": map[string]any{"market": map[string]any{"minCommissionBps": int64(9)}}}); st != 403 {
		t.Fatalf("a stranger's /amm/configure: %d %v, want 403", st, err)
	}
	if _, err := x.RootRequest("swap", "/amm/configure", map[string]any{"fn": "defaults", "args": map[string]any{}}); err == nil {
		t.Fatal("the host's key passed /amm/configure (root passes only a row naming root)")
	} else if r := (*door.Refused)(nil); !errors.As(err, &r) || r.Answer.Status != 403 || r.Answer.Code != "ERR_FORBIDDEN" {
		t.Fatalf("the host's key at /amm/configure: %v, want refused 403 ERR_FORBIDDEN", err)
	}
	if st, err := request(t, h, admin, "swap", "/amm/claim", map[string]any{"fn": "claim"}); st != 200 || err != nil {
		t.Fatalf("the admin's claim: %d %v", st, err)
	}
	idle()
	want := admin.IdentityKey()
	if a, _ := x.Holders("swap", exchange.AdminRole); strings.Join(a, ",") != want {
		t.Fatalf("amm.admin on swap %v, want [%s] (%q)", a, want, log.l)
	}
	if r, _ := x.Holders("swap", "root"); strings.Join(r, ",") != identity {
		t.Fatalf("root on swap %v, want [the host's key]", r)
	}
	if !log.has("claimed: amm.admin on swap granted to " + want) {
		t.Fatalf("no grant line: %q", log.l)
	}
	if st, _ := request(t, h, other, "swap", "/amm/claim", map[string]any{"fn": "claim"}); st != 409 {
		t.Fatalf("a second claim: %d, want 409", st)
	}
	idle()
	if a, _ := x.Holders("swap", exchange.AdminRole); strings.Join(a, ",") != want {
		t.Fatalf("amm.admin after the second claim %v", a)
	}
	if st, err := request(t, h, admin, "swap", "/amm/configure", map[string]any{"fn": "defaults", "args": map[string]any{"market": map[string]any{"minCommissionBps": int64(2)}}}); st != 200 || err != nil {
		t.Fatalf("the admin's /amm/configure: %d %v", st, err)
	}
	x.Reconcile()
	idle()
	if !log.has("claimed: " + want[:8] + "… holds amm.admin on swap already") || log.count("granted to") != 1 {
		t.Fatalf("the reconcile with the grant held: %q", log.l)
	}
	if _, err := ops("idle", map[string]any{"op": "idle", "x": 1}); err == nil || err.Error() != "idle: no field x" {
		t.Fatalf("idle with a field: %v", err)
	}
	if _, err := ops("folds-ensure", map[string]any{"op": "folds-ensure"}); !errors.Is(err, control.ErrUnknownOp) {
		t.Fatalf("an op not in this build: %v", err)
	}
}
