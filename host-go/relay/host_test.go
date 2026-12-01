package relay_test

// The relay on composed Go hosts (skein's compose, the embedded images): a token instance driven into existence through
// skein's host directly (CreateInstance from the token image, StartInstance with its topics — what the exchange's
// enable does after the deploy, OX2's; no deploy here, so no pool and no funding the validator takes), the relay as the
// host's AppRead (cmd/open-exchange's composition), the page's POST /@<token>/amm/swap over the router's HTTP port.
//
//	local:  the validator on this node — the request through the host's own handler to the token instance's real
//	        validator row (its check refuses the funding: 400 ERR_BEEF → unreachable with the validator's host's
//	        reason), the commission rule against the instance's own wallet, the outcome read row, a token not here.
//	remote: the validator on ANOTHER node over a direct libp2p connection (real HTTP on /http/1.1): the request's bytes
//	        as the TypeScript relay's; a request dropped before it was sent → the outcome read (404) → sent once more;
//	        an answer dropped after → the read → sent once more; the validator's host stopped → unreachable at once,
//	        never fatal.

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/shruggr/skein/host-go/compose"
	"github.com/shruggr/skein/host-go/front"
	"github.com/shruggr/skein/host-go/host"
	"github.com/shruggr/skein/host-go/keys"

	"github.com/shruggr/open-exchange/host-go/embedded"
	"github.com/shruggr/open-exchange/host-go/relay"
)

// B is the token instance (the relay vectors' token).
const B = "abababababababababababababababababababababababababababababababab_0"

type node struct {
	h        *compose.Host
	identity string
	url      string
	logs     *logs
	stop     func()
}

type logs struct {
	mu sync.Mutex
	l  []string
}

func (s *logs) add(l string) { s.mu.Lock(); s.l = append(s.l, l); s.mu.Unlock() }
func (s *logs) has(sub string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, l := range s.l {
		if strings.Contains(l, sub) {
			return true
		}
	}
	return false
}

// open: a composed host on loopback (SQLite, regtest, no Arcade, libp2p on 127.0.0.1 with no discovery), the relay as
// its AppRead, B created from the embedded token image and started with its topics.
func open(t *testing.T, key string, wrap func(http.RoundTripper) http.RoundTripper) *node {
	t.Helper()
	home := t.TempDir()
	if err := os.WriteFile(filepath.Join(home, "key"), []byte(key+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	vars := map[string]string{
		"SKEIN_HOME": home, "SKEIN_KEY_FILE": filepath.Join(home, "key"), "SKEIN_STORE_SQLITE": filepath.Join(home, "store.sqlite"),
		"SKEIN_NETWORK": "regtest", "SKEIN_ROUTER_PORT": "0", "SKEIN_ARC_URL": "off", "SKEIN_TERANODE": "off",
		"SKEIN_LIBP2P": "on", "SKEIN_LIBP2P_LISTEN": "/ip4/127.0.0.1/tcp/0", "SKEIN_LIBP2P_BOOTSTRAP": "off", "SKEIN_LIBP2P_DHT": "off",
		"SKEIN_LIBP2P_UPNP": "off", "SKEIN_LIBP2P_MDNS": "off",
	}
	cfg, _, err := compose.FromVars(vars)
	if err != nil {
		t.Fatal(err)
	}
	n := &node{logs: &logs{}}
	var rl *relay.Relay
	cfg.Images = embedded.Resolver()
	cfg.Wrap = wrap
	cfg.Log = func(source, line string) { n.logs.add("[" + source + "] " + line) }
	cfg.AppRead = func(ctx context.Context, handle, route string, u *front.URL, req front.Request) (*front.Response, error) {
		return rl.Route(ctx, handle, route, u, req)
	}
	h, err := compose.Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	rl = relay.New(relay.Compose{H: h}, func(l string) { n.logs.add("[open-exchange] " + l) })
	if err := h.Serve(context.Background()); err != nil {
		h.Close()
		t.Fatal(err)
	}
	var once sync.Once
	n.stop = func() { once.Do(func() { h.Close() }) }
	t.Cleanup(n.stop)
	k, _ := ec.PrivateKeyFromHex(key)
	n.h, n.identity = h, keys.OneKey(k).Wallet("", nil).IdentityKey()
	n.url = "http://127.0.0.1:" + itoa(h.Port())
	topics := []string{"tm_color_" + B, "ls_color_" + B, "ls_amm_" + B}
	// libp2p on by the host's setting: with no deploy its apps subscribe no topic yet (the default rule would give no node).
	no, yes := false, true
	if _, _, _, err := h.CreateInstance(B, n.identity, host.CreateOptions{Image: "token", Owned: true, Publish: &no, Topics: topics, Libp2p: &yes}); err != nil {
		t.Fatalf("create %s: %v", B, err)
	}
	if _, err := h.StartInstance(B, topics); err != nil {
		t.Fatalf("start %s: %v", B, err)
	}
	if _, err := h.Hydrate(B); err != nil {
		t.Fatalf("hydrate %s: %v", B, err)
	}
	return n
}

func itoa(i int) string { return strconv.Itoa(i) }

func base64Std(s string) ([]byte, error) {
	return base64.RawStdEncoding.DecodeString(strings.TrimRight(s, "="))
}

// scenarioBody: a relay vector scenario's request body, its peerId set to peer.
func scenarioBody(t *testing.T, name, peer string) ([]byte, map[string]any) {
	t.Helper()
	b, err := os.ReadFile("../testdata/relay-vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v struct {
		Relay []struct {
			Name, Body string
			Sent       []struct {
				Method, Path string
				Headers      map[string]string
				Body         string
			}
		}
	}
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	for _, s := range v.Relay {
		if strings.HasPrefix(s.Name, name+" ") {
			raw, _ := hex.DecodeString(s.Body)
			var m map[string]any
			if err := json.Unmarshal(raw, &m); err != nil {
				t.Fatal(err)
			}
			m["peerId"] = peer
			out, _ := json.Marshal(m)
			sent := map[string]any{}
			if len(s.Sent) > 0 {
				sent["body"] = s.Sent[len(s.Sent)-1].Body
			}
			return out, sent
		}
	}
	t.Fatalf("no scenario %s", name)
	return nil, nil
}

// swapVia: the page's POST /@B/amm/swap at n → status and JSON answer.
func swapVia(t *testing.T, n *node, body []byte) (int, map[string]any) {
	t.Helper()
	res, err := http.Post(n.url+"/@"+B+"/amm/swap", "application/json", strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatalf("%d %s", res.StatusCode, b)
	}
	return res.StatusCode, m
}

func TestComposedLocal(t *testing.T) {
	n := open(t, strings.Repeat("6a", 32), nil)
	me := n.h.P2P.PeerID(B)

	// The validator on this node: the request through the host's own handler to B's validator row, whose check
	// refuses the funding (a raw transaction, not a BEEF): the page told unreachable with the validator's host's reason.
	body, _ := scenarioBody(t, "T1", me)
	st, a := swapVia(t, n, body)
	d, _ := a["detail"].(string)
	if st != 200 || a["ok"] != false || a["reason"] != "unreachable" || !strings.HasPrefix(d, "the validator's host: 400 ERR_BEEF") {
		t.Fatalf("local: %d %v", st, a)
	}
	if !n.logs.has("[open-exchange] " + B + ": swap on " + strings.Repeat("22", 32) + "_0 to " + me + ": the validator's host: 400 ERR_BEEF") {
		t.Errorf("the relay's line: %q", n.logs.l)
	}

	// The commission rule against B's own wallet: paid to another key → refused by the host, nothing relayed.
	body, _ = scenarioBody(t, "C1", me)
	_, a = swapVia(t, n, body)
	row, _ := n.h.Row(B)
	ours, err := relay.CommissionPkhFor(*row.Identity, strings.Repeat("22", 32)+"_0")
	if err != nil {
		t.Fatal(err)
	}
	if a["reason"] != "commission_missing" || a["detail"] != "the commission pays 0101010101010101010101010101010101010101, not "+hex.EncodeToString(ours) {
		t.Errorf("commission: %v", a)
	}

	// The validator's outcome read (the id the relay reads by): unknown here.
	swapRaw := swapOf(t, body)
	res, err := http.Get(n.url + "/@" + B + relay.OutcomePath + "?swap=" + relay.SwapIDHex(swapRaw))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 404 {
		t.Errorf("outcome read: %d", res.StatusCode)
	}

	// A token not on this exchange.
	res, err = http.Post(n.url+"/@"+strings.Repeat("ac", 32)+"_0/amm/swap", "application/json", strings.NewReader(string(body)))
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if res.StatusCode != 404 || !strings.Contains(string(b), "ERR_NOT_FOUND") {
		t.Errorf("no such token: %d %s", res.StatusCode, b)
	}
	// Any other method at the route is not the relay's (forwarded to the instance).
	req, _ := http.NewRequest("GET", n.url+"/@"+B+"/amm/swap", nil)
	if res, err := http.DefaultClient.Do(req); err == nil {
		res.Body.Close()
		if res.StatusCode == 200 {
			t.Errorf("GET /amm/swap answered 200")
		}
	}
}

func swapOf(t *testing.T, body []byte) []byte {
	var m map[string]any
	_ = json.Unmarshal(body, &m)
	s := m["swap"].(map[string]any)["/"].(map[string]any)["bytes"].(string)
	b, err := base64Std(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
