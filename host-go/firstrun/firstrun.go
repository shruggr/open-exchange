// Package firstrun is what a new Open Exchange home lacks, made before the host serves (host/cli.ts firstRun,
// :187-260; what `setup` did until 0.6.0): host.env and the one key when absent (never overwritten), then — only
// when swap or discovery is missing — a short host of its own (compose.Open, not Serve: nothing listens, no header
// source) that makes them from the EMBEDDED images, owned by the host's key, registers discovery's names by root's
// requests, and closes. A no-op where everything exists. The lines and exit codes are the TypeScript host's.
package firstrun

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/shruggr/skein/host-go/compose"
	"github.com/shruggr/skein/host-go/control"
	"github.com/shruggr/skein/host-go/host"
	"github.com/shruggr/skein/host-go/hostdb"
	"github.com/shruggr/skein/host-go/keys"
	"github.com/shruggr/skein/host-go/machine"
	"github.com/shruggr/skein/host-go/wallet"

	"github.com/shruggr/open-exchange/host-go/embedded"
	"github.com/shruggr/open-exchange/host-go/exchange"
)

// Network is the exchange's network for now (cli.ts NETWORK): written into a new host.env unless SKEIN_NETWORK is
// in the environment at the first run.
const Network = "test"

// discovery's register rows (cli.ts DISCOVERY_REGISTER, DISCOVERY_REGISTER_LOOKUP).
const (
	DiscoveryRegister       = "/1color/register"
	DiscoveryRegisterLookup = "/1color/registerLookup"
)

// Env is what the first run reads and where it writes (cli.ts Env): the variables, stdout's lines, stderr's.
type Env struct {
	Vars     map[string]string
	Out, Err func(line string)
}

// Options are a caller's beside the settings (tests: a pinned clock and stream; the short host's log).
type Options struct {
	Now  func() machine.Stamp
	Rand io.Reader
	Log  func(source, line string)
}

// Result is cli.ts FirstRun: what was made; Failed when the run said why it failed.
type Result struct {
	Made   []string
	Failed bool
}

// DefaultHostEnv is cli.ts defaultHostEnv: the host.env a new Open Exchange starts from.
func DefaultHostEnv(home, network string) string {
	return strings.Join([]string{
		"# Open Exchange host settings, made on the first run. Every SKEIN_* line; the environment wins.",
		"SKEIN_KEY_FILE=" + filepath.Join(home, "key"),
		"SKEIN_STORE_SQLITE=" + filepath.Join(home, "store.sqlite"),
		"SKEIN_ROOT_INSTANCE=" + exchange.Swap,
		"# Testnet until mainnet has a hosted exchange to bootstrap from.",
		"SKEIN_NETWORK=" + network,
		"",
	}, "\n")
}

// HostKey is cli.ts hostKey: one-key mode only (its identity owns every instance; its wallet signs root's requests).
func HostKey(vars map[string]string, rnd io.Reader) (string, *wallet.Wallet, *keys.Signer, error) {
	if vars["SKEIN_KEY"] == "" && vars["SKEIN_KEY_FILE"] == "" {
		return "", nil, nil, errors.New("Open Exchange runs one key: set SKEIN_KEY_FILE in host.env (the first run writes it into a new host.env)")
	}
	s, err := keys.FromVars(vars, compose.Home(vars), nil)
	if err != nil {
		return "", nil, nil, err
	}
	w := s.Wallet("", rnd)
	return w.IdentityKey(), w, s, nil
}

func exists(p string) bool {
	_, err := os.Stat(p)
	return err == nil
}

// Run is cli.ts firstRun. An error is one the TypeScript host throws (its caller says `open-exchange: <it>`, exit
// 1); a failure said here is Result.Failed.
func Run(given Env, o Options) (Result, error) {
	var r Result
	home, err := filepath.Abs(compose.Home(given.Vars))
	if err != nil {
		return r, err
	}
	if err := os.MkdirAll(home, 0o777); err != nil {
		return r, err
	}
	envFile := filepath.Join(home, compose.HostEnv)
	if !exists(envFile) {
		network := given.Vars["SKEIN_NETWORK"]
		if network == "" {
			network = Network
		}
		if err := os.WriteFile(envFile, []byte(DefaultHostEnv(home, network)), 0o600); err != nil {
			return r, err
		}
		r.Made = append(r.Made, fmt.Sprintf("settings %s (network %s)", envFile, network))
	}
	vars := compose.WithHostEnv(given.Vars)
	if keyFile := vars["SKEIN_KEY_FILE"]; keyFile != "" && !exists(keyFile) {
		b := make([]byte, 32)
		if _, err := io.ReadFull(rand.Reader, b); err != nil {
			return r, err
		}
		if err := os.WriteFile(keyFile, []byte(hex.EncodeToString(b)+"\n"), 0o600); err != nil {
			return r, err
		}
		if err := os.Chmod(keyFile, 0o600); err != nil {
			return r, err
		}
		r.Made = append(r.Made, "the host's key "+keyFile+" (mode 0600)")
	}
	identity, hostWallet, _, err := HostKey(vars, o.Rand)
	if err != nil {
		return r, err
	}
	say := func(l string) { given.Out("open-exchange: " + l) }
	{
		db, err := hostdb.Open(filepath.Join(home, "host.db"), false)
		if err != nil {
			return r, err
		}
		_, hasSwap, err1 := db.Get(exchange.Swap)
		_, hasDisc, err2 := db.Get(exchange.Discovery)
		db.Close()
		if err := errors.Join(err1, err2); err != nil {
			return r, err
		}
		if hasSwap && hasDisc {
			for _, m := range r.Made {
				say("made " + m)
			}
			return r, nil
		}
	}
	say("first run in " + home + ": making the exchange (the host's key " + identity + ")")
	for _, m := range r.Made {
		say("made " + m)
	}
	sock := filepath.Join(home, control.Socket)
	if exists(sock) && alive(sock) {
		given.Err("open-exchange: a host is running in this SKEIN_HOME (its control socket answers): stop it first")
		r.Failed = true
		return r, nil
	}
	if err := r.make(given, vars, identity, hostWallet, o, say); err != nil {
		given.Err("open-exchange: the first run: " + err.Error())
		r.Failed = true
	}
	return r, nil
}

// alive: a host answers on the control socket (cli.ts: any answer to a line within 5 s; none, or no socket: not).
func alive(sock string) bool {
	_, _, _, err := control.Request(sock, "", []byte{}, 5*time.Second)
	return err == nil || (!errors.Is(err, control.ErrNoRouter) && !strings.Contains(err.Error(), ": no answer in "))
}

// make is the short host's part of cli.ts firstRun (:221-258): swap and discovery from the embedded images, born
// owned by the host's key; discovery's tm_color and ls_color registered by root's requests.
func (r *Result) make(given Env, vars map[string]string, identity string, hostWallet *wallet.Wallet, o Options, say func(string)) error {
	short := map[string]string{}
	for k, v := range vars {
		short[k] = v
	}
	// The headers tracker stays off here: this host only makes instances; the run after it syncs the chain.
	short["SKEIN_TERANODE"] = "off"
	cfg, notes, err := compose.FromVars(short)
	if err != nil {
		return err
	}
	for _, n := range notes {
		if strings.Contains(n, "Arcade callback token made") {
			given.Out(n)
		}
	}
	cfg.Images = embedded.Resolver()
	cfg.Now, cfg.Rand, cfg.Log = o.Now, o.Rand, o.Log
	h, err := compose.Open(cfg)
	if err != nil {
		return err
	}
	defer h.Close()
	ctx := context.Background()
	ex := exchange.New(exchange.Options{Host: h, HostKey: identity, HostWallet: hostWallet, Rand: cfg.Rand})
	// swap: the Settings and Swap pages, the admin's decisions (image swap), born owned by the host's key (0.5.0):
	// the host can always update its pages; the first wallet to claim it (the app's row /amm/claim) is granted amm.admin.
	if _, ok := h.Row(exchange.Swap); !ok {
		if _, _, _, err := h.CreateInstance(exchange.Swap, identity, host.CreateOptions{Image: "swap", Owned: true}); err != nil {
			return err
		}
		r.Made = append(r.Made, exchange.Swap+" (the pages; owned by the host's key, unclaimed)")
		if err := h.Settled(ctx); err != nil {
			return err
		}
	}
	// discovery: the 1Color discovery topic (image discovery), born owned, routed by tm_color and ls_color.
	if _, ok := h.Row(exchange.Discovery); !ok {
		if _, _, _, err := h.CreateInstance(exchange.Discovery, identity, host.CreateOptions{Image: "discovery", Owned: true, Topics: exchange.DiscoveryTopics}); err != nil {
			return err
		}
		r.Made = append(r.Made, exchange.Discovery+" (owned by the host's key)")
	}
	if row, _ := h.Row(exchange.Discovery); row.Status == "enabled" {
		read := func(p string) ([]string, error) {
			a, err := ex.Dispatch("GET", "/@"+exchange.Discovery+"/1color/"+p)
			if err != nil || a.Status != 200 {
				return nil, err
			}
			return objectKeys(a.Body)
		}
		tm, err := read("listTopicManagers")
		if err != nil {
			return err
		}
		if !has(tm, "tm_color") {
			if _, err := ex.RootRequest(exchange.Discovery, DiscoveryRegister, map[string]any{"topic": "tm_color", "program": "color-topic"}); err != nil {
				return err
			}
		}
		if err := h.Settled(ctx); err != nil {
			return err
		}
		ls, err := read("listLookupServiceProviders")
		if err != nil {
			return err
		}
		if !has(ls, "ls_color") {
			if _, err := ex.RootRequest(exchange.Discovery, DiscoveryRegisterLookup, map[string]any{"service": "ls_color", "program": "color-lookup", "topics": []any{"tm_color"}}); err != nil {
				return err
			}
		}
		if err := h.Settled(ctx); err != nil {
			return err
		}
		if tm, err = read("listTopicManagers"); err != nil {
			return err
		}
		if ls, err = read("listLookupServiceProviders"); err != nil {
			return err
		}
		names := strings.Join(append(tm, ls...), " and ")
		if names == "" {
			names = "nothing"
		}
		r.Made = append(r.Made, exchange.Discovery+"'s "+names+" registered")
	}
	var shown []string
	for _, m := range r.Made {
		if !strings.HasPrefix(m, "settings") && !strings.HasPrefix(m, "the host's key") {
			shown = append(shown, m)
		}
	}
	say("made " + strings.Join(shown, ", "))
	return nil
}

func has(xs []string, x string) bool {
	for _, y := range xs {
		if y == x {
			return true
		}
	}
	return false
}

// objectKeys: a JSON object's keys in the order JavaScript's Object.keys gives them (integer-like keys first,
// ascending; then the rest in their order); not an object → none (cli.ts read: {}).
func objectKeys(body []byte) ([]string, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	t, err := dec.Token()
	if err != nil {
		return nil, nil
	}
	if d, ok := t.(json.Delim); !ok || d != '{' {
		return nil, nil
	}
	var ints, rest []string
	seen := map[string]bool{}
	for dec.More() {
		t, err := dec.Token()
		if err != nil {
			return nil, err
		}
		k, _ := t.(string)
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return nil, err
		}
		if seen[k] {
			continue
		}
		seen[k] = true
		if isIndex(k) {
			ints = append(ints, k)
		} else {
			rest = append(rest, k)
		}
	}
	sortIndexes(ints)
	return append(ints, rest...), nil
}

func isIndex(k string) bool {
	if k == "" || len(k) > 10 || (len(k) > 1 && k[0] == '0') {
		return false
	}
	var n uint64
	for _, c := range k {
		if c < '0' || c > '9' {
			return false
		}
		n = n*10 + uint64(c-'0')
	}
	return n < 1<<32-1
}

func sortIndexes(xs []string) {
	for i := 1; i < len(xs); i++ {
		for j := i; j > 0 && (len(xs[j]) < len(xs[j-1]) || (len(xs[j]) == len(xs[j-1]) && xs[j] < xs[j-1])); j-- {
			xs[j], xs[j-1] = xs[j-1], xs[j]
		}
	}
}
