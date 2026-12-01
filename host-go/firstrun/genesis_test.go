package firstrun

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/shruggr/skein/host-go/cbor"
	"github.com/shruggr/skein/host-go/hostdb"
	"github.com/shruggr/skein/host-go/index"
	"github.com/shruggr/skein/host-go/machine"
	"github.com/shruggr/skein/host-go/store"
)

type genesisVectors struct {
	ClockMs   int64    `json:"clockMs"`
	Key       string   `json:"key"`
	Made      []string `json:"made"`
	Instances map[string]struct {
		Identity      string  `json:"identity"`
		Tree          string  `json:"tree"`
		Status        string  `json:"status"`
		Topics        *string `json:"topics"`
		GenesisEntry  string  `json:"genesisEntry"`
		GenesisRecord string  `json:"genesisRecord"`
	} `json:"instances"`
}

// TestGenesisEqualsTypeScript is milestone G5a's equality (plan-go-host-g3-g5.md G5(e)): on the same key file and
// a pinned clock, the Go first run makes swap and discovery from the EMBEDDED images with the same host.db rows
// (identity, tree, status, topics) and the same genesis — the log's first entry and the genesis record — CID for
// CID, as the TypeScript host's firstRun over the image directories (testdata/genesis.json, made by
// fixtures/genesis-vectors.ts). Exact: nothing is normalised.
func TestGenesisEqualsTypeScript(t *testing.T) {
	b, err := os.ReadFile("../testdata/genesis.json")
	if err != nil {
		t.Fatalf("testdata/genesis.json (node … host-go/fixtures/genesis-vectors.ts): %v", err)
	}
	var v genesisVectors
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	home := t.TempDir()
	if err := os.WriteFile(filepath.Join(home, "key"), []byte(v.Key+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, "host.env"), []byte(strings.Join([]string{
		"SKEIN_KEY_FILE=" + filepath.Join(home, "key"), "SKEIN_STORE_SQLITE=" + filepath.Join(home, "store.sqlite"),
		"SKEIN_ROOT_INSTANCE=swap", "SKEIN_NETWORK=regtest", "SKEIN_ROUTER_PORT=0", "SKEIN_ARC_URL=off",
		"SKEIN_LIBP2P_LISTEN=/ip4/127.0.0.1/tcp/0", "SKEIN_LIBP2P_BOOTSTRAP=off", "SKEIN_LIBP2P_DHT=off",
		"SKEIN_LIBP2P_UPNP=off", "",
	}, "\n")), 0o600); err != nil {
		t.Fatal(err)
	}
	var out []string
	r, err := Run(Env{Vars: map[string]string{"SKEIN_HOME": home}, Out: func(l string) { out = append(out, l) }, Err: func(l string) { out = append(out, "ERR "+l) }},
		Options{Now: func() machine.Stamp { return machine.MsStamp(v.ClockMs) }})
	if err != nil || r.Failed {
		t.Fatalf("the first run: %v %+v\n%s", err, r, strings.Join(out, "\n"))
	}
	if strings.Join(r.Made, "|") != strings.Join(v.Made, "|") {
		t.Errorf("made %q, the TypeScript host's %q", r.Made, v.Made)
	}
	db, err := hostdb.Open(filepath.Join(home, "host.db"), true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	eng, err := store.Open("sqlite:" + filepath.Join(home, "store.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	for _, h := range []string{"swap", "discovery"} {
		want := v.Instances[h]
		row, ok, err := db.Get(h)
		if err != nil || !ok {
			t.Fatalf("%s: no row (%v)", h, err)
		}
		str := func(p *string) string {
			if p == nil {
				return "<null>"
			}
			return *p
		}
		topics := "<null>"
		if want.Topics != nil {
			topics = *want.Topics
		}
		if str(row.Identity) != want.Identity || str(row.Tree) != want.Tree || row.Status != want.Status || str(row.Topics) != topics {
			t.Errorf("%s: row identity %s tree %s status %s topics %s; the TypeScript host's %s %s %s %s",
				h, str(row.Identity), str(row.Tree), row.Status, str(row.Topics), want.Identity, want.Tree, want.Status, topics)
		}
		set, err := eng.Set(h, true)
		if err != nil {
			t.Fatal(err)
		}
		log, err := index.Open(set).Log()
		if err != nil || len(log) == 0 || log[0].N != 0 {
			t.Fatalf("%s: the log: %v (%d entries)", h, err, len(log))
		}
		entry, ok, err := set.Get(log[0].CID)
		if err != nil || !ok {
			t.Fatalf("%s: the genesis entry %s: %v", h, cbor.CID(log[0].CID), err)
		}
		e, err := cbor.Decode(entry)
		if err != nil {
			t.Fatal(err)
		}
		rec, _ := e.(map[string]any)["genesis"].(cbor.CID)
		if got := cbor.CID(log[0].CID).String(); got != want.GenesisEntry {
			t.Errorf("%s: genesis entry %s, the TypeScript host's %s", h, got, want.GenesisEntry)
		}
		if got := rec.String(); got != want.GenesisRecord {
			t.Errorf("%s: genesis record %s, the TypeScript host's %s", h, got, want.GenesisRecord)
		}
		t.Logf("%s: genesis entry %s · record %s · tree %s — equal to the TypeScript host's", h, want.GenesisEntry, want.GenesisRecord, want.Tree)
	}
}
