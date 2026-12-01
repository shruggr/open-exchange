package analytics_test

// The analytics store: created (the TypeScript schema and PRAGMAs), resumed after a stop, and after a KILL — the crash
// rule (David: "if we lose any data, it is the last operation which updates our logs, so we are not pointing to data
// which didn't get saved"): a process taking events is killed (SIGKILL) at random moments; each time the reopened file
// is whole (integrity_check ok), its head is the place of the last event whose rows it holds (rows and head committed
// together: never a head past an unsaved row, never a row past the head), and the following resumes after the head and
// ends equal, row for row, to a store that was never killed. Reopening reads nothing in proportion to the store (no
// rebuild): Open makes the tables if absent and returns.

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	skevents "github.com/shruggr/skein/host-go/events"
	"github.com/shruggr/skein/host-go/index"

	"github.com/shruggr/open-exchange/host-go/analytics"
	"github.com/shruggr/open-exchange/host-go/events"
	"github.com/shruggr/open-exchange/host-go/folds"
)

var TOKEN = strings.Repeat("ee", 32) + "_0"

const thread = "bafyreigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi"

// sequence: n events of one token — a deploy, then swaps, every seventh a revert of the one before, every 13th not a hop.
func sequence(n int) []skevents.Delivered {
	out := make([]skevents.Delivered, 0, n)
	tx := func(i int) string { return fmt.Sprintf("%064x", i) }
	pool := tx(0) + "_0"
	for i := 0; i < n; i++ {
		var rec *events.Obj
		switch {
		case i == 0:
			rec = events.O("type", "deploy", "txid", tx(0), "tokenId", TOKEN, "poolId", pool, "outpoint", tx(0)+"_0", "bsvReserve", 1e6, "tokenReserve", 2e6, "at", float64(1_793_000_000_000), "swaps", 0.0)
		case i%13 == 0:
			rec = events.O("type", "note", "n", float64(i))
		case i%7 == 0:
			rec = events.O("type", "revert", "txid", tx(i-1), "tokenId", TOKEN, "poolId", pool, "outpoint", tx(i-2)+"_0", "at", float64(1_793_000_000_000+i*1000))
		default:
			side := "buy"
			if i%2 == 0 {
				side = "sell"
			}
			rec = events.O("type", "swap", "txid", tx(i), "tokenId", TOKEN, "poolId", pool, "outpoint", tx(i)+"_0", "bsvReserve", float64(1e6+i), "tokenReserve", float64(2e6-i),
				"side", side, "amountIn", float64(100+i), "amountOut", float64(50+i), "feeLp", float64(i%5), "at", float64(1_793_000_000_000+i*1000), "swaps", float64(i))
		}
		out = append(out, skevents.Delivered{ID: fmt.Sprintf("%d.%d.%s", 1+i/3, i%3, thread), Event: folds.HopEvent, Data: events.Stringify(rec)})
	}
	return out
}

type index_ struct{ evs []skevents.Delivered }

func (x *index_) Read(string, index.EventsQuery) ([]skevents.Delivered, error) { return nil, nil }
func (x *index_) Subscribe(_ string, q index.EventsQuery, send func(skevents.Delivered), _ func()) (func(), error) {
	for _, d := range x.evs {
		p, _ := skevents.PlaceOf(d.ID)
		if q.After == nil || p.S > q.After.S || (p.S == q.After.S && p.I > q.After.I) {
			send(d)
		}
	}
	return func() {}, nil
}

// TestMain: as a child (OX4_TAKE=<file>), take the sequence's events one by one into the store at file, forever
// (from its head each round), until killed.
func TestMain(m *testing.M) {
	if file := os.Getenv("OX4_TAKE"); file != "" {
		evs := sequence(400)
		a, err := analytics.Open(file)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		fmt.Println("open")
		head, has, _ := a.Head(TOKEN)
		start := 0
		if has {
			for i, d := range evs {
				if d.ID == head {
					start = i + 1
				}
			}
		}
		for _, d := range evs[start:] {
			rec, _ := events.RecordOf(d)
			if _, err := a.Take(TOKEN, rec, d.ID); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(2)
			}
		}
		fmt.Println("done")
		select {}
	}
	os.Exit(m.Run())
}

func dump(t *testing.T, file string) string {
	t.Helper()
	db, err := sql.Open("sqlite3", "file:"+file+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var b strings.Builder
	for _, q := range []string{
		"SELECT token_id, s, i, place, kind, txid, pool_id, outpoint, at, side, row FROM hops ORDER BY token_id, s, i",
		"SELECT token_id, pool_id, place, kind, outpoint, row FROM pools_now ORDER BY token_id, pool_id",
		"SELECT token_id, place FROM heads ORDER BY token_id",
	} {
		rows, err := db.Query(q)
		if err != nil {
			t.Fatal(err)
		}
		cols, _ := rows.Columns()
		for rows.Next() {
			vals := make([]any, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			rows.Scan(ptrs...)
			j, _ := json.Marshal(vals)
			b.Write(j)
			b.WriteByte('\n')
		}
		rows.Close()
		b.WriteString("--\n")
	}
	return b.String()
}

func TestCreatedWithTheTypeScriptSchemaAndPragmas(t *testing.T) {
	file := filepath.Join(t.TempDir(), "home", analytics.File)
	a, err := analytics.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	var mode string
	var sync, busy int
	a.DB().QueryRow("PRAGMA journal_mode").Scan(&mode)
	a.DB().QueryRow("PRAGMA synchronous").Scan(&sync)
	a.DB().QueryRow("PRAGMA busy_timeout").Scan(&busy)
	if mode != "wal" || sync != 1 || busy != 60000 {
		t.Errorf("journal_mode %s, synchronous %d, busy_timeout %d", mode, sync, busy)
	}
	rows, _ := a.DB().Query("SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY name")
	var got []string
	for rows.Next() {
		var typ, name, sq string
		rows.Scan(&typ, &name, &sq)
		got = append(got, typ+" "+name)
	}
	rows.Close()
	want := "table heads,table hops,index hops_at,index hops_outpoint,index hops_pool,index hops_pool_at,index hops_txid,table pools_now"
	if strings.Join(got, ",") != want {
		t.Errorf("schema: %s", strings.Join(got, ","))
	}
}

func TestResumedAfterAStop(t *testing.T) {
	file := filepath.Join(t.TempDir(), analytics.File)
	evs := sequence(120)
	a, _ := analytics.Open(file)
	if err := folds.New(&index_{evs[:70]}, func(string) {}, a).Ensure(TOKEN); err != nil {
		t.Fatal(err)
	}
	a.Close()
	a, _ = analytics.Open(file)
	var said []string
	if err := folds.New(&index_{evs}, func(l string) { said = append(said, l) }, a).Ensure(TOKEN); err != nil {
		t.Fatal(err)
	}
	a.Close()
	if len(said) != 1 || !strings.HasPrefix(said[0], TOKEN+": 50 events caught up after "+evs[69].ID) {
		t.Errorf("said %q", said)
	}
	ref := filepath.Join(t.TempDir(), analytics.File)
	b, _ := analytics.Open(ref)
	folds.New(&index_{evs}, func(string) {}, b).Ensure(TOKEN)
	b.Close()
	if dump(t, file) != dump(t, ref) {
		t.Error("the resumed store differs from one never stopped")
	}
}

func TestKilledMidTakeNeverPointsPastUnsavedRows(t *testing.T) {
	evs := sequence(400)
	ref := filepath.Join(t.TempDir(), analytics.File)
	b, _ := analytics.Open(ref)
	folds.New(&index_{evs}, func(string) {}, b).Ensure(TOKEN)
	b.Close()
	want := dump(t, ref)
	rng := rand.New(rand.NewSource(1))
	kills, mid := 0, 0
	for round := 0; round < 20; round++ {
		file := filepath.Join(t.TempDir(), analytics.File)
		// Several kills on the same file, each mid-way through its takes.
		for k := 0; k < 3; k++ {
			cmd := exec.Command(os.Args[0], "-test.run=^$")
			cmd.Env = append(os.Environ(), "OX4_TAKE="+file)
			out, _ := cmd.StdoutPipe()
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 5)
			out.Read(buf) // "open\n": the store is open, the takes begin
			time.Sleep(time.Duration(rng.Intn(25000)) * time.Microsecond)
			cmd.Process.Signal(syscall.SIGKILL)
			cmd.Wait()
			kills++
			a, err := analytics.Open(file)
			if err != nil {
				t.Fatalf("round %d kill %d: reopen: %v", round, k, err)
			}
			var ok string
			a.DB().QueryRow("PRAGMA integrity_check").Scan(&ok)
			head, has, _ := a.Head(TOKEN)
			a.Close()
			if ok != "ok" {
				t.Fatalf("round %d kill %d: integrity_check %s", round, k, ok)
			}
			// The rows held are exactly those of the events up to the head: a store that took evs[:head] equals it.
			n := 0
			if has {
				for i, d := range evs {
					if d.ID == head {
						n = i + 1
					}
				}
				if n == 0 {
					t.Fatalf("round %d kill %d: head %s is no event's", round, k, head)
				}
			}
			if n > 0 && n < len(evs) {
				mid++
			}
			prefix := filepath.Join(t.TempDir(), analytics.File)
			p, _ := analytics.Open(prefix)
			folds.New(&index_{evs[:n]}, func(string) {}, p).Ensure(TOKEN)
			p.Close()
			if n > 0 && dump(t, file) != dump(t, prefix) {
				t.Fatalf("round %d kill %d: the rows are not those of the events up to the head %s", round, k, head)
			}
		}
		// Resumed after the kills: the following takes what is after the head and ends equal to the never-killed store.
		a, _ := analytics.Open(file)
		if err := folds.New(&index_{evs}, func(string) {}, a).Ensure(TOKEN); err != nil {
			t.Fatal(err)
		}
		a.Close()
		if got := dump(t, file); got != want {
			t.Fatalf("round %d: resumed after the kills, the store differs from the never-killed one", round)
		}
	}
	if mid == 0 {
		t.Fatalf("no kill landed mid-way (of %d)", kills)
	}
	t.Logf("%d kills (%d mid-way through the events): every reopened store whole, its rows those of the events up to its head; every resume equal to the never-killed store", kills, mid)
}

// TestOpenDoesNotRebuild: opening a store with many rows reads none of them (the time does not grow with the rows).
func TestOpenDoesNotRebuild(t *testing.T) {
	file := filepath.Join(t.TempDir(), analytics.File)
	a, _ := analytics.Open(file)
	folds.New(&index_{sequence(3000)}, func(string) {}, a).Ensure(TOKEN)
	a.Close()
	t0 := time.Now()
	a, err := analytics.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	head, has, _ := a.Head(TOKEN)
	a.Close()
	if !has || time.Since(t0) > 2*time.Second {
		t.Errorf("open + head: %s (%s, %v)", time.Since(t0), head, has)
	}
}
