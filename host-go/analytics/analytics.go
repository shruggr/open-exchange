// Package analytics is the host's analytics store (analytics.ts; David 2026-11-12): the swap data the host derives
// from each token instance's `amm/hop` events, in its OWN SQLite database (`analytics.sqlite` in the host home, beside
// host.db and store.sqlite; one for the whole exchange), relational, read by query. Nothing about swaps is held in
// memory. It is derived data: filled by replaying the events, the last event place taken kept per token instance
// (`heads`), written in the SAME transaction as the rows that event made — so after any stop or crash the head never
// points past a row that was not saved (at most the last events are lost, whole, and taken again from the instance's
// event index after the head). A start opens the file (no rebuild) and each token's following resumes after its head
// (folds.Folds.Ensure); a token with no head (a new file, or one lost) is replayed from place zero.
//
// The SAME schema, PRAGMAs and queries as analytics.ts ([P] plan-go-host-g3-g5.md G5(b): the TypeScript Analytics
// reads the file this writes), over mattn/go-sqlite3 (window functions: /pools/at), one connection (as node:sqlite's
// DatabaseSync: a reader never sees a half-made take). Numbers bound as the TypeScript host binds them (node:sqlite
// binds every JS number as a double).
//
//	hops(token_id, s, i, place, kind, txid, pool_id, outpoint, at, side, row)   one row per STANDING hop (a revert
//	     removes every row whose txid it names); `row` the record as emitted, JSON with its exact integers.
//	pools_now(token_id, pool_id, place, kind, outpoint, row)   each pool's latest hop (its state now); a revert with
//	     no outpoint removes it.
//	heads(token_id, place)   the last event place taken from the instance; written in the same transaction as the rows.
package analytics

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"

	_ "github.com/mattn/go-sqlite3"

	"github.com/shruggr/open-exchange/host-go/events"
	"github.com/shruggr/open-exchange/host-go/folds"
)

// File is the file's name in the host home (ANALYTICS_FILE).
const File = "analytics.sqlite"

// DDL is analytics.ts DDL, as written there.
const DDL = `
CREATE TABLE IF NOT EXISTS hops (
  token_id TEXT NOT NULL, s INTEGER NOT NULL, i INTEGER NOT NULL, place TEXT NOT NULL,
  kind TEXT NOT NULL, txid TEXT NOT NULL, pool_id TEXT NOT NULL, outpoint TEXT, at INTEGER NOT NULL, side TEXT,
  row TEXT NOT NULL,
  PRIMARY KEY (token_id, s, i)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS hops_txid ON hops (token_id, txid);
CREATE INDEX IF NOT EXISTS hops_pool ON hops (token_id, pool_id, s, i);
CREATE INDEX IF NOT EXISTS hops_at ON hops (token_id, at);
CREATE INDEX IF NOT EXISTS hops_outpoint ON hops (token_id, outpoint);
CREATE INDEX IF NOT EXISTS hops_pool_at ON hops (pool_id, at);
CREATE TABLE IF NOT EXISTS pools_now (
  token_id TEXT NOT NULL, pool_id TEXT NOT NULL, place TEXT NOT NULL, kind TEXT NOT NULL, outpoint TEXT, row TEXT NOT NULL,
  PRIMARY KEY (token_id, pool_id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS heads (token_id TEXT PRIMARY KEY, place TEXT NOT NULL) WITHOUT ROWID;
`

const (
	qHead      = "SELECT place FROM heads WHERE token_id = ?"
	qSetHead   = "INSERT INTO heads (token_id, place) VALUES (?, ?) ON CONFLICT (token_id) DO UPDATE SET place = excluded.place"
	qPut       = "INSERT INTO hops (token_id, s, i, place, kind, txid, pool_id, outpoint, at, side, row) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	qDropTx    = "DELETE FROM hops WHERE token_id = ? AND txid = ?"
	qSetNow    = "INSERT INTO pools_now (token_id, pool_id, place, kind, outpoint, row) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (token_id, pool_id) DO UPDATE SET place = excluded.place, kind = excluded.kind, outpoint = excluded.outpoint, row = excluded.row"
	qDropNow   = "DELETE FROM pools_now WHERE token_id = ? AND pool_id = ?"
	qStanding  = "SELECT 1 AS x FROM hops WHERE token_id = ? AND txid = ? LIMIT 1"
	qLastSwap  = "SELECT row, place FROM hops WHERE token_id = ? AND kind = 'swap' ORDER BY s DESC, i DESC LIMIT 1"
	qSwaps     = "SELECT row, place FROM hops WHERE token_id = ? AND kind = 'swap' ORDER BY s, i"
	qPoolSwaps = "SELECT row, place FROM hops WHERE token_id = ? AND pool_id = ? AND kind = 'swap' ORDER BY s, i"
	qByMinute  = "SELECT row, place FROM hops WHERE token_id = ? AND kind = 'swap' AND at >= ? AND at < ? ORDER BY at - (at % 60000), s, i"
	qMadeBy    = "SELECT pool_id, place FROM hops WHERE token_id = ? AND outpoint = ? ORDER BY s, i LIMIT 1"
	qLive      = "SELECT row, place FROM pools_now WHERE token_id = ? AND outpoint IS NOT NULL AND kind NOT IN ('close', 'rescind') ORDER BY outpoint"
	qNow       = "SELECT row, place FROM pools_now WHERE token_id = ? ORDER BY pool_id"
	qAll       = "SELECT row, place FROM hops WHERE token_id = ? ORDER BY s, i"
	// /pools/at: per pool, its hops in event order up to (not including) its first with at > t; the last of those.
	qAt = `SELECT row, place FROM (
          SELECT row, place, kind, pool_id, ROW_NUMBER() OVER (PARTITION BY pool_id ORDER BY s DESC, i DESC) AS n FROM (
            SELECT row, place, kind, pool_id, s, i, MAX(at > ?2) OVER (PARTITION BY pool_id ORDER BY s, i ROWS UNBOUNDED PRECEDING) AS stopped
            FROM hops WHERE token_id = ?1)
          WHERE stopped = 0)
        WHERE n = 1 AND kind IN ('deploy', 'swap') ORDER BY pool_id`
)

// Analytics is analytics.ts Analytics.
type Analytics struct {
	db *sql.DB
}

var _ folds.Store = (*Analytics)(nil)

// Open opens (and makes) the database at path (":memory:" for tests): busy_timeout 60000, WAL, synchronous NORMAL
// (analytics.ts's PRAGMAs), then the tables if they are not there. Nothing is rebuilt.
func Open(path string) (*Analytics, error) {
	dsn := ":memory:"
	if path != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, err
		}
		dsn = "file:" + path + "?_busy_timeout=60000&_journal_mode=WAL&_synchronous=NORMAL"
	}
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, err
	}
	// One connection, kept (node:sqlite's DatabaseSync is one; ":memory:" is per connection).
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	db.SetConnMaxIdleTime(0)
	if path == ":memory:" {
		if _, err := db.Exec("PRAGMA busy_timeout = 60000"); err != nil {
			db.Close()
			return nil, err
		}
	}
	if _, err := db.Exec(DDL); err != nil {
		db.Close()
		return nil, err
	}
	return &Analytics{db: db}, nil
}

// Close closes the database.
func (a *Analytics) Close() error { return a.db.Close() }

// DB is the database (tests read the tables).
func (a *Analytics) DB() *sql.DB { return a.db }

// Head is the last event place taken from tokenID's instance; false: none yet (from zero).
func (a *Analytics) Head(tokenID string) (string, bool, error) {
	var p string
	err := a.db.QueryRow(qHead, tokenID).Scan(&p)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	return p, err == nil, err
}

func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// Take is analytics.ts take: one `amm/hop` event at its place, in ONE transaction with the head — a hop's row stored
// and its pool's state set; a revert's every row of its txid removed and its pool set to the revert row (no outpoint:
// removed). Returns the hop, or nil when the record is not one (the head still moves past it).
func (a *Analytics) Take(tokenID string, rec *events.Obj, place string) (h *folds.Hop, err error) {
	h = folds.HopOf(rec, place)
	tx, err := a.db.Begin()
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			tx.Rollback()
			h = nil
		}
	}()
	if h != nil {
		row := events.Stringify(h.Row)
		if h.Kind == "revert" {
			if _, err = tx.Exec(qDropTx, tokenID, h.Txid); err != nil {
				return
			}
		} else {
			s, i := folds.SI(place)
			if _, err = tx.Exec(qPut, tokenID, s, i, place, h.Kind, h.Txid, h.PoolID, nullable(h.Outpoint), h.At, nullable(h.Side), row); err != nil {
				return
			}
		}
		if h.Kind == "revert" && h.Outpoint == "" {
			_, err = tx.Exec(qDropNow, tokenID, h.PoolID)
		} else {
			_, err = tx.Exec(qSetNow, tokenID, h.PoolID, place, h.Kind, nullable(h.Outpoint), row)
		}
		if err != nil {
			return
		}
	}
	if _, err = tx.Exec(qSetHead, tokenID, place); err != nil {
		return
	}
	err = tx.Commit()
	return
}

// hops runs a query of (row, place) rows: each a hop from its stored record (analytics.ts parseRow → hopOf).
func (a *Analytics) hops(q string, args ...any) ([]*folds.Hop, error) {
	rows, err := a.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*folds.Hop
	for rows.Next() {
		var text, place string
		if err := rows.Scan(&text, &place); err != nil {
			return nil, err
		}
		out = append(out, hopOfRow(text, place))
	}
	return out, rows.Err()
}

func hopOfRow(text, place string) *folds.Hop {
	v, err := events.Parse(text, events.Big)
	o, _ := v.(*events.Obj)
	if err != nil || o == nil {
		o = events.NewObj()
	}
	h := folds.HopOf(o, place)
	if h == nil {
		h = &folds.Hop{Place: place, Row: o}
	}
	return h
}

// Standing is whether a hop of txid stands.
func (a *Analytics) Standing(tokenID, txid string) (bool, error) {
	var x int
	err := a.db.QueryRow(qStanding, tokenID, txid).Scan(&x)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// Trades: the swaps newest EVENT first, strictly before the place `before`, filtered by own `at` and pool; at most limit.
func (a *Analytics) Trades(tokenID string, o folds.TradesQuery) ([]*folds.Hop, error) {
	where := []string{"token_id = ?", "kind = 'swap'"}
	args := []any{tokenID}
	if o.Before != nil {
		s, i := folds.SI(*o.Before)
		where = append(where, "(s < ? OR (s = ? AND i < ?))")
		args = append(args, s, s, i)
	}
	if o.From != nil {
		where = append(where, "at >= ?")
		args = append(args, *o.From)
	}
	if o.To != nil {
		where = append(where, "at < ?")
		args = append(args, *o.To)
	}
	if o.Pool != nil {
		where = append(where, "pool_id = ?")
		args = append(args, *o.Pool)
	}
	args = append(args, o.Limit)
	return a.hops("SELECT row, place FROM hops WHERE "+strings.Join(where, " AND ")+" ORDER BY s DESC, i DESC LIMIT ?", args...)
}

// History: the standing hops oldest EVENT first, strictly after `after`, filtered by own `at` and pool; at most limit.
func (a *Analytics) History(tokenID string, o folds.HistoryQuery) ([]*folds.Hop, error) {
	where := []string{"token_id = ?"}
	args := []any{tokenID}
	if o.After != nil {
		s, i := folds.SI(*o.After)
		where = append(where, "(s > ? OR (s = ? AND i > ?))")
		args = append(args, s, s, i)
	}
	if o.From != nil {
		where = append(where, "at >= ?")
		args = append(args, *o.From)
	}
	if o.To != nil {
		where = append(where, "at < ?")
		args = append(args, *o.To)
	}
	if o.Pool != nil {
		where = append(where, "pool_id = ?")
		args = append(args, *o.Pool)
	}
	args = append(args, o.Limit)
	return a.hops("SELECT row, place FROM hops WHERE "+strings.Join(where, " AND ")+" ORDER BY s, i LIMIT ?", args...)
}

// SwapsByMinute: the swaps with lo ≤ at < hi, by minute of `at`, within a minute in event order.
func (a *Analytics) SwapsByMinute(tokenID string, lo, hi float64) ([]*folds.Hop, error) {
	return a.hops(qByMinute, tokenID, lo, hi)
}

// LastSwap is the last swap event (nil: none).
func (a *Analytics) LastSwap(tokenID string) (*folds.Hop, error) {
	hs, err := a.hops(qLastSwap, tokenID)
	if err != nil || len(hs) == 0 {
		return nil, err
	}
	return hs[0], nil
}

// Swaps: every standing swap of the token (or of one pool), in event order.
func (a *Analytics) Swaps(tokenID string, poolID *string) ([]*folds.Hop, error) {
	if poolID == nil {
		return a.hops(qSwaps, tokenID)
	}
	return a.hops(qPoolSwaps, tokenID, *poolID)
}

// MadeBy: the first standing hop that made outpoint (`<txid>_<vout>`): its pool and place.
func (a *Analytics) MadeBy(tokenID, outpoint string) (string, string, bool, error) {
	var pool, place string
	err := a.db.QueryRow(qMadeBy, tokenID, outpoint).Scan(&pool, &place)
	if errors.Is(err, sql.ErrNoRows) {
		return "", "", false, nil
	}
	return pool, place, err == nil, err
}

// LivePools: the listed pools now (an outpoint, not closed or rescinded): their latest hops, in outpoint order.
func (a *Analytics) LivePools(tokenID string) ([]*folds.Hop, error) { return a.hops(qLive, tokenID) }

// PoolsNow: each pool's latest hop, whatever its status, in pool id order.
func (a *Analytics) PoolsNow(tokenID string) ([]*folds.Hop, error) { return a.hops(qNow, tokenID) }

// Hops: every standing hop, in event order.
func (a *Analytics) Hops(tokenID string) ([]*folds.Hop, error) { return a.hops(qAll, tokenID) }

// PoolsAt: each pool's last hop standing at t when it is a deploy or a swap, in pool id order.
func (a *Analytics) PoolsAt(tokenID string, t float64) ([]*folds.Hop, error) {
	return a.hops(qAt, tokenID, t)
}

// PoolSwaps: the swaps of these pools (any token) with from ≤ at < to (each bound optional), with their token, in
// event order.
func (a *Analytics) PoolSwaps(poolIDs []string, from, to *float64) ([]folds.TokenHop, error) {
	if len(poolIDs) == 0 {
		return nil, nil
	}
	marks := make([]string, len(poolIDs))
	args := make([]any, 0, len(poolIDs)+2)
	for i, id := range poolIDs {
		marks[i] = "?"
		args = append(args, id)
	}
	where := []string{"pool_id IN (" + strings.Join(marks, ", ") + ")", "kind = 'swap'"}
	if from != nil {
		where = append(where, "at >= ?")
		args = append(args, *from)
	}
	if to != nil {
		where = append(where, "at < ?")
		args = append(args, *to)
	}
	rows, err := a.db.Query("SELECT token_id, row, place FROM hops WHERE "+strings.Join(where, " AND ")+" ORDER BY token_id, s, i", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []folds.TokenHop
	for rows.Next() {
		var tok, text, place string
		if err := rows.Scan(&tok, &text, &place); err != nil {
			return nil, err
		}
		out = append(out, folds.TokenHop{TokenID: tok, Hop: hopOfRow(text, place)})
	}
	return out, rows.Err()
}
