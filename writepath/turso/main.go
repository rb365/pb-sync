// Command turso measures the Turso engine (Rust rewrite of SQLite, through
// its Go binding turso.tech/database/tursogo) on pbsync's write: the same
// schema, change-log triggers and statements as one messages.send, with
// K writers either sharing one connection with plain BEGIN (today's design)
// or each on its own connection with BEGIN CONCURRENT in MVCC mode.
//
//	turso -dir /path -conc 8 -mode mvcc -log trigger
package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite"
	_ "turso.tech/database/tursogo"
)

var (
	dir    = flag.String("dir", "", "directory (required)")
	conc   = flag.Int("conc", 8, "concurrent writers")
	writes = flag.Int("writes", 5000, "writes")
	mode   = flag.String("mode", "mvcc", "mvcc: journal_mode=mvcc, one connection per writer, BEGIN CONCURRENT | wal: one shared connection, BEGIN")
	driver = flag.String("driver", "turso", "turso | sqlite (modernc, for comparison; -mode wal only)")
	syncm  = flag.String("sync", "NORMAL", "PRAGMA synchronous on every connection")
	lean   = flag.Bool("lean", false, "the minimal shape: conversation and role reads, the message insert (its trigger appends to _changes), a _calls row; no dup check, no relation checks, no marker")
	logm   = flag.String("log", "trigger", "trigger: change log as today | rowid: _changes seq without AUTOINCREMENT | none: no change log, no _calls")
)

const tsLayout = "2006-01-02 15:04:05.000Z"

func main() {
	flag.Parse()
	if *dir == "" {
		fmt.Fprintln(os.Stderr, "need -dir")
		os.Exit(2)
	}
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	ctx := context.Background()
	os.MkdirAll(*dir, 0o755)
	path := filepath.Join(*dir, "t.db")
	for _, s := range []string{"", "-wal", "-shm", "-log"} {
		os.Remove(path + s)
	}
	matches, _ := filepath.Glob(path + "*")
	for _, m := range matches {
		os.Remove(m)
	}
	db, err := sql.Open(*driver, path)
	if err != nil {
		return err
	}
	defer db.Close()
	if *mode == "mvcc" {
		db.SetMaxOpenConns(*conc + 1)
		db.SetMaxIdleConns(*conc + 1)
	} else {
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
	}
	setup, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	jm := "wal"
	if *mode == "mvcc" {
		jm = "mvcc"
	}
	var got string
	if err := setup.QueryRowContext(ctx, "PRAGMA journal_mode = "+jm).Scan(&got); err != nil {
		return fmt.Errorf("journal_mode: %w", err)
	}
	fmt.Fprintln(os.Stderr, "journal_mode:", got)
	if err := seed(ctx, setup); err != nil {
		return fmt.Errorf("seed: %w", err)
	}
	setup.Close()
	fmt.Fprintln(os.Stderr, "seed done")

	conns := make([]*sql.Conn, *conc)
	if *mode == "mvcc" {
		for i := range conns {
			if conns[i], err = db.Conn(ctx); err != nil {
				return err
			}
			if err := setSync(ctx, conns[i]); err != nil {
				return err
			}
		}
	}
	var shared sync.Mutex // wal mode: one connection, as PocketBase's write pool
	var sharedConn *sql.Conn
	if *mode == "wal" {
		if sharedConn, err = db.Conn(ctx); err != nil {
			return err
		}
		if err := setSync(ctx, sharedConn); err != nil {
			return err
		}
	}
	var next, conflicts atomic.Int64
	var orderMu sync.Mutex
	var commitSeqs []int64
	lat := make([]int64, *writes)
	var wg sync.WaitGroup
	var firstErr atomic.Value
	start := time.Now()
	for g := 0; g < *conc; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(g)))
			for {
				n := int(next.Add(1) - 1)
				if n >= *writes {
					return
				}
				t0 := time.Now()
				conv := fmt.Sprintf("c%014d", rng.Intn(200)+1)
				author := fmt.Sprintf("u%014d", rng.Intn(500)+1)
				for attempt := 0; ; attempt++ {
					var seq int64
					var err error
					if *mode == "wal" {
						shared.Lock()
						seq, err = one(ctx, sharedConn, "BEGIN", n, conv, author)
						shared.Unlock()
					} else {
						seq, err = one(ctx, conns[g], "BEGIN CONCURRENT", n, conv, author)
					}
					if err == nil {
						orderMu.Lock()
						commitSeqs = append(commitSeqs, seq)
						orderMu.Unlock()
						break
					}
					if retryable(err) {
						conflicts.Add(1)
						if attempt > 1000 {
							firstErr.CompareAndSwap(nil, fmt.Errorf("gave up after %d conflicts: %w", attempt, err))
							return
						}
						time.Sleep(time.Duration(rng.Intn(50*(attempt%20+1))) * time.Microsecond)
						continue
					}
					firstErr.CompareAndSwap(nil, err)
					return
				}
				lat[n] = int64(time.Since(t0))
			}
		}(g)
	}
	wg.Wait()
	el := time.Since(start)
	if e := firstErr.Load(); e != nil {
		return e.(error)
	}
	inversions := 0
	var maxSeq int64
	for _, s := range commitSeqs {
		if s < maxSeq {
			inversions++
		}
		maxSeq = max(maxSeq, s)
	}
	if sharedConn != nil {
		sharedConn.Close()
	}
	for _, c := range conns {
		if c != nil {
			c.Close()
		}
	}
	var nlog, gaps int64
	if *logm != "none" {
		db.QueryRow("SELECT count(*), max(seq) - min(seq) + 1 - count(*) FROM _changes").Scan(&nlog, &gaps)
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	fmt.Printf("%s mode=%s sync=%s lean=%v conc=%d log=%s | %.0f writes/s | p50 %.3f p99 %.3f ms | conflicts %d (%.2f per write) | commit-order inversions of seq %d | log rows %d, seq gaps %d\n",
		*driver, *mode, *syncm, *lean, *conc, *logm, float64(*writes)/el.Seconds(), float64(lat[len(lat)/2])/1e6, float64(lat[len(lat)*99/100])/1e6,
		conflicts.Load(), float64(conflicts.Load())/float64(*writes), inversions, nlog, gaps)
	return nil
}

// one runs one messages.send transaction on c and returns its marker's seq.
func one(ctx context.Context, c *sql.Conn, begin string, n int, conv, author string) (seq int64, err error) {
	if _, err := c.ExecContext(ctx, begin); err != nil {
		return 0, err
	}
	defer func() {
		if err != nil {
			c.ExecContext(ctx, "ROLLBACK")
		}
	}()
	callID := fmt.Sprintf("call-%d", n)
	var u, r string
	var s int64
	if *lean {
		// skip the duplicate check
	} else if err := c.QueryRowContext(ctx, "SELECT user, result, seq FROM _calls WHERE id = ?", callID).Scan(&u, &r, &s); err != sql.ErrNoRows {
		return 0, fmt.Errorf("dup: %w", err)
	}
	var cols [7]sql.NullString
	ptrs := make([]any, len(cols))
	for i := range cols {
		ptrs[i] = &cols[i]
	}
	if err := c.QueryRowContext(ctx, "SELECT conversations.* FROM conversations WHERE conversations.id = ? LIMIT 1", conv).Scan(ptrs...); err != nil {
		return 0, fmt.Errorf("conv: %w", err)
	}
	var k int
	if err := c.QueryRowContext(ctx, "SELECT count(*) FROM roles WHERE user = ? AND scope = ? AND role IN (SELECT value FROM json_each(?))",
		author, "ws0000000000001", `["agent","admin"]`).Scan(&k); err != nil {
		return 0, fmt.Errorf("role: %w", err)
	}
	if !*lean {
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM conversations WHERE id IN (?)", conv).Scan(&k); err != nil {
			return 0, err
		}
		if err := c.QueryRowContext(ctx, "SELECT count(*) FROM users WHERE id IN (?)", author).Scan(&k); err != nil {
			return 0, err
		}
	}
	id := fmt.Sprintf("w%014d", n)
	if _, err := c.ExecContext(ctx, "INSERT INTO messages (author, conversation, created, id, internal, text) VALUES (?, ?, ?, ?, ?, ?)",
		author, conv, time.Now().UTC().Format(tsLayout), id, false, fmt.Sprintf("bench:%d:%d", time.Now().UnixNano(), n)); err != nil {
		return 0, fmt.Errorf("insert: %w", err)
	}
	if *lean && *logm != "none" {
		if _, err := c.ExecContext(ctx, "INSERT INTO _calls (id, user, result, seq, created) VALUES (?, ?, ?, 0, ?)",
			callID, author, `{"id":"`+id+`"}`, time.Now().UnixMilli()); err != nil {
			return 0, fmt.Errorf("calls: %w", err)
		}
	} else if *logm != "none" {
		res, err := c.ExecContext(ctx, "INSERT INTO _changes (tbl, rid, old, new) VALUES ('_call', ?, NULL, ?)", callID, `{"conn":1,"result":{"id":"`+id+`"}}`)
		if err != nil {
			return 0, fmt.Errorf("marker: %w", err)
		}
		seq, _ = res.LastInsertId()
		if _, err := c.ExecContext(ctx, "INSERT INTO _calls (id, user, result, seq, created) VALUES (?, ?, ?, ?, ?)",
			callID, author, `{"id":"`+id+`"}`, seq, time.Now().UnixMilli()); err != nil {
			return 0, fmt.Errorf("calls: %w", err)
		}
	}
	if _, err := c.ExecContext(ctx, "COMMIT"); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	return seq, nil
}

func seed(ctx context.Context, c *sql.Conn) error {
	ddl := schemaSQL
	if *logm == "rowid" {
		ddl = strings.Replace(ddl, "seq INTEGER PRIMARY KEY AUTOINCREMENT", "seq INTEGER PRIMARY KEY", 1)
	}
	stmts := strings.Split(ddl, ";\n")
	if *logm != "none" {
		stmts = append(stmts, strings.Split(triggersSQL, ";\n")...)
	}
	for _, q := range stmts {
		if strings.TrimSpace(q) == "" {
			continue
		}
		if _, err := c.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("%.80s: %w", q, err)
		}
	}
	if _, err := c.ExecContext(ctx, "BEGIN"); err != nil {
		return err
	}
	ts := time.Now().UTC().Format(tsLayout)
	ex := func(q string, a ...any) error {
		_, err := c.ExecContext(ctx, q, a...)
		return err
	}
	for i := 1; i <= 500; i++ {
		uid := fmt.Sprintf("u%014d", i)
		if err := ex(`INSERT INTO users (id, email, tokenKey, name, created, updated) VALUES (?, ?, ?, ?, ?, ?)`,
			uid, fmt.Sprintf("agent%04d@bench.test", i), fmt.Sprintf("tk%d", i), fmt.Sprintf("Agent %d", i), ts, ts); err != nil {
			return err
		}
		if err := ex("INSERT INTO roles (id, user, role, scope) VALUES (?, ?, 'agent', 'ws0000000000001')", fmt.Sprintf("r%014d", i), uid); err != nil {
			return err
		}
	}
	for j := 1; j <= 250; j++ {
		if err := ex(`INSERT INTO conversations (id, workspace, subject, status, customer, created, updated) VALUES (?, 'ws0000000000001', 'S', 'open', 'u00000000000001', ?, ?)`,
			fmt.Sprintf("c%014d", j), ts, ts); err != nil {
			return err
		}
	}
	fmt.Fprintln(os.Stderr, "seeding messages")
	for k := 1; k <= 25000; k++ {
		if err := ex(`INSERT INTO messages (id, conversation, author, text, internal, created) VALUES (?, ?, ?, 'm', 0, ?)`,
			fmt.Sprintf("m%014d", k), fmt.Sprintf("c%014d", (k-1)%250+1), fmt.Sprintf("u%014d", (k-1)%500+1), ts); err != nil {
			return err
		}
	}
	fmt.Fprintln(os.Stderr, "seeded rows")
	if err := ex("COMMIT"); err != nil {
		return err
	}
	if *logm != "none" {
		return ex("DELETE FROM _changes")
	}
	return nil
}

// retryable reports a conflict the transaction must be retried after
// (SQLITE_BUSY at commit, a write-write conflict on a statement, a stale snapshot).
func retryable(err error) bool {
	m := strings.ToLower(err.Error())
	return strings.Contains(m, "busy") || strings.Contains(m, "conflict") || strings.Contains(m, "stale")
}

func setSync(ctx context.Context, c *sql.Conn) error {
	_, err := c.ExecContext(ctx, "PRAGMA synchronous = "+*syncm)
	return err
}
