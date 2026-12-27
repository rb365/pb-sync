// Copied from /home/user/pbsync/writepath/turso for the patched-Turso re-evaluation.
// Changes: -prepare (per-connection prepared statements, both engines), commit-order
// inversions measured on the message rows' log seq (also valid for -lean), a
// concurrent log reader (-reader) that reads the log like the sync loop and counts
// entries it skipped, and a provenance line for the Turso library/driver.
//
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
	seedWAL = flag.Bool("seedwal", true, "mvcc: create and seed the database in WAL mode, then switch it to journal_mode=mvcc (seeding 25,000 rows in one MVCC transaction takes ~100 s)")
	ckpt   = flag.Bool("ckpt", false, "after seeding, PRAGMA wal_checkpoint(TRUNCATE) (wal mode)")
	cache  = flag.Int("cache", 0, "PRAGMA cache_size on every connection (0 = engine default; PocketBase uses -32000)")
	prep   = flag.Bool("prepare", true, "prepare every statement once per connection and reuse it")
	reader = flag.Bool("reader", false, "run a sync-loop-like reader on its own connection: read _changes after its position, advance to the max seq seen; count entries that became visible behind it (skipped)")
)

var stmtProf = os.Getenv("WP_STMTPROF") != ""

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
		db.SetMaxOpenConns(*conc + 2)
		db.SetMaxIdleConns(*conc + 2)
	} else {
		db.SetMaxOpenConns(2)
		db.SetMaxIdleConns(2)
	}
	setup, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	jm := "wal"
	if *mode == "mvcc" && !*seedWAL {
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
	if *ckpt {
		var a, b, c int
		if err := setup.QueryRowContext(ctx, "PRAGMA wal_checkpoint(TRUNCATE)").Scan(&a, &b, &c); err != nil {
			return fmt.Errorf("checkpoint: %w", err)
		}
		fmt.Fprintln(os.Stderr, "checkpoint:", a, b, c)
	}
	if *mode == "mvcc" && *seedWAL {
		if err := setup.QueryRowContext(ctx, "PRAGMA journal_mode = mvcc").Scan(&got); err != nil {
			return fmt.Errorf("journal_mode mvcc after seed: %w", err)
		}
		fmt.Fprintln(os.Stderr, "journal_mode after seed:", got)
		// After the WAL->MVCC switch the first AUTOINCREMENT value Turso hands out is 1,
		// not sqlite_sequence+1 (results/mvcc-autoinc-*.txt). Consume it here so the
		// measured run's log is not affected by that one-off.
		if *logm == "trigger" {
			if _, err := setup.ExecContext(ctx, "INSERT INTO _changes (tbl, rid) VALUES ('_warm', '')"); err != nil {
				return err
			}
			if _, err := setup.ExecContext(ctx, "DELETE FROM _changes"); err != nil {
				return err
			}
		}
	}
	setup.Close()
	fmt.Fprintln(os.Stderr, "seed done")
	if *driver == "turso" {
		fmt.Fprintln(os.Stderr, "provenance:", provenance())
	}

	conns := make([]*sql.Conn, *conc)
	stmts := make([]*stmtSet, *conc)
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
	if *mode == "mvcc" {
		for i := range conns {
			if stmts[i], err = prepareAll(ctx, conns[i]); err != nil {
				return err
			}
		}
	} else {
		if stmts[0], err = prepareAll(ctx, sharedConn); err != nil {
			return err
		}
	}
	var next, conflicts atomic.Int64
	var orderMu sync.Mutex
	var commitSeqs []int64
	var commitIDs []string
	var rd *logReader
	if *reader && *logm != "none" {
		rc, err := db.Conn(ctx)
		if err != nil {
			return err
		}
		rd = startReader(ctx, rc)
	}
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
						seq, err = one(ctx, sharedConn, stmts[0], "BEGIN", n, conv, author)
						if err == nil {
							orderMu.Lock()
							commitSeqs = append(commitSeqs, seq)
							commitIDs = append(commitIDs, fmt.Sprintf("w%014d", n))
							orderMu.Unlock()
						}
						shared.Unlock()
					} else {
						seq, err = one(ctx, conns[g], stmts[g], "BEGIN CONCURRENT", n, conv, author)
						if err == nil {
							orderMu.Lock()
							commitSeqs = append(commitSeqs, seq)
							commitIDs = append(commitIDs, fmt.Sprintf("w%014d", n))
							orderMu.Unlock()
						}
					}
					if err == nil {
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
	var skipped, readerSeen int
	if rd != nil {
		skipped, readerSeen = rd.stop()
	}
	for _, st := range stmts {
		if st != nil {
			st.close()
		}
	}
	if sharedConn != nil {
		sharedConn.Close()
	}
	for _, c := range conns {
		if c != nil {
			c.Close()
		}
	}
	var nlog, gaps, minSeq, maxSeqAll int64
	inversions := -1
	if *logm != "none" {
		db.QueryRow("SELECT count(*), max(seq) - min(seq) + 1 - count(*), min(seq), max(seq) FROM _changes").Scan(&nlog, &gaps, &minSeq, &maxSeqAll)
		// commit-order inversions: walk the message rows in the order their COMMITs
		// returned and count log seqs lower than one already committed.
		bySeq := map[string]int64{}
		rows, err := db.Query("SELECT rid, seq FROM _changes WHERE tbl = 'messages'")
		if err == nil {
			for rows.Next() {
				var rid string
				var sq int64
				rows.Scan(&rid, &sq)
				bySeq[rid] = sq
			}
			rows.Close()
			inversions = 0
			var maxSeq int64
			for _, id := range commitIDs {
				sq := bySeq[id]
				if sq < maxSeq {
					inversions++
				}
				maxSeq = max(maxSeq, sq)
			}
		}
	}
	_ = commitSeqs
	if stmtProf {
		for k, v := range stmtTime {
			fmt.Fprintf(os.Stderr, "stmtprof %-42s %8.1f us/write\n", k, float64(v.Microseconds())/float64(*writes))
		}
	}
	if os.Getenv("WP_DUMP") != "" {
		rows, err := db.Query("SELECT seq, tbl, rid FROM _changes ORDER BY seq")
		if err == nil {
			i := 0
			for rows.Next() {
				var sq int64
				var t, r string
				rows.Scan(&sq, &t, &r)
				if i < 8 || i%100 == 0 {
					fmt.Fprintln(os.Stderr, "dump", i, sq, t, r)
				}
				i++
			}
			rows.Close()
		}
		var sseq string
		db.QueryRow("SELECT group_concat(name || '=' || seq) FROM sqlite_sequence").Scan(&sseq)
		fmt.Fprintln(os.Stderr, "sqlite_sequence:", sseq)
	}
	rdTxt := ""
	if rd != nil {
		rdTxt = fmt.Sprintf(" | reader saw %d, skipped %d", readerSeen, skipped)
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	cacheTxt := ""
	if *ckpt {
		cacheTxt += " ckpt"
	}
	if *cache != 0 {
		cacheTxt += fmt.Sprintf(" cache=%d", *cache)
	}
	fmt.Printf("%s mode=%s sync=%s lean=%v conc=%d log=%s prepare=%v%s | %.0f writes/s | p50 %.3f p99 %.3f ms | conflicts %d (%.2f per write) | commit-order inversions of seq %d | log rows %d (seq %d..%d), seq gaps %d%s\n",
		*driver, *mode, *syncm, *lean, *conc, *logm, *prep, cacheTxt, float64(*writes)/el.Seconds(), float64(lat[len(lat)/2])/1e6, float64(lat[len(lat)*99/100])/1e6,
		conflicts.Load(), float64(conflicts.Load())/float64(*writes), inversions, nlog, minSeq, maxSeqAll, gaps, rdTxt)
	return nil
}

// one runs one messages.send transaction on c and returns its marker's seq.
func one(ctx context.Context, c *sql.Conn, st *stmtSet, begin string, n int, conv, author string) (seq int64, err error) {
	tb := time.Now()
	if _, err := c.ExecContext(ctx, begin); err != nil {
		return 0, err
	}
	if stmtProf {
		stmtTime["BEGIN"] += time.Since(tb)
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
	} else if err := st.qs(ctx, c, dupSQL, []any{&u, &r, &s}, callID); err != sql.ErrNoRows {
		return 0, fmt.Errorf("dup: %w", err)
	}
	var cols [7]sql.NullString
	ptrs := make([]any, len(cols))
	for i := range cols {
		ptrs[i] = &cols[i]
	}
	if err := st.qs(ctx, c, convSQL, ptrs, conv); err != nil {
		return 0, fmt.Errorf("conv: %w", err)
	}
	var k int
	if err := st.qs(ctx, c, roleSQL, []any{&k},
		author, "ws0000000000001", `["agent","admin"]`); err != nil {
		return 0, fmt.Errorf("role: %w", err)
	}
	if !*lean {
		if err := st.qs(ctx, c, convInSQL, []any{&k}, conv); err != nil {
			return 0, err
		}
		if err := st.qs(ctx, c, userInSQL, []any{&k}, author); err != nil {
			return 0, err
		}
	}
	id := fmt.Sprintf("w%014d", n)
	if _, err := st.x(ctx, c, msgSQL,
		author, conv, time.Now().UTC().Format(tsLayout), id, false, fmt.Sprintf("bench:%d:%d", time.Now().UnixNano(), n)); err != nil {
		return 0, fmt.Errorf("insert: %w", err)
	}
	if *lean && *logm != "none" {
		if _, err := st.x(ctx, c, calls0SQL,
			callID, author, `{"id":"`+id+`"}`, time.Now().UnixMilli()); err != nil {
			return 0, fmt.Errorf("calls: %w", err)
		}
	} else if *logm != "none" {
		res, err := st.x(ctx, c, markerSQL, callID, `{"conn":1,"result":{"id":"`+id+`"}}`)
		if err != nil {
			return 0, fmt.Errorf("marker: %w", err)
		}
		seq, _ = res.LastInsertId()
		if _, err := st.x(ctx, c, callsSQL,
			callID, author, `{"id":"`+id+`"}`, seq, time.Now().UnixMilli()); err != nil {
			return 0, fmt.Errorf("calls: %w", err)
		}
	}
	t0 := time.Now()
	if _, err := c.ExecContext(ctx, "COMMIT"); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	if stmtProf {
		stmtTime["COMMIT"] += time.Since(t0)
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
	return strings.Contains(m, "busy") || strings.Contains(m, "conflict") || strings.Contains(m, "stale") || strings.Contains(m, "retry")
}

func setSync(ctx context.Context, c *sql.Conn) error {
	_, err := c.ExecContext(ctx, "PRAGMA synchronous = "+*syncm)
	if err == nil && *cache != 0 {
		_, err = c.ExecContext(ctx, fmt.Sprintf("PRAGMA cache_size = %d", *cache))
	}
	return err
}
