// Command bcw2 measures SQLite's BEGIN CONCURRENT (bedrock branch, via
// github.com/ncruces/go-sqlite3/embed/bcw2) on pbsync's write: K goroutines,
// each on its own connection, run messages.send's statements in
// BEGIN CONCURRENT transactions and retry on conflict. Compared with the
// same build in today's mode (one connection, plain BEGIN).
//
//	bcw2 -dir /path -conc 8 -txlock concurrent -log trigger
package main

import (
	"database/sql"
	"errors"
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

	"github.com/ncruces/go-sqlite3"
	"github.com/ncruces/go-sqlite3/driver"
	_ "github.com/ncruces/go-sqlite3/embed/bcw2"
)

var (
	dir    = flag.String("dir", "", "directory (required)")
	conc   = flag.Int("conc", 8, "concurrent writers")
	writes = flag.Int("writes", 10000, "writes")
	txlock = flag.String("txlock", "concurrent", "concurrent (one connection per writer) | deferred (one shared connection, today's design)")
	logm   = flag.String("log", "trigger", "trigger: change log as today (AUTOINCREMENT seq, triggers, _call marker, _calls) | rowid: _changes seq without AUTOINCREMENT | none: no change log, no _calls")
	work   = flag.Duration("work", 0, "extra Go-side work per write inside the transaction (simulates the method's Go code)")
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
	os.MkdirAll(*dir, 0o755)
	path := filepath.Join(*dir, "bc.db")
	for _, s := range []string{"", "-wal", "-shm"} {
		os.Remove(path + s)
	}
	if err := seed(path); err != nil {
		return fmt.Errorf("seed: %w", err)
	}
	db, err := sql.Open("sqlite3", "file:"+path+"?_txlock="+*txlock+
		"&_pragma=busy_timeout(10000)&_pragma=journal_mode(wal)&_pragma=synchronous(normal)&_pragma=cache_size(-32000)")
	if err != nil {
		return err
	}
	defer db.Close()
	if *txlock == "concurrent" {
		db.SetMaxOpenConns(*conc)
		db.SetMaxIdleConns(*conc)
	} else {
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
	}
	var next, retries, conflicts atomic.Int64
	lat := make([]int64, *writes)
	var wg sync.WaitGroup
	var firstErr atomic.Value
	// Commit order vs log order: record (commit index, first seq) per write.
	var orderMu sync.Mutex
	var commitSeqs []int64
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
					seq, err := one(db, n, conv, author)
					if err == nil {
						if seq > 0 {
							orderMu.Lock()
							commitSeqs = append(commitSeqs, seq)
							orderMu.Unlock()
						}
						break
					}
					var se *sqlite3.Error
					if (errors.As(err, &se) && se.Code() == sqlite3.BUSY) || strings.Contains(err.Error(), "locked") {
						conflicts.Add(1)
						retries.Add(1)
						time.Sleep(time.Duration(rng.Intn(50*(attempt+1))) * time.Microsecond)
						continue
					}
					firstErr.CompareAndSwap(nil, fmt.Errorf("%T %w", err, err))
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
	// The log order the sync loop would read (by seq) against commit order:
	// count commits whose seq is lower than an earlier commit's seq. The loop
	// reads "seq > pos", so such a write is skipped if the loop read between
	// the two commits.
	inversions := 0
	var maxSeq int64
	for _, s := range commitSeqs {
		if s < maxSeq {
			inversions++
		}
		if s > maxSeq {
			maxSeq = s
		}
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	fmt.Printf("bcw2 txlock=%s conc=%d log=%s work=%s | %.0f writes/s | p50 %.3f p99 %.3f ms | conflicts %d (%.2f per write) | seq-order inversions %d\n",
		*txlock, *conc, *logm, *work, float64(*writes)/el.Seconds(), float64(lat[len(lat)/2])/1e6, float64(lat[len(lat)*99/100])/1e6,
		conflicts.Load(), float64(conflicts.Load())/float64(*writes), inversions)
	return nil
}

// one runs one messages.send transaction and returns the seq of its marker.
func one(db *sql.DB, n int, conv, author string) (int64, error) {
	tx, err := db.Begin()
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback()
	callID := fmt.Sprintf("call-%d", n)
	var u, r string
	var s int64
	if err := tx.QueryRow("SELECT user, result, seq FROM _calls WHERE id = ?", callID).Scan(&u, &r, &s); err != sql.ErrNoRows {
		return 0, fmt.Errorf("dup: %w", err)
	}
	var cols [7]sql.NullString
	ptrs := make([]any, len(cols))
	for i := range cols {
		ptrs[i] = &cols[i]
	}
	if err := tx.QueryRow("SELECT conversations.* FROM conversations WHERE conversations.id = ? LIMIT 1", conv).Scan(ptrs...); err != nil {
		return 0, fmt.Errorf("conv: %w", err)
	}
	var k int
	if err := tx.QueryRow("SELECT count(*) FROM roles WHERE user = ? AND scope = ? AND role IN (SELECT value FROM json_each(?))",
		author, "ws0000000000001", `["agent","admin"]`).Scan(&k); err != nil {
		return 0, err
	}
	tx.QueryRow("SELECT count(*) FROM conversations WHERE id IN (?)", conv).Scan(&k)
	tx.QueryRow("SELECT count(*) FROM users WHERE id IN (?)", author).Scan(&k)
	if *work > 0 {
		for t := time.Now(); time.Since(t) < *work; {
		}
	}
	id := fmt.Sprintf("w%014d", n)
	if _, err := tx.Exec("INSERT INTO messages (author, conversation, created, id, internal, text) VALUES (?, ?, ?, ?, ?, ?)",
		author, conv, time.Now().UTC().Format(tsLayout), id, false, fmt.Sprintf("bench:%d:%d", time.Now().UnixNano(), n)); err != nil {
		return 0, fmt.Errorf("insert: %w", err)
	}
	var seq int64
	if *logm != "none" {
		res, err := tx.Exec("INSERT INTO _changes (tbl, rid, old, new) VALUES ('_call', ?, NULL, ?)", callID, `{"conn":1,"result":{"id":"`+id+`"}}`)
		if err != nil {
			return 0, err
		}
		seq, _ = res.LastInsertId()
		if _, err := tx.Exec("INSERT INTO _calls (id, user, result, seq, created) VALUES (?, ?, ?, ?, ?)",
			callID, author, `{"id":"`+id+`"}`, seq, time.Now().UnixMilli()); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	return seq, nil
}

func seed(path string) error {
	db, err := sql.Open("sqlite3", "file:"+path)
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("PRAGMA journal_mode = wal"); err != nil {
		return err
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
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
		if _, err := tx.Exec(q); err != nil {
			return fmt.Errorf("%s: %w", q, err)
		}
	}
	ts := time.Now().UTC().Format(tsLayout)
	for i := 1; i <= 500; i++ {
		uid := fmt.Sprintf("u%014d", i)
		tx.Exec(`INSERT INTO users (id, email, tokenKey, name, created, updated) VALUES (?, ?, ?, ?, ?, ?)`,
			uid, fmt.Sprintf("agent%04d@bench.test", i), fmt.Sprintf("tk%d", i), fmt.Sprintf("Agent %d", i), ts, ts)
		tx.Exec("INSERT INTO roles (id, user, role, scope) VALUES (?, ?, 'agent', 'ws0000000000001')", fmt.Sprintf("r%014d", i), uid)
	}
	for j := 1; j <= 250; j++ {
		tx.Exec(`INSERT INTO conversations (id, workspace, subject, status, customer, created, updated) VALUES (?, 'ws0000000000001', 'S', 'open', 'u00000000000001', ?, ?)`,
			fmt.Sprintf("c%014d", j), ts, ts)
	}
	for k := 1; k <= 25000; k++ {
		tx.Exec(`INSERT INTO messages (id, conversation, author, text, internal, created) VALUES (?, ?, ?, 'm', 0, ?)`,
			fmt.Sprintf("m%014d", k), fmt.Sprintf("c%014d", (k-1)%250+1), fmt.Sprintf("u%014d", (k-1)%500+1), ts)
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	_, err = db.Exec("DELETE FROM _changes")
	return err
}

var _ = driver.Open
