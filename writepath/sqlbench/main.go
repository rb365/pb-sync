// Command sqlbench measures the SQLite part of pbsync's write path outside
// PocketBase: the same schema, triggers and statements that one
// `messages.send` call issues, with components switched on and off, with
// concurrent callers on one write connection, with group commit, and with
// several database files (shards).
//
// The driver is chosen at build time: default modernc.org/sqlite (what
// PocketBase uses), -tags mattn (cgo), -tags ncruces (wasm2go).
//
//	sqlbench -dir /path -writes 20000 -conc 8 -mode single|group -batch 64
package main

import (
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime/pprof"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type config struct {
	dir       string
	writes    int
	conc      int
	mode      string // single: one transaction per write; group: one writer, batches of up to -batch writes
	batch     int
	sync      string
	dup       bool // _calls duplicate check
	readBench bool
	reads     bool   // dup check, conversation load, role check (the method's reads)
	validate  bool   // PocketBase's relation checks (count(*) on conversations and users)
	call      bool   // '_call' marker and _calls row
	capture   string // trigger | none | go (log row rendered in Go, no trigger)
	prepared  bool
	savepoint bool // group mode: each write inside SAVEPOINT/RELEASE
	shards    int
	agents    int
	convs     int
	msgs      int
	mmap      int64
	cache     int
	ckpt      int
	reseed    bool
	beginImm  bool
	reader    bool // a loop-like reader: after every commit, a read transaction reading the new log rows
	quiet     bool
}

var sqlDriver string

var pprofStart, pprofStop = func() {}, func() {}

const tsLayout = "2006-01-02 15:04:05.000Z"

func main() {
	c := &config{}
	flag.StringVar(&c.dir, "dir", "", "directory for the database files (required)")
	flag.IntVar(&c.writes, "writes", 20000, "writes to perform")
	flag.IntVar(&c.conc, "conc", 1, "concurrent callers")
	flag.StringVar(&c.mode, "mode", "single", "single | group")
	flag.IntVar(&c.batch, "batch", 64, "group mode: max writes per transaction")
	flag.StringVar(&c.sync, "sync", "NORMAL", "PRAGMA synchronous")
	flag.BoolVar(&c.reads, "reads", true, "the method's reads")
	flag.BoolVar(&c.dup, "dup", true, "with -reads: the _calls duplicate check")
	flag.BoolVar(&c.readBench, "readbench", false, "measure the sync engine's three read shapes instead of writes")
	flag.BoolVar(&c.validate, "validate", true, "PocketBase relation validation queries")
	flag.BoolVar(&c.call, "call", true, "_call marker and _calls row")
	flag.StringVar(&c.capture, "capture", "trigger", "change capture: trigger | none | go")
	flag.BoolVar(&c.prepared, "prepared", false, "reuse prepared statements")
	flag.BoolVar(&c.savepoint, "savepoint", true, "group mode: SAVEPOINT per write")
	flag.IntVar(&c.shards, "shards", 1, "database files; callers are spread over them, one writer each")
	flag.IntVar(&c.agents, "agents", 500, "seed: users")
	flag.IntVar(&c.convs, "conversations", 200, "seed: open conversations (+C/4 closed)")
	flag.IntVar(&c.msgs, "messages", 100, "seed: messages per conversation")
	flag.Int64Var(&c.mmap, "mmap", 0, "PRAGMA mmap_size (0 = default)")
	flag.IntVar(&c.cache, "cache", -32000, "PRAGMA cache_size")
	flag.IntVar(&c.ckpt, "autocheckpoint", 1000, "PRAGMA wal_autocheckpoint")
	flag.BoolVar(&c.reseed, "reseed", false, "always seed a fresh copy (default: reuse a seeded template)")
	flag.BoolVar(&c.beginImm, "immediate", false, "BEGIN IMMEDIATE instead of deferred")
	flag.BoolVar(&c.quiet, "q", false, "one-line output")
	flag.BoolVar(&c.reader, "reader", false, "run a sync-loop-like reader on its own connection, woken after every commit")
	cpuprof := flag.String("cpuprofile", "", "write a CPU profile of the measured phase")
	flag.Parse()
	if *cpuprof != "" {
		f, err := os.Create(*cpuprof)
		if err == nil {
			pprofStart = func() { pprof.StartCPUProfile(f) }
			pprofStop = pprof.StopCPUProfile
		}
	}
	if c.dir == "" {
		fmt.Fprintln(os.Stderr, "need -dir")
		os.Exit(2)
	}
	if err := run(c); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// shard is one database file with its write connection.
type shard struct {
	db    *sql.DB
	stmts map[string]*sql.Stmt
	q     chan *req // group mode
}

type req struct {
	w    write
	done chan error
	t0   time.Time
}

type write struct {
	callID, msgID, conv, author, text string
}

// phase timers, summed over all writes (valid for -conc 1 or group mode,
// where one goroutine runs the transactions).
type timers struct {
	wait, begin, reads, validate, insert, call, savepoint, commit atomic.Int64
	batches, batched                                              atomic.Int64
}

func run(c *config) error {
	if err := os.MkdirAll(c.dir, 0o755); err != nil {
		return err
	}
	shards := make([]*shard, c.shards)
	for i := range shards {
		path := filepath.Join(c.dir, fmt.Sprintf("shard%d.db", i))
		if err := prepareFile(c, path); err != nil {
			return err
		}
		db, err := openDB(c, path)
		if err != nil {
			return err
		}
		defer db.Close()
		shards[i] = &shard{db: db, stmts: map[string]*sql.Stmt{}}
		if c.capture != "trigger" {
			for _, q := range strings.Split(dropTriggersSQL, "; ") {
				if _, err := db.Exec(q); err != nil {
					return err
				}
			}
		}
		if c.prepared {
			for name, q := range statements {
				s, err := db.Prepare(q)
				if err != nil {
					return fmt.Errorf("prepare %s: %w", name, err)
				}
				shards[i].stmts[name] = s
			}
		}
	}

	if c.readBench {
		return readShapes(shards[0].db)
	}
	var tm timers
	lat := make([]int64, c.writes)
	var next atomic.Int64
	var failed atomic.Int64
	var wg sync.WaitGroup

	if c.mode == "group" {
		for _, s := range shards {
			s.q = make(chan *req, 4096)
			go groupWriter(c, s, &tm)
		}
	}

	if c.reader {
		stop := startReader(c, filepath.Join(c.dir, "shard0.db"))
		defer stop()
	}
	pprofStart()
	start := time.Now()
	for g := 0; g < c.conc; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(g)))
			s := shards[g%len(shards)]
			for {
				n := int(next.Add(1) - 1)
				if n >= c.writes {
					return
				}
				w := write{
					callID: fmt.Sprintf("call-%d-%d", g, n),
					msgID:  fmt.Sprintf("w%014d", n),
					conv:   fmt.Sprintf("c%014d", rng.Intn(c.convs)+1),
					author: fmt.Sprintf("u%014d", rng.Intn(c.agents)+1),
					text:   fmt.Sprintf("bench:%d:%d", time.Now().UnixNano(), n),
				}
				t0 := time.Now()
				var err error
				if c.mode == "group" {
					r := &req{w: w, done: make(chan error, 1), t0: t0}
					s.q <- r
					err = <-r.done
				} else {
					err = single(c, s, w, &tm)
				}
				lat[n] = time.Since(t0).Nanoseconds()
				if err != nil {
					if failed.Add(1) == 1 {
						fmt.Fprintln(os.Stderr, "write failed:", err)
					}
				}
			}
		}(g)
	}
	wg.Wait()
	el := time.Since(start)
	pprofStop()
	for _, s := range shards {
		if s.q != nil {
			close(s.q)
		}
	}
	report(c, el, lat, &tm, failed.Load())
	return nil
}

func report(c *config, el time.Duration, lat []int64, tm *timers, failed int64) {
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	pct := func(p float64) float64 { return float64(lat[int(p*float64(len(lat)-1))]) / 1e6 }
	n := float64(c.writes)
	us := func(v *atomic.Int64) float64 { return float64(v.Load()) / n / 1e3 }
	rate := n / el.Seconds()
	avgBatch := 0.0
	if b := tm.batches.Load(); b > 0 {
		avgBatch = float64(tm.batched.Load()) / float64(b)
	}
	label := fmt.Sprintf("driver=%s mode=%s conc=%d batch=%d shards=%d sync=%s reads=%v validate=%v call=%v capture=%s prepared=%v savepoint=%v imm=%v",
		driverName, c.mode, c.conc, c.batch, c.shards, c.sync, c.reads, c.validate, c.call, c.capture, c.prepared, c.savepoint, c.beginImm)
	if c.quiet {
		fmt.Printf("%s | %.0f w/s | %.1f us/w | p50 %.3f p99 %.3f ms | avgbatch %.1f | failed %d\n", label, rate, 1e6/rate, pct(.5), pct(.99), avgBatch, failed)
		return
	}
	fmt.Println(label)
	fmt.Printf("  %.0f writes/s, %.1f us/write wall, latency p50 %.3f ms p99 %.3f ms, failed %d, avg batch %.1f\n",
		rate, 1e6/rate, pct(.5), pct(.99), failed, avgBatch)
	fmt.Printf("  per write (us): wait %.1f begin %.1f reads %.1f validate %.1f insert %.1f call %.1f savepoint %.1f commit %.1f\n",
		us(&tm.wait), us(&tm.begin), us(&tm.reads), us(&tm.validate), us(&tm.insert), us(&tm.call), us(&tm.savepoint), us(&tm.commit))
}

// single runs one write in its own transaction (today's design).
func single(c *config, s *shard, w write, tm *timers) error {
	t := time.Now()
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	if c.beginImm {
		// database/sql cannot issue BEGIN IMMEDIATE portably; a write
		// statement first takes the lock the same way.
		if _, err := tx.Exec("UPDATE _calls SET seq = seq WHERE 0"); err != nil {
			tx.Rollback()
			return err
		}
	}
	tm.begin.Add(int64(time.Since(t)))
	if err := body(c, s, tx, w, tm); err != nil {
		tx.Rollback()
		return err
	}
	t = time.Now()
	err = tx.Commit()
	tm.commit.Add(int64(time.Since(t)))
	notifyReader()
	return err
}

// groupWriter takes queued writes and runs up to c.batch of them per
// transaction, each in a SAVEPOINT so one failure rolls back alone.
func groupWriter(c *config, s *shard, tm *timers) {
	for first := range s.q {
		batch := []*req{first}
	fill:
		for len(batch) < c.batch {
			select {
			case r, ok := <-s.q:
				if !ok {
					break fill
				}
				batch = append(batch, r)
			default:
				break fill
			}
		}
		now := time.Now()
		for _, r := range batch {
			tm.wait.Add(int64(now.Sub(r.t0)))
		}
		tm.batches.Add(1)
		tm.batched.Add(int64(len(batch)))
		t := time.Now()
		tx, err := s.db.Begin()
		tm.begin.Add(int64(time.Since(t)))
		if err != nil {
			for _, r := range batch {
				r.done <- err
			}
			continue
		}
		errs := make([]error, len(batch))
		for i, r := range batch {
			if c.savepoint {
				t := time.Now()
				_, err = tx.Exec("SAVEPOINT w")
				tm.savepoint.Add(int64(time.Since(t)))
				if err != nil {
					errs[i] = err
					continue
				}
			}
			errs[i] = body(c, s, tx, r.w, tm)
			if c.savepoint {
				t := time.Now()
				if errs[i] != nil {
					tx.Exec("ROLLBACK TO w")
				}
				tx.Exec("RELEASE w")
				tm.savepoint.Add(int64(time.Since(t)))
			}
		}
		t = time.Now()
		err = tx.Commit()
		tm.commit.Add(int64(time.Since(t)))
		notifyReader()
		for i, r := range batch {
			if err != nil {
				errs[i] = err
			}
			r.done <- errs[i]
		}
	}
}

// The statements of one messages.send call, as PocketBase and the engine issue them.
var statements = map[string]string{
	"dup":     "SELECT user, result, seq FROM _calls WHERE id = ?",
	"conv":    "SELECT conversations.* FROM conversations WHERE conversations.id = ? LIMIT 1",
	"role":    "SELECT count(*) FROM roles WHERE user = ? AND scope = ? AND role IN (SELECT value FROM json_each(?))",
	"relConv": "SELECT count(*) FROM conversations WHERE id IN (?)",
	"relUser": "SELECT count(*) FROM users WHERE id IN (?)",
	"insert":  "INSERT INTO messages (author, conversation, created, id, internal, text) VALUES (?, ?, ?, ?, ?, ?)",
	"goLog":   "INSERT INTO _changes (tbl, rid, old, new) VALUES ('messages', ?, NULL, ?)",
	"marker":  "INSERT INTO _changes (tbl, rid, old, new) VALUES ('_call', ?, NULL, ?)",
	"calls":   "INSERT INTO _calls (id, user, result, seq, created) VALUES (?, ?, ?, ?, ?)",
}

func exec(c *config, s *shard, tx *sql.Tx, name string, args ...any) (sql.Result, error) {
	if c.prepared {
		return tx.Stmt(s.stmts[name]).Exec(args...)
	}
	return tx.Exec(statements[name], args...)
}

func queryRow(c *config, s *shard, tx *sql.Tx, name string, args ...any) *sql.Row {
	if c.prepared {
		return tx.Stmt(s.stmts[name]).QueryRow(args...)
	}
	return tx.QueryRow(statements[name], args...)
}

func body(c *config, s *shard, tx *sql.Tx, w write, tm *timers) error {
	t := time.Now()
	if c.reads {
		var u, r string
		var seq int64
		if c.dup {
			if err := queryRow(c, s, tx, "dup", w.callID).Scan(&u, &r, &seq); err != sql.ErrNoRows {
				return fmt.Errorf("dup check: %v", err)
			}
		}
		var cols [7]sql.NullString
		ptrs := make([]any, len(cols))
		for i := range cols {
			ptrs[i] = &cols[i]
		}
		if err := queryRow(c, s, tx, "conv", w.conv).Scan(ptrs...); err != nil {
			return fmt.Errorf("conv: %v", err)
		}
		var n int
		if err := queryRow(c, s, tx, "role", w.author, "ws0000000000001", `["agent","admin"]`).Scan(&n); err != nil || n == 0 {
			return fmt.Errorf("role: %v %d", err, n)
		}
	}
	t1 := time.Now()
	tm.reads.Add(int64(t1.Sub(t)))
	if c.validate {
		var n int
		if err := queryRow(c, s, tx, "relConv", w.conv).Scan(&n); err != nil || n != 1 {
			return fmt.Errorf("relConv: %v", err)
		}
		if err := queryRow(c, s, tx, "relUser", w.author).Scan(&n); err != nil || n != 1 {
			return fmt.Errorf("relUser: %v", err)
		}
	}
	t2 := time.Now()
	tm.validate.Add(int64(t2.Sub(t1)))
	created := time.Now().UTC().Format(tsLayout)
	if _, err := exec(c, s, tx, "insert", w.author, w.conv, created, w.msgID, false, w.text); err != nil {
		return fmt.Errorf("insert: %v", err)
	}
	if c.capture == "go" {
		row, _ := json.Marshal(map[string]any{"id": w.msgID, "author": w.author, "conversation": w.conv,
			"created": created, "internal": false, "text": w.text})
		if _, err := exec(c, s, tx, "goLog", w.msgID, string(row)); err != nil {
			return err
		}
	}
	t3 := time.Now()
	tm.insert.Add(int64(t3.Sub(t2)))
	if c.call {
		result := `{"id":"` + w.msgID + `"}`
		marker := `{"conn":1,"result":` + result + `}`
		r, err := exec(c, s, tx, "marker", w.callID, marker)
		if err != nil {
			return err
		}
		seq, err := r.LastInsertId()
		if err != nil {
			return err
		}
		if _, err := exec(c, s, tx, "calls", w.callID, w.author, result, seq, time.Now().UnixMilli()); err != nil {
			return err
		}
	}
	tm.call.Add(int64(time.Since(t3)))
	return nil
}

func openDB(c *config, path string) (*sql.DB, error) {
	db, err := sql.Open(sqlDriver, dsn(path))
	if err != nil {
		return nil, err
	}
	// PocketBase's write pool: one connection.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	pragmas := []string{
		"PRAGMA busy_timeout = 10000",
		"PRAGMA journal_mode = WAL",
		"PRAGMA journal_size_limit = 200000000",
		"PRAGMA synchronous = " + c.sync,
		"PRAGMA foreign_keys = ON",
		"PRAGMA temp_store = MEMORY",
		fmt.Sprintf("PRAGMA cache_size = %d", c.cache),
		fmt.Sprintf("PRAGMA wal_autocheckpoint = %d", c.ckpt),
	}
	if c.mmap > 0 {
		pragmas = append(pragmas, fmt.Sprintf("PRAGMA mmap_size = %d", c.mmap))
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
	}
	return db, nil
}

// prepareFile copies a seeded template (seeding it once) to path.
func prepareFile(c *config, path string) error {
	for _, suf := range []string{"", "-wal", "-shm"} {
		os.Remove(path + suf)
	}
	tmpl := filepath.Join(c.dir, fmt.Sprintf("template-%s-%d-%d-%d.db", driverName, c.agents, c.convs, c.msgs))
	if _, err := os.Stat(tmpl); err != nil || c.reseed {
		os.Remove(tmpl)
		if err := seed(c, tmpl); err != nil {
			return err
		}
	}
	data, err := os.ReadFile(tmpl)
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

func seed(c *config, path string) error {
	db, err := sql.Open(sqlDriver, dsn(path))
	if err != nil {
		return err
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, q := range strings.Split(schemaSQL, ";\n") {
		if strings.TrimSpace(q) == "" {
			continue
		}
		if _, err := tx.Exec(q); err != nil {
			return fmt.Errorf("%s: %w", q, err)
		}
	}
	now := time.Now().UTC()
	ts := now.Format(tsLayout)
	tx.Exec("INSERT INTO workspaces (id, name) VALUES ('ws0000000000001', 'Workspace 1')")
	for i := 1; i <= c.agents; i++ {
		uid := fmt.Sprintf("u%014d", i)
		if _, err := tx.Exec(`INSERT INTO users (id, email, emailVisibility, verified, password, tokenKey, name, avatar, created, updated)
			VALUES (?, ?, 0, 1, 'x', ?, ?, '', ?, ?)`, uid, fmt.Sprintf("agent%04d@bench.test", i), fmt.Sprintf("tk%d", i), fmt.Sprintf("Agent %d", i), ts, ts); err != nil {
			return err
		}
		if _, err := tx.Exec("INSERT INTO roles (id, user, role, scope) VALUES (?, ?, 'agent', 'ws0000000000001')", fmt.Sprintf("r%014d", i), uid); err != nil {
			return err
		}
	}
	nconv := c.convs + c.convs/4
	for j := 1; j <= nconv; j++ {
		status := "open"
		if j > c.convs {
			status = "closed"
		}
		if _, err := tx.Exec(`INSERT INTO conversations (id, workspace, subject, status, customer, created, updated)
			VALUES (?, 'ws0000000000001', ?, ?, 'u00000000000001', ?, ?)`, fmt.Sprintf("c%014d", j), fmt.Sprintf("Conversation %d", j), status, ts, ts); err != nil {
			return err
		}
	}
	total := nconv * c.msgs
	for k := 1; k <= total; k++ {
		if _, err := tx.Exec(`INSERT INTO messages (id, conversation, author, text, internal, created) VALUES (?, ?, ?, ?, 0, ?)`,
			fmt.Sprintf("m%014d", k), fmt.Sprintf("c%014d", (k-1)%nconv+1), fmt.Sprintf("u%014d", (k-1)%c.agents+1),
			fmt.Sprintf("Message %d", k), now.Add(-time.Duration(total-k)*time.Second).Format(tsLayout)); err != nil {
			return err
		}
	}
	// The triggers are installed after the seed (as `serve --sync=on` does).
	for _, q := range strings.Split(triggersSQL, ";\n") {
		if strings.TrimSpace(q) == "" {
			continue
		}
		if _, err := tx.Exec(q); err != nil {
			return fmt.Errorf("%s: %w", q, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	for _, q := range []string{"ANALYZE", "PRAGMA journal_mode = WAL", "PRAGMA wal_checkpoint(TRUNCATE)"} {
		if _, err := db.Exec(q); err != nil {
			return fmt.Errorf("%s: %w", q, err)
		}
	}
	return nil
}

// readShapes measures the sync engine's three read shapes (plain columns, prepared).
func readShapes(db *sql.DB) error {
	q1, err := db.Prepare("SELECT id, workspace, status, subject, customer, created, updated FROM conversations WHERE workspace = ? AND status = 'open'")
	if err != nil {
		return err
	}
	q2, err := db.Prepare("SELECT id, conversation, author, text, internal, created FROM messages WHERE conversation = ? ORDER BY created DESC, id DESC LIMIT 50")
	if err != nil {
		return err
	}
	q3, err := db.Prepare("SELECT id, conversation, author, text, internal, created FROM messages WHERE id = ?")
	if err != nil {
		return err
	}
	scan := func(rows *sql.Rows, err error) int {
		if err != nil {
			panic(err)
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		vals := make([]sql.RawBytes, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		n := 0
		for rows.Next() {
			rows.Scan(ptrs...)
			n++
		}
		return n
	}
	bench := func(name string, fn func(i int) int) {
		const dur = 2 * time.Second
		n, rows := 0, 0
		start := time.Now()
		for time.Since(start) < dur {
			rows += fn(n)
			n++
		}
		el := time.Since(start)
		fmt.Printf("sqlite driver=%s read %-24s %8.0f ops/s %7.1f us/op (%d rows/op)\n", driverName, name, float64(n)/el.Seconds(), float64(el.Microseconds())/float64(n), rows/n)
	}
	bench("root-filter(200 rows)", func(int) int { return scan(q1.Query("ws0000000000001")) })
	bench("latest-50-of-parent", func(i int) int { return scan(q2.Query(fmt.Sprintf("c%014d", i%200+1))) })
	bench("row-by-id", func(i int) int { return scan(q3.Query(fmt.Sprintf("m%014d", i%25000+1))) })
	return nil
}

var readerWake = make(chan struct{}, 1)

func notifyReader() {
	select {
	case readerWake <- struct{}{}:
	default:
	}
}

// startReader mimics the sync loop's reads: a separate read-only
// connection that, after every commit, opens a read transaction and reads
// the log rows after its position (parsing nothing).
func startReader(c *config, path string) (stop func()) {
	db, err := sql.Open(sqlDriver, dsn(path))
	if err != nil {
		panic(err)
	}
	db.SetMaxOpenConns(1)
	for _, p := range []string{"PRAGMA busy_timeout = 10000", "PRAGMA query_only = 1", fmt.Sprintf("PRAGMA cache_size = %d", c.cache)} {
		if _, err := db.Exec(p); err != nil {
			panic(err)
		}
	}
	var pos int64
	db.QueryRow("SELECT COALESCE(MAX(seq), 0) FROM _changes").Scan(&pos)
	done := make(chan struct{})
	var iters atomic.Int64
	go func() {
		for {
			select {
			case <-done:
				return
			case <-readerWake:
			}
			tx, err := db.Begin()
			if err != nil {
				panic(err)
			}
			rows, err := tx.Query("SELECT seq, tbl, rid, old, new FROM _changes WHERE seq > ? ORDER BY seq", pos)
			if err != nil {
				panic(err)
			}
			for rows.Next() {
				var tbl, rid string
				var old, nw sql.RawBytes
				rows.Scan(&pos, &tbl, &rid, &old, &nw)
			}
			rows.Close()
			tx.Rollback()
			iters.Add(1)
		}
	}()
	return func() {
		close(done)
		fmt.Fprintf(os.Stderr, "reader: %d iterations\n", iters.Load())
	}
}
