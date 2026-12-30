// Package sync is a Meteor-style sync engine on PocketBase: named queries
// returning declarative query trees, methods run in one transaction, a change
// log written by SQLite triggers, and one loop goroutine that keeps every
// subscription's result current and sends row-level changes over WebSockets.
package sync

import (
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	gosync "sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pocketbase/pocketbase/core"
)

// Options configure an Engine. Zero values mean the defaults noted.
type Options struct {
	Mode         string                               // "incremental" (default) or "rerun"
	Verify       bool                                 // incremental mode: compare with a full query after every batch
	Poll         time.Duration                        // read the log this often even without a wake-up; default 250ms, <0 off
	Grace        time.Duration                        // keep an unused subscription for resume this long; default 30s
	Ring         int                                  // frames kept per subscription for resume; default 256
	Queue        int                                  // frames queued per connection before it is closed; default 1024
	KeepChanges  int                                  // log rows kept behind the loop position when pruning; default 10000
	PruneEvery   time.Duration                        // default 30s
	Build        string                               // build id sent in hello; default: hash of the executable
	OnVerifyFail func(error)                          // default: panic, which logs the difference and resets the loop (recover.go)
	NoIndex      bool                                 // give every log entry to every subscription instead of routing it (for comparison)
	GroupCommit  int                                  // >1: run up to this many waiting method calls in one transaction (writer.go); default off
	Timing       bool                                 // record where the write path and the loop spend time (Engine.Timing)
	SendWait     time.Duration                        // under load, wait this long at most before an iteration for the frames of the last one to be sent; default 0
	LoopDelay    time.Duration                        // start an iteration at most this often after a wake-up (batches writes); default 0
	PrepareStmts bool                                 // prepare the engine's statements once per write transaction (direct.go dbxStmts)
	Direct       bool                                 // run the engine's statements on the driver, prepared for the life of the connection (direct.go); needs WrapDriver
	NoSavepoint  bool                                 // group commit: if a call fails, run every call of its batch again alone, as before savepoints (for comparison)
	QueueCalls   int                                  // group commit: a connection's reader goes on while up to this many of its calls are waiting; default 0: it waits for each call
	Checkpoint   bool                                 // do WAL checkpoints on a connection and goroutine of their own (checkpoint.go)
	OpenWrite    func(dbPath string) (*sql.DB, error) // opens the connection for Checkpoint; default: modernc.org/sqlite
	OpenRead     func(dbPath string) (*sql.DB, error) // opens the engine's read-only connections; default: modernc.org/sqlite
	OpenREST     []string                             // collections whose PocketBase API rules are left alone (rest.go); default: none, "*": all

	Ping             time.Duration // ping connections this often and drop those silent for 2*Ping+5s; default 20s, <0 off
	PresenceFlush    time.Duration // send a room's presence changes at most this often; default 50ms
	PresenceMaxState int           // bytes of JSON in one member's state; default 2048
	PresenceMaxJoins int           // joins per connection; default 32
	PresenceMaxRoom  int           // members per room; default 1000

	AuthSweep time.Duration // look for connections whose token has expired this often; default 15s
	Origins   []string      // other browser origins that may connect, e.g. "https://app.example.com" (exact match; the server's own always may); default: any
}

// Args are the arguments of a query or method call.
type Args map[string]any

// Str returns a string argument ("" when missing or not a string).
func (a Args) Str(k string) string { s, _ := a[k].(string); return s }

// Bool returns a bool argument (false when missing or not a bool).
func (a Args) Bool(k string) bool { b, _ := a[k].(bool); return b }

// Error is an error with a code, sent to the client as {"code","message"}.
type Error struct{ Code, Message string }

func (e *Error) Error() string { return e.Code + ": " + e.Message }

// Forbidden is the error a query or method returns when the user lacks a role.
func Forbidden(msg string) error { return &Error{"forbidden", msg} }

// BadRequest is the error a method returns when it cannot do what was asked.
// (Arguments that do not fit a typed registration are refused with bad_args.)
func BadRequest(msg string) error { return &Error{"bad_request", msg} }

func errorCode(err error) (string, string) {
	if e, ok := err.(*Error); ok {
		return e.Code, e.Message
	}
	return "internal", err.Error()
}

// QueryCtx is passed to query functions, whose reads go to the sync loop's
// snapshot, and to presence functions, which have a read transaction of their own.
type QueryCtx struct {
	User string
	sn   *snap
	e    *Engine
	desc *describer // set in describe mode (describe.go), where there is no user and e is nil

	lookups  []lookup // what Field has read
	newField bool     // Field has read a field the loop did not watch yet
}

// HasRole reports whether the user has one of roles on scope.
func (c *QueryCtx) HasRole(scope string, roles ...string) bool {
	if c.desc != nil {
		return c.desc.hasRole(scope, roles)
	}
	return hasRole(c.sn.query, c.User, scope, roles)
}

// QueryRow runs a read in that snapshot. It is NOT tracked: the function is not
// run again when the result changes. For a value that decides about access or
// about the tree, use Field.
func (c *QueryCtx) QueryRow(q string, args ...any) *sql.Row { return c.sn.tx.QueryRow(q, args...) }

// MethodCtx is passed to methods. App is the transaction's app: every write
// made through it commits or rolls back with the call.
type MethodCtx struct {
	App    core.App
	User   string
	CallID string

	e   *Engine
	st  stmts
	end bool // the method has returned
}

// HasRole reports whether the user has one of roles on scope (read in the method's transaction).
func (c *MethodCtx) HasRole(scope string, roles ...string) bool {
	return hasRole(c.st.query, c.User, scope, roles)
}

func hasRole(query func(string, []any, func([]driver.Value) error) error, user, scope string, roles []string) (found bool) {
	if user == "" || len(roles) == 0 {
		return false
	}
	args := []any{user, scope}
	for _, r := range roles {
		args = append(args, r)
	}
	q := roleSQL2 // the usual number; no new string for it
	if len(roles) != 2 {
		q = roleSQL(len(roles))
	}
	err := query(q, args, func([]driver.Value) error { found = true; return nil })
	return err == nil && found
}

func roleSQL(n int) string {
	return "SELECT 1 FROM roles WHERE user = ? AND scope = ? AND role IN (?" + strings.Repeat(", ?", n-1) + ") LIMIT 1"
}

var roleSQL2 = roleSQL(2)

// QueryFunc checks roles and returns the query tree for the arguments.
type QueryFunc func(c *QueryCtx, a Args) (*Node, error)

// MethodFunc performs writes through c.App and returns a JSON-encodable result.
type MethodFunc func(c *MethodCtx, a Args) (any, error)

// Engine is the sync engine. Register queries and methods, then Bind it to the app.
type Engine struct {
	app     core.App
	opts    Options
	queries map[string]*queryReg // read-only after Start, like methods
	methods map[string]*methodReg

	rdb    *sql.DB // the loop's own read connection
	pdb    *sql.DB // the presence functions' read connection, so that they never hold up the loop
	schema schema

	presence *presence // in-memory rooms, with a lock of their own

	unsent  unsent // frames on their way to the sockets
	wake    chan struct{}
	stop    chan struct{}
	done    chan struct{}
	mu      gosync.Mutex
	reqs    []request
	pos     atomic.Uint64 // log position the loop has processed
	connSeq atomic.Uint64
	writer  *groupWriter // Options.GroupCommit
	timing  *timing      // Options.Timing; nil records nothing

	checkpoints *checkpointer // Options.Checkpoint; nil without

	directRead, directWrite bool // Options.Direct works there (checkDirect)

	// the thin record API (thin.go); thin and thinSeen are used only while holding the write connection
	thin        map[string]*thinTable
	thinSeen    uint64
	thinVersion atomic.Uint64

	panics    atomic.Uint64 // recovered panics
	testPanic atomic.Bool   // PanicNextBatch

	upgrader websocket.Upgrader

	tracked atomic.Pointer[map[string][]string] // table -> fields read with QueryCtx.Field (lookup.go)

	// owned by the loop goroutine
	subs      map[string]*sub
	subList   []*sub // the same subscriptions in creation order (the NoIndex path iterates it)
	ix        *index
	idle      map[*sub]struct{} // subscriptions without users (in their grace period)
	iter      uint64            // loop iteration counter
	lookups   loopLookups
	nConnSubs int // client subscriptions on all connections
	conns     map[uint64]*conn
	pending   []request // acks waiting for the loop to reach their seq
	roleSeq   map[string]uint64
	stats     atomic.Value // Stats
	lastPrune time.Time
	sweep     bool   // look for expired logins in this iteration
	authSeq   uint64 // last processed log entry of an auth collection
	floor     int64  // clients at or before this position cannot resume (loop reset); -1: no reset yet
}

// New creates an engine for app.
func New(app core.App, opts Options) *Engine {
	if opts.Mode == "" {
		opts.Mode = "incremental"
	}
	if opts.Poll == 0 {
		opts.Poll = 250 * time.Millisecond
	}
	if opts.Grace == 0 {
		opts.Grace = 30 * time.Second
	}
	if opts.Ring == 0 {
		opts.Ring = 256
	}
	if opts.Queue == 0 {
		opts.Queue = 1024
	}
	if opts.KeepChanges == 0 {
		opts.KeepChanges = 10000
	}
	if opts.PruneEvery == 0 {
		opts.PruneEvery = 30 * time.Second
	}
	if opts.Ping == 0 {
		opts.Ping = 20 * time.Second
	}
	if opts.PresenceFlush == 0 {
		opts.PresenceFlush = 50 * time.Millisecond
	}
	if opts.PresenceMaxState == 0 {
		opts.PresenceMaxState = 2048
	}
	if opts.PresenceMaxJoins == 0 {
		opts.PresenceMaxJoins = 32
	}
	if opts.PresenceMaxRoom == 0 {
		opts.PresenceMaxRoom = 1000
	}
	if opts.AuthSweep <= 0 {
		opts.AuthSweep = 15 * time.Second
	}
	if opts.Build == "" {
		opts.Build = executableHash()
	}
	if opts.OnVerifyFail == nil {
		opts.OnVerifyFail = func(err error) { panic("pbsync verify: " + err.Error()) }
	}
	e := &Engine{
		app: app, opts: opts,
		queries: map[string]*queryReg{}, methods: map[string]*methodReg{},
		wake: make(chan struct{}, 1), unsent: unsent{fewer: make(chan struct{}, 1)}, stop: make(chan struct{}), done: make(chan struct{}),
		subs: map[string]*sub{}, ix: newIndex(), idle: map[*sub]struct{}{}, conns: map[uint64]*conn{}, roleSeq: map[string]uint64{},
		floor: -1, lookups: newLoopLookups(),
	}
	e.tracked.Store(&map[string][]string{})
	e.presence = newPresence(e)
	e.upgrader = upgrader
	e.upgrader.CheckOrigin = e.checkOrigin
	e.stats.Store(Stats{})
	if opts.Timing {
		e.timing = &timing{}
	}
	return e
}

// Query registers a named query with untyped arguments. The function Query
// (typed.go) checks the arguments and describes them to clients.
func (e *Engine) Query(name string, fn QueryFunc) { e.queries[name] = untypedQuery(fn) }

// Method registers a named method with untyped arguments; see the function Method.
func (e *Engine) Method(name string, fn MethodFunc) { e.methods[name] = untypedMethod(fn) }

// Build returns the build id sent to clients.
func (e *Engine) Build() string { return e.opts.Build }

// Direct reports, once the engine has started, whether Options.Direct is in
// effect for both PocketBase's write connection and the engine's read
// connections.
func (e *Engine) Direct() bool { return e.opts.Direct && e.directRead && e.directWrite }

// checkDirect finds out whether Options.Direct can work, and says so where it
// cannot: without a driver wrapped by WrapDriver the engine would use dbx and
// database/sql as before, and nothing would tell.
func (e *Engine) checkDirect() {
	if !e.opts.Direct {
		return
	}
	if tx, err := e.rdb.Begin(); err == nil {
		e.directRead = directOf(tx) != nil
		_ = tx.Rollback()
	}
	_ = e.app.RunInTransaction(func(tx core.App) error {
		_, e.directWrite = e.stmts(tx).(*directConn)
		return nil
	})
	if !e.directWrite {
		e.app.Logger().Warn("pbsync: Options.Direct has no effect on writes: PocketBase's database is not opened with a driver wrapped by WrapDriver")
	}
	if !e.directRead {
		e.app.Logger().Warn("pbsync: Options.Direct has no effect on the sync loop's reads: Options.OpenRead does not use a driver wrapped by WrapDriver")
	}
	if !e.directRead && !e.directWrite {
		e.opts.Direct = false // no probe for every transaction
	}
}

// Notify wakes the sync loop (call it after writing outside PocketBase's model API).
func (e *Engine) Notify() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// Stats is a snapshot of the loop's bookkeeping, for tests and debugging.
type Stats struct {
	Pos           uint64
	Subscriptions int // shared server-side subscriptions (including ones in their grace period)
	Connections   int
	ConnSubs      int
	Iterations    uint64        // loop iterations that read at least one log entry
	LoopTime      time.Duration // total time of those iterations
	Panics        uint64        // recovered panics, in user functions and in the engine

	Lookups         int // values read with QueryCtx.Field that client subscriptions depend on
	PresenceLookups int // the same for presence joins
}

// Stats returns the counters as of the last loop iteration (Panics and PresenceLookups: as of now).
func (e *Engine) Stats() Stats {
	st := e.stats.Load().(Stats)
	st.Panics = e.panics.Load()
	st.PresenceLookups = e.presence.nLookups()
	return st
}

// BindHooks wakes the loop after every PocketBase model write (the hooks
// fire after commit) and stops the engine when the app terminates. Register
// the WebSocket endpoint with router.GET("/sync", e.HandleWS).
func (e *Engine) BindHooks() {
	wake := func(me *core.ModelEvent) error { e.Notify(); return me.Next() }
	e.app.OnModelAfterCreateSuccess().BindFunc(wake)
	e.app.OnModelAfterUpdateSuccess().BindFunc(wake)
	e.app.OnModelAfterDeleteSuccess().BindFunc(wake)
	e.app.OnTerminate().BindFunc(func(te *core.TerminateEvent) error {
		e.Stop()
		return te.Next()
	})
}

// Start closes the REST record API (rest.go), installs triggers, opens the
// read connections and starts the loop.
func (e *Engine) Start() error {
	if err := e.LockREST(); err != nil {
		return err
	}
	s, err := loadSchema(e.app)
	if err != nil {
		return err
	}
	e.schema = s
	if err := installTriggers(e.app, s); err != nil {
		return fmt.Errorf("install triggers: %w", err)
	}
	if e.rdb, err = e.openRead(); err != nil {
		return err
	}
	if e.pdb, err = e.openRead(); err != nil { // connects on first use
		return err
	}
	var pos uint64
	if err := e.rdb.QueryRow("SELECT COALESCE(MAX(seq), 0) FROM _changes").Scan(&pos); err != nil {
		return err
	}
	e.pos.Store(pos)
	e.lastPrune = time.Now()
	e.checkDirect()
	e.bindThin()
	if err := e.startCheckpoints(); err != nil {
		return fmt.Errorf("checkpoints: %w", err)
	}
	go e.loop()
	e.startWriter()
	return nil
}

// openRead returns a pool of one read-only connection to the data database.
func (e *Engine) openRead() (db *sql.DB, err error) {
	dbPath := filepath.Join(e.app.DataDir(), "data.db")
	if e.opts.OpenRead != nil {
		db, err = e.opts.OpenRead(dbPath)
	} else {
		db, err = sql.Open("sqlite", dbPath+"?_pragma=busy_timeout(10000)&_pragma=query_only(1)&_pragma=cache_size(-32000)")
	}
	if err == nil {
		db.SetMaxOpenConns(1)
	}
	return db, err
}

// Stop ends the loop and closes every connection.
func (e *Engine) Stop() {
	select {
	case <-e.stop:
		return
	default:
	}
	close(e.stop)
	<-e.done
	if e.writer != nil {
		select {
		case <-e.writer.ended:
		case <-time.After(5 * time.Second): // in a method that takes long
		}
	}
	if e.checkpoints != nil {
		<-e.checkpoints.done
	}
	if e.rdb != nil {
		e.rdb.Close()
	}
	if e.pdb != nil {
		e.pdb.Close()
	}
}

func executableHash() string {
	p, err := os.Executable()
	if err == nil {
		if f, err := os.Open(p); err == nil {
			defer f.Close()
			h := sha256.New()
			if _, err := io.Copy(h, f); err == nil {
				return hex.EncodeToString(h.Sum(nil))[:12]
			}
		}
	}
	return fmt.Sprint(time.Now().UnixNano())
}

// Resolve runs a named query function for user against the current database
// state and returns its tree. Tests use it to compute expected results.
func (e *Engine) Resolve(user, name string, args Args) (*Node, error) {
	qf := e.queries[name]
	if qf == nil {
		return nil, &Error{"not_found", "unknown query " + jq(name)}
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	tx, err := e.rdb.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	node, _, err := e.resolve(name, qf, &QueryCtx{User: user, sn: e.snap(tx), e: e}, raw)
	return node, err
}
