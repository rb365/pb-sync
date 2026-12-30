package main

// Test harness: an in-process server, a Go model client that applies frames
// to a per-query store exactly as the JS client does, and an oracle that
// evaluates a query tree in Go over a dump of the tables.

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/apis"
	"github.com/pocketbase/pocketbase/core"

	pbsync "pbsync/sync"
)

type testServer struct {
	t   *testing.T
	app core.App
	eng *pbsync.Engine
	url string
	mux http.Handler

	mu         sync.Mutex
	verifyErrs []error
}

// newTestServer bootstraps a fresh app in a temp dir, seeds it, and serves it
// (PocketBase router + /sync) on an httptest server.
func newTestServer(t *testing.T, opts pbsync.Options, agents, convs, msgs int, extra func(*pbsync.Engine)) *testServer {
	t.Helper()
	ts := &testServer{t: t}
	opts = writePathOptions(t, opts)
	opts.OpenRead, opts.OpenWrite = nativeOpenRead, nativeOpenWrite
	app := core.NewBaseApp(core.BaseAppConfig{DataDir: t.TempDir(), DBConnect: nativeConnect})
	if err := app.Bootstrap(); err != nil {
		t.Fatal(err)
	}
	if err := ensureSchema(app); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(seed(app, agents, convs, msgs), seedBench(app)); err != nil {
		t.Fatal(err)
	}
	r, err := apis.NewRouter(app)
	if err != nil {
		t.Fatal(err)
	}
	if opts.OnVerifyFail == nil {
		opts.OnVerifyFail = func(err error) {
			ts.mu.Lock()
			ts.verifyErrs = append(ts.verifyErrs, err)
			ts.mu.Unlock()
		}
	}
	eng := pbsync.New(app, opts)
	registerDemo(eng)
	if err := registerBench(app, eng); err != nil {
		t.Fatal(err)
	}
	// The engine's presence tests use the demo's presence with states of their
	// own (strings, numbers, 100 kB). TestDemoPresenceState covers the real one.
	conversationPresence(eng).UncheckedState()
	eng.Method("test.barrier", func(*pbsync.MethodCtx, pbsync.Args) (any, error) { return "ok", nil })
	if extra != nil {
		extra(eng)
	}
	if err := eng.Start(); err != nil {
		t.Fatal(err)
	}
	if opts.Direct && !eng.Direct() {
		t.Fatal("Options.Direct is set and has no effect: the test database is not opened with the wrapped driver")
	}
	eng.BindHooks()
	r.GET("/sync", eng.HandleWS)
	mux, err := r.BuildMux()
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		srv.Close()
		eng.Stop()
		_ = app.ResetBootstrapState()
	})
	ts.app, ts.eng, ts.mux, ts.url = app, eng, mux, "ws"+strings.TrimPrefix(srv.URL, "http")+"/sync"
	return ts
}

func (ts *testServer) checkVerify() {
	ts.t.Helper()
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if len(ts.verifyErrs) > 0 {
		ts.t.Fatalf("verify failed: %v", ts.verifyErrs[0])
	}
}

func (ts *testServer) token(user string) string {
	ts.t.Helper()
	rec, err := ts.app.FindRecordById("users", user)
	if err != nil {
		ts.t.Fatal(err)
	}
	tok, err := rec.NewAuthToken()
	if err != nil {
		ts.t.Fatal(err)
	}
	return tok
}

func (ts *testServer) http() string {
	return "http" + strings.TrimSuffix(strings.TrimPrefix(ts.url, "ws"), "/sync")
}

// exec runs a raw SQL write. The triggers log it; nothing wakes the loop.
func (ts *testServer) exec(q string, params dbx.Params) {
	ts.t.Helper()
	if _, err := ts.app.NonconcurrentDB().NewQuery(q).Bind(params).Execute(); err != nil {
		ts.t.Fatalf("%s: %v", q, err)
	}
}

// ids returns the ids of a table, sorted.
func (ts *testServer) ids(table string) []string {
	ts.t.Helper()
	var ids []string
	if err := ts.app.DB().NewQuery("SELECT id FROM " + table + " ORDER BY id").Column(&ids); err != nil {
		ts.t.Fatal(err)
	}
	return ids
}

// ---- model client ----

type wireErr struct{ Code, Message string }

type shapeLevel struct {
	Name   string `json:"name"`
	Kind   string `json:"kind"`
	Parent int    `json:"parent"`
	Via    string `json:"via"`
	Order  string `json:"order"`
	Desc   bool   `json:"desc"`
	Limit  int    `json:"limit"`
}

type mRow struct {
	parent string
	row    map[string]any
}

type mSub struct {
	shape  []shapeLevel
	levels []map[string]mRow
	err    *wireErr
	ready  bool
	frames int // sync entries received for this sub

	resets   int            // reset entries received
	lastCh   int            // changes in the last entry
	addFrame map[string]int // row id -> frame number of its last add
}

type ack struct {
	result json.RawMessage
	err    *wireErr
	frame  int // frame number the ack arrived in
}

type client struct {
	t     *testing.T
	ws    *websocket.Conn
	user  string
	build string

	mu      sync.Mutex
	cond    *sync.Cond
	seq     uint64
	subs    map[string]*mSub
	acks    map[string]ack
	closed  bool
	nframes int
	bytes   int

	presence map[string]*mPresence // by join id
	protoErr *wireErr              // the last "err" message
}

func dial(t *testing.T, ts *testServer, user string) *client {
	t.Helper()
	return dialToken(t, ts, ts.token(user))
}

func dialToken(t *testing.T, ts *testServer, token string) *client {
	t.Helper()
	ws, _, err := websocket.DefaultDialer.Dial(ts.url, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := &client{t: t, ws: ws, subs: map[string]*mSub{}, acks: map[string]ack{}, presence: map[string]*mPresence{}}
	c.cond = sync.NewCond(&c.mu)
	if err := ws.WriteJSON(map[string]any{"t": "auth", "token": token}); err != nil {
		t.Fatal(err)
	}
	var hello struct{ T, User, Build string }
	if err := ws.ReadJSON(&hello); err != nil || hello.T != "hello" {
		t.Fatalf("hello: %v %+v", err, hello)
	}
	c.user, c.build = hello.User, hello.Build
	go c.read()
	t.Cleanup(func() { c.close() })
	return c
}

func (c *client) close() {
	c.ws.Close()
}

func (c *client) read() {
	for {
		_, data, err := c.ws.ReadMessage()
		if err != nil {
			c.mu.Lock()
			c.closed = true
			c.cond.Broadcast()
			c.mu.Unlock()
			return
		}
		var f struct {
			T             string `json:"t"`
			Code, Message string // err
			Seq           uint64 `json:"seq"`
			Subs          []struct {
				ID    string            `json:"id"`
				Reset bool              `json:"reset"`
				Shape []shapeLevel      `json:"shape"`
				Ch    []json.RawMessage `json:"ch"`
				Error *wireErr          `json:"error"`
			} `json:"subs"`
			Acks []struct {
				ID     string          `json:"id"`
				Result json.RawMessage `json:"result"`
				Error  *wireErr        `json:"error"`
			} `json:"acks"`
		}
		if err := json.Unmarshal(data, &f); err != nil {
			panic(err)
		}
		c.mu.Lock()
		c.nframes++
		c.bytes += len(data)
		if f.T == "err" {
			c.protoErr = &wireErr{f.Code, f.Message}
		}
		if f.T == "presence" {
			c.applyPresence(data)
		}
		if f.T == "sync" {
			for _, e := range f.Subs {
				s := c.subs[e.ID]
				if s == nil {
					continue
				}
				s.frames++
				if e.Error != nil {
					s.levels, s.shape, s.err, s.ready = nil, nil, e.Error, false
					continue
				}
				if e.Reset {
					s.shape = e.Shape
					s.levels = make([]map[string]mRow, len(e.Shape))
					for i := range s.levels {
						s.levels[i] = map[string]mRow{}
					}
				}
				if e.Reset {
					s.resets++
				}
				s.lastCh = len(e.Ch)
				for _, ch := range e.Ch {
					if id := applyModel(s.levels, ch); id != "" {
						if s.addFrame == nil {
							s.addFrame = map[string]int{}
						}
						s.addFrame[id] = c.nframes
					}
				}
				s.ready = true
			}
			c.seq = f.Seq
			// acks after the frame's changes: the call's effects are visible first
			for _, a := range f.Acks {
				if _, dup := c.acks[a.ID]; dup {
					panic("second ack for call " + a.ID)
				}
				c.acks[a.ID] = ack{a.Result, a.Error, c.nframes}
			}
		}
		c.cond.Broadcast()
		c.mu.Unlock()
	}
}

// applyModel applies one change; it returns the id of an added row.
func applyModel(levels []map[string]mRow, raw json.RawMessage) string {
	var ch []json.RawMessage
	if err := json.Unmarshal(raw, &ch); err != nil {
		panic(err)
	}
	var op, id string
	var lv int
	json.Unmarshal(ch[0], &op)
	json.Unmarshal(ch[1], &lv)
	json.Unmarshal(ch[2], &id)
	switch op {
	case "a":
		var parent string
		var row map[string]any
		json.Unmarshal(ch[3], &parent)
		json.Unmarshal(ch[4], &row)
		levels[lv][id] = mRow{parent, row}
		return id
	case "c":
		var row map[string]any
		json.Unmarshal(ch[3], &row)
		if e, ok := levels[lv][id]; ok {
			e.row = row
			levels[lv][id] = e
		} else {
			panic("change for a row the client does not have: " + string(raw))
		}
	case "d":
		if _, ok := levels[lv][id]; !ok {
			panic("delete of a row the client does not have: " + string(raw))
		}
		delete(levels[lv], id)
	}
	return ""
}

func (c *client) send(m map[string]any) {
	c.t.Helper()
	if err := c.ws.WriteJSON(m); err != nil {
		c.t.Fatal(err)
	}
}

// wait blocks until cond holds (checked under the lock) or fails after 10 s.
func (c *client) wait(what string, cond func() bool) {
	c.t.Helper()
	c.waitFor(10*time.Second, what, cond)
}

func (c *client) waitFor(d time.Duration, what string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(d)
	timer := time.AfterFunc(d, func() { c.mu.Lock(); c.cond.Broadcast(); c.mu.Unlock() })
	defer timer.Stop()
	c.mu.Lock()
	defer c.mu.Unlock()
	for !cond() {
		if time.Now().After(deadline) || c.closed {
			c.t.Fatalf("timeout/closed waiting for %s (user %s)", what, c.user)
		}
		c.cond.Wait()
	}
}

func (c *client) sub(id, q string, args map[string]any, since *uint64) {
	c.mu.Lock()
	c.subs[id] = &mSub{}
	c.mu.Unlock()
	m := map[string]any{"t": "sub", "id": id, "q": q, "args": args}
	if since != nil {
		m["since"] = *since
	}
	c.send(m)
}

// subWait subscribes and waits for the first answer (data or error).
func (c *client) subWait(id, q string, args map[string]any) {
	c.t.Helper()
	c.sub(id, q, args, nil)
	c.wait("sub "+id, func() bool { s := c.subs[id]; return s.ready || s.err != nil })
}

var callSeq int
var callMu sync.Mutex

// call sends a method call with the given id ("" = new) and waits for its ack.
func (c *client) callID(id, m string, args map[string]any) ack {
	c.t.Helper()
	if id == "" {
		callMu.Lock()
		callSeq++
		id = fmt.Sprintf("call-%d-%d", time.Now().UnixNano(), callSeq)
		callMu.Unlock()
	}
	c.send(map[string]any{"t": "call", "id": id, "m": m, "args": args})
	var a ack
	c.wait("ack "+id, func() bool {
		var ok bool
		a, ok = c.acks[id]
		return ok
	})
	return a
}

func (c *client) call(m string, args map[string]any) ack { return c.callID("", m, args) }

// snapshot returns a copy of a sub's store (under the lock).
func (c *client) store(id string) (*mSub, []map[string]mRow) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.subs[id]
	if s == nil || s.levels == nil {
		return s, nil
	}
	cp := make([]map[string]mRow, len(s.levels))
	for i, l := range s.levels {
		cp[i] = map[string]mRow{}
		for k, v := range l {
			cp[i][k] = v
		}
	}
	return s, cp
}

// ---- oracle ----

// dumpTables reads every row of the given tables as decoded JSON values.
// Booleans are rendered from the declared column type, independent of the engine.
func dumpTables(t *testing.T, app core.App, tables ...string) map[string][]map[string]any {
	t.Helper()
	out := map[string][]map[string]any{}
	for _, tbl := range tables {
		var cols []struct {
			Name string `db:"name"`
			Type string `db:"type"`
		}
		if err := app.DB().NewQuery("SELECT name, type FROM pragma_table_info('" + tbl + "')").All(&cols); err != nil {
			t.Fatal(err)
		}
		var parts []string
		for _, c := range cols {
			if c.Name == "password" || c.Name == "tokenKey" {
				continue
			}
			expr := `"` + c.Name + `"`
			if strings.HasPrefix(c.Type, "BOOLEAN") {
				expr = "json(CASE WHEN " + expr + " THEN 'true' ELSE 'false' END)"
			}
			parts = append(parts, "'"+c.Name+"', "+expr)
		}
		var rows []string
		if err := app.DB().NewQuery("SELECT json_object(" + strings.Join(parts, ", ") + ") FROM " + tbl).Column(&rows); err != nil {
			t.Fatal(err)
		}
		for _, r := range rows {
			var m map[string]any
			if err := json.Unmarshal([]byte(r), &m); err != nil {
				t.Fatal(err)
			}
			out[tbl] = append(out[tbl], m)
		}
	}
	return out
}

func oracleCmp(a, b any) int {
	cls := func(v any) int {
		switch v.(type) {
		case nil:
			return 0
		case float64, bool:
			return 1
		}
		return 2
	}
	num := func(v any) float64 {
		if b, ok := v.(bool); ok {
			if b {
				return 1
			}
			return 0
		}
		return v.(float64)
	}
	ca, cb := cls(a), cls(b)
	switch {
	case ca != cb:
		return ca - cb
	case ca == 1:
		x, y := num(a), num(b)
		if x < y {
			return -1
		} else if x > y {
			return 1
		}
	case ca == 2:
		return strings.Compare(a.(string), b.(string))
	}
	return 0
}

func condMatch(r map[string]any, conds []pbsync.Cond) bool {
	for _, c := range conds {
		v := r[c.Field]
		var eq bool
		switch w := c.Value.(type) {
		case bool:
			b, ok := v.(bool)
			eq = ok && b == w
		case string:
			s, ok := v.(string)
			eq = ok && s == w
		case int:
			f, ok := v.(float64)
			eq = ok && f == float64(w)
		}
		if eq != (c.Op == "=") {
			return false
		}
	}
	return true
}

// oracle evaluates a tree: per level (depth-first order), id -> (parent, projected row).
func oracle(n *pbsync.Node, data map[string][]map[string]any) []map[string]mRow {
	var out []map[string]mRow
	var walk func(n *pbsync.Node, kind pbsync.Kind, parentRows map[string]mRow)
	walk = func(n *pbsync.Node, kind pbsync.Kind, parentRows map[string]mRow) {
		lv := map[string]mRow{}
		out = append(out, lv)
		send := map[string]bool{}
		for _, f := range n.Fields {
			send[f] = true
		}
		if n.Order != "" {
			send[n.Order] = true
		}
		for _, c := range n.Children {
			if c.Kind == pbsync.One {
				send[c.Via] = true
			}
		}
		delete(send, "id")
		project := func(r map[string]any) map[string]any {
			p := map[string]any{}
			for f := range send {
				p[f] = r[f]
			}
			return p
		}
		sortRows := func(rs []map[string]any) {
			sort.Slice(rs, func(i, j int) bool {
				c := 0
				if n.Order != "" {
					c = oracleCmp(rs[i][n.Order], rs[j][n.Order])
				}
				if c == 0 {
					c = strings.Compare(rs[i]["id"].(string), rs[j]["id"].(string))
				}
				if n.Desc {
					return c > 0
				}
				return c < 0
			})
		}
		take := func(rs []map[string]any, parent string) {
			sortRows(rs)
			if n.Limit > 0 && len(rs) > n.Limit {
				rs = rs[:n.Limit]
			}
			for _, r := range rs {
				lv[r["id"].(string)] = mRow{parent, project(r)}
			}
		}
		rows := data[n.Table]
		switch kind {
		case pbsync.Root:
			var rs []map[string]any
			for _, r := range rows {
				if condMatch(r, n.Where) {
					rs = append(rs, r)
				}
			}
			take(rs, "")
		case pbsync.Many:
			by := map[string][]map[string]any{}
			for _, r := range rows {
				p, _ := r[n.Via].(string)
				if _, ok := parentRows[p]; ok && condMatch(r, n.Where) {
					by[p] = append(by[p], r)
				}
			}
			for p, rs := range by {
				take(rs, p)
			}
		case pbsync.One:
			byID := map[string]map[string]any{}
			for _, r := range rows {
				byID[r["id"].(string)] = r
			}
			for _, pr := range parentRows {
				t, _ := pr.row[n.Via].(string)
				if r := byID[t]; r != nil && condMatch(r, n.Where) {
					lv[t] = mRow{"", project(r)}
				}
			}
		}
		// children need the full parent rows only for One links, which are projected
		for _, c := range n.Children {
			walk(c, c.Kind, lv)
		}
	}
	walk(n, pbsync.Root, nil)
	return out
}

// compareStore returns a description of the first difference, or "".
func compareStore(got, want []map[string]mRow) string {
	if len(got) != len(want) {
		return fmt.Sprintf("levels: got %d want %d", len(got), len(want))
	}
	for i := range want {
		for id, w := range want[i] {
			g, ok := got[i][id]
			if !ok {
				return fmt.Sprintf("level %d: missing row %s %v", i, id, w)
			}
			if g.parent != w.parent {
				return fmt.Sprintf("level %d: row %s parent %q want %q", i, id, g.parent, w.parent)
			}
			if !reflect.DeepEqual(g.row, w.row) {
				return fmt.Sprintf("level %d: row %s = %v want %v", i, id, g.row, w.row)
			}
		}
		for id, g := range got[i] {
			if _, ok := want[i][id]; !ok {
				return fmt.Sprintf("level %d: extra row %s %v", i, id, g)
			}
		}
	}
	return ""
}

// writePathOptions applies the write-path options from the environment, so
// the whole suite can run with each of them on:
//
//	PBSYNC_TEST_GROUP_COMMIT=16 PBSYNC_TEST_RAW_SEND=1 PBSYNC_TEST_TIMING=1 PBSYNC_TEST_PREPARE=1 PBSYNC_TEST_LOOP_DELAY=2ms go test ./...
//	PBSYNC_TEST_DIRECT=0 PBSYNC_TEST_THIN=1 PBSYNC_TEST_CHECKPOINT=1 PBSYNC_TEST_SEND_WAIT=1 PBSYNC_TEST_QUEUE_CALLS=16
func writePathOptions(t *testing.T, opts pbsync.Options) pbsync.Options {
	if n, _ := strconv.Atoi(os.Getenv("PBSYNC_TEST_GROUP_COMMIT")); n > 0 {
		opts.GroupCommit = n
	}
	opts.Timing = opts.Timing || os.Getenv("PBSYNC_TEST_TIMING") == "1"
	opts.PrepareStmts = opts.PrepareStmts || os.Getenv("PBSYNC_TEST_PREPARE") == "1"
	if d, err := time.ParseDuration(os.Getenv("PBSYNC_TEST_LOOP_DELAY")); err == nil {
		opts.LoopDelay = d
	}
	if n, _ := strconv.Atoi(os.Getenv("PBSYNC_TEST_QUEUE_CALLS")); n > 0 {
		opts.QueueCalls = n
	}
	if os.Getenv("PBSYNC_TEST_SEND_WAIT") == "1" {
		opts.SendWait = 4 * time.Millisecond
	}
	// On by default, as in the server; PBSYNC_TEST_DIRECT=0 runs the suite through dbx.
	opts.Direct = os.Getenv("PBSYNC_TEST_DIRECT") != "0"
	opts.Checkpoint = opts.Checkpoint || os.Getenv("PBSYNC_TEST_CHECKPOINT") == "1"
	if os.Getenv("PBSYNC_TEST_THIN") == "1" {
		thinMethods = true
		t.Cleanup(func() { thinMethods = false })
	}
	if os.Getenv("PBSYNC_TEST_RAW_SEND") == "1" {
		rawSend = true
		t.Cleanup(func() { rawSend = false })
	}
	return opts
}
