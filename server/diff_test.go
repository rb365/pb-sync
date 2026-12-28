package main

// Differential test: random writes (raw SQL, several per batch so the loop
// sees multi-entry batches), then after every batch each model client's store
// must equal the oracle's evaluation of the query tree on the current data.

import (
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/pocketbase/dbx"

	pbsync "pbsync/sync"
)

const ws1, ws2 = "ws0000000000001", "ws0000000000002"

func uid(i int) string { return fmt.Sprintf("u%014d", i) }
func cid(i int) string { return fmt.Sprintf("c%014d", i) }

// registerTestQueries adds queries of every shape the engine supports.
func registerTestQueries(eng *pbsync.Engine) {
	agentOf := func(c *pbsync.QueryCtx, ws string) error {
		if !c.HasRole(ws, "agent", "admin") {
			return pbsync.Forbidden("not an agent")
		}
		return nil
	}
	users := func() *pbsync.Q { return pbsync.From("users").Fields("name") }
	// unlimited Many, unordered, with a nested One
	eng.Query("t.unlimited", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
		if err := agentOf(c, a.Str("ws")); err != nil {
			return nil, err
		}
		return pbsync.From("conversations").Where("workspace", a.Str("ws")).Fields("subject", "status").
			Many("messages", "conversation", pbsync.From("messages").Fields("text", "internal").
				One("author", "author", users())).Node(), nil
	})
	// windowed Many limit 1, and users at two levels (customer and author)
	eng.Query("t.inbox1", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
		if err := agentOf(c, a.Str("ws")); err != nil {
			return nil, err
		}
		return pbsync.From("conversations").Where("workspace", a.Str("ws")).Where("status", "open").
			Fields("subject").
			One("customer", "customer", users()).
			Many("last", "conversation", pbsync.From("messages").Fields("text").OrderDesc("created").Limit(1).
				One("author", "author", users())).Node(), nil
	})
	// windowed Many limit N; the tree depends on the caller's roles
	eng.Query("t.conv", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
		conv := a.Str("conversation")
		ws, ok := c.FieldStr("conversations", conv, "workspace")
		if !ok {
			return nil, notFound("conversation")
		}
		msgs := pbsync.From("messages").Fields("text", "internal", "author").OrderDesc("created").Limit(3).
			One("author", "author", users())
		switch {
		case c.HasRole(ws, "agent", "admin"):
		case c.HasRole(conv, "customer"):
			msgs.Where("internal", false)
		default:
			return nil, pbsync.Forbidden("no access")
		}
		return pbsync.From("conversations").Where("id", conv).Fields("subject", "status").
			Many("messages", "conversation", msgs).Node(), nil
	})
	// windowed Root, One under One (message -> conversation -> customer)
	eng.Query("t.rootwin", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
		if err := agentOf(c, ws1); err != nil {
			return nil, err
		}
		return pbsync.From("messages").Where("internal", false).Fields("text").OrderDesc("created").Limit(4).
			One("author", "author", users()).
			One("conversation", "conversation", pbsync.From("conversations").Fields("subject").WhereNot("status", "closed").
				One("customer", "customer", users())).Node(), nil
	})
	// windowed Root routed by a string condition (index key on conversation)
	eng.Query("t.rootkeyed", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
		if err := agentOf(c, ws1); err != nil {
			return nil, err
		}
		return pbsync.From("messages").Where("conversation", a.Str("conversation")).Fields("text").
			OrderDesc("created").Limit(2).One("author", "author", users()).Node(), nil
	})
	// two levels of Many, ascending window
	eng.Query("t.two", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
		if err := agentOf(c, a.Str("ws")); err != nil {
			return nil, err
		}
		return pbsync.From("workspaces").Where("id", a.Str("ws")).Fields("name").
			Many("conversations", "workspace", pbsync.From("conversations").Fields("subject", "status").OrderBy("subject").
				Many("messages", "conversation", pbsync.From("messages").Fields("text").OrderBy("created").Limit(2).
					One("author", "author", users()))).Node(), nil
	})
	// Root on users, Many via author (re-parenting by author change), unordered window
	eng.Query("t.byauthor", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
		if err := agentOf(c, ws1); err != nil {
			return nil, err
		}
		return pbsync.From("users").Where("id", a.Str("user")).Fields("name").
			Many("messages", "author", pbsync.From("messages").Fields("text").Limit(2).
				One("conversation", "conversation", pbsync.From("conversations").Fields("subject"))).Node(), nil
	})
}

type dsub struct {
	c    *client
	id   string
	q    string
	args map[string]any
	dead bool // refused when subscribed: stays ended even if access comes back later
}

func TestDifferential(t *testing.T) {
	batches := 250
	if s := os.Getenv("DIFF_BATCHES"); s != "" {
		batches, _ = strconv.Atoi(s)
	}
	modes := []struct {
		name string
		opts pbsync.Options
	}{
		{"rerun", pbsync.Options{Mode: "rerun"}},
		{"incremental", pbsync.Options{Mode: "incremental"}},
		{"incremental-verify", pbsync.Options{Mode: "incremental", Verify: true}},
	}
	for _, m := range modes {
		for _, noIndex := range []bool{false, true} {
			name := m.name
			if noIndex {
				name += "-noindex"
			}
			for _, seed := range []int64{1, 2, 3} {
				t.Run(fmt.Sprintf("%s/seed%d", name, seed), func(t *testing.T) {
					opts := m.opts
					opts.NoIndex = noIndex
					runDifferential(t, []pbsync.Options{opts}, seed, batches)
				})
			}
		}
	}
}

// TestIndexLockstep runs an engine with the routing index and one without over
// the same operation stream (two identical databases) and requires every
// client store to be equal between them after every batch, besides each
// matching the oracle.
func TestIndexLockstep(t *testing.T) {
	batches := 250
	if s := os.Getenv("DIFF_BATCHES"); s != "" {
		batches, _ = strconv.Atoi(s)
	}
	for _, mode := range []string{"incremental", "rerun"} {
		for _, seed := range []int64{4, 5} {
			t.Run(fmt.Sprintf("%s/seed%d", mode, seed), func(t *testing.T) {
				runDifferential(t, []pbsync.Options{{Mode: mode}, {Mode: mode, NoIndex: true}}, seed, batches)
			})
		}
	}
}

// fleet applies every write to all servers of a lockstep run.
type fleet struct {
	t    *testing.T
	srvs []*testServer
}

func (f *fleet) exec(q string, p dbx.Params) {
	for _, ts := range f.srvs {
		ts.exec(q, p)
	}
}

func (f *fleet) ids(table string) []string { return f.srvs[0].ids(table) }

// runDifferential drives one server per options value with the same random
// operations; see TestDifferential.
func runDifferential(t *testing.T, optsList []pbsync.Options, seed int64, batches int) {
	fixed := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	seedNow = func() time.Time { return fixed }
	defer func() { seedNow = time.Now }()
	fl := &fleet{t: t}
	for _, opts := range optsList {
		opts.Poll = -1 // only the barrier call wakes the loop: writes pile up into one batch
		fl.srvs = append(fl.srvs, newTestServer(t, opts, 6, 6, 5, registerTestQueries))
	}
	r := rand.New(rand.NewSource(seed))

	// u1 admin+agent on ws1, u2 agent on ws1, u3 agent on ws1, u4 customer of c1 only.
	fl.exec("INSERT INTO workspaces (id, name) VALUES ({:id}, 'Workspace 2')", dbx.Params{"id": ws2})
	fl.exec("DELETE FROM roles WHERE user = {:u}", dbx.Params{"u": uid(4)})
	fl.exec("INSERT INTO roles (id, user, role, scope) VALUES ('rcust000000001', {:u}, 'customer', {:c})", dbx.Params{"u": uid(4), "c": cid(1)})
	fl.exec("INSERT INTO roles (id, user, role, scope) VALUES ('ragentws2000001', {:u}, 'agent', {:ws})", dbx.Params{"u": uid(2), "ws": ws2})

	type rig struct {
		ts      *testServer
		clients []*client
		subs    []*dsub
		gen     int
	}
	var rigs []*rig
	for _, ts := range fl.srvs {
		c1, c2, c3, c4 := dial(t, ts, uid(1)), dial(t, ts, uid(2)), dial(t, ts, uid(3)), dial(t, ts, uid(4))
		subs := []*dsub{
			{c1, "a", "t.unlimited", map[string]any{"ws": ws1}, false},
			{c1, "b", "t.inbox1", map[string]any{"ws": ws1}, false},
			{c1, "c", "t.conv", map[string]any{"conversation": cid(1)}, false},
			{c1, "d", "t.rootwin", map[string]any{}, false},
			{c1, "e", "t.two", map[string]any{"ws": ws1}, false},
			{c1, "f", "t.byauthor", map[string]any{"user": uid(2)}, false},
			{c1, "g", "inbox", map[string]any{"workspace": ws1}, false},
			{c1, "h", "conversation", map[string]any{"conversation": cid(2)}, false},
			{c1, "i", "t.rootkeyed", map[string]any{"conversation": cid(3)}, false},
			{c1, "j", "t.rootkeyed", map[string]any{"conversation": cid(4)}, false},
			{c2, "a", "t.unlimited", map[string]any{"ws": ws1}, false}, // shared with c1's "a"
			{c2, "b", "t.two", map[string]any{"ws": ws2}, false},
			{c2, "c", "t.inbox1", map[string]any{"ws": ws2}, false},
			{c2, "d", "t.conv", map[string]any{"conversation": cid(2)}, false},
			{c3, "a", "t.inbox1", map[string]any{"ws": ws1}, false},
			{c3, "b", "t.conv", map[string]any{"conversation": cid(1)}, false},
			{c3, "c", "t.unlimited", map[string]any{"ws": ws2}, false},
			{c4, "a", "t.conv", map[string]any{"conversation": cid(1)}, false},
			{c4, "b", "t.conv", map[string]any{"conversation": cid(2)}, false},
			// conversations that move between the workspaces, and one that comes and goes
			{c1, "k", "t.conv", map[string]any{"conversation": cid(3)}, false},
			{c2, "e", "t.conv", map[string]any{"conversation": cid(3)}, false},
			{c3, "d", "t.conv", map[string]any{"conversation": cid(4)}, false},
			{c2, "f", "t.conv", map[string]any{"conversation": cid(8)}, false},
		}
		for _, s := range subs {
			s.c.subWait(s.id, s.q, s.args)
			ms, _ := s.c.store(s.id)
			s.dead = ms.err != nil
		}
		rigs = append(rigs, &rig{ts: ts, clients: []*client{c1, c2, c3, c4}, subs: subs})
	}

	next := 100
	newID := func(prefix string) string { next++; return fmt.Sprintf("%s%014d", prefix, next) }
	pick := func(ids []string) string {
		if len(ids) == 0 {
			return ""
		}
		return ids[r.Intn(len(ids))]
	}
	created := func() string { return fmt.Sprintf("2030-01-01 00:00:%02d.000Z", r.Intn(25)) }
	convPool := func() string { return cid(1 + r.Intn(9)) } // c8, c9 may not exist
	userPool := func() string { return uid(1 + r.Intn(8)) } // u7, u8 may not exist
	roleToggles := []struct{ user, role, scope string }{
		{uid(3), "agent", ws1}, {uid(2), "agent", ws2}, {uid(4), "customer", cid(1)},
		{uid(4), "customer", cid(2)}, {uid(3), "customer", cid(1)}, {uid(4), "agent", ws1},
	}

	type op struct {
		w  int
		fn func()
	}
	ops := []op{
		{5, func() { // insert message
			fl.exec("INSERT INTO messages (id, conversation, author, text, internal, created) VALUES ({:id}, {:c}, {:a}, {:t}, {:i}, {:cr})",
				dbx.Params{"id": newID("x"), "c": convPool(), "a": userPool(), "t": fmt.Sprint("t", r.Intn(1000)), "i": r.Intn(4) == 0, "cr": created()})
		}},
		{2, func() { // update a selected field
			fl.exec("UPDATE messages SET text = {:t} WHERE id = {:id}", dbx.Params{"t": fmt.Sprint("u", r.Intn(1000)), "id": pick(fl.ids("messages"))})
		}},
		{1, func() { // flip internal (changes membership for customers and rootwin)
			fl.exec("UPDATE messages SET internal = NOT internal WHERE id = {:id}", dbx.Params{"id": pick(fl.ids("messages"))})
		}},
		{3, func() { // delete a message
			fl.exec("DELETE FROM messages WHERE id = {:id}", dbx.Params{"id": pick(fl.ids("messages"))})
		}},
		{2, func() { // delete the newest message of a conversation (window refill)
			fl.exec("DELETE FROM messages WHERE id = (SELECT id FROM messages WHERE conversation = {:c} ORDER BY created DESC, id DESC LIMIT 1)", dbx.Params{"c": convPool()})
		}},
		{2, func() { // re-parent
			fl.exec("UPDATE messages SET conversation = {:c} WHERE id = {:id}", dbx.Params{"c": convPool(), "id": pick(fl.ids("messages"))})
		}},
		{2, func() { // change author
			fl.exec("UPDATE messages SET author = {:a} WHERE id = {:id}", dbx.Params{"a": userPool(), "id": pick(fl.ids("messages"))})
		}},
		{3, func() { // sort key change (ties are common)
			fl.exec("UPDATE messages SET created = {:cr} WHERE id = {:id}", dbx.Params{"cr": created(), "id": pick(fl.ids("messages"))})
		}},
		{2, func() { // toggle conversation status
			fl.exec("UPDATE conversations SET status = CASE status WHEN 'open' THEN 'closed' ELSE 'open' END WHERE id = {:id}", dbx.Params{"id": convPool()})
		}},
		{1, func() { // unselected conversation field
			fl.exec("UPDATE conversations SET created = {:cr} WHERE id = {:id}", dbx.Params{"cr": created(), "id": convPool()})
		}},
		{1, func() { // selected conversation field and sort key of t.two
			fl.exec("UPDATE conversations SET subject = {:s} WHERE id = {:id}", dbx.Params{"s": fmt.Sprint("S", r.Intn(5)), "id": convPool()})
		}},
		{1, func() { // move a conversation to the other workspace
			fl.exec("UPDATE conversations SET workspace = CASE workspace WHEN {:a} THEN {:b} ELSE {:a} END WHERE id = {:id}",
				dbx.Params{"a": ws1, "b": ws2, "id": cid(3 + r.Intn(7))})
		}},
		{1, func() { // create c8/c9 if missing
			id := cid(8 + r.Intn(2))
			fl.exec("INSERT OR IGNORE INTO conversations (id, workspace, subject, status, customer, created, updated) VALUES ({:id}, {:ws}, 'New', 'open', {:cu}, {:cr}, {:cr})",
				dbx.Params{"id": id, "ws": pick([]string{ws1, ws2}), "cu": userPool(), "cr": created()})
		}},
		{1, func() { // delete c8/c9 (messages stay, orphaned)
			fl.exec("DELETE FROM conversations WHERE id = {:id}", dbx.Params{"id": cid(8 + r.Intn(2))})
		}},
		{1, func() { // change a conversation's customer
			fl.exec("UPDATE conversations SET customer = {:u} WHERE id = {:id}", dbx.Params{"u": userPool(), "id": convPool()})
		}},
		{1, func() { // delete a referenced user (u5..u8: never one of the clients)
			fl.exec("DELETE FROM users WHERE id = {:id}", dbx.Params{"id": uid(5 + r.Intn(4))})
		}},
		{1, func() { // (re)create a user
			id := uid(5 + r.Intn(4))
			fl.exec("INSERT OR IGNORE INTO users (id, email, emailVisibility, verified, password, tokenKey, name, avatar, created, updated) VALUES ({:id}, '', 0, 0, 'x', {:tk}, {:n}, '', '', '')",
				dbx.Params{"id": id, "tk": "tk" + id, "n": "Re " + id})
		}},
		{1, func() { // selected user field
			fl.exec("UPDATE users SET name = {:n} WHERE id = {:id}", dbx.Params{"n": fmt.Sprint("N", r.Intn(100)), "id": userPool()})
		}},
		{1, func() { // unselected user field
			fl.exec("UPDATE users SET emailVisibility = NOT emailVisibility WHERE id = {:id}", dbx.Params{"id": userPool()})
		}},
		{2, func() { // a parent enters, then its new child's older entries replay (snapshot reads see end values)
			c, m := convPool(), newID("x")
			fl.exec("UPDATE conversations SET status = CASE status WHEN 'open' THEN 'closed' ELSE 'open' END WHERE id = {:id}", dbx.Params{"id": c})
			fl.exec("INSERT INTO messages (id, conversation, author, text, internal, created) VALUES ({:id}, {:c}, {:a}, 'v1', 0, {:cr})",
				dbx.Params{"id": m, "c": c, "a": userPool(), "cr": created()})
			fl.exec("UPDATE messages SET text = 'v2', created = {:cr} WHERE id = {:id}", dbx.Params{"cr": created(), "id": m})
			if r.Intn(2) == 0 {
				fl.exec("UPDATE messages SET author = {:a}, internal = NOT internal WHERE id = {:id}", dbx.Params{"a": userPool(), "id": m})
			}
		}},
		{1, func() { // move a conversation in, then write to it and move one of its messages out
			c := cid(3 + r.Intn(7))
			fl.exec("UPDATE conversations SET workspace = CASE workspace WHEN {:a} THEN {:b} ELSE {:a} END WHERE id = {:id}",
				dbx.Params{"a": ws1, "b": ws2, "id": c})
			fl.exec("INSERT INTO messages (id, conversation, author, text, internal, created) VALUES ({:id}, {:c}, {:a}, 'w', 0, {:cr})",
				dbx.Params{"id": newID("x"), "c": c, "a": userPool(), "cr": created()})
			fl.exec("UPDATE messages SET conversation = {:c2} WHERE id = (SELECT id FROM messages WHERE conversation = {:c} ORDER BY created DESC, id DESC LIMIT 1 OFFSET 1)",
				dbx.Params{"c": c, "c2": convPool()})
		}},
		{1, func() { // insert, re-parent twice, delete or keep, all in one batch
			m := newID("x")
			fl.exec("INSERT INTO messages (id, conversation, author, text, internal, created) VALUES ({:id}, {:c}, {:a}, 'z', 0, {:cr})",
				dbx.Params{"id": m, "c": convPool(), "a": userPool(), "cr": created()})
			fl.exec("UPDATE messages SET conversation = {:c} WHERE id = {:id}", dbx.Params{"c": convPool(), "id": m})
			fl.exec("UPDATE messages SET conversation = {:c}, created = {:cr} WHERE id = {:id}", dbx.Params{"c": convPool(), "cr": created(), "id": m})
			if r.Intn(2) == 0 {
				fl.exec("DELETE FROM messages WHERE id = {:id}", dbx.Params{"id": m})
			}
		}},
		{1, func() { // delete a referenced user and create it again in the same batch
			id := uid(5 + r.Intn(2))
			fl.exec("DELETE FROM users WHERE id = {:id}", dbx.Params{"id": id})
			fl.exec("INSERT INTO users (id, email, emailVisibility, verified, password, tokenKey, name, avatar, created, updated) VALUES ({:id}, '', 0, 0, 'x', {:tk}, {:n}, '', '', '')",
				dbx.Params{"id": id, "tk": "tk" + id, "n": fmt.Sprint("Back ", r.Intn(9))})
		}},
		{2, func() { // grant or revoke a role
			rt := roleToggles[r.Intn(len(roleToggles))]
			p := dbx.Params{"u": rt.user, "r": rt.role, "s": rt.scope, "id": newID("r")}
			var n int
			_ = fl.srvs[0].app.DB().NewQuery("SELECT count(*) FROM roles WHERE user = {:u} AND role = {:r} AND scope = {:s}").Bind(p).Row(&n)
			if n > 0 {
				fl.exec("DELETE FROM roles WHERE user = {:u} AND role = {:r} AND scope = {:s}", p)
			} else {
				fl.exec("INSERT INTO roles (id, user, role, scope) VALUES ({:id}, {:u}, {:r}, {:s})", p)
			}
		}},
	}
	total := 0
	for _, o := range ops {
		total += o.w
	}
	nops := 0
	multi := 0
	for b := 0; b < batches; b++ {
		n := 1 + r.Intn(10)
		if n > 1 {
			multi++
		}
		for i := 0; i < n; i++ {
			x := r.Intn(total)
			for _, o := range ops {
				if x < o.w {
					o.fn()
					break
				}
				x -= o.w
			}
		}
		nops += n
		for _, rg := range rigs {
			ts, subs := rg.ts, rg.subs
			for _, c := range rg.clients {
				if a := c.call("test.barrier", nil); a.err != nil {
					t.Fatalf("barrier: %+v", a.err)
				}
			}
			ts.checkVerify()
			data := dumpTables(t, ts.app, "users", "workspaces", "conversations", "messages", "roles")
			for _, s := range subs {
				node, err := ts.eng.Resolve(s.c.user, s.q, s.args)
				ms, store := s.c.store(s.id)
				if err != nil {
					if ms.err == nil {
						t.Fatalf("batch %d: %s/%s %s: query fails (%v) but the subscription is live", b, s.c.user, s.id, s.q, err)
					}
					continue
				}
				if ms.err != nil && s.dead {
					continue
				}
				if ms.err != nil {
					t.Fatalf("batch %d: %s/%s %s: subscription ended (%+v) but the query resolves", b, s.c.user, s.id, s.q, ms.err)
				}
				if d := compareStore(store, oracle(node, data)); d != "" {
					t.Fatalf("batch %d (seed %d): %s/%s %s: %s", b, seed, s.c.user, s.id, s.q, d)
				}
			}
		}
		// lockstep: the same subscription has the same store on every server
		for _, rg := range rigs[1:] {
			for i, s := range rg.subs {
				s0 := rigs[0].subs[i]
				m0, st0 := s0.c.store(s0.id)
				m1, st1 := s.c.store(s.id)
				if (m0.err == nil) != (m1.err == nil) {
					t.Fatalf("batch %d: %s %s ended on one server only", b, s.c.user, s.q)
				}
				if d := compareStore(st1, st0); d != "" {
					t.Fatalf("batch %d: %s %s differs between servers: %s", b, s.c.user, s.q, d)
				}
			}
		}
		// ended subscriptions are subscribed again under a new id
		for _, rg := range rigs {
			for _, s := range rg.subs {
				if ms, _ := s.c.store(s.id); ms.err != nil {
					rg.gen++
					s.id = fmt.Sprintf("%s.%d", s.id[:1], rg.gen)
					s.c.subWait(s.id, s.q, s.args)
					ms, _ := s.c.store(s.id)
					s.dead = ms.err != nil
				}
			}
		}
	}
	for _, rg := range rigs {
		st := rg.ts.eng.Stats()
		t.Logf("%d batches (%d with several writes), %d write ops, %d shared subscriptions for %d client subscriptions",
			batches, multi, nops, st.Subscriptions, st.ConnSubs)
	}
}

// TestIndexSkipsReplay builds the batch the routing argument is about: a keyed
// windowed Root refills from the end-of-batch snapshot and so holds a row whose
// earlier entries (in another conversation) are then not routed to it. Index
// on and off must both end equal to the oracle.
func TestIndexSkipsReplay(t *testing.T) {
	for _, mode := range []string{"incremental", "rerun"} {
		for _, noIndex := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/noindex=%v", mode, noIndex), func(t *testing.T) {
				ts := newTestServer(t, pbsync.Options{Mode: mode, NoIndex: noIndex, Verify: mode == "incremental", Poll: -1}, 3, 6, 4, registerTestQueries)
				c := dial(t, ts, uid(1))
				args := map[string]any{"conversation": cid(3)}
				c.subWait("k", "t.rootkeyed", args)
				// one batch: the newest message of c3 leaves its full window (refill reads
				// the snapshot, which already has x1 in c3 as the newest), then x1's own
				// entries replay: inserted in c5 (matches no key of the sub), then moved to c3.
				ts.exec("DELETE FROM messages WHERE id = (SELECT id FROM messages WHERE conversation = {:c} ORDER BY created DESC, id DESC LIMIT 1)", dbx.Params{"c": cid(3)})
				ts.exec("INSERT INTO messages (id, conversation, author, text, internal, created) VALUES ('x1', {:c}, {:a}, 'first', 0, '2031-01-01 00:00:00.000Z')", dbx.Params{"c": cid(5), "a": uid(2)})
				ts.exec("UPDATE messages SET text = 'elsewhere' WHERE id = 'x1'", nil)
				ts.exec("UPDATE messages SET conversation = {:c}, text = 'final' WHERE id = 'x1'", dbx.Params{"c": cid(3)})
				c.call("test.barrier", nil)
				ts.checkVerify()
				checkSub(t, ts, c, "k", "t.rootkeyed", args)
				if _, st := c.store("k"); st[0]["x1"].row["text"] != "final" {
					t.Fatalf("x1: %+v", st[0]["x1"])
				}
			})
		}
	}
}
