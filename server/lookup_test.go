package main

import (
	"fmt"
	"reflect"
	gosync "sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"

	pbsync "pbsync/sync"
)

// lookupServer has a second workspace: user 2 is an agent of both, the others of the first.
func lookupServer(t *testing.T, opts pbsync.Options, extra func(*pbsync.Engine)) *testServer {
	t.Helper()
	opts.PresenceFlush = testFlush
	ts := newTestServer(t, opts, 4, 4, 3, extra)
	ts.exec("INSERT INTO workspaces (id, name) VALUES ({:id}, 'Workspace 2')", dbx.Params{"id": ws2})
	ts.exec("INSERT INTO roles (id, user, role, scope) VALUES ('ragentws2000001', {:u}, 'agent', {:ws})", dbx.Params{"u": uid(2), "ws": ws2})
	return ts
}

// move puts a conversation into a workspace, with PocketBase's own API.
func (ts *testServer) move(conv, ws string) {
	ts.t.Helper()
	rec, err := ts.app.FindRecordById("conversations", conv)
	if err != nil {
		ts.t.Fatal(err)
	}
	rec.Set("workspace", ws)
	if err := ts.app.Save(rec); err != nil {
		ts.t.Fatal(err)
	}
}

func (c *client) waitSubErr(id, code string) {
	c.t.Helper()
	c.wait("end of "+id, func() bool { return c.subs[id].err != nil })
	if e := c.subs[id].err; e.Code != code {
		c.t.Fatalf("%s ended with %+v, want %s", id, e, code)
	}
}

func (ts *testServer) wantLookups(c *client, n int) {
	ts.t.Helper()
	c.call("test.barrier", nil)
	if st := ts.eng.Stats(); st.Lookups != n {
		ts.t.Fatalf("%d lookups, want %d", st.Lookups, n)
	}
}

func TestLookupMove(t *testing.T) {
	for _, mode := range []string{"incremental", "rerun"} {
		t.Run(mode, func(t *testing.T) {
			ts := lookupServer(t, pbsync.Options{Mode: mode}, nil)
			both, one := dial(t, ts, uid(2)), dial(t, ts, uid(3))
			conv := map[string]any{"conversation": cid(1)}
			both.subWait("s", "conversation", conv)
			one.subWait("s", "conversation", conv)
			one.subWait("other", "conversation", map[string]any{"conversation": cid(2)})
			ts.wantLookups(both, 2)

			ts.move(cid(1), ws2)
			one.waitSubErr("s", "forbidden")
			both.call("test.barrier", nil)
			if ms, st := both.store("s"); ms.err != nil || ms.resets != 1 || st[0][cid(1)].row["workspace"] != ws2 {
				t.Fatalf("agent of both workspaces: %+v", ms)
			}
			checkSub(t, ts, both, "s", "conversation", conv)
			checkSub(t, ts, one, "other", "conversation", map[string]any{"conversation": cid(2)})

			// the dependency was renewed: moving on ends the other one as well
			ts.exec("DELETE FROM roles WHERE scope = {:ws} AND user = {:u}", dbx.Params{"ws": ws1, "u": uid(2)})
			both.call("test.barrier", nil) // a batch of its own: the roles change runs the query as well
			ts.move(cid(1), ws1)
			both.waitSubErr("s", "forbidden")
			one.subWait("s", "conversation", conv)
			if one.subs["s"].err != nil {
				t.Fatalf("%+v", one.subs["s"].err)
			}
		})
	}
}

func TestLookupDeletedRow(t *testing.T) {
	ts := lookupServer(t, pbsync.Options{}, nil)
	c := dial(t, ts, uid(2))
	c.subWait("s", "conversation", map[string]any{"conversation": cid(1)})
	rec, err := ts.app.FindRecordById("conversations", cid(1))
	if err != nil {
		t.Fatal(err)
	}
	if err := ts.app.Delete(rec); err != nil {
		t.Fatal(err)
	}
	c.waitSubErr("s", "not_found")
	ts.wantLookups(c, 0)
}

// testLookupQuery answers with the conversation, or with the workspaces while
// it does not exist, and counts its runs.
func testLookupQuery(n *atomic.Int64) func(*pbsync.Engine) {
	return func(eng *pbsync.Engine) {
		eng.Query("test.lookup", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
			n.Add(1)
			if _, ok := c.FieldStr("conversations", a.Str("id"), "workspace"); !ok {
				return pbsync.From("workspaces").Fields("name").Node(), nil
			}
			return pbsync.From("conversations").Where("id", a.Str("id")).Fields("subject").Node(), nil
		})
	}
}

func TestLookupRowAppears(t *testing.T) {
	var runs atomic.Int64
	ts := lookupServer(t, pbsync.Options{}, testLookupQuery(&runs))
	c := dial(t, ts, uid(1))
	c.subWait("s", "test.lookup", map[string]any{"id": "new000000000001"})
	if _, st := c.store("s"); len(st[0]) != 2 {
		t.Fatalf("%v", st)
	}
	ts.exec("INSERT INTO conversations (id, workspace, subject, status) VALUES ('new000000000001', {:ws}, 'hello', 'open')", dbx.Params{"ws": ws1})
	c.call("test.barrier", nil)
	if ms, st := c.store("s"); ms.resets != 2 || st[0]["new000000000001"].row["subject"] != "hello" {
		t.Fatalf("%+v %v", ms, st)
	}
	if n := runs.Load(); n != 2 {
		t.Fatalf("%d runs", n)
	}
}

// Writes to a looked-up row that leave the looked-up field alone, the usual
// case, do not run the query function.
func TestLookupUnchangedFieldRunsNothing(t *testing.T) {
	var runs atomic.Int64
	ts := lookupServer(t, pbsync.Options{Poll: -1}, testLookupQuery(&runs))
	c := dial(t, ts, uid(1))
	args := map[string]any{"id": cid(1)}
	c.subWait("s", "test.lookup", args)
	for i := range 50 {
		resultID(t, c.call("messages.send", map[string]any{"conversation": cid(1), "text": "x"}))
		ts.exec("UPDATE conversations SET subject = {:s}, updated = {:s} WHERE id = {:c}", dbx.Params{"s": fmt.Sprint("subject ", i), "c": cid(1)})
	}
	// there and back in one batch: the value the function saw is the current one
	ts.exec("UPDATE conversations SET workspace = {:w} WHERE id = {:c}", dbx.Params{"w": ws2, "c": cid(1)})
	ts.exec("UPDATE conversations SET workspace = {:w} WHERE id = {:c}", dbx.Params{"w": ws1, "c": cid(1)})
	ts.exec("UPDATE conversations SET workspace = {:w} WHERE id = {:c}", dbx.Params{"w": ws2, "c": cid(2)}) // another row
	c.call("test.barrier", nil)
	if n := runs.Load(); n != 1 {
		t.Fatalf("query function ran %d times, want 1", n)
	}
	checkSub(t, ts, c, "s", "test.lookup", args) // runs it (Resolve)
	ts.exec("UPDATE conversations SET workspace = {:w} WHERE id = {:c}", dbx.Params{"w": ws2, "c": cid(1)})
	c.call("test.barrier", nil)
	if n := runs.Load(); n != 3 {
		t.Fatalf("query function ran %d times, want 3", n)
	}
	if ms, _ := c.store("s"); ms.resets != 1 {
		t.Fatal("reset although the tree did not change")
	}
}

func TestLookupCleanup(t *testing.T) {
	ts := lookupServer(t, pbsync.Options{}, nil)
	a, b, watch := dial(t, ts, uid(1)), dial(t, ts, uid(3)), dial(t, ts, uid(2))
	conv := func(i int) map[string]any { return map[string]any{"conversation": cid(i)} }
	a.subWait("1", "conversation", conv(1))
	b.subWait("1", "conversation", conv(1))
	b.subWait("2", "conversation", conv(2))
	ts.wantLookups(watch, 2)
	a.send(map[string]any{"t": "unsub", "id": "1"})
	a.call("test.barrier", nil)
	ts.wantLookups(watch, 2) // b still has it
	a.subWait("1", "conversation", conv(3))
	a.subWait("1", "conversation", conv(4)) // replaces the subscription with this id
	ts.wantLookups(watch, 3)
	b.close()
	for end := time.Now().Add(5 * time.Second); ts.eng.Stats().Connections != 2; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("b not dropped")
		}
	}
	ts.wantLookups(watch, 1)
	ts.exec("DELETE FROM roles WHERE user = {:u}", dbx.Params{"u": uid(1)})
	a.waitSubErr("1", "forbidden")
	ts.wantLookups(watch, 0)

	watch.subWait("1", "conversation", conv(1))
	ts.wantLookups(watch, 1)
	ts.eng.PanicNextBatch()
	watch.send(map[string]any{"t": "call", "id": "reset", "m": "test.barrier"})
	watch.waitClosed()
	ts.wantLookups(dial(t, ts, uid(2)), 0)
}

func TestLookupValuesAndMisuse(t *testing.T) {
	type got struct {
		v  any
		ok bool
	}
	var mu gosync.Mutex
	var vals []got
	ts := lookupServer(t, pbsync.Options{}, func(eng *pbsync.Engine) {
		eng.Query("test.field", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
			v, ok := c.Field(a.Str("t"), a.Str("id"), a.Str("f"))
			mu.Lock()
			vals = append(vals, got{v, ok})
			mu.Unlock()
			return pbsync.From("workspaces").Node(), nil
		})
	})
	c := dial(t, ts, uid(1))
	get := func(i int, tbl, id, f string) {
		c.subWait(fmt.Sprint(i), "test.field", map[string]any{"t": tbl, "id": id, "f": f})
	}
	get(1, "conversations", cid(1), "subject")
	get(2, "messages", "m00000000000001", "internal")
	get(3, "messages", "nope", "internal")
	if want := []got{{"Conversation 1", true}, {false, true}, {nil, false}}; !reflect.DeepEqual(vals, want) {
		t.Fatalf("%v, want %v", vals, want)
	}
	get(4, "users", uid(1), "tokenKey") // hidden
	get(5, "nope", "x", "y")
	get(6, "_superusers", "x", "email")
	for _, id := range []string{"4", "5", "6"} {
		wantInternal(t, "misuse "+id, c.subs[id].err)
	}
	if len(vals) != 3 {
		t.Fatalf("%v", vals)
	}
}

// A client that was away while a looked-up value changed has data of another
// tree than the one its query now resolves to, so it must not resume.
func TestLookupNoResumeAcrossChange(t *testing.T) {
	ts := lookupServer(t, pbsync.Options{}, nil)
	admin := dial(t, ts, uid(1))
	for _, u := range []int{3, 4} {
		if a := admin.call("roles.grant", map[string]any{"user": uid(u), "role": "customer", "scope": cid(1)}); a.err != nil {
			t.Fatal(a.err)
		}
	}
	ts.exec("DELETE FROM roles WHERE user = {:u} AND role = 'agent'", dbx.Params{"u": uid(4)})
	secret := resultID(t, admin.call("messages.send", map[string]any{"conversation": cid(1), "text": "secret", "internal": true}))

	conv := map[string]any{"conversation": cid(1)}
	customer, agent := dial(t, ts, uid(4)), dial(t, ts, uid(3))
	customer.subWait("s", "conversation", conv) // keeps the customers' subscription alive
	agent.subWait("s", "conversation", conv)
	agent.call("test.barrier", nil)
	since := agent.seq
	_, saved := agent.store("s")
	if saved[1][secret].row == nil {
		t.Fatal("agent does not see the internal message")
	}
	agent.close()
	ts.move(cid(1), ws2) // user 3 is only a customer there

	back := dial(t, ts, uid(3))
	back.sub2("s", "conversation", conv, &since, saved)
	ms, st := back.store("s")
	if _, ok := st[1][secret]; ok || ms.resets != 1 {
		t.Fatalf("resumed with an agent's data (resets %d)", ms.resets)
	}
	checkSub(t, ts, back, "s", "conversation", conv)

	// away while nothing it looked up changed: resumes
	since = back.seq
	_, saved = back.store("s")
	back.close()
	resultID(t, admin.call("messages.send", map[string]any{"conversation": cid(2), "text": "x"}))
	ts.exec("UPDATE conversations SET subject = 'renamed' WHERE id = {:c}", dbx.Params{"c": cid(1)})
	again := dial(t, ts, uid(3))
	again.call("test.barrier", nil)
	again.sub2("s", "conversation", conv, &since, saved)
	if ms, _ := again.store("s"); ms.resets != 0 {
		t.Fatal("expected a resume")
	}
	checkSub(t, ts, again, "s", "conversation", conv)
}

// ---- presence ----

func TestPresenceLookup(t *testing.T) {
	var runs atomic.Int64
	ts := lookupServer(t, pbsync.Options{}, func(eng *pbsync.Engine) {
		eng.Presence("test.count", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Room, error) {
			runs.Add(1)
			ws, _ := c.FieldStr("conversations", a.Str("conversation"), "workspace")
			return &pbsync.Room{Key: ws}, nil
		})
	})
	both, one := dial(t, ts, uid(2)), dial(t, ts, uid(3))
	bm := both.join("p", cid(1), `1`)
	om := one.join("p", cid(1), `1`)
	one.join("other", cid(2), `1`)
	both.waitMember("p", om, "join", func(_ mMember, have bool) bool { return have })
	one.send(pjoin("n", "test.count", cid(1), `1`))
	one.wait("join n", func() bool { return one.presence["n"] != nil && one.presence["n"].members != nil })
	if n := ts.eng.Stats().PresenceLookups; n != 2 {
		t.Fatalf("%d presence lookups, want 2", n)
	}
	first := runs.Load()

	// other fields, or another conversation: no function runs
	for i := range 20 {
		ts.exec("UPDATE conversations SET subject = {:s} WHERE id = {:c}", dbx.Params{"s": fmt.Sprint(i), "c": cid(1)})
		one.call("test.barrier", nil)
	}
	ts.move(cid(3), ws2)
	// there and back in one batch
	if err := ts.app.RunInTransaction(func(tx core.App) error {
		for _, ws := range []string{ws2, ws1} {
			if _, err := tx.DB().NewQuery("UPDATE conversations SET workspace = {:w} WHERE id = {:c}").Bind(dbx.Params{"w": ws, "c": cid(1)}).Execute(); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	one.call("test.barrier", nil)
	time.Sleep(5 * testFlush)
	if n := runs.Load(); n != first {
		t.Fatalf("presence function ran %d more times", n-first)
	}

	ts.move(cid(1), ws2)
	one.waitErr("p", "forbidden")
	one.waitErr("n", "changed") // its room is named after the workspace
	both.waitGone("p", om)
	time.Sleep(5 * testFlush)
	if p := both.pres("p"); p.err != nil || p.self != bm || len(p.members) != 1 {
		t.Fatalf("agent of both workspaces: %+v", p)
	}
	if p := one.pres("other"); p.err != nil {
		t.Fatalf("join of another conversation ended: %+v", p.err)
	}
	// the dependency was renewed
	ts.exec("DELETE FROM roles WHERE scope = {:ws} AND user = {:u}", dbx.Params{"ws": ws1, "u": uid(2)})
	both.call("test.barrier", nil)
	time.Sleep(5 * testFlush) // the recheck for the roles change is over
	ts.move(cid(1), ws1)
	both.waitErr("p", "forbidden")
	one.send(map[string]any{"t": "pleave", "id": "other"})
	one.call("test.barrier", nil)
	if n := ts.eng.Stats().PresenceLookups; n != 0 {
		t.Fatalf("%d presence lookups left", n)
	}
}

// The looked-up value changes, and the loop processes that, while the
// presence function runs in a snapshot from before the change: at the
// function's first use of a field (the loop did not watch it yet) and later.
func TestPresenceLookupChangedDuringJoin(t *testing.T) {
	var block atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	ts := lookupServer(t, pbsync.Options{}, func(eng *pbsync.Engine) {
		eng.Presence("test.block", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Room, error) {
			var n int
			if err := c.QueryRow("SELECT count(*) FROM conversations").Scan(&n); err != nil { // fixes the snapshot
				return nil, err
			}
			if block.CompareAndSwap(true, false) {
				entered <- struct{}{}
				<-release
			}
			subject, _ := c.FieldStr("conversations", a.Str("conversation"), "subject")
			return &pbsync.Room{Key: subject, Info: subject}, nil
		})
	})
	c, other := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	for i, want := range []string{"first use", "later"} {
		id := fmt.Sprint("p", i)
		block.Store(true)
		c.send(pjoin(id, "test.block", cid(1), `1`))
		<-entered
		ts.exec("UPDATE conversations SET subject = {:s} WHERE id = {:c}", dbx.Params{"s": want, "c": cid(1)})
		other.call("test.barrier", nil)   // the loop is past the change
		time.Sleep(50 * time.Millisecond) // and the recheck has marked the join
		release <- struct{}{}
		c.wait("join", func() bool { return c.presence[id] != nil && c.presence[id].members != nil })
		p := c.pres(id)
		if got := p.members[p.self].info; got != `"`+want+`"` {
			t.Fatalf("%s: joined with the old value %s", want, got)
		}
		c.send(map[string]any{"t": "pleave", "id": id})
	}
}
