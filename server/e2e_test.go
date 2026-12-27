package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	gosync "sync"
	"testing"
	"time"

	"github.com/pocketbase/dbx"

	pbsync "pbsync/sync"
)

func countRows(t *testing.T, ts *testServer, q string, p dbx.Params) int {
	t.Helper()
	var n int
	if err := ts.app.DB().NewQuery(q).Bind(p).Row(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func resultID(t *testing.T, a ack) string {
	t.Helper()
	if a.err != nil {
		t.Fatalf("call failed: %+v", a.err)
	}
	var r struct{ ID string }
	if err := json.Unmarshal(a.result, &r); err != nil || r.ID == "" {
		t.Fatalf("bad result %s", a.result)
	}
	return r.ID
}

// checkSub compares a subscription's store with the oracle.
func checkSub(t *testing.T, ts *testServer, c *client, id, q string, args map[string]any) {
	t.Helper()
	node, err := ts.eng.Resolve(c.user, q, args)
	if err != nil {
		t.Fatal(err)
	}
	_, store := c.store(id)
	data := dumpTables(t, ts.app, "users", "workspaces", "conversations", "messages", "roles")
	if d := compareStore(store, oracle(node, data)); d != "" {
		t.Fatalf("%s: %s", id, d)
	}
}

func TestExactlyOnce(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 3, 4, 3, nil)
	c := dial(t, ts, uid(1))
	args := map[string]any{"conversation": cid(1), "text": "once"}
	before := countRows(t, ts, "SELECT count(*) FROM messages", nil)
	a1 := c.callID("fixed-call-id", "messages.send", args)
	id1 := resultID(t, a1)
	// same id again, on the same connection and on a new one: no second insert, same result
	c.mu.Lock()
	delete(c.acks, "fixed-call-id")
	c.mu.Unlock()
	a2 := c.callID("fixed-call-id", "messages.send", args)
	c2 := dial(t, ts, uid(1))
	a3 := c2.callID("fixed-call-id", "messages.send", args)
	if id2, id3 := resultID(t, a2), resultID(t, a3); id2 != id1 || id3 != id1 {
		t.Fatalf("results differ: %s %s %s", id1, id2, id3)
	}
	if n := countRows(t, ts, "SELECT count(*) FROM messages", nil); n != before+1 {
		t.Fatalf("messages: %d, want %d", n, before+1)
	}
	// another user cannot reuse the id
	c3 := dial(t, ts, uid(2))
	if a := c3.callID("fixed-call-id", "messages.send", args); a.err == nil || a.err.Code != "conflict" {
		t.Fatalf("other user's retry: %+v", a)
	}
	// a failing call commits nothing and can be retried with the same id
	bad := c.callID("bad-call", "conversations.setStatus", map[string]any{"conversation": cid(1), "status": "nope"})
	if bad.err == nil || bad.err.Code != "bad_request" {
		t.Fatalf("expected bad_request, got %+v", bad)
	}
	if n := countRows(t, ts, "SELECT count(*) FROM _calls WHERE id = 'bad-call'", nil); n != 0 {
		t.Fatal("failed call was stored")
	}
}

func TestAckWithEffects(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 3, 4, 3, nil)
	c := dial(t, ts, uid(1))
	conv := map[string]any{"conversation": cid(2)}
	c.subWait("conv", "conversation", conv)
	c.subWait("inbox", "inbox", map[string]any{"workspace": ws1})
	for i := 0; i < 20; i++ {
		// "created" has millisecond resolution and ties are broken by the random id,
		// so two sends in the same millisecond can leave the newer one out of the
		// inbox's latest-message slot. Keep the sends in different milliseconds.
		time.Sleep(2 * time.Millisecond)
		a := c.call("messages.send", map[string]any{"conversation": cid(2), "text": fmt.Sprint("m", i)})
		id := resultID(t, a)
		c.mu.Lock()
		fc, fi := c.subs["conv"].addFrame[id], c.subs["inbox"].addFrame[id]
		c.mu.Unlock()
		if fc != a.frame || fi != a.frame {
			t.Fatalf("message %s added in frames %d/%d, ack in frame %d", id, fc, fi, a.frame)
		}
	}
	// a status change: the conversation leaves the inbox in the ack's frame
	a := c.call("conversations.setStatus", map[string]any{"conversation": cid(2), "status": "closed"})
	if a.err != nil {
		t.Fatal(a.err)
	}
	_, store := c.store("inbox")
	if _, ok := store[0][cid(2)]; ok {
		t.Fatal("closed conversation still in the inbox when the ack arrived")
	}
	checkSub(t, ts, c, "conv", "conversation", conv)
}

// Calls from many connections at once serialize on the writer; every ack goes
// to the connection that made the call, and to nobody once it is gone.
func TestConcurrentCalls(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 8, 4, 2, nil)
	var clients []*client
	for i := 1; i <= 8; i++ {
		clients = append(clients, dial(t, ts, uid(i)))
	}
	gone := dial(t, ts, uid(1))
	gone.send(map[string]any{"t": "call", "id": "from-gone", "m": "messages.send", "args": map[string]any{"conversation": cid(1), "text": "bye"}})
	gone.close()

	var wg gosync.WaitGroup
	ids := make([][]string, len(clients))
	for i, c := range clients {
		wg.Add(1)
		go func(i int, c *client) {
			defer wg.Done()
			for k := 0; k < 25; k++ {
				callMu.Lock()
				callSeq++
				id := fmt.Sprintf("cc-%d-%d", i, callSeq)
				callMu.Unlock()
				c.send(map[string]any{"t": "call", "id": id, "m": "messages.send",
					"args": map[string]any{"conversation": cid(1 + k%4), "text": id}})
				ids[i] = append(ids[i], id)
			}
		}(i, c)
	}
	wg.Wait()
	for i, c := range clients {
		c.wait("all acks", func() bool { return len(c.acks) >= len(ids[i]) })
		time.Sleep(20 * time.Millisecond)
		c.mu.Lock()
		if len(c.acks) != len(ids[i]) {
			t.Errorf("client %d: %d acks for %d calls", i, len(c.acks), len(ids[i]))
		}
		for _, id := range ids[i] {
			if a, ok := c.acks[id]; !ok || a.err != nil {
				t.Errorf("client %d: call %s: %+v", i, id, a)
			}
		}
		c.mu.Unlock()
	}
	if n := countRows(t, ts, "SELECT count(*) FROM messages WHERE text LIKE 'cc-%'", nil); n != 200 {
		t.Fatalf("%d messages written, want 200", n)
	}
}

func TestResume(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{Ring: 4}, 3, 4, 3, nil)
	writer := dial(t, ts, uid(2))
	args := map[string]any{"workspace": ws1}

	c := dial(t, ts, uid(1))
	c.subWait("i", "inbox", args)
	since := c.seq
	_, saved := c.store("i")
	c.close()

	// three writes while disconnected (three loop iterations)
	for i := 0; i < 3; i++ {
		resultID(t, writer.call("messages.send", map[string]any{"conversation": cid(1 + i), "text": fmt.Sprint("away", i)}))
	}
	// a new connection with the old store resumes from since
	c2 := dial(t, ts, uid(1))
	c2.sub2("i", "inbox", args, &since, saved)
	ms, _ := c2.store("i")
	if ms.resets != 0 {
		t.Fatal("expected missed frames, got a reset")
	}
	// each write: old latest message out, new one in, its author in if new: at most 4 changes each
	if ms.lastCh == 0 || ms.lastCh > 12 {
		t.Fatalf("resume sent %d changes", ms.lastCh)
	}
	checkSub(t, ts, c2, "i", "inbox", args)
	if st := ts.eng.Stats(); st.Subscriptions != 1 {
		t.Fatalf("%d subscriptions, want the resumed one only", st.Subscriptions)
	}

	// too old: more frames than the ring holds -> reset
	since = c2.seq
	_, saved = c2.store("i")
	c2.close()
	for i := 0; i < 6; i++ {
		resultID(t, writer.call("messages.send", map[string]any{"conversation": cid(1 + i%4), "text": fmt.Sprint("long away", i)}))
	}
	c3 := dial(t, ts, uid(1))
	c3.sub2("i", "inbox", args, &since, saved)
	if ms, _ := c3.store("i"); ms.resets != 1 {
		t.Fatal("expected a reset for a since older than the ring")
	}
	checkSub(t, ts, c3, "i", "inbox", args)

	// a since from the future (e.g. another server) -> reset
	future := c3.seq + 1000
	c4 := dial(t, ts, uid(1))
	c4.sub2("i", "inbox", args, &future, nil)
	if ms, _ := c4.store("i"); ms.resets != 1 {
		t.Fatal("expected a reset for a since ahead of the server")
	}
}

func TestResumeAfterGrace(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{Grace: 100 * time.Millisecond, Poll: 20 * time.Millisecond}, 3, 4, 3, nil)
	args := map[string]any{"workspace": ws1}
	c := dial(t, ts, uid(1))
	c.subWait("i", "inbox", args)
	since := c.seq
	_, saved := c.store("i")
	c.close()
	deadline := time.Now().Add(5 * time.Second)
	for ts.eng.Stats().Subscriptions != 0 {
		if time.Now().After(deadline) {
			t.Fatal("unused subscription not dropped after the grace period")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// a write after the drop: the recreated subscription starts after since
	w := dial(t, ts, uid(2))
	resultID(t, w.call("messages.send", map[string]any{"conversation": cid(1), "text": "later"}))
	c2 := dial(t, ts, uid(1))
	c2.sub2("i", "inbox", args, &since, saved)
	if ms, _ := c2.store("i"); ms.resets != 1 {
		t.Fatal("expected a reset after the subscription was dropped")
	}
}

// sub2 subscribes with since, starting from a saved store, and waits for the answer.
func (c *client) sub2(id, q string, args map[string]any, since *uint64, saved []map[string]mRow) {
	c.t.Helper()
	c.mu.Lock()
	c.subs[id] = &mSub{levels: saved, ready: saved != nil}
	c.mu.Unlock()
	m := map[string]any{"t": "sub", "id": id, "q": q, "args": args, "since": *since}
	c.send(m)
	c.wait("resume "+id, func() bool { s := c.subs[id]; return s.frames > 0 })
}

func TestRevocation(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 3, 4, 3, nil)
	admin := dial(t, ts, uid(1))
	// u3 is an agent and a customer of c1
	if a := admin.call("roles.grant", map[string]any{"user": uid(3), "role": "customer", "scope": cid(1)}); a.err != nil {
		t.Fatal(a.err)
	}
	internal := admin.call("messages.send", map[string]any{"conversation": cid(1), "text": "secret", "internal": true})
	secret := resultID(t, internal)

	u3 := dial(t, ts, uid(3))
	u3.subWait("inbox", "inbox", map[string]any{"workspace": ws1})
	conv := map[string]any{"conversation": cid(1)}
	u3.subWait("conv", "conversation", conv)
	if _, store := u3.store("conv"); store[1][secret].row == nil {
		t.Fatal("agent should see the internal message")
	}

	a := admin.call("roles.revoke", map[string]any{"user": uid(3), "role": "agent", "scope": ws1})
	if a.err != nil {
		t.Fatal(a.err)
	}
	u3.wait("revocation", func() bool { return u3.subs["inbox"].err != nil && u3.subs["conv"].resets == 2 })
	if e := u3.subs["inbox"].err; e.Code != "forbidden" {
		t.Fatalf("inbox: %+v", e)
	}
	_, store := u3.store("conv")
	if _, ok := store[1][secret]; ok {
		t.Fatal("internal message still visible to a customer")
	}
	checkSub(t, ts, u3, "conv", "conversation", conv)

	// revoke the customer role too: the conversation query ends
	if a := admin.call("roles.revoke", map[string]any{"user": uid(3), "role": "customer", "scope": cid(1)}); a.err != nil {
		t.Fatal(a.err)
	}
	u3.wait("conv forbidden", func() bool { return u3.subs["conv"].err != nil })

	// a non-admin cannot grant
	if a := u3.call("roles.grant", map[string]any{"user": uid(3), "role": "agent", "scope": ws1}); a.err == nil || a.err.Code != "forbidden" {
		t.Fatalf("grant by non-admin: %+v", a)
	}
}

func TestSharedSubscription(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 3, 4, 3, nil)
	a, b := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	args := map[string]any{"workspace": ws1}
	a.subWait("x", "inbox", args)
	b.subWait("y", "inbox", args)
	st := ts.eng.Stats()
	if st.Subscriptions != 1 || st.ConnSubs != 2 {
		t.Fatalf("stats %+v, want 1 shared subscription for 2 client subscriptions", st)
	}
	resultID(t, a.call("messages.send", map[string]any{"conversation": cid(1), "text": "both"}))
	b.call("test.barrier", nil)
	ma, sa := a.store("x")
	mb, sb := b.store("y")
	if d := compareStore(sa, sb); d != "" || ma.lastCh != mb.lastCh {
		t.Fatalf("stores differ: %s", d)
	}
	b.send(map[string]any{"t": "unsub", "id": "y"})
	b.call("test.barrier", nil)
	if st := ts.eng.Stats(); st.Subscriptions != 1 || st.ConnSubs != 1 {
		t.Fatalf("after unsub: %+v", st)
	}
}

func TestPrune(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{KeepChanges: 5, PruneEvery: time.Millisecond}, 3, 4, 3, nil)
	c := dial(t, ts, uid(1))
	for i := 0; i < 20; i++ {
		resultID(t, c.call("messages.send", map[string]any{"conversation": cid(1), "text": "p"}))
	}
	deadline := time.Now().Add(5 * time.Second)
	for countRows(t, ts, "SELECT count(*) FROM _changes", nil) > 10 {
		if time.Now().After(deadline) {
			t.Fatal("_changes not pruned")
		}
		resultID(t, c.call("messages.send", map[string]any{"conversation": cid(1), "text": "p"}))
		time.Sleep(10 * time.Millisecond)
	}
}

func TestProtocolErrors(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 2, 2, 1, nil)
	c := dial(t, ts, uid(1))
	c.sub("nq", "nope", nil, nil)
	c.sub("bad", "conversation", map[string]any{"conversation": "missing"}, nil)
	c.wait("errors", func() bool { return c.subs["nq"].err != nil && c.subs["bad"].err != nil })
	if c.subs["nq"].err.Code != "not_found" || c.subs["bad"].err.Code != "not_found" {
		t.Fatalf("%+v %+v", c.subs["nq"].err, c.subs["bad"].err)
	}
	if a := c.call("nope", nil); a.err == nil || a.err.Code != "not_found" {
		t.Fatalf("%+v", a)
	}
}

// web/pbsync.js must be the same file as client/pbsync.js (go generate copies it).
func TestClientCopy(t *testing.T) {
	a, err := os.ReadFile("../client/pbsync.js")
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile("web/pbsync.js")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a, b) {
		t.Fatal("web/pbsync.js differs from client/pbsync.js: run go generate")
	}
}

// The join rule (PocketBase baseline) lets agents of the workspace read and nobody else.
func TestJoinRule(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 3, 2, 2, nil)
	if err := applyRules(ts.app, "join"); err != nil {
		t.Fatal(err)
	}
	ts.exec("DELETE FROM roles WHERE user = {:u}", dbx.Params{"u": uid(3)})
	base := "http" + strings.TrimSuffix(strings.TrimPrefix(ts.url, "ws"), "/sync")
	count := func(user, coll string) int {
		req, _ := http.NewRequest("GET", base+"/api/collections/"+coll+"/records?expand=author", nil)
		req.Header.Set("Authorization", ts.token(user))
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var body struct{ TotalItems int }
		json.NewDecoder(res.Body).Decode(&body)
		return body.TotalItems
	}
	for _, coll := range []string{"messages", "conversations", "inbox_last"} {
		if n := count(uid(2), coll); n == 0 {
			t.Errorf("agent sees no %s", coll)
		}
		if n := count(uid(3), coll); n != 0 {
			t.Errorf("user without role sees %d %s", n, coll)
		}
	}
}
