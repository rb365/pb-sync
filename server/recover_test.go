package main

import (
	"encoding/json"
	"fmt"
	gosync "sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"

	pbsync "pbsync/sync"
)

// waitClosed waits until the server has closed the connection.
func (c *client) waitClosed() {
	c.t.Helper()
	timer := time.AfterFunc(10*time.Second, func() { c.mu.Lock(); c.cond.Broadcast(); c.mu.Unlock() })
	defer timer.Stop()
	deadline := time.Now().Add(10 * time.Second)
	c.mu.Lock()
	defer c.mu.Unlock()
	for !c.closed {
		if time.Now().After(deadline) {
			c.t.Fatalf("connection of %s not closed", c.user)
		}
		c.cond.Wait()
	}
}

var internalErr = wireErr{"internal", "internal error"} // and no panic text

func wantInternal(t *testing.T, what string, e *wireErr) {
	t.Helper()
	if e == nil || *e != internalErr {
		t.Fatalf("%s: %+v, want %+v", what, e, internalErr)
	}
}

func TestQueryPanic(t *testing.T) {
	var broken atomic.Bool
	ts := newTestServer(t, pbsync.Options{}, 3, 4, 3, func(eng *pbsync.Engine) {
		eng.Query("test.panic", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
			if broken.Load() {
				panic("secret detail")
			}
			return pbsync.From("workspaces").Fields("name").Node(), nil
		})
		eng.Query("test.badtree", func(*pbsync.QueryCtx, pbsync.Args) (*pbsync.Node, error) {
			return &pbsync.Node{Table: "conversations", Children: []*pbsync.Node{nil}}, nil
		})
	})
	c, other := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	conv := map[string]any{"conversation": cid(1)}
	c.subWait("ok", "conversation", conv)
	other.subWait("ok", "conversation", conv)
	c.subWait("p", "test.panic", nil)
	c.subWait("tree", "test.badtree", nil)
	wantInternal(t, "malformed tree", c.subs["tree"].err)

	// it panics when a roles change runs it again: the subscription ends
	broken.Store(true)
	if a := c.call("roles.grant", map[string]any{"user": uid(1), "role": "customer", "scope": cid(1)}); a.err != nil {
		t.Fatal(a.err)
	}
	wantInternal(t, "revalidation", c.subs["p"].err)
	c.subWait("p2", "test.panic", nil)
	wantInternal(t, "subscribe", c.subs["p2"].err)
	if _, err := ts.eng.Resolve(uid(1), "test.panic", nil); err == nil {
		t.Fatal("Resolve returned no error")
	}

	// both connections and their other subscriptions still work
	id := resultID(t, c.call("messages.send", map[string]any{"conversation": cid(1), "text": "still here"}))
	other.call("test.barrier", nil)
	for _, x := range []*client{c, other} {
		if _, st := x.store("ok"); st[1][id].row == nil {
			t.Fatalf("%s did not receive the message", x.user)
		}
		checkSub(t, ts, x, "ok", "conversation", conv)
	}
	if st := ts.eng.Stats(); st.Panics != 4 || st.Connections != 2 {
		t.Fatalf("%+v, want 4 panics and 2 connections", st)
	}
}

type badInfo struct{}

func (badInfo) MarshalJSON() ([]byte, error) { panic("secret detail") }

func TestPresencePanic(t *testing.T) {
	var broken atomic.Bool
	ts := newTestServer(t, pbsync.Options{PresenceFlush: testFlush}, 3, 4, 3, func(eng *pbsync.Engine) {
		eng.Presence("test.panic", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Room, error) {
			if broken.Load() {
				panic("secret detail")
			}
			return &pbsync.Room{Key: "k"}, nil
		})
		eng.Presence("test.badinfo", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Room, error) {
			return &pbsync.Room{Key: "k", Info: badInfo{}}, nil
		})
	})
	a, b := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	a.join("p", cid(1), `1`)
	bm := b.join("p", cid(1), `1`)
	b.send(pjoin("x", "test.panic", "", `1`))
	b.wait("join x", func() bool { return b.presence["x"] != nil && b.presence["x"].members != nil })
	b.send(pjoin("info", "test.badinfo", "", `1`))
	b.waitErr("info", "internal")

	broken.Store(true)
	b.send(pjoin("y", "test.panic", "", `1`))
	b.waitErr("y", "internal")
	wantInternal(t, "join", b.pres("y").err)

	// a check after a roles change that panics ends the join: access is not confirmed
	if r := a.call("roles.grant", map[string]any{"user": uid(2), "role": "customer", "scope": cid(1)}); r.err != nil {
		t.Fatal(r.err)
	}
	b.waitErr("x", "forbidden")

	b.send(pset("p", `2`))
	a.waitMember("p", bm, "state", func(m mMember, _ bool) bool { return m.state == "2" })
	if st := ts.eng.Stats(); st.Panics != 3 || st.Connections != 2 {
		t.Fatalf("%+v, want 3 panics and 2 connections", st)
	}
}

// A panic in the loop closes every connection. Clients that come back get
// everything anew, and a call whose ack was lost is applied once.
func TestLoopPanic(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{PresenceFlush: testFlush}, 3, 4, 3, nil)
	conv, inbox := map[string]any{"conversation": cid(1)}, map[string]any{"workspace": ws1}
	a, b := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	a.subWait("s", "conversation", conv)
	b.subWait("s", "inbox", inbox)
	b.join("p", cid(1), `1`)
	resultID(t, a.call("messages.send", map[string]any{"conversation": cid(1), "text": "before"}))
	b.call("test.barrier", nil)
	_, savedA := a.store("s")
	_, savedB := b.store("s")

	ts.eng.PanicNextBatch()
	lost := map[string]any{"conversation": cid(1), "text": "lost ack"}
	a.send(map[string]any{"t": "call", "id": "lost-ack", "m": "messages.send", "args": lost})
	a.waitClosed()
	b.waitClosed()
	if len(a.acks) != 1 {
		t.Fatalf("acks: %+v", a.acks)
	}
	// written while nobody is connected
	ts.exec("INSERT INTO messages (id, conversation, author, text, internal, created) VALUES ('away00000000001', {:c}, {:u}, 'away', 0, '2040-01-01 00:00:00.000Z')",
		dbx.Params{"c": cid(1), "u": uid(3)})

	a2, b2 := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	a2.sub2("s", "conversation", conv, &a.seq, savedA)
	b2.sub2("s", "inbox", inbox, &b.seq, savedB)
	for _, c := range []*client{a2, b2} {
		if ms, _ := c.store("s"); ms.resets != 1 {
			t.Fatalf("%s resumed across the reset", c.user)
		}
	}
	id := resultID(t, a2.callID("lost-ack", "messages.send", lost))
	if n := countRows(t, ts, "SELECT count(*) FROM messages WHERE text = 'lost ack'", nil); n != 1 {
		t.Fatalf("call applied %d times", n)
	}
	if _, st := a2.store("s"); st[1][id].row == nil || st[1]["away00000000001"].row == nil {
		t.Fatal("a write is missing after the reset")
	}
	resultID(t, b2.call("messages.send", map[string]any{"conversation": cid(1), "text": "after"}))
	a2.call("test.barrier", nil)
	checkSub(t, ts, a2, "s", "conversation", conv)
	checkSub(t, ts, b2, "s", "inbox", inbox)

	// b's presence went with its connection
	b2.join("p", cid(1), `1`)
	b2.wait("empty room", func() bool { return len(b2.presence["p"].members) == 1 })
	if st := ts.eng.Stats(); st.Panics != 1 || st.Connections != 2 || st.Subscriptions != 2 || st.ConnSubs != 2 {
		t.Fatalf("%+v", st)
	}
}

// The position at the reset itself is not resumable either: that client's
// store may come from the broken iteration.
func TestLoopPanicNoResumeAtPosition(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 3, 4, 3, nil)
	inbox := map[string]any{"workspace": ws1}
	ts.eng.PanicNextBatch()
	a := dial(t, ts, uid(1))
	a.send(map[string]any{"t": "call", "id": "x", "m": "test.barrier"})
	a.waitClosed()
	b := dial(t, ts, uid(2))
	b.subWait("s", "inbox", inbox)
	since := uint64(countRows(t, ts, "SELECT max(seq) FROM _changes", nil))
	c := dial(t, ts, uid(1))
	c.sub2("s", "inbox", inbox, &since, nil)
	if ms, _ := c.store("s"); ms.resets != 1 {
		t.Fatal("resumed at the reset position")
	}
	// later positions are
	b.call("test.barrier", nil)
	since = b.seq
	_, saved := b.store("s")
	d := dial(t, ts, uid(1))
	d.sub2("s", "inbox", inbox, &since, saved)
	if ms, _ := d.store("s"); ms.resets != 0 {
		t.Fatal("expected a resume after the reset")
	}
}

// A connection that arrives during the iteration that panics, and whose call
// commits before the reset has found its new position, must be closed too: the
// loop skips the call's marker, so on an open socket the ack would never come.
func TestLoopPanicWithNewConnection(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	ts := newTestServer(t, pbsync.Options{}, 3, 4, 3, func(eng *pbsync.Engine) {
		eng.Query("test.block", func(*pbsync.QueryCtx, pbsync.Args) (*pbsync.Node, error) {
			entered <- struct{}{}
			<-release
			return pbsync.From("workspaces").Fields("name").Node(), nil
		})
	})
	a := dial(t, ts, uid(1))
	a.sub("1", "test.block", nil, nil)
	<-entered // the loop is in an iteration without log entries
	ts.exec("UPDATE workspaces SET name = 'x'", nil)
	a.sub("2", "test.block", nil, nil)
	time.Sleep(100 * time.Millisecond) // until the reader has queued it
	ts.eng.PanicNextBatch()
	release <- struct{}{}
	<-entered // the next iteration has the update and will panic
	b := dial(t, ts, uid(2))
	b.send(map[string]any{"t": "call", "id": "new-conn", "m": "test.barrier"})
	for countRows(t, ts, "SELECT count(*) FROM _calls WHERE id = 'new-conn'", nil) == 0 {
		time.Sleep(time.Millisecond)
	}
	release <- struct{}{}
	a.waitClosed()
	b.waitClosed()
	if a := dial(t, ts, uid(2)).callID("new-conn", "test.barrier", nil); a.err != nil || string(a.result) != `"ok"` {
		t.Fatalf("%+v", a)
	}
}

// Clients that write while the loop panics again and again, reconnecting and
// resending as pbsync.js does: every call is answered and applied once.
func TestLoopPanicUnderLoad(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 4, 4, 1, nil)
	stop := make(chan struct{})
	var hammer gosync.WaitGroup
	hammer.Add(1)
	go func() {
		defer hammer.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(60 * time.Millisecond):
				ts.eng.PanicNextBatch()
			}
		}
	}()
	// Each writer makes at least calls calls, and goes on until the loop has
	// panicked twice: a fast configuration (group commit) would otherwise be
	// done before the first panic is due.
	const writers, calls, wantPanics = 4, 40, 2
	var total atomic.Int64
	var wg gosync.WaitGroup
	for i := 1; i <= writers; i++ {
		tok := ts.token(uid(i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			var ws *websocket.Conn
			defer func() {
				if ws != nil {
					ws.Close()
				}
			}()
			deadline := time.Now().Add(60 * time.Second)
			k := 0
			defer func() { total.Add(int64(k)) }()
			// decided after each ack, so that no call is left sent but unanswered
			for more := true; more; {
				if time.Now().After(deadline) {
					t.Errorf("writer %d: call %d not answered", i, k)
					return
				}
				id := fmt.Sprintf("load-%d-%d", i, k)
				if ws == nil {
					w, _, err := websocket.DefaultDialer.Dial(ts.url, nil)
					if err != nil {
						continue
					}
					ws = w
					ws.WriteJSON(map[string]any{"t": "auth", "token": tok})
				}
				ws.WriteJSON(map[string]any{"t": "call", "id": id, "m": "messages.send",
					"args": map[string]any{"conversation": cid(1 + k%4), "text": id}})
				ws.SetReadDeadline(time.Now().Add(15 * time.Second)) // an ack that never comes
				for acked := false; !acked; {
					_, data, err := ws.ReadMessage()
					if err != nil {
						if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
							t.Errorf("writer %d: no ack for %s on an open connection", i, id)
							return
						}
						ws.Close()
						ws = nil
						break
					}
					var f struct {
						Acks []struct {
							ID    string
							Error *wireErr
						}
					}
					json.Unmarshal(data, &f)
					for _, a := range f.Acks {
						if a.Error != nil {
							t.Errorf("%s: %+v", a.ID, a.Error)
						}
						if a.ID == id {
							acked = true
							k++
							more = k < calls || ts.eng.Stats().Panics < wantPanics
						}
					}
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	hammer.Wait()
	if n, want := countRows(t, ts, "SELECT count(*) FROM messages WHERE text LIKE 'load-%'", nil), int(total.Load()); n != want || want < writers*calls {
		t.Errorf("%d messages, want %d (at least %d)", n, want, writers*calls)
	}
	if n := ts.eng.Stats().Panics; n < wantPanics {
		t.Errorf("only %d panics", n)
	} else {
		t.Logf("%d loop panics", n)
	}
}

// PocketBase runs after-commit hooks inside the write path. A hook that
// panics or fails cannot undo the commit, so the call has succeeded.
func TestAfterCommitHookPanic(t *testing.T) {
	for _, group := range []int{0, 16} {
		t.Run(fmt.Sprintf("group%d", group), func(t *testing.T) {
			ts := newTestServer(t, pbsync.Options{GroupCommit: group}, 3, 2, 1, func(eng *pbsync.Engine) {
				eng.Method("test.panic", func(*pbsync.MethodCtx, pbsync.Args) (any, error) { panic("secret detail") })
			})
			if rawSend || thinMethods {
				t.Skip("raw sends run no hooks")
			}
			ts.app.OnRecordAfterCreateSuccess("messages").BindFunc(func(e *core.RecordEvent) error {
				switch e.Record.GetString("text") {
				case "panic":
					panic("hook")
				case "error":
					return fmt.Errorf("hook")
				}
				return e.Next()
			})
			c, d := dial(t, ts, uid(1)), dial(t, ts, uid(2))
			c.subWait("s", "conversation", map[string]any{"conversation": cid(1)})
			for i := 0; i < 5; i++ { // several at once: batches with group commit
				d.send(map[string]any{"t": "call", "id": fmt.Sprint("d", i), "m": "messages.send", "args": map[string]any{"conversation": cid(1), "text": "d"}})
			}
			for _, text := range []string{"panic", "error"} {
				id := resultID(t, c.call("messages.send", map[string]any{"conversation": cid(1), "text": text}))
				if n := countRows(t, ts, "SELECT count(*) FROM messages WHERE text = {:t}", dbx.Params{"t": text}); n != 1 {
					t.Fatalf("%s: written %d times", text, n)
				}
				if _, st := c.store("s"); st[1][id].row == nil {
					t.Fatalf("%s: not received", text)
				}
			}
			wantInternal(t, "method", c.call("test.panic", nil).err)
			d.wait("d's acks", func() bool { return len(d.acks) == 5 })
			c.call("test.barrier", nil)
			time.Sleep(50 * time.Millisecond) // a second ack would make the model client panic
			if st := ts.eng.Stats(); st.Panics < 2 || st.Connections != 2 {
				t.Fatalf("%+v", st)
			}
		})
	}
}
