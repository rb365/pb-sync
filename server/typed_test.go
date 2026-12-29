package main

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pbsync "pbsync/sync"
)

// Typed registration over the wire. The decoder's rules one by one:
// sync/jsontype_test.go.

type noteArgs struct {
	Text string   `json:"text"`
	Tags []string `json:"tags,omitempty"`
}

// notesClosed makes noteArgs.Validate refuse everything, like a new server
// build with stricter rules.
var notesClosed atomic.Bool

func (a noteArgs) Validate() error {
	switch {
	case notesClosed.Load():
		return errors.New("notes are closed")
	case a.Text == "panic":
		panic("Validate")
	case a.Text == "":
		return errors.New("text must not be empty")
	}
	return nil
}

func (a ack) wantErr(t *testing.T, code, msg string) {
	t.Helper()
	if a.err == nil || a.err.Code != code || a.err.Message != msg {
		t.Errorf("got %s %+v, want %s: %s", a.result, a.err, code, msg)
	}
}

func (c *client) waitAck(id string) (a ack) {
	c.t.Helper()
	c.wait("ack "+id, func() (ok bool) { a, ok = c.acks[id]; return ok })
	return a
}

// WorkspaceArgs is the argument struct of this file's test queries.
type WorkspaceArgs struct {
	Workspace string `json:"workspace"`
}

func TestTypedMethod(t *testing.T) {
	var runs atomic.Int32
	ts := newTestServer(t, pbsync.Options{}, 2, 2, 1, func(e *pbsync.Engine) {
		pbsync.Method(e, "note", func(c *pbsync.MethodCtx, a noteArgs) ([]string, error) {
			runs.Add(1)
			return append(a.Tags, a.Text), nil
		})
		pbsync.Method(e, "fail", func(c *pbsync.MethodCtx, a struct{}) (*IDResult, error) { return nil, pbsync.Forbidden("no") })
	})
	c := dial(t, ts, uid(1))
	if a := c.call("note", map[string]any{"text": "x", "tags": []string{"a"}}); a.err != nil || string(a.result) != `["a","x"]` {
		t.Fatalf("%s %+v", a.result, a.err)
	}
	c.call("note", map[string]any{"txt": "x"}).wantErr(t, "bad_args", `argument "txt" is not known`)
	c.call("note", nil).wantErr(t, "bad_args", `argument "text" is required`)
	c.call("note", map[string]any{"text": 5}).wantErr(t, "bad_args", `argument "text" must be a string, not a number`)
	c.call("note", map[string]any{"text": ""}).wantErr(t, "bad_args", "text must not be empty")
	c.call("fail", nil).wantErr(t, "forbidden", "no")
	panics := ts.eng.Stats().Panics
	c.call("note", map[string]any{"text": "panic"}).wantErr(t, "internal", "internal error")
	if n := ts.eng.Stats().Panics - panics; n != 1 {
		t.Errorf("%d panics counted, want 1", n)
	}
	if n := runs.Load(); n != 1 {
		t.Errorf("the method ran %d times, want 1", n)
	}
	// arguments that are not an object are answered, for untyped methods too
	c.send(map[string]any{"t": "call", "id": "list", "m": "test.barrier", "args": []int{1}})
	c.waitAck("list").wantErr(t, "bad_args", "the arguments must be an object, not an array")
}

// A call with bad arguments is answered while another call holds the
// database's single writer: it does not wait for it.
func TestBadArgsNeverReachTheWriter(t *testing.T) {
	entered, release := make(chan bool), make(chan bool)
	ts := newTestServer(t, pbsync.Options{}, 2, 2, 1, func(e *pbsync.Engine) {
		e.Method("test.hold", func(*pbsync.MethodCtx, pbsync.Args) (any, error) {
			entered <- true
			<-release
			return nil, nil
		})
	})
	a, b := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	a.send(map[string]any{"t": "call", "id": "hold", "m": "test.hold"})
	<-entered
	defer close(release) // also when the test fails: Cleanup waits for the writer

	b.send(map[string]any{"t": "call", "id": "bad", "m": "messages.send", "args": map[string]any{"conversation": cid(1)}})
	b.waitAck("bad").wantErr(t, "bad_args", `argument "text" is required`)
	// the control: a good call does wait
	b.send(map[string]any{"t": "call", "id": "good", "m": "messages.send", "args": map[string]any{"conversation": cid(1), "text": "x"}})
	time.Sleep(200 * time.Millisecond)
	b.mu.Lock()
	_, done := b.acks["good"]
	b.mu.Unlock()
	if done {
		t.Fatal("the good call did not wait: the test does not hold the writer")
	}
	release <- true
	resultID(t, b.waitAck("good"))
}

func TestRefusedCallRetry(t *testing.T) {
	defer notesClosed.Store(false)
	var runs atomic.Int32
	ts := newTestServer(t, pbsync.Options{}, 2, 2, 1, func(e *pbsync.Engine) {
		pbsync.Method(e, "note", func(c *pbsync.MethodCtx, a noteArgs) (string, error) { runs.Add(1); return a.Text, nil })
	})
	c := dial(t, ts, uid(1))
	again := func(c *client, id string, args map[string]any) ack {
		c.mu.Lock()
		delete(c.acks, id)
		c.mu.Unlock()
		return c.callID(id, "note", args)
	}
	// refused each time, and nothing is stored: the id can still be used
	for range 2 {
		again(c, "n1", map[string]any{"text": ""}).wantErr(t, "bad_args", "text must not be empty")
	}
	if n := countRows(t, ts, "SELECT (SELECT count(*) FROM _calls WHERE id = 'n1') + (SELECT count(*) FROM _changes WHERE rid = 'n1')", nil); n != 0 {
		t.Fatalf("%d rows stored for a refused call", n)
	}
	ok := map[string]any{"text": "ok"}
	if a := again(c, "n1", ok); string(a.result) != `"ok"` {
		t.Fatalf("%s %+v", a.result, a.err)
	}
	// It has committed. Sent again to a server that would refuse it now, it
	// is answered with its result, not as if it had failed.
	notesClosed.Store(true)
	again(c, "n2", ok).wantErr(t, "bad_args", "notes are closed")
	if a := again(c, "n1", ok); string(a.result) != `"ok"` {
		t.Fatalf("%s %+v", a.result, a.err)
	}
	dial(t, ts, uid(2)).callID("n1", "note", ok).wantErr(t, "conflict", "call id used by another user")
	if n := runs.Load(); n != 1 {
		t.Fatalf("the method ran %d times, want 1", n)
	}
}

func TestTypedQuery(t *testing.T) {
	var runs atomic.Int32
	ts := newTestServer(t, pbsync.Options{}, 2, 4, 2, func(e *pbsync.Engine) {
		pbsync.Query(e, "some", func(c *pbsync.QueryCtx, a struct {
			Workspace string `json:"workspace"`
			Limit     *int   `json:"limit"`
		}) (*pbsync.Node, error) {
			runs.Add(1)
			q := pbsync.From("conversations").Where("workspace", a.Workspace).Fields("subject")
			if a.Limit != nil {
				q.OrderBy("subject").Limit(*a.Limit)
				*a.Limit = 0 // each run gets arguments of its own
			}
			if !c.HasRole(a.Workspace, "admin") {
				q.Fields("status")
			}
			return q.Node(), nil
		})
	})
	admin, c := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	for id, tc := range map[string]struct {
		args map[string]any
		want string
	}{
		"a": {map[string]any{"workspace": 1}, `argument "workspace" must be a string, not a number`},
		"b": {map[string]any{}, `argument "workspace" is required`},
		"c": {map[string]any{"workspace": ws1, "limti": 1}, `argument "limti" is not known`},
	} {
		c.subWait(id, "some", tc.args)
		if e := c.subs[id].err; e == nil || e.Code != "bad_args" || e.Message != tc.want {
			t.Errorf("%v: %+v", tc.args, e)
		}
	}
	if n := runs.Load(); n != 0 {
		t.Fatalf("the function ran %d times", n)
	}
	c.subWait("s", "some", map[string]any{"workspace": ws1, "limit": 2})
	size := func() int { _, st := c.store("s"); return len(st[0]) }
	if size() != 2 {
		t.Fatalf("%d rows, %+v", size(), c.subs["s"].err)
	}
	// a roles change runs the function again, with the stored arguments
	if a := admin.call("roles.grant", map[string]any{"user": uid(2), "role": "admin", "scope": ws1}); a.err != nil {
		t.Fatal(a.err)
	}
	c.wait("the other tree", func() bool { return c.subs["s"].resets == 2 })
	if runs.Load() != 2 || size() != 2 {
		t.Fatalf("%d runs, %d rows", runs.Load(), size())
	}
}

type cursor struct {
	X int  `json:"x"`
	Y *int `json:"y"`
}

func (c cursor) Validate() error {
	if c.X < 0 {
		return errors.New("x must not be negative")
	}
	if c.X == 99 {
		panic("Validate")
	}
	return nil
}

func TestTypedPresence(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{PresenceFlush: testFlush}, 3, 2, 1, func(e *pbsync.Engine) {
		room := func(c *pbsync.QueryCtx, a ConversationArgs) (string, MemberInfo, error) {
			return a.Conversation, MemberInfo{"N"}, nil
		}
		pbsync.Presence[cursor](e, "cursor", room)
		pbsync.Presence[struct {
			Away bool `json:"away,omitempty"`
		}](e, "opt", room)
	})
	a, b := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	wantErr := func(id, code, msg string) {
		t.Helper()
		b.waitErr(id, code)
		if e := b.pres(id).err; e.Message != msg {
			t.Errorf("%s: %q, want %q", id, e.Message, msg)
		}
	}
	join := func(c *client, id, name, state string) string {
		t.Helper()
		c.send(pjoin(id, name, "r", state))
		c.wait("snapshot", func() bool { return c.presence[id] != nil && c.presence[id].members != nil })
		return c.pres(id).self
	}
	join(a, "p", "cursor", `{"x":1}`)
	if m := a.pres("p").members[a.pres("p").self]; m.info != `{"name":"N"}` || m.state != `{"x":1}` {
		t.Fatalf("%+v", m)
	}

	b.send(pjoin("1", "cursor", "r", `{"x":"1"}`))
	wantErr("1", "bad_state", `state "x" must be an integer, not a string`)
	b.send(pjoin("2", "cursor", "r", `{"x":1,"z":1}`))
	wantErr("2", "bad_state", `state "z" is not known`)
	b.send(pjoin("3", "cursor", "r", `null`))
	wantErr("3", "bad_state", `state "x" is required`)
	b.send(pjoin("4", "cursor", "r", `[]`))
	wantErr("4", "bad_state", `the state must be an object, not an array`)
	b.send(pjoin("5", "cursor", "r", `{"x":-1}`))
	wantErr("5", "bad_state", `x must not be negative`)
	b.send(map[string]any{"t": "pjoin", "id": "6", "p": "cursor", "args": map[string]any{"conv": "r"}, "state": map[string]int{"x": 1}})
	wantErr("6", "bad_args", `argument "conv" is not known`)

	b.send(pjoin("7", "cursor", "r", `{"x":99}`)) // and the connection goes on
	wantErr("7", "internal", "internal error")

	// a refused pset ends the join, like one that is too large
	bm := join(b, "p", "cursor", `{"x":1}`)
	b.send(pset("p", `{"x":2,"y":3}`))
	a.waitMember("p", bm, "state", func(m mMember, _ bool) bool { return m.state == `{"x":2,"y":3}` })
	b.send(pset("p", `{"y":3}`))
	wantErr("p", "bad_state", `state "x" is required`)
	a.waitGone("p", bm)

	// no state is an empty one if nothing in it is required
	am := join(a, "o", "opt", `null`)
	if m := a.pres("o").members[am]; m.state != `{}` {
		t.Fatalf("state %s", m.state)
	}
}

// ---- shapes ----

// typesOf generates the types of what reg registers, on a server with the demo's data.
func typesOf(t *testing.T, reg func(*pbsync.Engine)) (src string, warnings []string, err error) {
	t.Helper()
	ts := newTestServer(t, pbsync.Options{}, 2, 2, 1, nil)
	eng := pbsync.New(ts.app, pbsync.Options{OpenRead: nativeOpenRead})
	reg(eng)
	b, warnings, err := eng.TypeScript()
	return string(b), warnings, err
}

// rowOf returns a query's row type on one line.
func rowOf(t *testing.T, src, name string) string {
	t.Helper()
	_, rest, ok := strings.Cut(src, `"`+name+`": { args: `)
	if !ok {
		t.Fatalf("no query %s in\n%s", name, src)
	}
	_, rest, _ = strings.Cut(rest, "row: ")
	row, _, _ := strings.Cut(rest, "\n    } };")
	return strings.Join(strings.Fields(row), " ") + " }"
}

func conv(fields ...string) *pbsync.Q { return pbsync.From("conversations").Fields(fields...) }

func TestShapes(t *testing.T) {
	msgs := func(fields ...string) *pbsync.Q { return pbsync.From("messages").Fields(fields...) }
	type flags struct {
		Internal bool    `json:"internal"`
		Author   *string `json:"author"`
	}
	for _, tc := range []struct {
		name string
		fn   func(c *pbsync.QueryCtx, a flags) (*pbsync.Node, error)
		want string
	}{
		{"role", func(c *pbsync.QueryCtx, _ flags) (*pbsync.Node, error) {
			q := conv("subject")
			if c.HasRole("s", "admin") {
				q.Fields("customer").Many("notes", "conversation", msgs("text"))
			} else if !c.HasRole("s", "agent") {
				return nil, pbsync.Forbidden("no")
			}
			if c.HasRole("s", "agent") {
				q.Fields("updated")
			}
			return q.Fields("status").Node(), nil
		}, `{ id: string; subject: string; customer?: string; updated?: string; status: "open" | "closed" | ""; notes?: Array<{ id: string; text: string; }>; }`},
		{"same", func(c *pbsync.QueryCtx, _ flags) (*pbsync.Node, error) { // only the conditions differ
			q := conv("subject")
			if !c.HasRole("s", "admin") {
				q.Where("status", "open").Limit(5)
			}
			return q.Node(), nil
		}, `{ id: string; subject: string; }`},
		{"asked twice", func(c *pbsync.QueryCtx, _ flags) (*pbsync.Node, error) { // no run gets both answers
			q := conv()
			if c.HasRole("s", "admin") {
				q.Fields("subject")
			}
			if !c.HasRole("s", "admin") {
				q.Fields("subject")
			}
			return q.Node(), nil
		}, `{ id: string; subject: string; }`},
		{"nested", func(c *pbsync.QueryCtx, _ flags) (*pbsync.Node, error) { // optional inside a child
			m := msgs("text")
			if c.HasRole("s", "admin") {
				m.Fields("internal").One("author", "author", pbsync.From("users").Fields("name"))
			}
			return conv().Many("messages", "conversation", m).Node(), nil
		}, `{ id: string; messages: Array<{ id: string; text: string; internal?: boolean; author?: { id: string; name: string; } | null; }>; }`},
		{"added", func(c *pbsync.QueryCtx, _ flags) (*pbsync.Node, error) { // what the engine sends without being asked
			return msgs("id", "text", "text").OrderBy("created").One("writer", "author", pbsync.From("users")).Node(), nil
		}, `{ id: string; text: string; created: string; author: string; writer: { id: string; } | null; }`},
		{"replaced", func(c *pbsync.QueryCtx, _ flags) (*pbsync.Node, error) { // a field in one tree, a child in the other
			if c.HasRole("s", "admin") {
				return msgs("author").Node(), nil
			}
			return msgs("author").One("author", "author", pbsync.From("users")).Node(), nil
		}, `{ id: string; author: string | { id: string; } | null; }`},
		{"args", func(c *pbsync.QueryCtx, a flags) (*pbsync.Node, error) { // depends on a boolean and an optional argument
			q := msgs("text")
			if a.Internal {
				q.Fields("internal")
			}
			if a.Author == nil {
				q.Fields("author")
			}
			return q.Node(), nil
		}, `{ id: string; text: string; internal?: boolean; author?: string; }`},
		{"lookup", func(c *pbsync.QueryCtx, a flags) (*pbsync.Node, error) {
			ws, ok := c.FieldStr("conversations", *orText(a.Author), "workspace")
			if in, ok2 := c.Field("messages", ws, "internal"); !ok || !ok2 || ws == "" || in != false {
				return nil, errors.New("Field has no placeholder")
			}
			var n int
			if err := c.QueryRow("SELECT count(*) FROM conversations").Scan(&n); err != nil || n != 2 {
				return nil, errors.New("QueryRow does not read the database")
			}
			return msgs().Node(), nil
		}, `{ id: string; }`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, warn, err := typesOf(t, func(e *pbsync.Engine) { pbsync.Query(e, "q", tc.fn) })
			if err != nil || len(warn) > 0 {
				t.Fatal(err, warn)
			}
			if got := rowOf(t, src, "q"); got != tc.want {
				t.Errorf("got  %s\nwant %s", got, tc.want)
			}
		})
	}
}

func orText(s *string) *string {
	if s == nil {
		return new(string)
	}
	return s
}

func TestShapeFailures(t *testing.T) {
	type q = func(*pbsync.QueryCtx, WorkspaceArgs) (*pbsync.Node, error)
	byRow := func(c *pbsync.QueryCtx, a WorkspaceArgs) (*pbsync.Node, error) {
		var name string // a placeholder id finds nothing
		if err := c.QueryRow("SELECT name FROM workspaces WHERE id = ?", a.Workspace).Scan(&name); err != nil {
			return nil, err
		}
		return conv("subject").Node(), nil
	}
	for _, tc := range []struct {
		name string
		fn   q
		want string
	}{
		{"error", byRow, `query "q": no run with placeholder arguments returned a tree (sql: no rows in result set); declare its rows with .Shape(...)`},
		{"refused", func(*pbsync.QueryCtx, WorkspaceArgs) (*pbsync.Node, error) { return nil, pbsync.Forbidden("never") }, "(never); declare"},
		{"panic", func(*pbsync.QueryCtx, WorkspaceArgs) (*pbsync.Node, error) { panic("oops") }, "(panic: oops); declare"},
		{"bad field", func(*pbsync.QueryCtx, WorkspaceArgs) (*pbsync.Node, error) { return conv("nope").Node(), nil }, "unknown selected field conversations.nope"},
		{"bad lookup", func(c *pbsync.QueryCtx, _ WorkspaceArgs) (*pbsync.Node, error) {
			c.Field("conversations", "x", "nope")
			return conv().Node(), nil
		}, `conversations has no visible field "nope"`},
		{"child tables", func(c *pbsync.QueryCtx, _ WorkspaceArgs) (*pbsync.Node, error) {
			if c.HasRole("s", "a") {
				return conv().One("x", "customer", pbsync.From("users")).Node(), nil
			}
			return conv().One("x", "workspace", pbsync.From("workspaces")).Node(), nil
		}, `query "q": child "x" has rows of "users" in one case and of "workspaces" in another`},
		{"root tables", func(c *pbsync.QueryCtx, _ WorkspaceArgs) (*pbsync.Node, error) {
			if c.HasRole("s", "a") {
				return conv().Node(), nil
			}
			return pbsync.From("messages").Node(), nil
		}, `returns rows of "conversations" in one case and of "messages" in another`},
		{"two children", func(c *pbsync.QueryCtx, _ WorkspaceArgs) (*pbsync.Node, error) {
			return conv().One("x", "customer", pbsync.From("users")).One("x", "workspace", pbsync.From("workspaces")).Node(), nil
		}, `two children are named "x"`},
		{"child id", func(c *pbsync.QueryCtx, _ WorkspaceArgs) (*pbsync.Node, error) {
			return conv().One("id", "customer", pbsync.From("users")).Node(), nil
		}, `cannot be named "id"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, _, err := typesOf(t, func(e *pbsync.Engine) { pbsync.Query(e, "q", tc.fn) })
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("got %v, want %s\n%s", err, tc.want, src)
			}
		})
	}

	t.Run("declared", func(t *testing.T) {
		src, warn, err := typesOf(t, func(e *pbsync.Engine) {
			pbsync.Query(e, "q", byRow).Shape(conv("subject").Node(), conv("subject", "status").Node())
		})
		if err != nil || len(warn) > 0 {
			t.Fatal(err, warn)
		}
		if got, want := rowOf(t, src, "q"), `{ id: string; subject: string; status?: "open" | "closed" | ""; }`; got != want {
			t.Errorf("got  %s\nwant %s", got, want)
		}
		_, _, err = typesOf(t, func(e *pbsync.Engine) { pbsync.Query(e, "q", byRow).Shape(conv("nope").Node()) })
		if err == nil || !strings.Contains(err.Error(), "declared shape") {
			t.Errorf("bad declared shape: %v", err)
		}
	})

	t.Run("partly", func(t *testing.T) { // one branch works, the other cannot be seen
		_, warn, err := typesOf(t, func(e *pbsync.Engine) {
			pbsync.Query(e, "q", func(c *pbsync.QueryCtx, a WorkspaceArgs) (*pbsync.Node, error) {
				if c.HasRole("s", "a") {
					return conv().Node(), nil
				}
				return byRow(c, a)
			})
		})
		if err != nil || len(warn) != 1 || !strings.Contains(warn[0], "no rows in result set") {
			t.Errorf("%v %q", err, warn)
		}
	})

	t.Run("many roles", func(t *testing.T) { // the search is bounded
		_, warn, err := typesOf(t, func(e *pbsync.Engine) {
			pbsync.Query(e, "q", func(c *pbsync.QueryCtx, a struct{}) (*pbsync.Node, error) {
				for _, s := range strings.Split("abcdefghijklmnopqrstuvwxyz", "") {
					c.HasRole(s, "r")
				}
				return conv().Node(), nil
			})
		})
		if err != nil || len(warn) != 1 || !strings.Contains(warn[0], "stopped after 256") {
			t.Errorf("%v %q", err, warn)
		}
	})

	t.Run("untyped", func(t *testing.T) {
		src, warn, err := typesOf(t, func(e *pbsync.Engine) {
			e.Query("known", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
				return conv("subject").Where("workspace", a.Str("workspace")).Node(), nil
			})
			e.Query("not", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) { return byRow(c, WorkspaceArgs{}) })
			e.Method("m", func(*pbsync.MethodCtx, pbsync.Args) (any, error) { return nil, nil })
			e.Presence("p", func(*pbsync.QueryCtx, pbsync.Args) (*pbsync.Room, error) { return nil, nil })
		})
		if err != nil || len(warn) != 1 || !strings.Contains(warn[0], `query "not"`) {
			t.Fatalf("%v %q", err, warn)
		}
		if got := rowOf(t, src, "known"); got != `{ id: string; subject: string; }` {
			t.Error(got)
		}
		for _, want := range []string{
			`"not": { args: Record<string, unknown>; row: Record<string, unknown> };`,
			`"m": { args: Record<string, unknown>; result: unknown };`,
			`"p": { args: Record<string, unknown>; info: unknown; state: unknown };`,
		} {
			if !strings.Contains(src, want) {
				t.Errorf("missing %s in\n%s", want, src)
			}
		}
	})
}

// Generating types runs query functions, but leaves no trace in the engine.
func TestTypeScriptOnARunningServer(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 2, 2, 1, nil)
	c := dial(t, ts, uid(1))
	c.subWait("s", "inbox", map[string]any{"workspace": ws1})
	before := ts.eng.Stats()
	src, _, err := ts.eng.TypeScript()
	if err != nil {
		t.Fatal(err)
	}
	c.call("messages.send", map[string]any{"conversation": cid(1), "text": "x"})
	if after := ts.eng.Stats(); after.Panics != before.Panics || after.Lookups != before.Lookups {
		t.Errorf("before %+v, after %+v", before, after)
	}
	checkSub(t, ts, c, "s", "inbox", map[string]any{"workspace": ws1})
	for range 5 {
		if again, _, err := ts.eng.TypeScript(); err != nil || string(again) != string(src) {
			t.Fatalf("%v: the output is not stable", err)
		}
	}
}

// The demo's own presence checks its state: {typing: bool} and nothing else.
// (The test server otherwise registers it unchecked, see newTestServer.)
func TestDemoPresenceState(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{PresenceFlush: testFlush}, 2, 1, 1, func(e *pbsync.Engine) {
		conversationPresence(e) // as registerDemo leaves it
	})
	a, b := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	a.send(pjoin("p", "conversation", cid(1), `{"typing":false}`))
	a.wait("snapshot", func() bool { return a.presence["p"] != nil && a.presence["p"].members != nil })

	for id, state := range map[string]string{"1": `"short"`, "2": `{}`, "3": `{"typing":"yes"}`, "4": `{"typing":true,"n":1}`, "5": `null`} {
		b.send(pjoin(id, "conversation", cid(1), state))
		b.waitErr(id, "bad_state")
	}
	b.send(pjoin("p", "conversation", cid(1), `{"typing":true}`))
	b.wait("snapshot", func() bool { return b.presence["p"] != nil && b.presence["p"].members != nil })
	bm := b.pres("p").self
	a.waitMember("p", bm, "state", func(m mMember, _ bool) bool { return m.state == `{"typing":true}` })
	b.send(pset("p", `{"typing":1}`))
	b.waitErr("p", "bad_state")
	a.waitGone("p", bm)
}

// The demo's inbox takes an optional status, checked by InboxArgs.Validate.
func TestDemoInboxStatus(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 1, 3, 1, nil)
	c := dial(t, ts, uid(1))
	const ws = ws1
	if a := c.call("conversations.setStatus", map[string]any{"conversation": cid(2), "status": "closed"}); a.err != nil {
		t.Fatalf("%+v", a.err)
	}
	rows := func(id string) int { return len(c.subs[id].levels[0]) }

	c.subWait("open", "inbox", map[string]any{"workspace": ws})
	c.subWait("open2", "inbox", map[string]any{"workspace": ws, "status": "open"})
	c.subWait("closed", "inbox", map[string]any{"workspace": ws, "status": "closed"})
	if rows("open") != 2 || rows("open2") != 2 || rows("closed") != 1 {
		t.Fatalf("open %d, open2 %d, closed %d", rows("open"), rows("open2"), rows("closed"))
	}
	c.subWait("bad", "inbox", map[string]any{"workspace": ws, "status": "archived"})
	if e := c.subs["bad"].err; e == nil || e.Code != "bad_args" || e.Message != `argument "status" must be "open" or "closed"` {
		t.Fatalf("%+v", e)
	}
}
