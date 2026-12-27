package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	gosync "sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	pbsync "pbsync/sync"
)

// ---- model client: applies presence frames strictly (an "s" or "l" for a
// member it does not have, or a "j" for one it has, is a bug) ----

type mMember struct{ user, info, state string }

type mPresence struct {
	self    string
	members map[string]mMember
	err     *wireErr
	frames  []string // everything received for this join
	bad     string   // first protocol violation
}

func (c *client) applyPresence(data []byte) {
	var f struct {
		ID   string
		Self string
		Full [][]json.RawMessage
		Ch   [][]json.RawMessage
		Err  *wireErr
	}
	if err := json.Unmarshal(data, &f); err != nil {
		panic(err)
	}
	p := c.presence[f.ID]
	if p == nil {
		p = &mPresence{}
		c.presence[f.ID] = p
	}
	p.frames = append(p.frames, string(data))
	str := func(r json.RawMessage) (s string) {
		if err := json.Unmarshal(r, &s); err != nil {
			panic(err)
		}
		return s
	}
	violation := func(what string) {
		if p.bad == "" {
			p.bad = what + ": " + string(data)
		}
	}
	switch {
	case f.Err != nil:
		p.err, p.members = f.Err, nil
	case f.Full != nil:
		if p.members != nil {
			violation("second snapshot")
		}
		p.self, p.members = f.Self, map[string]mMember{}
		for _, m := range f.Full {
			p.members[str(m[0])] = mMember{str(m[1]), string(m[2]), string(m[3])}
		}
		if _, ok := p.members[p.self]; !ok {
			violation("snapshot without self")
		}
	default:
		if len(f.Ch) == 0 {
			violation("empty frame")
		}
		for _, ch := range f.Ch {
			id := str(ch[1])
			m, have := p.members[id]
			switch op := str(ch[0]); {
			case id == p.self:
				violation("own change echoed")
			case have != (op != "j"):
				violation("op " + op + " does not fit")
			case op == "j":
				p.members[id] = mMember{str(ch[2]), string(ch[3]), string(ch[4])}
			case op == "s":
				m.state = string(ch[2])
				p.members[id] = m
			case op == "l":
				delete(p.members, id)
			}
		}
	}
}

func pjoin(id, name, conv, state string) map[string]any {
	return map[string]any{"t": "pjoin", "id": id, "p": name, "args": map[string]any{"conversation": conv}, "state": json.RawMessage(state)}
}

func pset(id, state string) map[string]any {
	return map[string]any{"t": "pset", "id": id, "state": json.RawMessage(state)}
}

// join joins the presence of a conversation, waits for the snapshot and returns the member id.
func (c *client) join(id, conv, state string) string {
	c.t.Helper()
	c.send(pjoin(id, "conversation", conv, state))
	c.wait("snapshot "+id, func() bool { p := c.presence[id]; return p != nil && (p.members != nil || p.err != nil) })
	p := c.pres(id)
	if p.err != nil {
		c.t.Fatalf("join %s: %+v", id, p.err)
	}
	return p.self
}

// pres returns a copy of a join's model and fails on a protocol violation.
func (c *client) pres(id string) mPresence {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.presence[id]
	if p == nil {
		return mPresence{}
	}
	if p.bad != "" {
		c.t.Fatalf("join %s: %s", id, p.bad)
	}
	cp := *p
	cp.frames = append([]string(nil), p.frames...)
	cp.members = map[string]mMember{}
	for k, v := range p.members {
		cp.members[k] = v
	}
	return cp
}

func (c *client) waitMember(id, member, what string, ok func(m mMember, have bool) bool) {
	c.t.Helper()
	c.wait(what, func() bool { m, have := c.presence[id].members[member]; return ok(m, have) })
	c.pres(id)
}

func (c *client) waitGone(id, member string) {
	c.t.Helper()
	c.waitMember(id, member, "leave of "+member, func(_ mMember, have bool) bool { return !have })
}

func (c *client) waitErr(id, code string) {
	c.t.Helper()
	c.wait("presence error "+id, func() bool { p := c.presence[id]; return p != nil && p.err != nil })
	if e := c.pres(id).err; e.Code != code {
		c.t.Fatalf("join %s: %+v, want code %s", id, e, code)
	}
}

const testFlush = 20 * time.Millisecond

func presenceServer(t *testing.T, opts pbsync.Options) *testServer {
	t.Helper()
	if opts.PresenceFlush == 0 {
		opts.PresenceFlush = testFlush
	}
	return newTestServer(t, opts, 4, 4, 1, nil)
}

// ---- tests ----

func TestPresenceJoinSetLeave(t *testing.T) {
	ts := presenceServer(t, pbsync.Options{})
	a, b := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	am := a.join("p1", cid(1), `{"typing":false}`)
	want := mMember{uid(1), `{"name":"Agent 1"}`, `{"typing":false}`}
	if p := a.pres("p1"); len(p.members) != 1 || p.members[am] != want {
		t.Fatalf("first snapshot: %+v", p.members)
	}

	bm := b.join("x", cid(1), `{"n":1}`)
	bwant := mMember{uid(2), `{"name":"Agent 2"}`, `{"n":1}`}
	if p := b.pres("x"); !reflect.DeepEqual(p.members, map[string]mMember{am: want, bm: bwant}) {
		t.Fatalf("second snapshot: %+v", p.members)
	}
	a.waitMember("p1", bm, "join", func(m mMember, have bool) bool { return have && m == bwant })
	if f := a.pres("p1").frames[1]; !strings.Contains(f, `"ch":[["j",`) {
		t.Fatalf("join arrived as %s", f)
	}

	// a state change reaches the other member as "s" and is not echoed
	a.send(pset("p1", `{"typing":true}`))
	b.waitMember("x", am, "state", func(m mMember, _ bool) bool { return m.state == `{"typing":true}` })
	if f := b.pres("x").frames; f[len(f)-1] != `{"t":"presence","id":"x","ch":[["s","`+am+`",{"typing":true}]]}` {
		t.Fatalf("state change arrived as %s", f[len(f)-1])
	}
	time.Sleep(5 * testFlush)
	if f := a.pres("p1").frames; len(f) != 2 {
		t.Fatalf("sender received %q", f[2:])
	}

	// pleave, then a disconnect without a close frame
	b.send(map[string]any{"t": "pleave", "id": "x"})
	a.waitGone("p1", bm)
	b2 := b.join("y", cid(1), `{}`)
	a.waitMember("p1", b2, "second join", func(_ mMember, have bool) bool { return have })
	if b2 == bm {
		t.Fatal("member id reused")
	}
	b.ws.NetConn().Close()
	a.waitGone("p1", b2)
}

func TestPresenceCoalescing(t *testing.T) {
	ts := presenceServer(t, pbsync.Options{PresenceFlush: 300 * time.Millisecond})
	a, b := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	a.join("p", cid(1), `0`)
	bm := b.join("p", cid(1), `0`)
	a.waitMember("p", bm, "join", func(_ mMember, have bool) bool { return have })
	before := len(a.pres("p").frames)
	for i := 1; i <= 20; i++ {
		b.send(pset("p", fmt.Sprint(i)))
	}
	a.waitMember("p", bm, "last state", func(m mMember, _ bool) bool { return m.state == "20" })
	time.Sleep(700 * time.Millisecond)
	if p := a.pres("p"); len(p.frames)-before > 2 || p.members[bm].state != "20" {
		t.Fatalf("%d frames, final state %s", len(p.frames)-before, p.members[bm].state)
	}

	// join and leave in one interval: nothing; join and set: one "j" with the latest state
	before = len(a.pres("p").frames)
	b.send(pjoin("short", "conversation", cid(1), `"short"`))
	b.send(map[string]any{"t": "pleave", "id": "short"})
	b.send(pjoin("q", "conversation", cid(1), `"old"`))
	b.send(pset("q", `"new"`))
	b.wait("joins", func() bool { return b.presence["q"] != nil && b.presence["q"].members != nil })
	qm := b.pres("q").self
	a.waitMember("p", qm, "join", func(_ mMember, have bool) bool { return have })
	time.Sleep(400 * time.Millisecond)
	f := a.pres("p").frames[before:]
	want := `{"t":"presence","id":"p","ch":[["j","` + qm + `","` + uid(2) + `",{"name":"Agent 2"},"new"]]}`
	if len(f) != 1 || f[0] != want {
		t.Fatalf("got %q, want one frame %s", f, want)
	}
}

func TestPresenceErrors(t *testing.T) {
	ts := presenceServer(t, pbsync.Options{PresenceMaxJoins: 3, PresenceMaxRoom: 3})
	ts.exec("DELETE FROM roles WHERE user = '"+uid(4)+"'", nil)
	out := dial(t, ts, uid(4))
	out.send(pjoin("p", "conversation", cid(1), `{}`))
	out.waitErr("p", "forbidden")

	a, b := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	a.send(pjoin("nope", "nope", cid(1), `{}`))
	a.waitErr("nope", "unknown")
	a.send(pjoin("missing", "conversation", "missing", `{}`))
	a.waitErr("missing", "not_found")

	ok := `"` + strings.Repeat("x", 2046) + `"`
	big := `"` + strings.Repeat("x", 2047) + `"`
	a.send(pjoin("big", "conversation", cid(1), big))
	a.waitErr("big", "too_large")
	bm := b.join("p", cid(1), `{}`)
	am := a.join("j0", cid(1), ok)
	a.send(pset("j0", big)) // ends the join
	a.waitErr("j0", "too_large")
	b.waitGone("p", am)

	// failed joins do not count towards the limit
	a.join("j1", cid(1), `{}`)
	a.join("j2", cid(1), `{}`)
	a.join("j3", cid(2), `{}`)
	a.send(pjoin("j4", "conversation", cid(2), `{}`))
	a.waitErr("j4", "too_many")
	c := dial(t, ts, uid(3))
	c.send(pjoin("p", "conversation", cid(1), `{}`))
	c.waitErr("p", "room_full")

	// a duplicate id ends the join that had it
	j2 := a.pres("j2").self
	b.waitMember("p", j2, "join of j2", func(_ mMember, have bool) bool { return have })
	a.send(pjoin("j2", "conversation", cid(2), `{}`))
	a.waitErr("j2", "duplicate")
	b.waitGone("p", j2)

	// unknown joins are ignored and the connection still works
	a.send(pset("gone", `1`))
	a.send(map[string]any{"t": "pleave", "id": "gone"})
	a.send(pset("j1", `"still here"`))
	b.waitMember("p", a.pres("j1").self, "state", func(m mMember, _ bool) bool { return m.state == `"still here"` })
	if _, have := b.pres("p").members[bm]; !have {
		t.Fatal("b lost itself")
	}
}

// Invalid UTF-8 in a state must not reach others: their WebSockets would fail.
func TestPresenceInvalidUTF8(t *testing.T) {
	ts := presenceServer(t, pbsync.Options{})
	a, b := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	a.join("p", cid(1), `{}`)
	bm := b.join("p", cid(1), `{}`)
	a.waitMember("p", bm, "join", func(_ mMember, have bool) bool { return have })
	if err := b.ws.WriteMessage(websocket.TextMessage, []byte("{\"t\":\"pset\",\"id\":\"p\",\"state\":\"a\xffb\"}")); err != nil {
		t.Fatal(err)
	}
	a.waitMember("p", bm, "state", func(m mMember, _ bool) bool { return m.state == "\"a\uFFFDb\"" })
}

func TestPresenceRevocation(t *testing.T) {
	ts := presenceServer(t, pbsync.Options{})
	admin, u3 := dial(t, ts, uid(1)), dial(t, ts, uid(3))
	admin.join("p", cid(1), `{}`)
	m3 := u3.join("p", cid(1), `{}`)
	other := u3.join("q", cid(2), `{}`)
	admin.waitMember("p", m3, "join", func(_ mMember, have bool) bool { return have })
	admin.join("q", cid(2), `{}`)

	// a roles change that leaves access unchanged keeps the joins
	role := map[string]any{"user": uid(3), "role": "customer", "scope": cid(1)}
	if r := admin.call("roles.grant", role); r.err != nil {
		t.Fatal(r.err)
	}
	time.Sleep(5 * testFlush)
	if p := u3.pres("p"); p.err != nil {
		t.Fatalf("removed by a grant: %+v", p.err)
	}
	// without the agent role only the conversation where u3 is a customer remains
	if r := admin.call("roles.revoke", map[string]any{"user": uid(3), "role": "agent", "scope": ws1}); r.err != nil {
		t.Fatal(r.err)
	}
	u3.waitErr("q", "forbidden")
	admin.waitGone("q", other)
	if p := u3.pres("p"); p.err != nil {
		t.Fatalf("customer removed: %+v", p.err)
	}
	if r := admin.call("roles.revoke", role); r.err != nil {
		t.Fatal(r.err)
	}
	u3.waitErr("p", "forbidden")
	admin.waitGone("p", m3)
}

// A presence whose room depends on the roles: a roles change that resolves to
// another key ends the join with "changed".
func TestPresenceChangedKey(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{PresenceFlush: testFlush}, 3, 2, 1, func(e *pbsync.Engine) {
		e.Presence("byrole", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Room, error) {
			if c.HasRole(cid(1), "customer") {
				return &pbsync.Room{Key: "customers"}, nil
			}
			return &pbsync.Room{Key: "agents"}, nil
		})
	})
	admin, u2 := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	u2.send(pjoin("p", "byrole", "", `null`))
	u2.wait("join", func() bool { return u2.presence["p"] != nil })
	if r := admin.call("roles.grant", map[string]any{"user": uid(2), "role": "customer", "scope": cid(1)}); r.err != nil {
		t.Fatal(r.err)
	}
	u2.waitErr("p", "changed")
}

// The role is revoked while the presence function runs, after it has read the
// role: the join must not survive.
func TestPresenceRevokedDuringJoin(t *testing.T) {
	entered, release := make(chan bool), make(chan bool)
	var runs atomic.Int32
	ts := newTestServer(t, pbsync.Options{PresenceFlush: testFlush}, 3, 2, 1, func(e *pbsync.Engine) {
		e.Presence("slow", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Room, error) {
			ok := c.HasRole(ws1, "agent")
			if runs.Add(1) == 1 {
				entered <- true
				<-release
			}
			if !ok {
				return nil, pbsync.Forbidden("no")
			}
			return &pbsync.Room{Key: "k"}, nil
		})
	})
	admin, u2 := dial(t, ts, uid(1)), dial(t, ts, uid(2))
	u2.send(pjoin("p", "slow", "", `null`))
	<-entered
	// also shows that a slow presence function does not hold up the loop
	if r := admin.call("roles.revoke", map[string]any{"user": uid(2), "role": "agent", "scope": ws1}); r.err != nil {
		t.Fatal(r.err)
	}
	time.Sleep(50 * time.Millisecond) // the recheck finds the unfinished join
	close(release)
	u2.waitErr("p", "forbidden")
	if n := runs.Load(); n != 2 {
		t.Fatalf("function ran %d times, want 2", n)
	}
	if p := u2.pres("p"); len(p.frames) != 1 {
		t.Fatalf("got %q, want only the error", p.frames)
	}
}

func TestPresenceIsolationAndNothingStored(t *testing.T) {
	ts := presenceServer(t, pbsync.Options{})
	a, b, c := dial(t, ts, uid(1)), dial(t, ts, uid(2)), dial(t, ts, uid(3))
	a.join("p", cid(1), `{}`)
	log := func() (int, int) {
		return countRows(t, ts, "SELECT count(*) FROM _changes", nil), countRows(t, ts, "SELECT COALESCE(MAX(seq), 0) FROM _changes", nil)
	}
	n0, seq0 := log()

	b.join("p", cid(2), `{}`)
	for i := 0; i < 50; i++ {
		id := fmt.Sprint("c", i)
		m := c.join(id, cid(2), `{}`)
		c.send(pset(id, fmt.Sprint(i)))
		b.waitMember("p", m, "state", func(m mMember, _ bool) bool { return m.state == fmt.Sprint(i) })
		c.send(map[string]any{"t": "pleave", "id": id})
	}
	c.close()
	b.wait("all left", func() bool { return len(b.presence["p"].members) == 1 })
	time.Sleep(5 * testFlush)
	if f := a.pres("p").frames; len(f) != 1 {
		t.Fatalf("room 1 received %q", f[1:])
	}
	if n, seq := log(); n != n0 || seq != seq0 {
		t.Fatalf("_changes: %d rows up to %d before, %d up to %d after", n0, seq0, n, seq)
	}
}

// Random joins, state changes and leaves from many connections: every client
// must be able to apply every frame, and all must agree at the end.
func TestPresenceRandom(t *testing.T) {
	ts := presenceServer(t, pbsync.Options{PresenceFlush: 3 * time.Millisecond})
	var clients []*client
	for i := 0; i < 8; i++ {
		clients = append(clients, dial(t, ts, uid(1+i%4)))
	}
	last := make([]string, len(clients)) // final state of each client's final join
	var wg gosync.WaitGroup
	for i, c := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(int64(i)))
			state := ""
			step := func(m map[string]any) {
				if err := c.ws.WriteJSON(m); err != nil {
					t.Error(err)
				}
				time.Sleep(time.Duration(rnd.Intn(1500)) * time.Microsecond)
			}
			for j := 0; j < 60; j++ {
				id := fmt.Sprint("j", j)
				state = fmt.Sprintf(`"%d-%d"`, i, j)
				step(pjoin(id, "conversation", cid(1), state))
				for k := rnd.Intn(5); k > 0; k-- {
					state = fmt.Sprintf(`"%d-%d-%d"`, i, j, k)
					step(pset(id, state))
				}
				if j < 59 {
					step(map[string]any{"t": "pleave", "id": id})
				}
			}
			last[i] = state
		}()
	}
	wg.Wait()
	for i, c := range clients {
		c.wait("agreement", func() bool {
			p := c.presence["j59"]
			if p == nil || len(p.members) != len(clients) {
				return p != nil && p.bad != ""
			}
			have := map[string]bool{}
			for id, m := range p.members {
				if id != p.self {
					have[m.state] = true
				}
			}
			for j, s := range last {
				if j != i && !have[s] {
					return p.bad != ""
				}
			}
			return true
		})
		for j := 0; j < 60; j++ {
			c.pres(fmt.Sprint("j", j)) // fails on a violation
		}
	}
}

// A member that does not read fills its send queue and is closed like any slow connection.
func TestPresenceSlowClient(t *testing.T) {
	ts := presenceServer(t, pbsync.Options{PresenceFlush: time.Millisecond, PresenceMaxState: 100000, Queue: 64, Ping: -1})
	watcher := dial(t, ts, uid(1))
	watcher.join("p", cid(1), `0`)
	slow := dialRaw(t, ts, uid(2))
	if err := slow.WriteJSON(pjoin("p", "conversation", cid(1), `"slow"`)); err != nil {
		t.Fatal(err)
	}
	there := func() bool {
		for _, m := range watcher.presence["p"].members {
			if m.user == uid(2) {
				return true
			}
		}
		return false
	}
	watcher.wait("join", there)
	writer := dial(t, ts, uid(3))
	writer.join("w", cid(1), `0`)
	pad := strings.Repeat("x", 60000)       // large, to fill the socket buffers quickly
	stop := time.Now().Add(6 * time.Second) // before the writer's own 10 s write timeout would end it
	for n := 0; ; n++ {
		watcher.mu.Lock()
		still := there()
		watcher.mu.Unlock()
		if !still {
			break
		}
		if time.Now().After(stop) {
			t.Fatal("slow connection not closed")
		}
		writer.send(pset("w", `"`+pad+fmt.Sprint(n)+`"`))
		time.Sleep(3 * time.Millisecond)
	}
	watcher.pres("p")
}

// dialRaw authenticates and then reads nothing, so it never answers a ping.
func dialRaw(t *testing.T, ts *testServer, user string) *websocket.Conn {
	t.Helper()
	ws, _, err := websocket.DefaultDialer.Dial(ts.url, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws.Close() })
	if err := ws.WriteJSON(map[string]any{"t": "auth", "token": ts.token(user)}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ws.ReadMessage(); err != nil { // hello
		t.Fatal(err)
	}
	return ws
}

func TestHeartbeat(t *testing.T) {
	const ping = 100 * time.Millisecond
	const limit = 2*ping + 5*time.Second
	ts := presenceServer(t, pbsync.Options{Ping: ping})
	// reads, but sends nothing after its join: only its pongs keep it connected
	alive := dial(t, ts, uid(1))
	alive.join("p", cid(1), `{}`)

	dead := dialRaw(t, ts, uid(2))
	if err := dead.WriteJSON(pjoin("p", "conversation", cid(1), `{}`)); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	alive.wait("join", func() bool { return len(alive.presence["p"].members) == 2 })
	alive.waitFor(limit+3*time.Second, "drop of the dead connection", func() bool { return len(alive.presence["p"].members) == 1 })
	if d := time.Since(start); d < limit-500*time.Millisecond {
		t.Fatalf("dropped after %s, before the deadline of %s", d, limit)
	}
	alive.pres("p")
	time.Sleep(10 * ping)
	if a := alive.call("test.barrier", nil); a.err != nil {
		t.Fatal(a.err)
	}
	if st := ts.eng.Stats(); st.Connections != 1 {
		t.Fatalf("%d connections, want 1", st.Connections)
	}
}

func TestHeartbeatOff(t *testing.T) {
	for _, tc := range []struct {
		ping time.Duration
		want bool
	}{{20 * time.Millisecond, true}, {-1, false}} {
		ts := presenceServer(t, pbsync.Options{Ping: tc.ping})
		ws := dialRaw(t, ts, uid(1))
		pings := 0
		ws.SetPingHandler(func(string) error { pings++; return nil })
		ws.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		ws.ReadMessage() // until the deadline
		if (pings > 1) != tc.want {
			t.Errorf("Ping %s: %d pings", tc.ping, pings)
		}
	}
}
