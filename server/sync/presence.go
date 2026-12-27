package sync

import (
	"bytes"
	"encoding/json"
	"strconv"
	gosync "sync"
	"time"
)

// Presence: who is in a room, and a small state each member sets for itself
// (typing, cursor, ...). It lives in memory only: it is not in the change
// log, not part of sync frames, and gone when a connection ends.
//
// Everything here is guarded by presence.mu and runs on connection readers,
// flush timers and recheck goroutines, never on the sync loop.

// Room is what a presence function returns: the room to join.
type Room struct {
	Key  string // members who joined the same presence name with the same Key see each other
	Info any    // optional data the server attaches to this member; encoded once, at join
}

// PresenceFunc checks roles and names the room for the arguments. It runs in
// a read transaction of its own, at join and again when the user's roles change.
type PresenceFunc func(c *QueryCtx, a Args) (*Room, error)

// Presence registers a named presence. Like queries, register before Start.
func (e *Engine) Presence(name string, fn PresenceFunc) { e.presence.fns[name] = fn }

type presence struct {
	e   *Engine
	fns map[string]PresenceFunc // read-only after Start

	mu     gosync.Mutex
	nextID uint64
	rooms  map[roomKey]*room
	users  map[string]map[*member]struct{} // every join of a user, including unfinished ones
}

type roomKey struct{ name, key string }

// room counts its changes in ver. What a member has been told is described by
// one number, the ver its client is current to; a flush derives from it what
// each member still needs.
type room struct {
	key     roomKey
	members map[*member]struct{}
	ver     uint64
	flushed uint64    // ver at the last flush
	dirty   []*member // changed since then (including members that left)
}

// member is one join of one connection.
type member struct {
	c     *conn
	join  string // the client's id for this join
	name  string
	args  Args
	room  *room // nil until the presence function has allowed the join
	stale bool  // the user's roles changed while the presence function ran

	id    string
	info  []byte
	state []byte

	joined, changed, left uint64 // room.ver of the join, the last state change and the leave (0: still here)
	seen                  uint64 // room.ver this member's client is current to
	dirty                 bool   // in room.dirty
}

func newPresence(e *Engine) *presence {
	return &presence{e: e, fns: map[string]PresenceFunc{}, rooms: map[roomKey]*room{}, users: map[string]map[*member]struct{}{}}
}

// resolve runs the member's presence function in a read transaction.
func (p *presence) resolve(m *member) (*Room, error) {
	tx, err := p.e.pdb.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	r, err := p.fns[m.name](&QueryCtx{User: m.c.user, sn: &snap{tx}}, m.args)
	if err == nil && r == nil {
		err = &Error{"internal", "presence function returned no room"}
	}
	return r, err
}

// cleanState makes a client's state safe to pass on: absent is null, and
// invalid UTF-8 (which the JSON decoder lets through, but which would make
// other clients' WebSockets fail) is replaced.
func cleanState(s json.RawMessage) []byte {
	if len(s) == 0 {
		return []byte("null")
	}
	return bytes.ToValidUTF8(s, []byte("\uFFFD"))
}

// join handles pjoin on the connection's reader goroutine.
func (p *presence) join(c *conn, id, name string, args Args, state json.RawMessage) {
	m := &member{c: c, join: id, name: name, args: args, state: cleanState(state)}
	p.mu.Lock()
	switch old := c.joins[id]; {
	case old != nil:
		// The error ends the join with this id, so the first one goes too:
		// the client could not tell the two apart.
		p.fail(old, "duplicate", "join id already used on this connection")
	case p.fns[name] == nil:
		p.fail(m, "unknown", "unknown presence "+jq(name))
	case len(m.state) > p.e.opts.PresenceMaxState:
		p.fail(m, "too_large", "state too large")
	case len(c.joins) >= p.e.opts.PresenceMaxJoins:
		p.fail(m, "too_many", "too many joins on this connection")
	default:
		if c.joins == nil {
			c.joins = map[string]*member{}
		}
		c.joins[id] = m
		if p.users[c.user] == nil {
			p.users[c.user] = map[*member]struct{}{}
		}
		p.users[c.user][m] = struct{}{}
		p.mu.Unlock()
		p.admit(m)
		return
	}
	p.mu.Unlock()
}

// admit runs the presence function and puts the member into its room.
func (p *presence) admit(m *member) {
	var res *Room
	var err error
	for {
		if res, err = p.resolve(m); err == nil {
			m.info, err = json.Marshal(res.Info)
		}
		p.mu.Lock()
		if !m.stale {
			break
		}
		// A roles change was processed meanwhile; the function may have read
		// the roles from before it.
		m.stale = false
		p.mu.Unlock()
	}
	defer p.mu.Unlock()
	if err != nil {
		code, msg := errorCode(err)
		p.fail(m, code, msg)
		return
	}
	key := roomKey{m.name, res.Key}
	r := p.rooms[key]
	if r == nil {
		r = &room{key: key, members: map[*member]struct{}{}}
		p.rooms[key] = r
	}
	if len(r.members) >= p.e.opts.PresenceMaxRoom {
		p.fail(m, "room_full", "room is full")
		return
	}
	p.nextID++
	m.id = "m" + strconv.FormatUint(p.nextID, 10)
	m.room = r
	r.members[m] = struct{}{}
	p.touch(m)
	m.joined, m.changed, m.seen = r.ver, r.ver, r.ver

	var b bytes.Buffer
	b.WriteString(`{"t":"presence","id":` + jq(m.join) + `,"self":` + jq(m.id) + `,"full":[`)
	first := true
	for o := range r.members {
		if !first {
			b.WriteByte(',')
		}
		first = false
		b.WriteByte('[')
		o.encode(&b)
	}
	b.WriteString(`]}`)
	p.send(m.c, b.Bytes())
}

// set handles pset. The join may have been ended by the server meanwhile.
func (p *presence) set(c *conn, id string, state json.RawMessage) {
	s := cleanState(state)
	p.mu.Lock()
	defer p.mu.Unlock()
	m := c.joins[id]
	if m == nil {
		return
	}
	if len(s) > p.e.opts.PresenceMaxState {
		p.fail(m, "too_large", "state too large")
		return
	}
	m.state = s
	p.touch(m)
	m.changed = m.room.ver
}

// leave handles pleave.
func (p *presence) leave(c *conn, id string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if m := c.joins[id]; m != nil {
		p.remove(m)
	}
}

// drop removes a connection's joins. Its reader calls this when it ends, so
// no join of the connection can follow.
func (p *presence) drop(c *conn) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, m := range c.joins {
		p.remove(m)
	}
}

// recheck runs the presence functions of the users' joins again after their
// roles changed, and ends the joins that are refused or resolve to another room.
func (p *presence) recheck(users map[string]bool) {
	p.mu.Lock()
	var ms []*member
	for u := range users {
		for m := range p.users[u] {
			if m.room == nil {
				m.stale = true // admit is running the function: have it run again
			} else {
				ms = append(ms, m)
			}
		}
	}
	p.mu.Unlock()
	for _, m := range ms {
		res, err := p.resolve(m)
		p.mu.Lock()
		switch {
		case m.left > 0:
		case err != nil:
			_, msg := errorCode(err)
			p.fail(m, "forbidden", msg)
		case res.Key != m.room.key.key:
			p.fail(m, "changed", "the presence now refers to another room")
		}
		p.mu.Unlock()
	}
}

// The functions below run with p.mu held.

// fail sends an error for a join and ends it.
func (p *presence) fail(m *member, code, msg string) {
	p.remove(m)
	p.send(m.c, []byte(`{"t":"presence","id":`+jq(m.join)+`,"err":`+errorJSON(code, msg)+`}`))
}

// remove takes a join off its connection and, if it was admitted, out of its room.
func (p *presence) remove(m *member) {
	if m.c.joins[m.join] == m {
		delete(m.c.joins, m.join)
	}
	if us := p.users[m.c.user]; us != nil {
		delete(us, m)
		if len(us) == 0 {
			delete(p.users, m.c.user)
		}
	}
	r := m.room
	if r == nil {
		return
	}
	delete(r.members, m)
	p.touch(m)
	m.left = r.ver
	if len(r.members) == 0 {
		delete(p.rooms, r.key)
	}
}

// touch records a change of m; the first one after a flush schedules the next.
func (p *presence) touch(m *member) {
	r := m.room
	r.ver++
	if m.dirty {
		return
	}
	m.dirty = true
	r.dirty = append(r.dirty, m)
	if len(r.dirty) == 1 {
		time.AfterFunc(p.e.opts.PresenceFlush, func() { p.flush(r) })
	}
}

// flush sends every member what changed in the room since it was last told.
func (p *presence) flush(r *room) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// Members that were already here at the last flush and did not change
	// themselves all get the same list.
	var shared []byte
	for to := range r.members {
		var ch []byte
		if to.seen == r.flushed && !to.dirty {
			if shared == nil {
				shared = r.changes(to)
			}
			ch = shared
		} else {
			ch = r.changes(to)
		}
		to.seen = r.ver
		if len(ch) > 0 {
			p.send(to.c, []byte(`{"t":"presence","id":`+jq(to.join)+`,"ch":[`+string(ch)+`]}`))
		}
	}
	for _, m := range r.dirty {
		m.dirty = false
	}
	r.dirty, r.flushed = nil, r.ver
}

// changes encodes what a member has not been told yet, without its own changes.
func (r *room) changes(to *member) []byte {
	b := bytes.NewBuffer([]byte{}) // not nil when empty
	for _, m := range r.dirty {
		known := m.joined <= to.seen
		var op string
		switch {
		case m == to:
		case m.left > 0:
			if known && m.left > to.seen {
				op = "l"
			}
		case !known:
			op = "j"
		case m.changed > to.seen:
			op = "s"
		}
		if op == "" {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`["` + op + `",`)
		switch op {
		case "j":
			m.encode(b)
		case "s":
			b.WriteString(jq(m.id) + ",")
			b.Write(m.state)
			b.WriteByte(']')
		case "l":
			b.WriteString(jq(m.id) + "]")
		}
	}
	return b.Bytes()
}

// encode writes `member,user,info,state]`: a snapshot entry, or the rest of a "j".
func (m *member) encode(b *bytes.Buffer) {
	b.WriteString(jq(m.id) + "," + jq(m.c.user) + ",")
	b.Write(m.info)
	b.WriteByte(',')
	b.Write(m.state)
	b.WriteByte(']')
}

// send queues a frame. Closing a connection that cannot keep up is the loop's job.
func (p *presence) send(c *conn, msg []byte) {
	if !c.send.put(msg, p.e.opts.Queue) {
		p.e.push(request{kind: reqSlow, c: c})
	}
}
