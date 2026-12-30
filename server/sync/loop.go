package sync

import (
	"bytes"
	"cmp"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

// entry is one row of the change log.
type entry struct {
	seq      uint64
	tbl, id  string
	old, new row
	raw      string // new, unparsed (method markers)
}

// sub is a shared server-side subscription: one per canonical query tree.
type sub struct {
	plan  *plan
	st    []*levelState
	sn    *snap    // snapshot of the current iteration
	ch    []change // changes produced in the current iteration
	err   error    // first read error in the current iteration
	dirty bool     // rerun mode: affected by the current batch

	users    map[*connSub]struct{}
	idle     time.Time   // when the last user left; zero while used
	ring     []ringEntry // recent non-empty frames, oldest first
	ringBase uint64      // every change after this position is in ring
	reset    []byte      // cached reset changes, valid while the state is unchanged

	ix    *index       // routing index (nil with Options.NoIndex)
	keys  map[ikey]int // this sub's index keys and their counts
	stamp uint64       // dedupe mark for index.candidates

	iter    uint64 // last loop iteration that touched this sub
	listIdx int    // position in Engine.subList
}

type ringEntry struct {
	seq uint64
	ch  []byte
}

func (s *sub) emit(c change) { s.ch = append(s.ch, c) }

func (s *sub) fail(err error) {
	if s.err == nil {
		s.err = err
	}
}

// connSub is one client subscription on one connection.
type connSub struct {
	c     *conn
	id    string
	query string
	args  json.RawMessage // as received
	s     *sub

	lookups []lookup // what the query function read with QueryCtx.Field
}

const (
	reqConn = iota
	reqGone
	reqSub
	reqUnsub
	reqAck
	reqRaw
	reqSlow  // presence found the connection's queue full
	reqAuth  // the client sent a new token
	reqExpel // the reader found the login ended or a new token invalid
)

type request struct {
	kind  int
	c     *conn
	id    string // client sub id or call id; reqExpel: the message for the client
	query string
	args  json.RawMessage // as received
	since *uint64
	seq   uint64 // reqAck: deliver once the loop has reached this position
	msg   []byte // reqAck: the ack object; reqRaw: a whole message
	login *login // reqAuth
}

func (e *Engine) push(r request) {
	e.mu.Lock()
	e.reqs = append(e.reqs, r)
	e.mu.Unlock()
	e.Notify()
}

func (e *Engine) loop() {
	defer close(e.done)
	var last time.Time // start of the previous iteration
	var tick <-chan time.Time
	if e.opts.Poll > 0 {
		t := time.NewTicker(e.opts.Poll)
		defer t.Stop()
		tick = t.C
	}
	sweep := time.NewTicker(e.opts.AuthSweep)
	defer sweep.Stop()
	for {
		select {
		case <-e.stop:
			for _, c := range e.conns {
				e.dropConn(c)
			}
			return
		case <-e.wake:
			// Options.LoopDelay: let writes accumulate so that one
			// iteration (one read snapshot, one frame per connection)
			// carries several of them.
			if wait := e.opts.LoopDelay - time.Since(last); wait > 0 {
				time.Sleep(wait)
			}
			e.unsent.wait(e.opts.SendWait)
		case <-tick:
		case <-sweep.C:
			e.sweep = true
		}
		last = time.Now()
		var err error
		if !e.guard("the sync loop", func() { err = e.iterate() }) {
			e.resetLoop()
			time.Sleep(100 * time.Millisecond)
		} else if err != nil {
			e.app.Logger().Error("pbsync: loop iteration failed", "error", err)
			time.Sleep(100 * time.Millisecond)
		}
	}
}

// iterate runs one loop iteration in one read snapshot.
func (e *Engine) iterate() error {
	start := time.Now()
	tx, err := e.rdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	sn := e.snap(tx)

	// The first read fixes the snapshot: log entries and every later read agree.
	from := e.pos.Load()
	entries, err := readEntries(sn, from)
	if err != nil {
		return err
	}
	ph := loopPhases{start: start, read: time.Now(), entries: len(entries)}
	pos := from
	if n := len(entries); n > 0 {
		pos = entries[n-1].seq
	}
	e.mu.Lock()
	reqs := e.reqs
	e.reqs = nil
	e.mu.Unlock()
	for _, r := range reqs {
		if r.kind == reqConn { // before the batch: its call markers may be in it
			e.conns[r.c.id] = r.c
		}
	}

	out := map[*conn]*frame{}
	frameOf := func(c *conn) *frame {
		f := out[c]
		if f == nil {
			f = &frame{}
			out[c] = f
		}
		return f
	}

	// 1. Apply the batch to the subscriptions each entry is routed to. Only
	// those are visited afterwards, so an iteration costs what it touches,
	// not the number of subscriptions.
	rerun := e.opts.Mode == "rerun"
	e.iter++
	var touched []*sub
	touch := func(s *sub) {
		if s.iter != e.iter {
			s.iter = e.iter
			s.sn, s.ch, s.err, s.dirty = sn, nil, nil, false
			touched = append(touched, s)
		}
	}
	if e.opts.Verify && !rerun && len(entries) > 0 {
		for _, s := range e.subList { // verify checks every subscription
			touch(s)
		}
	}
	roleUsers := map[string]bool{}
	var authRows map[authRow]bool // changed rows of auth collections; nil in most batches
	var authSeq uint64
	watched := e.lookups.watch(e, from)
	var changed map[lookupKey]lookupVal // looked-up values the batch changes; nil in most batches
	for _, en := range entries {
		if en.tbl == "_call" {
			if conn, result, ok := parseMarker(en.raw); ok {
				if c := e.conns[conn]; c != nil {
					frameOf(c).acks = append(frameOf(c).acks, ackResult(en.id, result))
				}
			}
			continue
		}
		if en.tbl == "roles" {
			for _, r := range []row{en.old, en.new} {
				if u := r.str("user"); u != "" {
					roleUsers[u] = true
					e.roleSeq[u] = en.seq
				}
			}
		}
		if fields := watched[en.tbl]; fields != nil {
			changed = e.lookups.note(en, fields, changed)
		}
		if t := e.schema[en.tbl]; t != nil && t.auth {
			if authRows == nil {
				authRows = map[authRow]bool{}
			}
			authRows[authRow{en.tbl, en.id}] = true
			authSeq = en.seq
		}
		for _, s := range e.routed(en) {
			touch(s)
			if rerun {
				s.dirty = s.dirty || s.affected(en)
			} else {
				s.applyIncremental(en)
			}
		}
	}
	e.checkLogins(sn, authRows, authSeq, reqs) // before anything is sent to them
	for _, s := range touched {
		key := s.plan.key
		if s.dirty {
			f, err := runFull(sn, s.plan)
			if err != nil {
				s.fail(err)
			} else {
				s.adopt(f)
				s.reindex()
			}
		}
		if e.opts.Verify && !rerun && len(entries) > 0 && s.err == nil {
			f, err := runFull(sn, s.plan)
			if err == nil {
				err = diffState(s.plan, s.st, f)
			}
			if msg := s.checkKeys(); err == nil && msg != "" {
				err = fmt.Errorf("%s", msg)
			}
			if err != nil {
				e.opts.OnVerifyFail(fmt.Errorf("after seq %d, query %s: %w", pos, s.plan.key, err))
			}
		}
		if s.err != nil {
			e.app.Logger().Error("pbsync: subscription failed", "error", s.err)
			for cs := range s.users {
				frameOf(cs.c).subs = append(frameOf(cs.c).subs, subError(cs.id, "internal", s.err.Error()))
				e.detach(cs)
			}
			e.dropSub(key, s)
			continue
		}
		if len(s.ch) > 0 {
			b := encodeChanges(s.ch)
			s.reset = nil
			s.ring = append(s.ring, ringEntry{pos, b})
			if len(s.ring) > e.opts.Ring {
				s.ringBase = s.ring[0].seq
				s.ring = s.ring[1:]
			}
			for cs := range s.users {
				frameOf(cs.c).subs = append(frameOf(cs.c).subs, subChanges(cs.id, b))
			}
		}
	}

	ph.applied = time.Now()

	// 2. Revocation: a roles change re-resolves the affected users' subscriptions,
	// a changed lookup those that read it (and, on another goroutine, presence joins).
	if len(roleUsers)+len(changed) > 0 && len(e.presence.fns) > 0 {
		go e.guard("presence recheck", func() { e.presence.recheck(roleUsers, changed) })
	}
	for _, c := range e.conns {
		if len(roleUsers) == 0 {
			break
		}
		if !roleUsers[c.user] {
			continue
		}
		var css []*connSub
		for _, cs := range c.subs {
			css = append(css, cs)
		}
		for _, cs := range css {
			e.subscribe(sn, pos, frameOf(c), c, cs.id, cs.query, cs.args, nil, true)
		}
	}
	for cs := range e.lookups.affected(changed) {
		c := cs.c
		if c.closed || c.subs[cs.id] != cs || roleUsers[c.user] {
			continue // gone, or resolved again just above
		}
		e.subscribe(sn, pos, frameOf(c), c, cs.id, cs.query, cs.args, nil, true)
	}

	// 3. Requests, in arrival order, in the same snapshot.
	for _, r := range reqs {
		switch r.kind {
		case reqGone:
			e.dropConn(r.c)
		case reqSub:
			if !r.c.closed {
				e.subscribe(sn, pos, frameOf(r.c), r.c, r.id, r.query, r.args, r.since, false)
			}
		case reqUnsub:
			if cs := r.c.subs[r.id]; cs != nil {
				e.detach(cs)
			}
		case reqAck:
			e.pending = append(e.pending, r)
		case reqRaw:
			if !r.c.closed {
				frameOf(r.c).raw = append(frameOf(r.c).raw, r.msg)
			}
		case reqSlow:
			e.dropSlow(r.c)
		case reqAuth:
			if !r.c.closed && (e.authSeq <= r.login.pos || e.checkLogin(sn, r.c, r.login)) {
				r.c.login = r.login
			}
		case reqExpel:
			e.expel(r.c, r.id)
		}
	}
	waiting := e.pending[:0]
	for _, r := range e.pending {
		switch {
		case r.c.closed:
		case r.seq <= pos:
			frameOf(r.c).acks = append(frameOf(r.c).acks, r.msg)
		default:
			waiting = append(waiting, r)
		}
	}
	e.pending = waiting

	// 4. Drop subscriptions unused for longer than the grace period.
	now := time.Now()
	for s := range e.idle {
		if now.Sub(s.idle) > e.opts.Grace {
			e.dropSub(s.plan.key, s)
		}
	}
	if e.sweep { // after the requests: one may have brought a new token
		e.sweep = false
		e.sweepLogins(now)
	}

	ph.requests = time.Now()
	if len(entries) > 0 && e.testPanic.CompareAndSwap(true, false) {
		panic("PanicNextBatch")
	}

	// 5. One frame per connection.
	e.unsent.mark(len(out))
	for c, f := range out {
		if c.closed {
			continue
		}
		for _, m := range f.raw {
			e.sendTo(c, message{m})
		}
		if len(f.subs) > 0 || len(f.acks) > 0 {
			msg := f.encode(pos)
			ph.frames++
			ph.bytes += msg.len()
			e.sendTo(c, msg)
		}
	}
	ph.sent = time.Now()
	e.timing.loop(&ph)
	e.pos.Store(pos)
	prev := e.stats.Load().(Stats)
	st := Stats{Pos: pos, Subscriptions: len(e.subs), Connections: len(e.conns), ConnSubs: e.nConnSubs, Lookups: len(e.lookups.subs),
		Iterations: prev.Iterations, LoopTime: prev.LoopTime}
	if len(entries) > 0 {
		st.Iterations++
		st.LoopTime += time.Since(start)
	}
	if len(entries) > 0 {
		e.checkpoints.signal()
	}
	e.stats.Store(st)
	if now.Sub(e.lastPrune) > e.opts.PruneEvery {
		e.lastPrune = now
		go e.guard("prune", func() { e.prune(pos) })
	}
	return nil
}

func readEntries(sn *snap, from uint64) (out []*entry, err error) {
	err = sn.query("SELECT seq, tbl, rid, old, new FROM _changes WHERE seq > ? ORDER BY seq", []any{int64(from)}, func(v []driver.Value) (err error) {
		en := &entry{seq: uint64(integer(v[0])), tbl: text(v[1]), id: text(v[2])}
		out = append(out, en)
		if en.tbl == "_call" {
			en.raw = text(v[4])
			return nil
		}
		if en.old, err = parseRow(text(v[3])); err == nil {
			en.new, err = parseRow(text(v[4]))
		}
		return err
	})
	return out, err
}

// subscribe resolves a query for a connection and attaches it to the shared
// subscription for the resolved tree, creating it from this snapshot if needed.
// With since, the client gets the frames it missed if the ring still covers
// them, else a reset. revalidate (after a roles change or a changed lookup) keeps
// the connection's subscription untouched when the tree did not change.
func (e *Engine) subscribe(sn *snap, pos uint64, f *frame, c *conn, id, query string, args json.RawMessage, since *uint64, revalidate bool) {
	old := c.subs[id]
	fail := func(code, msg string) {
		if old != nil {
			e.detach(old)
		}
		f.subs = append(f.subs, subError(id, code, msg))
	}
	qf := e.queries[query]
	if qf == nil {
		fail("not_found", "unknown query "+jq(query))
		return
	}
	ctx := &QueryCtx{User: c.user, sn: sn, e: e}
	_, p, err := e.resolve(query, qf, ctx, args)
	if err != nil {
		fail(errorCode(err))
		return
	}
	if revalidate && old != nil && old.s.plan.key == p.key {
		e.lookups.set(old, ctx.lookups)
		return
	}
	s := e.subs[p.key]
	if s == nil {
		full, err := runFull(sn, p)
		if err != nil {
			fail("internal", err.Error())
			return
		}
		s = &sub{plan: p, st: full.st, users: map[*connSub]struct{}{}, ringBase: pos,
			reset: encodeChanges(full.resetChanges()), keys: map[ikey]int{}}
		if !e.opts.NoIndex {
			s.ix = e.ix
		}
		s.reindex()
		e.subs[p.key] = s
		s.listIdx = len(e.subList)
		e.subList = append(e.subList, s)
	}
	if old != nil {
		e.detach(old)
	}
	cs := &connSub{c: c, id: id, query: query, args: args, s: s}
	c.subs[id] = cs
	e.lookups.set(cs, ctx.lookups)
	old = cs // the one fail has to end from here on
	s.users[cs] = struct{}{}
	s.idle = time.Time{}
	delete(e.idle, s)
	e.nConnSubs++

	// Resume only if the ring covers (since, pos], neither the user's roles nor
	// the values looked up changed since then (the client could have the data of
	// a different tree), and the loop was not reset. At floor itself it is not known whether the
	// client got there before or after the reset.
	if since != nil && int64(*since) > e.floor && *since >= s.ringBase && *since <= pos && e.roleSeq[c.user] <= *since &&
		!e.lookups.changedSince(ctx.lookups, *since, pos) {
		var b bytes.Buffer
		b.WriteByte('[')
		for _, r := range s.ring {
			if r.seq > *since && len(r.ch) > 2 {
				if b.Len() > 1 {
					b.WriteByte(',')
				}
				b.Write(r.ch[1 : len(r.ch)-1])
			}
		}
		b.WriteByte(']')
		f.subs = append(f.subs, subChanges(id, b.Bytes()))
		return
	}
	if s.reset == nil {
		full, err := runFull(sn, s.plan)
		if err != nil {
			fail("internal", err.Error())
			return
		}
		s.reset = encodeChanges(full.resetChanges())
	}
	f.subs = append(f.subs, subReset(id, s.plan.shape, s.reset))
}

// routed returns the subscriptions an entry may affect: from the routing
// index, or every subscription with Options.NoIndex.
func (e *Engine) routed(en *entry) []*sub {
	if e.opts.NoIndex {
		return e.subList
	}
	return e.ix.candidates(en)
}

// dropSub deletes a shared subscription and its index keys.
func (e *Engine) dropSub(key string, s *sub) {
	delete(e.subs, key)
	delete(e.idle, s)
	if s.ix != nil {
		s.ix.drop(s)
	}
	last := e.subList[len(e.subList)-1]
	e.subList[s.listIdx], last.listIdx = last, s.listIdx
	e.subList = e.subList[:len(e.subList)-1]
}

// detach removes a connection's subscription; an unused shared one starts its grace period.
func (e *Engine) detach(cs *connSub) {
	delete(cs.c.subs, cs.id)
	delete(cs.s.users, cs)
	e.lookups.set(cs, nil)
	e.nConnSubs--
	if len(cs.s.users) == 0 {
		cs.s.idle = time.Now()
		e.idle[cs.s] = struct{}{}
	}
}

func (e *Engine) dropConn(c *conn) {
	if c.closed {
		return
	}
	c.closed = true
	for _, cs := range c.subs {
		e.detach(cs)
	}
	delete(e.conns, c.id)
	c.send.close()
}

// sendTo queues a message; a connection whose queue is full cannot keep up and is closed.
func (e *Engine) sendTo(c *conn, msg message) {
	if !c.send.put(msg, e.opts.Queue) {
		e.dropSlow(c)
	}
}

func (e *Engine) dropSlow(c *conn) {
	if c.closed {
		return
	}
	e.app.Logger().Warn("pbsync: closing slow connection", "user", c.user)
	e.dropConn(c)
	c.closeNow()
}

func (e *Engine) prune(pos uint64) {
	if keep := uint64(e.opts.KeepChanges); pos > keep {
		_, err := e.app.NonconcurrentDB().NewQuery("DELETE FROM _changes WHERE seq <= {:s}").
			Bind(map[string]any{"s": pos - keep}).Execute()
		if err != nil {
			e.app.Logger().Warn("pbsync: prune _changes", "error", err)
		}
	}
	_, err := e.app.NonconcurrentDB().NewQuery("DELETE FROM _calls WHERE created < {:t}").
		Bind(map[string]any{"t": time.Now().Add(-24 * time.Hour).UnixMilli()}).Execute()
	if err != nil {
		e.app.Logger().Warn("pbsync: prune _calls", "error", err)
	}
}

// frame collects what one connection receives from one iteration.
type frame struct {
	subs []item
	acks [][]byte
	raw  [][]byte // standalone messages (protocol errors)
}

// item is one subscription's part of a frame. The changes are the encoded form
// that all connections of the shared subscription use: never written to.
type item struct {
	head []byte // all of it, or what comes before ch
	ch   []byte
}

// largeChanges is the size from which a frame refers to an item's changes
// instead of copying them, so that many users who open one large list at the same
// moment need the memory for it once. (The WebSocket library passes on
// a piece of more than 32 KB without copying it.)
const largeChanges = 64 << 10

func (f *frame) encode(seq uint64) message {
	n := 64
	for _, it := range f.subs {
		n += len(it.head) + 2
		if len(it.ch) < largeChanges {
			n += len(it.ch)
		}
	}
	for _, a := range f.acks {
		n += len(a) + 1
	}
	var m message
	b := make([]byte, 0, n)
	b = append(b, `{"t":"sync","seq":`...)
	b = strconv.AppendUint(b, seq, 10)
	b = append(b, `,"subs":[`...)
	for i, it := range f.subs {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, it.head...)
		if it.ch == nil {
			continue
		}
		if len(it.ch) < largeChanges {
			b = append(b, it.ch...)
		} else {
			m = append(m, b, it.ch)
			b = b[len(b):]
		}
		b = append(b, '}')
	}
	b = append(b, `],"acks":[`...)
	for i, a := range f.acks {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, a...)
	}
	return append(m, append(b, `]}`...))
}

func subChanges(id string, ch []byte) item {
	return item{[]byte(`{"id":` + jq(id) + `,"ch":`), ch}
}

func subReset(id string, shape, ch []byte) item {
	return item{[]byte(`{"id":` + jq(id) + `,"reset":true,"shape":` + string(shape) + `,"ch":`), ch}
}

func errorJSON(code, msg string) string {
	b, _ := json.Marshal(map[string]string{"code": code, "message": msg})
	return string(b)
}

func subError(id, code, msg string) item {
	return item{head: []byte(`{"id":` + jq(id) + `,"error":` + errorJSON(code, msg) + `}`)}
}

func ackResult(id, result string) []byte {
	return []byte(`{"id":` + jq(id) + `,"result":` + cmp.Or(result, "null") + `}`)
}

func ackError(id, code, msg string) []byte {
	return []byte(`{"id":` + jq(id) + `,"error":` + errorJSON(code, msg) + `}`)
}
