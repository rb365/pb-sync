package sync

// Incremental maintenance: a log entry is applied directly to the held state.
//
// Reads made here (children of an entering row, a One target, a window refill)
// see the end-of-batch snapshot, not the state at this log entry. That is safe
// because every later entry of the batch is replayed after them, the last
// entry for each row restores its end-of-batch state, and the whole batch is
// sent as one atomic frame. Two consequences handled below: a row can already
// be held when an entry or a read wants it to enter (then it is left alone,
// a later entry settles it), and a row entered from the snapshot can then see
// replays of its own older entries (they are plain updates).

func (s *sub) applyIncremental(e *entry) {
	for _, l := range s.plan.levels {
		if l.table.name != e.tbl || s.err != nil {
			continue
		}
		if l.kind == One {
			s.applyOne(l, e.id, e.new)
		} else {
			s.applyList(l, e.id, e.new)
		}
	}
}

func (s *sub) parentHeld(l *level, p string) bool {
	if l.kind == Root {
		return true
	}
	_, ok := s.st[l.parent].rows[p]
	return ok
}

func (l *level) parentOf(r row) string {
	if l.kind == Many {
		return r.str(l.via)
	}
	return ""
}

// windowFull reports whether parent p's window holds limit rows, i.e. rows
// beyond the window may exist.
func (s *sub) windowFull(l *level, p string) bool {
	return l.limit > 0 && len(s.st[l.idx].kids[p]) >= l.limit
}

// applyList handles a Root or Many level.
func (s *sub) applyList(l *level, id string, nw row) {
	h := s.st[l.idx].rows[id]
	var par string
	qual := false
	if nw != nil {
		par = l.parentOf(nw)
		qual = l.matches(nw) && s.parentHeld(l, par)
	}
	switch {
	case h == nil:
		if qual {
			s.tryEnter(l, id, par, nw)
		}
	case !qual || par != h.parent: // leave, or re-parent as leave + enter
		old := h.parent
		wasFull := s.windowFull(l, old)
		s.leave(l, id)
		if wasFull {
			s.refill(l, old)
		}
		if qual {
			s.tryEnter(l, id, par, nw)
		}
	default:
		s.update(l, id, h, nw, true)
	}
}

// applyOne handles a One level: only targets linked from held rows matter.
func (s *sub) applyOne(l *level, id string, nw row) {
	st := s.st[l.idx]
	if st.refs[id] == 0 {
		return
	}
	h := st.rows[id]
	qual := nw != nil && l.matches(nw)
	switch {
	case h == nil:
		if qual {
			s.enter(l, id, "", nw)
		}
	case !qual:
		s.leave(l, id) // refs stay: the target re-enters if it comes back
	default:
		s.update(l, id, h, nw, true)
	}
}

// tryEnter adds a qualifying row, respecting the parent's window.
func (s *sub) tryEnter(l *level, id, par string, r row) {
	st := s.st[l.idx]
	if st.rows[id] != nil {
		return
	}
	if s.windowFull(l, par) {
		ks := st.kids[par]
		last := ks[len(ks)-1]
		if !l.before(l.sortKeyOf(r), id, st.rows[last].sort, last) {
			return // sorts after the window
		}
		s.leave(l, last) // evict
	}
	s.enter(l, id, par, r)
}

// enter adds a row: emit it, load its Many children, acquire its One targets.
func (s *sub) enter(l *level, id, par string, r row) {
	st := s.st[l.idx]
	if st.rows[id] != nil {
		return // already held (from a snapshot read); a later entry settles it
	}
	b, hash := l.project(r)
	h := &held{hash: hash, parent: par, sort: l.sortKeyOf(r), out: s.plan.links(l, r)}
	st.rows[id] = h
	if l.kind != One {
		s.insertKid(l, par, id)
	}
	s.emit(change{'a', l.idx, id, par, b})
	for _, ci := range l.manys {
		s.keyAdd(manyKey(s.plan.levels[ci], id))
	}
	for i, ci := range l.ones {
		s.acquire(s.plan.levels[ci], h.out[i])
	}
	for _, ci := range l.manys {
		c := s.plan.levels[ci]
		rows, err := s.sn.readLevel(c, []string{id})
		if err != nil {
			s.fail(err)
			return
		}
		for _, q := range rows {
			s.enter(c, q.id, id, q.r)
		}
	}
}

// leave removes a row: emit the delete, its Many children leave, its One targets are released.
func (s *sub) leave(l *level, id string) {
	st := s.st[l.idx]
	h := st.rows[id]
	if h == nil {
		return
	}
	for _, ci := range l.manys {
		cst := s.st[ci]
		for _, k := range append([]string(nil), cst.kids[id]...) {
			s.leave(s.plan.levels[ci], k)
		}
		s.keyDel(manyKey(s.plan.levels[ci], id))
	}
	for i, ci := range l.ones {
		s.release(s.plan.levels[ci], h.out[i])
	}
	if l.kind != One {
		s.removeKid(l, h.parent, id)
	}
	delete(st.rows, id)
	s.emit(change{op: 'd', level: l.idx, id: id})
}

func (s *sub) acquire(c *level, t string) {
	if t == "" {
		return
	}
	st := s.st[c.idx]
	st.refs[t]++
	if st.refs[t] == 1 {
		s.keyAdd(oneKey(c, t))
	}
	if st.refs[t] > 1 || st.rows[t] != nil {
		return
	}
	rows, err := s.sn.readByIds(c, []string{t})
	if err != nil {
		s.fail(err)
		return
	}
	for _, q := range rows {
		s.enter(c, q.id, "", q.r)
	}
}

func (s *sub) release(c *level, t string) {
	if t == "" {
		return
	}
	st := s.st[c.idx]
	if st.refs[t]--; st.refs[t] > 0 {
		return
	}
	delete(st.refs, t)
	s.keyDel(oneKey(c, t))
	s.leave(c, t)
}

// update applies new contents to a held row that stays a member under the same parent.
// window=false is used by refill, which fixes the window itself.
func (s *sub) update(l *level, id string, h *held, r row, window bool) {
	b, hash := l.project(r)
	if hash != h.hash {
		h.hash = hash
		s.emit(change{op: 'c', level: l.idx, id: id, row: b})
	}
	for i, ci := range l.ones {
		if t := r.str(s.plan.levels[ci].via); t != h.out[i] {
			old := h.out[i]
			h.out[i] = t
			s.acquire(s.plan.levels[ci], t)
			s.release(s.plan.levels[ci], old)
		}
	}
	if k := l.sortKeyOf(r); l.kind != One && k != h.sort {
		wasFull := s.windowFull(l, h.parent)
		s.removeKid(l, h.parent, id)
		h.sort = k
		s.insertKid(l, h.parent, id)
		if wasFull && window {
			s.refill(l, h.parent) // rows outside the window may now sort before it
		}
	}
}

// refill re-reads one parent's window and reconciles it with the held rows.
func (s *sub) refill(l *level, p string) {
	if !s.parentHeld(l, p) {
		return
	}
	var parents []string
	if l.kind == Many {
		parents = []string{p}
	}
	rows, err := s.sn.readLevel(l, parents)
	if err != nil {
		s.fail(err)
		return
	}
	st := s.st[l.idx]
	in := make(map[string]bool, len(rows))
	for _, q := range rows {
		in[q.id] = true
	}
	for _, k := range append([]string(nil), st.kids[p]...) {
		if !in[k] {
			s.leave(l, k)
		}
	}
	for _, q := range rows {
		switch h := st.rows[q.id]; {
		case h == nil:
			s.enter(l, q.id, p, q.r)
		case h.parent == p:
			s.update(l, q.id, h, q.r, false)
		}
		// held under another parent: a later entry moves it
	}
}

// affected reports whether a log entry can change this subscription's result
// (rerun mode): at some level on that table the row is or would be a member.
func (s *sub) affected(e *entry) bool {
	for _, l := range s.plan.levels {
		if l.table.name != e.tbl {
			continue
		}
		st := s.st[l.idx]
		if st.rows[e.id] != nil {
			return true
		}
		for _, r := range []row{e.old, e.new} {
			if r == nil {
				continue
			}
			switch l.kind {
			case Root:
				if l.matches(r) {
					return true
				}
			case Many:
				if l.matches(r) && s.parentHeld(l, r.str(l.via)) {
					return true
				}
			case One:
				if st.refs[e.id] > 0 {
					return true
				}
			}
		}
	}
	return false
}
