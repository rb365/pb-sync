package sync

// Routing index: which subscriptions a log entry can affect.
//
// Keys (a subscription holds a count per key; it is in the index while > 0):
//   - Root level with an "=" condition on a string: (table, 'r', field, value),
//     preferring an id condition. Otherwise (table, '*', "", ""): every entry.
//   - Many level: (table, 'm', via, parentID) for every held parent row.
//   - One level: (table, 'o', "", targetID) for every target with refs > 0.
//
// An entry is routed by looking up, for each (kind, field) in use on its
// table, the keys built from its old and new row (One: its id). Only the
// subscriptions found are given the entry (in rerun mode: tested with affected).
//
// Why skipping a subscription that is not found is safe. Take a level of it on
// the entry's table:
//   - One: no key means refs[id] == 0, and applyOne returns at once. Identical.
//   - Root '*': always found.
//   - Root 'r': old and new both fail the key condition, so both fail where.
//     If the row is not held, applyList does nothing. If it is held: held at
//     batch start means its pre-batch state matched, and the row's first entry
//     in this batch has that state as old, so that entry was routed; every
//     routed entry that keeps the row sets the state the next entry's old
//     starts from, which then matches too. So a held row only meets an
//     unrouted entry if it was (re)entered from the end-of-batch snapshot (a
//     window refill). Its snapshot values are the new values of its last entry
//     in the batch, which therefore match the key and are applied: the row
//     ends with its snapshot state, as it would without the index (where the
//     replay would have made it leave and re-enter).
//   - Many: no key means neither old nor new via is a held parent. Not held:
//     qual is false, nothing happens. Held under parent P (P is held, keys
//     follow held parents): by the same chain argument the row was entered from
//     the snapshot (P entering and loading its children, or P's window refill),
//     its last entry has new.via == P, and while it is held under P, P is held
//     and keyed, so that last entry is routed. If P leaves first, the row
//     leaves with it.
//   - The same table at several levels of one subscription: a subscription
//     found through any key gets the entry at all its levels, exactly as before.
//
// In rerun mode the index holds the pre-batch keys during the batch. An entry
// affected() accepts but the index skips would have to be affected only by
// "row held" while its old and new match no key; the row's first entry in the
// batch has the pre-batch state as old, matches, and marks the subscription.
//
// --verify also checks that the maintained keys equal the keys computed from
// the state (checkKeys).

type ikey struct {
	table string
	kind  byte // 'r' root condition, '*' whole table, 'm' Many parent, 'o' One target
	field string
	value string
}

type route struct {
	kind  byte
	field string
}

type index struct {
	subs   map[ikey]map[*sub]struct{}
	routes map[string]map[route]int // table -> (kind, field) in use, with the number of keys using it
	stamp  uint64
}

func newIndex() *index {
	return &index{subs: map[ikey]map[*sub]struct{}{}, routes: map[string]map[route]int{}}
}

// set makes the sub's count for k equal to n, entering or leaving the index at 0.
func (x *index) set(s *sub, k ikey, n int) {
	old := s.keys[k]
	switch {
	case old == n:
		return
	case n == 0:
		delete(s.keys, k)
	default:
		s.keys[k] = n
	}
	if old > 0 && n > 0 {
		return
	}
	r := route{k.kind, k.field}
	if n > 0 {
		m := x.subs[k]
		if m == nil {
			m = map[*sub]struct{}{}
			x.subs[k] = m
		}
		m[s] = struct{}{}
		if x.routes[k.table] == nil {
			x.routes[k.table] = map[route]int{}
		}
		x.routes[k.table][r]++
		return
	}
	m := x.subs[k]
	delete(m, s)
	if len(m) == 0 {
		delete(x.subs, k)
	}
	if x.routes[k.table][r]--; x.routes[k.table][r] == 0 {
		delete(x.routes[k.table], r)
		if len(x.routes[k.table]) == 0 {
			delete(x.routes, k.table)
		}
	}
}

// drop removes every key of a subscription.
func (x *index) drop(s *sub) {
	for k := range s.keys {
		x.set(s, k, 0)
	}
}

// candidates returns the subscriptions an entry is routed to, each once.
func (x *index) candidates(en *entry) []*sub {
	x.stamp++
	var out []*sub
	look := func(k ikey) {
		for s := range x.subs[k] {
			if s.stamp != x.stamp {
				s.stamp = x.stamp
				out = append(out, s)
			}
		}
	}
	for r := range x.routes[en.tbl] {
		switch r.kind {
		case '*':
			look(ikey{en.tbl, '*', "", ""})
		case 'o':
			look(ikey{en.tbl, 'o', "", en.id})
		default: // 'r', 'm': the field's value in the old and in the new row
			for _, rw := range []row{en.old, en.new} {
				if rw != nil {
					look(ikey{en.tbl, r.kind, r.field, rw.str(r.field)})
				}
			}
		}
	}
	return out
}

// rootKey is the static key of a plan's root level.
func (p *plan) rootKey() ikey {
	l := p.levels[0]
	var pick *Cond
	for i, c := range l.where {
		if _, ok := c.Value.(string); !ok || c.Op != "=" {
			continue
		}
		if c.Field == "id" {
			pick = &l.where[i]
			break
		}
		if pick == nil {
			pick = &l.where[i]
		}
	}
	if pick == nil {
		return ikey{l.table.name, '*', "", ""}
	}
	return ikey{l.table.name, 'r', pick.Field, pick.Value.(string)}
}

func manyKey(c *level, parent string) ikey { return ikey{c.table.name, 'm', c.via, parent} }
func oneKey(c *level, target string) ikey  { return ikey{c.table.name, 'o', "", target} }

// wantKeys computes the keys a subscription should hold from its state.
func (s *sub) wantKeys() map[ikey]int {
	want := map[ikey]int{s.plan.rootKey(): 1}
	for _, l := range s.plan.levels {
		st := s.st[l.idx]
		for _, ci := range l.manys {
			c := s.plan.levels[ci]
			for id := range st.rows {
				want[manyKey(c, id)]++
			}
		}
		if l.kind == One {
			for t := range st.refs {
				want[oneKey(l, t)]++
			}
		}
	}
	return want
}

// reindex registers a subscription's keys from its whole state (new
// subscription, or state replaced by a full query in rerun mode).
func (s *sub) reindex() {
	if s.ix == nil {
		return
	}
	want := s.wantKeys()
	for k := range s.keys {
		if want[k] == 0 {
			s.ix.set(s, k, 0)
		}
	}
	for k, n := range want {
		s.ix.set(s, k, n)
	}
}

// keyAdd / keyDel maintain the count of one key during incremental maintenance.
func (s *sub) keyAdd(k ikey) {
	if s.ix != nil {
		s.ix.set(s, k, s.keys[k]+1)
	}
}

func (s *sub) keyDel(k ikey) {
	if s.ix != nil {
		s.ix.set(s, k, s.keys[k]-1)
	}
}

// checkKeys compares the maintained keys with the state (used by --verify).
func (s *sub) checkKeys() string {
	if s.ix == nil {
		return ""
	}
	want := s.wantKeys()
	for k, n := range want {
		if s.keys[k] != n {
			return "index key " + k.table + "/" + string(k.kind) + "/" + k.field + "/" + k.value + " count differs"
		}
	}
	if len(want) != len(s.keys) {
		return "index holds keys the state does not need"
	}
	return ""
}
