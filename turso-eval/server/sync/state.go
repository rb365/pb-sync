package sync

import (
	"bytes"
	"fmt"
	"sort"
	"strconv"
)

// held is what a subscription remembers about one row: never its contents.
type held struct {
	hash   uint64
	parent string   // Many: parent row id; Root and One: ""
	out    []string // targets of the level's One children (parallel to level.ones)
	sort   sortKey
}

// levelState is the state of one level of one subscription.
type levelState struct {
	rows map[string]*held
	kids map[string][]string // Root/Many: parent id ("" for Root) -> child ids in (sort, id) order
	refs map[string]int      // One: target id -> number of held parent rows linking to it.
	// refs is kept apart from rows because a linked target may be absent
	// (deleted or not matching where) and must enter when it appears.
}

func newLevelState() *levelState {
	return &levelState{rows: map[string]*held{}, kids: map[string][]string{}, refs: map[string]int{}}
}

// change is one row-level change addressed to a query.
type change struct {
	op     byte // 'a', 'c', 'd'
	level  int
	id     string
	parent string
	row    []byte
}

func appendChange(b *bytes.Buffer, c change) {
	b.WriteString(`["`)
	b.WriteByte(c.op)
	b.WriteString(`",`)
	b.WriteString(strconv.Itoa(c.level))
	b.WriteByte(',')
	b.WriteString(jq(c.id))
	switch c.op {
	case 'a':
		b.WriteByte(',')
		b.WriteString(jq(c.parent))
		b.WriteByte(',')
		b.Write(c.row)
	case 'c':
		b.WriteByte(',')
		b.Write(c.row)
	}
	b.WriteByte(']')
}

func encodeChanges(chs []change) []byte {
	var b bytes.Buffer
	b.WriteByte('[')
	for i, c := range chs {
		if i > 0 {
			b.WriteByte(',')
		}
		appendChange(&b, c)
	}
	b.WriteByte(']')
	return b.Bytes()
}

// insertKid / removeKid keep a parent's child list in (sort, id) order.
func (s *sub) insertKid(l *level, parent, id string) {
	st := s.st[l.idx]
	ks := st.kids[parent]
	h := st.rows[id]
	i := sort.Search(len(ks), func(i int) bool {
		o := st.rows[ks[i]]
		return l.before(h.sort, id, o.sort, ks[i])
	})
	ks = append(ks, "")
	copy(ks[i+1:], ks[i:])
	ks[i] = id
	st.kids[parent] = ks
}

func (s *sub) removeKid(l *level, parent, id string) {
	st := s.st[l.idx]
	ks := st.kids[parent]
	for i, k := range ks {
		if k == id {
			ks = append(ks[:i], ks[i+1:]...)
			break
		}
	}
	if len(ks) == 0 {
		delete(st.kids, parent)
	} else {
		st.kids[parent] = ks
	}
}

// full is the complete result of a query read in one snapshot: the state a
// subscription should hold, plus the row contents (only used to emit them).
type full struct {
	st    []*levelState
	data  []map[string][]byte // per level: id -> projected row
	order [][]string          // per level: ids in read order
}

func (p *plan) links(l *level, r row) []string {
	if len(l.ones) == 0 {
		return nil
	}
	out := make([]string, len(l.ones))
	for i, ci := range l.ones {
		out[i] = r.str(p.levels[ci].via)
	}
	return out
}

// runFull runs the whole query level by level (parent ids passed with json_each).
func runFull(sn *snap, p *plan) (*full, error) {
	f := &full{}
	for _, l := range p.levels {
		st := newLevelState()
		data := map[string][]byte{}
		var ids []string
		var rows []qrow
		var err error
		switch l.kind {
		case Root:
			rows, err = sn.readLevel(l, nil)
		case Many:
			rows, err = sn.readLevel(l, f.order[l.parent])
		case One:
			pst := f.st[l.parent]
			for _, pid := range f.order[l.parent] {
				if t := pst.rows[pid].out[l.slot]; t != "" {
					if st.refs[t] == 0 {
						ids = append(ids, t)
					}
					st.refs[t]++
				}
			}
			sort.Strings(ids)
			rows, err = sn.readByIds(l, ids)
		}
		if err != nil {
			return nil, fmt.Errorf("level %s: %w", l.name, err)
		}
		var order []string
		for _, q := range rows {
			b, h := l.project(q.r)
			st.rows[q.id] = &held{hash: h, parent: q.parent, out: p.links(l, q.r), sort: l.sortKeyOf(q.r)}
			data[q.id] = b
			order = append(order, q.id)
			if l.kind != One {
				st.kids[q.parent] = append(st.kids[q.parent], q.id)
			}
		}
		for _, ks := range st.kids {
			sort.Slice(ks, func(i, j int) bool {
				return l.before(st.rows[ks[i]].sort, ks[i], st.rows[ks[j]].sort, ks[j])
			})
		}
		f.st = append(f.st, st)
		f.data = append(f.data, data)
		f.order = append(f.order, order)
	}
	return f, nil
}

// resetChanges lists every row of a full result as an add, parents first.
func (f *full) resetChanges() []change {
	var chs []change
	for li := range f.st {
		for _, id := range f.order[li] {
			chs = append(chs, change{'a', li, id, f.st[li].rows[id].parent, f.data[li][id]})
		}
	}
	return chs
}

// adopt makes f the subscription's state and emits the difference.
func (s *sub) adopt(f *full) {
	for li := len(s.st) - 1; li >= 0; li-- {
		for id, h := range s.st[li].rows {
			if n, ok := f.st[li].rows[id]; !ok || n.parent != h.parent {
				s.emit(change{op: 'd', level: li, id: id})
			}
		}
	}
	for li := range f.st {
		for _, id := range f.order[li] {
			n := f.st[li].rows[id]
			h, ok := s.st[li].rows[id]
			if !ok || h.parent != n.parent {
				s.emit(change{'a', li, id, n.parent, f.data[li][id]})
			} else if h.hash != n.hash {
				s.emit(change{op: 'c', level: li, id: id, row: f.data[li][id]})
			}
		}
	}
	s.st = f.st
}

// diffState compares held state with a full result; used by --verify.
func diffState(p *plan, got []*levelState, want *full) error {
	for li, l := range p.levels {
		g, w := got[li], want.st[li]
		if len(g.rows) != len(w.rows) {
			return fmt.Errorf("level %s: %d rows held, query has %d", l.name, len(g.rows), len(w.rows))
		}
		for id, wh := range w.rows {
			gh := g.rows[id]
			switch {
			case gh == nil:
				return fmt.Errorf("level %s: row %s missing", l.name, id)
			case gh.parent != wh.parent:
				return fmt.Errorf("level %s: row %s parent %q, want %q", l.name, id, gh.parent, wh.parent)
			case gh.hash != wh.hash:
				return fmt.Errorf("level %s: row %s hash differs", l.name, id)
			case gh.sort != wh.sort:
				return fmt.Errorf("level %s: row %s sort key differs", l.name, id)
			case fmt.Sprint(gh.out) != fmt.Sprint(wh.out):
				return fmt.Errorf("level %s: row %s links %v, want %v", l.name, id, gh.out, wh.out)
			}
		}
		if fmt.Sprint(g.kids) != fmt.Sprint(w.kids) {
			return fmt.Errorf("level %s: child order %v, want %v", l.name, g.kids, w.kids)
		}
		if fmt.Sprint(g.refs) != fmt.Sprint(w.refs) {
			return fmt.Errorf("level %s: refs %v, want %v", l.name, g.refs, w.refs)
		}
	}
	return nil
}
