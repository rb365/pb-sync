package sync

import (
	"encoding/json"
	"fmt"
	"sort"
)

// level is one node of a resolved query tree, flattened in depth-first order.
type level struct {
	idx    int
	parent int // -1 for the root
	kind   Kind
	name   string
	table  *tableInfo
	where  []Cond
	via    string
	order  string
	desc   bool
	limit  int
	send   []string // fields sent to the client, sorted, without id
	ones   []int    // child levels of kind One; a row's held.out follows this order
	manys  []int    // child levels of kind Many
	slot   int      // One level: position in the parent's ones

	// The level's read statements, built at first use. A level has one reader:
	// readLevel for Root and Many, readByIds for One, so they share the two fields.
	sqlOne, sqlMany string
	keys            []string // for project: the names of the fields sent, as they appear in the JSON object
}

// plan is a resolved, validated query tree.
type plan struct {
	levels []*level
	key    string // canonical form; subscriptions with equal keys are shared
	shape  []byte // the "shape" array sent with every reset
}

func newPlan(root *Node, s schema) (*plan, error) {
	if root == nil {
		return nil, fmt.Errorf("query returned no tree")
	}
	p := &plan{}
	if err := p.add(root, -1, s); err != nil {
		return nil, err
	}
	type shapeLevel struct {
		Name   string `json:"name"`
		Kind   string `json:"kind"`
		Parent int    `json:"parent"`
		Via    string `json:"via,omitempty"`
		Order  string `json:"order,omitempty"`
		Desc   bool   `json:"desc,omitempty"`
		Limit  int    `json:"limit,omitempty"`
	}
	type canonLevel struct {
		shapeLevel
		Table  string   `json:"table"`
		Fields []string `json:"fields"`
		Where  [][]any  `json:"where"`
	}
	var shape []shapeLevel
	var canon []canonLevel
	for _, l := range p.levels {
		sl := shapeLevel{l.name, l.kind.String(), l.parent, l.via, l.order, l.desc, l.limit}
		shape = append(shape, sl)
		cl := canonLevel{shapeLevel: sl, Table: l.table.name, Fields: l.send}
		for _, c := range l.where {
			cl.Where = append(cl.Where, []any{c.Field, c.Op, c.Value})
		}
		sort.Slice(cl.Where, func(i, j int) bool {
			a, _ := json.Marshal(cl.Where[i])
			b, _ := json.Marshal(cl.Where[j])
			return string(a) < string(b)
		})
		canon = append(canon, cl)
	}
	p.shape, _ = json.Marshal(shape)
	key, err := json.Marshal(canon)
	if err != nil {
		return nil, err
	}
	p.key = string(key)
	return p, nil
}

func (p *plan) add(n *Node, parent int, s schema) error {
	t := s[n.Table]
	if t == nil {
		return fmt.Errorf("unknown or unsynced table %q", n.Table)
	}
	kind := n.Kind
	if parent < 0 {
		kind = Root
	} else if kind == Root {
		return fmt.Errorf("%s: a child level must be Many or One", n.Name)
	}
	l := &level{idx: len(p.levels), parent: parent, kind: kind, name: n.Name, table: t,
		where: n.Where, via: n.Via, order: n.Order, desc: n.Desc, limit: n.Limit, slot: -1}
	if kind == One && (n.Limit != 0 || n.Order != "") {
		return fmt.Errorf("%s: a One level has no order or limit", n.Name)
	}
	if n.Limit < 0 {
		return fmt.Errorf("%s: negative limit", n.Name)
	}
	check := func(f, what string) error {
		if _, ok := t.render[f]; !ok {
			return fmt.Errorf("%s: unknown %s field %s.%s", n.Name, what, t.name, f)
		}
		return nil
	}
	fields := map[string]bool{}
	for _, f := range n.Fields {
		if err := check(f, "selected"); err != nil {
			return err
		}
		fields[f] = true
	}
	for _, c := range n.Where {
		if err := check(c.Field, "where"); err != nil {
			return err
		}
		if c.Op != "=" && c.Op != "!=" {
			return fmt.Errorf("%s: bad operator %q", n.Name, c.Op)
		}
		if t.render[c.Field] == renderJSON {
			return fmt.Errorf("%s: cannot filter on JSON field %s", n.Name, c.Field)
		}
		switch c.Value.(type) {
		case string, bool, int, int64, float64:
		default:
			return fmt.Errorf("%s: unsupported where value %T", n.Name, c.Value)
		}
	}
	if n.Order != "" {
		if err := check(n.Order, "order"); err != nil {
			return err
		}
		fields[n.Order] = true // the client sorts by it
	}
	if kind == Many {
		if err := check(n.Via, "via"); err != nil {
			return err
		}
		if t.render[n.Via] != renderPlain {
			return fmt.Errorf("%s: via field %s must be a single relation", n.Name, n.Via)
		}
	}
	p.levels = append(p.levels, l)
	for _, c := range n.Children {
		if c.Kind == One {
			if err := check(c.Via, "link"); err != nil {
				return err
			}
			if t.render[c.Via] != renderPlain {
				return fmt.Errorf("%s: link field %s must be a single relation", n.Name, c.Via)
			}
			fields[c.Via] = true // the client follows the link
		}
	}
	delete(fields, "id")
	for f := range fields {
		l.send = append(l.send, f)
	}
	sort.Strings(l.send)
	for i, f := range l.send {
		k := jq(f) + ":"
		if i > 0 {
			k = "," + k
		}
		l.keys = append(l.keys, k)
	}
	for _, c := range n.Children {
		ci := len(p.levels)
		if c.Kind == One {
			l.ones = append(l.ones, ci)
		} else {
			l.manys = append(l.manys, ci)
		}
		if err := p.add(c, l.idx, s); err != nil {
			return err
		}
		if c.Kind == One {
			p.levels[ci].slot = len(l.ones) - 1
		}
	}
	return nil
}
