package sync

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Describe mode: to find out which rows a query returns, its function is run
// without a user, and the shape of the tree it returns is taken. What a real
// run would learn from the user is made up:
//
//   - arguments are placeholders: a non-empty string, 1 for a number, false
//     for a boolean. Two more rounds are made where they can differ: with the
//     booleans true, and with the optional arguments left out. Validate is
//     not called.
//   - HasRole answers both true and false: the function runs once for every
//     sequence of answers, as a depth-first search over its calls. Within one
//     run the same question gets the same answer.
//   - Field and FieldStr find every row and return a placeholder of the
//     field's type. Nothing is tracked.
//   - QueryRow reads the real database, where a placeholder id finds nothing.
//
// A run that fails or panics yields no tree. If that leaves a query without
// any, its shape must be declared (QueryHandle.Shape).

// describer is the QueryCtx side of one run.
type describer struct {
	schema  schema
	script  []bool // the answers to give first; after them every answer is true
	answers []bool // the answers given
	asked   map[string]bool
}

const (
	maxDescribeRuns = 256  // per round
	maxDescribeAsks = 1000 // HasRole questions in one run
)

func (d *describer) hasRole(scope string, roles []string) bool {
	key := jsonList(append([]string{scope}, roles...))
	if a, ok := d.asked[key]; ok {
		return a
	}
	if len(d.answers) == maxDescribeAsks {
		panic(fmt.Sprintf("more than %d different HasRole questions in one run", maxDescribeAsks))
	}
	a := true
	if n := len(d.answers); n < len(d.script) {
		a = d.script[n]
	}
	d.asked[key] = a
	d.answers = append(d.answers, a)
	return a
}

// next returns the script of the next run: the last true becomes false.
func (d *describer) next() (script []bool, ok bool) {
	for i := len(d.answers) - 1; i >= 0; i-- {
		if d.answers[i] {
			return append(d.answers[:i:i], false), true
		}
	}
	return nil, false
}

// field is QueryCtx.Field in describe mode; it panics for the same mistakes.
func (d *describer) field(table, field string) any {
	return d.schema.lookupTable(table, field).placeholder[field]
}

// describeQuery returns the distinct trees of a query. failures are the
// errors of runs that say something is wrong, or unknown, rather than that
// access is refused; refusals are the others.
func describeQuery(r *queryReg, s schema, sn *snap) (trees []*Node, failures, refusals []string) {
	rounds := []placeholders{{}}
	if r.args != nil {
		if r.args.has(func(t *jsonType, _ bool) bool { return t.kind == kBool }) {
			rounds = append(rounds, placeholders{bools: true})
		}
		if r.args.has(func(_ *jsonType, optional bool) bool { return optional }) {
			rounds = append(rounds, placeholders{absent: true})
		}
	}
	seen := map[string]bool{}
	add := func(list *[]string, msg string) {
		if !seen[msg] {
			seen[msg] = true
			*list = append(*list, msg)
		}
	}
	keys := map[string]bool{}
	for _, p := range rounds {
		var script []bool
		for run, more := 0, true; more; run++ {
			if run == maxDescribeRuns {
				add(&failures, fmt.Sprintf("stopped after %d combinations of HasRole answers", run))
				break
			}
			d := &describer{schema: s, script: script, asked: map[string]bool{}}
			node, key, err := describeRun(r, d, sn, p)
			var refused *Error
			switch {
			case err == nil:
				if !keys[key] {
					keys[key] = true
					trees = append(trees, node)
				}
			case errors.As(err, &refused):
				add(&refusals, refused.Message)
			default:
				add(&failures, err.Error())
			}
			script, more = d.next()
		}
	}
	return trees, failures, refusals
}

// describeRun runs the function once and validates its tree.
func describeRun(r *queryReg, d *describer, sn *snap, p placeholders) (node *Node, key string, err error) {
	defer func() {
		if x := recover(); x != nil {
			node, err = nil, fmt.Errorf("panic: %v", x)
		}
	}()
	if node, err = r.describe(&QueryCtx{User: placeholderText, sn: sn, desc: d}, p); err != nil {
		return nil, "", err
	}
	pl, err := newPlan(node, d.schema)
	if err != nil {
		return nil, "", fmt.Errorf("bad tree: %w", err)
	}
	return node, pl.key, nil
}

// rowShape is the shape of one level's rows as the client's build produces
// them, merged over all trees.
type rowShape struct {
	table    *tableInfo
	trees    int // how many trees have this level
	fields   []string
	inTrees  map[string]int // field or child name -> number of trees with it
	children []*childShape
}

type childShape struct {
	name string
	kind Kind
	row  *rowShape
}

func newRowShape(t *tableInfo) *rowShape { return &rowShape{table: t, inTrees: map[string]int{}} }

// mergeTrees merges the trees a query can return.
func mergeTrees(trees []*Node, s schema) (*rowShape, error) {
	var out *rowShape
	for _, n := range trees {
		if out == nil {
			out = newRowShape(s[n.Table])
		}
		if n.Table != out.table.name {
			return nil, fmt.Errorf("returns rows of %q in one case and of %q in another", out.table.name, n.Table)
		}
		if err := out.add(n, s, ""); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// add merges one tree's level into the shape. It follows build in
// client/pbsync.js: a row has its id, the fields sent (the selected ones and
// those the client needs: the order field and the fields that hold the ids of
// One children), and then each child under its name, which replaces a field of
// that name.
func (rs *rowShape) add(n *Node, s schema, path string) error {
	rs.trees++
	isChild := map[string]bool{}
	for _, c := range n.Children {
		at := joinPath(path, c.Name)
		switch {
		case c.Name == "" || c.Name == "id":
			return fmt.Errorf("a child of %s cannot be named %q", n.Table, c.Name)
		case isChild[c.Name]:
			return fmt.Errorf("two children are named %q", at)
		}
		isChild[c.Name] = true
	}
	sent := append([]string{}, n.Fields...)
	if n.Order != "" {
		sent = append(sent, n.Order)
	}
	for _, c := range n.Children {
		if c.Kind == One {
			sent = append(sent, c.Via)
		}
	}
	here := map[string]bool{"id": true}
	for _, f := range sent {
		if here[f] || isChild[f] {
			continue
		}
		here[f] = true
		if !slices.Contains(rs.fields, f) {
			rs.fields = append(rs.fields, f)
		}
		rs.inTrees[f]++
	}
	for _, c := range n.Children {
		at := joinPath(path, c.Name)
		var cs *childShape
		for _, x := range rs.children {
			if x.name == c.Name {
				cs = x
			}
		}
		if cs == nil {
			cs = &childShape{c.Name, c.Kind, newRowShape(s[c.Table])}
			rs.children = append(rs.children, cs)
		}
		if cs.row.table.name != c.Table {
			return fmt.Errorf("child %q has rows of %q in one case and of %q in another", at, cs.row.table.name, c.Table)
		}
		if cs.kind != c.Kind {
			return fmt.Errorf("child %q is an array in one case and a single row in another", at)
		}
		rs.inTrees[c.Name]++
		if err := cs.row.add(c, s, at); err != nil {
			return err
		}
	}
	return nil
}

// ts renders the row type.
func (rs *rowShape) ts(indent string) string {
	in := indent + "  "
	var b strings.Builder
	b.WriteString("{\n" + in + "id: string;\n")
	prop := func(name, typ string) {
		opt := ""
		if rs.inTrees[name] < rs.trees {
			opt = "?"
		}
		b.WriteString(in + tsKey(name) + opt + ": " + typ + ";\n")
	}
	isChild := map[string]bool{}
	for _, c := range rs.children {
		isChild[c.name] = true
	}
	for _, f := range rs.fields {
		if !isChild[f] {
			prop(f, rs.table.ts[f])
		}
	}
	for _, c := range rs.children {
		typ := c.row.ts(in)
		if c.kind == Many {
			typ = "Array<" + typ + ">"
		} else {
			typ += " | null"
		}
		if slices.Contains(rs.fields, c.name) { // a plain field in a tree without this child
			typ = rs.table.ts[c.name] + " | " + typ
		}
		prop(c.name, typ)
	}
	b.WriteString(indent + "}")
	return b.String()
}
