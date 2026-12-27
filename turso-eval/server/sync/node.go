package sync

// Kind says how a level of the query tree is attached to its parent.
type Kind int

const (
	Root Kind = iota // top level: rows of a table matching Where
	Many             // child rows hold the parent id in Via
	One              // the parent row holds the child id in Via
)

func (k Kind) String() string {
	switch k {
	case Many:
		return "many"
	case One:
		return "one"
	}
	return "root"
}

// Cond is an own-field condition: Field (= or !=) Value.
type Cond struct {
	Field string
	Op    string // "=" or "!="
	Value any    // string, bool or number
}

// Node is one level of a declarative query tree. See PLAN.md "Query tree".
type Node struct {
	Name     string
	Table    string
	Fields   []string
	Where    []Cond
	Kind     Kind
	Via      string
	Order    string
	Desc     bool
	Limit    int
	Children []*Node
}

// Q is the fluent builder for a Node. Node() returns the built tree.
type Q struct{ n *Node }

// From starts a builder for a level reading from table.
func From(table string) *Q { return &Q{&Node{Name: table, Table: table}} }

// Node returns the built tree.
func (q *Q) Node() *Node { return q.n }

// Fields adds fields sent to the client (id is always sent).
func (q *Q) Fields(fields ...string) *Q { q.n.Fields = append(q.n.Fields, fields...); return q }

// Where adds the condition field = value.
func (q *Q) Where(field string, value any) *Q {
	q.n.Where = append(q.n.Where, Cond{field, "=", value})
	return q
}

// WhereNot adds the condition field != value.
func (q *Q) WhereNot(field string, value any) *Q {
	q.n.Where = append(q.n.Where, Cond{field, "!=", value})
	return q
}

func (q *Q) OrderBy(field string) *Q   { q.n.Order, q.n.Desc = field, false; return q }
func (q *Q) OrderDesc(field string) *Q { q.n.Order, q.n.Desc = field, true; return q }
func (q *Q) Limit(limit int) *Q        { q.n.Limit = limit; return q }

// Many attaches the rows of c whose field via holds this row's id, under key name.
func (q *Q) Many(name, via string, c *Q) *Q {
	c.n.Name, c.n.Kind, c.n.Via = name, Many, via
	q.n.Children = append(q.n.Children, c.n)
	return q
}

// One attaches the row of c whose id is held in this row's field via, under key name.
func (q *Q) One(name, via string, c *Q) *Q {
	c.n.Name, c.n.Kind, c.n.Via = name, One, via
	q.n.Children = append(q.n.Children, c.n)
	return q
}
