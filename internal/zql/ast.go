// Package zql evaluates the subset of Zero's query AST that the chat demo
// and the benchmarks need. It is a clean-room port of the 1.11.3 wire AST
// (Apache-2.0), not a copy of zero-cache's incremental view maintenance.
package zql

import "fmt"

// MaxDepth matches zero-protocol MAX_AST_DEPTH.
const MaxDepth = 50

// AST is one ZQL scan: a table, an optional filter, ordering, limit, and
// one level of related rows.
type AST struct {
	Schema  string       `json:"schema,omitempty"`
	Table   string       `json:"table"`
	Alias   string       `json:"alias,omitempty"`
	Where   *Condition   `json:"where,omitempty"`
	Related []Correlated `json:"related,omitempty"`
	Start   *Bound       `json:"start,omitempty"`
	Limit   *int         `json:"limit,omitempty"`
	OrderBy []OrderPart  `json:"orderBy,omitempty"`
}

// OrderPart is [column, "asc"|"desc"]. Primary-key tie-breaks are added
// by the evaluator (id asc), matching zql completeOrdering.
type OrderPart struct {
	Column string
	Dir    string
}

// UnmarshalJSON accepts the wire tuple ["col","asc"].
func (p *OrderPart) UnmarshalJSON(b []byte) error {
	var pair []string
	if err := jsonUnmarshal(b, &pair); err != nil {
		return err
	}
	if len(pair) != 2 {
		return fmt.Errorf("order part wants 2 elements")
	}
	p.Column, p.Dir = pair[0], pair[1]
	return nil
}

// MarshalJSON emits the wire tuple.
func (p OrderPart) MarshalJSON() ([]byte, error) {
	return jsonMarshal([]string{p.Column, p.Dir})
}

// Bound is the optional keyset cursor (ZQL start).
type Bound struct {
	Row       Row  `json:"row"`
	Exclusive bool `json:"exclusive"`
}

// Correlated is either a related-row join or the target of EXISTS.
type Correlated struct {
	Correlation Correlation `json:"correlation"`
	Subquery    AST         `json:"subquery"`
	System      string      `json:"system,omitempty"`
	Hidden      bool        `json:"hidden,omitempty"`
}

// Correlation is equality between parent and child columns.
type Correlation struct {
	ParentField []string `json:"parentField"`
	ChildField  []string `json:"childField"`
}

// Condition is a simple comparison, AND, OR, or EXISTS / NOT EXISTS.
type Condition struct {
	Type       string      `json:"type"`
	Op         string      `json:"op,omitempty"`
	Left       *ValuePos   `json:"left,omitempty"`
	Right      *ValuePos   `json:"right,omitempty"`
	Conditions []Condition `json:"conditions,omitempty"`
	Related    *Correlated `json:"related,omitempty"`
	Flip       bool        `json:"flip,omitempty"`
}

// ValuePos is a column, a literal, or an unsupported parameter reference.
type ValuePos struct {
	Type   string `json:"type"`
	Name   string `json:"name,omitempty"`
	Value  any    `json:"value,omitempty"`
	Anchor string `json:"anchor,omitempty"`
}

// Row is a replica row. Values are JSON scalars (string, float64, bool, nil).
type Row map[string]any

// Hit is one row that a query needs the client to hold.
type Hit struct {
	Table string
	Row   Row
}

// Depth reports nesting of AND/OR, EXISTS, and related subqueries.
func (a AST) Depth() int {
	d := 1
	if a.Where != nil {
		if wd := a.Where.depth(); wd+1 > d {
			d = wd + 1
		}
	}
	for _, r := range a.Related {
		if rd := r.Subquery.Depth() + 1; rd > d {
			d = rd
		}
	}
	return d
}

func (c Condition) depth() int {
	d := 1
	for _, sub := range c.Conditions {
		if sd := sub.depth(); sd+1 > d {
			d = sd + 1
		}
	}
	if c.Related != nil {
		if rd := c.Related.Subquery.Depth() + 1; rd > d {
			d = rd
		}
	}
	return d
}

// PK returns the single-column primary key this port supports.
func PK(row Row) (string, bool) {
	s, ok := row["id"].(string)
	return s, ok && s != ""
}
