package zql

import (
	"fmt"
	"strings"
)

// Plan is a head-of-log query that SQLite can answer without loading the
// whole table. Related rows are a follow-up lookup by primary key.
type Plan struct {
	Table   string
	Cols    []string
	SQL     string
	Args    []any
	Related []RelPlan
}

// RelPlan loads child rows whose child column is in the parent column values.
type RelPlan struct {
	ParentField string
	ChildTable  string
	ChildField  string
	Cols        []string
}

// TryPlan compiles the AST to SQL. ok is false when the caller should use
// the in-memory evaluator instead (EXISTS, OR, LIKE, keyset cursors, ...).
func TryPlan(ast AST, cols []string) (Plan, bool) {
	if ast.Table == "" || len(cols) == 0 || ast.Start != nil {
		return Plan{}, false
	}
	whereSQL, args, ok := compileWhere(ast.Where, 0)
	if !ok {
		return Plan{}, false
	}
	var rels []RelPlan
	for _, rel := range ast.Related {
		if rel.Hidden || len(rel.Correlation.ParentField) != 1 || len(rel.Correlation.ChildField) != 1 {
			return Plan{}, false
		}
		sub := rel.Subquery
		if sub.Where != nil || sub.Limit != nil || len(sub.OrderBy) > 0 || len(sub.Related) > 0 || sub.Start != nil {
			return Plan{}, false
		}
		rels = append(rels, RelPlan{
			ParentField: rel.Correlation.ParentField[0],
			ChildTable:  sub.Table,
			ChildField:  rel.Correlation.ChildField[0],
		})
	}
	order := completeOrder(ast.OrderBy)
	quotedCols := make([]string, len(cols))
	for i, c := range cols {
		quotedCols[i] = quoteIdent(c)
	}
	var b strings.Builder
	b.WriteString("SELECT ")
	b.WriteString(strings.Join(quotedCols, ", "))
	b.WriteString(" FROM ")
	b.WriteString(quoteIdent(ast.Table))
	if whereSQL != "" {
		b.WriteString(" WHERE ")
		b.WriteString(whereSQL)
	}
	if len(order) > 0 {
		b.WriteString(" ORDER BY ")
		parts := make([]string, len(order))
		for i, p := range order {
			dir := "ASC"
			if strings.EqualFold(p.Dir, "desc") {
				dir = "DESC"
			}
			parts[i] = quoteIdent(p.Column) + " " + dir
		}
		b.WriteString(strings.Join(parts, ", "))
	}
	if ast.Limit != nil {
		b.WriteString(fmt.Sprintf(" LIMIT %d", *ast.Limit))
	}
	return Plan{Table: ast.Table, Cols: cols, SQL: b.String(), Args: args, Related: rels}, true
}

func compileWhere(c *Condition, n int) (string, []any, bool) {
	if c == nil {
		return "", nil, true
	}
	switch c.Type {
	case "and":
		var parts []string
		var args []any
		for i := range c.Conditions {
			sql, sub, ok := compileWhere(&c.Conditions[i], n+len(args))
			if !ok {
				return "", nil, false
			}
			if sql != "" {
				parts = append(parts, "("+sql+")")
				args = append(args, sub...)
			}
		}
		return strings.Join(parts, " AND "), args, true
	case "simple":
		if c.Left == nil || c.Left.Type != "column" || c.Right == nil || c.Right.Type != "literal" {
			return "", nil, false
		}
		op := c.Op
		switch op {
		case "=", "!=", "<", "<=", ">", ">=":
		default:
			return "", nil, false
		}
		ph := fmt.Sprintf("{:p%d}", n)
		return quoteIdent(c.Left.Name) + " " + op + " " + ph, []any{c.Right.Value}, true
	default:
		return "", nil, false
	}
}

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}
