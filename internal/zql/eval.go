package zql

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Table is the in-memory relation the evaluator reads.
type Table interface {
	Scan(table string) ([]Row, error)
}

// Eval returns the rows a query needs synced: the limited parent rows, plus
// related rows that are not hidden. The set is what matters; order is not.
func Eval(ast AST, db Table) ([]Hit, error) {
	if ast.Depth() > MaxDepth {
		return nil, fmt.Errorf("query is nested deeper than %d", MaxDepth)
	}
	return eval(ast, db, nil)
}

func eval(ast AST, db Table, parent Row) ([]Hit, error) {
	rows, err := db.Scan(ast.Table)
	if err != nil {
		return nil, err
	}
	var matched []Row
	for _, row := range rows {
		ok, err := match(ast.Where, row, parent, db)
		if err != nil {
			return nil, err
		}
		if ok {
			matched = append(matched, row)
		}
	}
	order := completeOrder(ast.OrderBy)
	sortRows(matched, order)
	if ast.Start != nil {
		matched = applyStart(matched, order, *ast.Start)
	}
	if ast.Limit != nil {
		n := *ast.Limit
		if n < 0 {
			return nil, fmt.Errorf("negative limit")
		}
		if n < len(matched) {
			matched = matched[:n]
		}
	}
	var hits []Hit
	for _, row := range matched {
		hits = append(hits, Hit{Table: ast.Table, Row: row})
		for _, rel := range ast.Related {
			childHits, err := evalRelated(rel, row, db)
			if err != nil {
				return nil, err
			}
			hits = append(hits, childHits...)
		}
	}
	return hits, nil
}

func evalRelated(rel Correlated, parent Row, db Table) ([]Hit, error) {
	if len(rel.Correlation.ParentField) != 1 || len(rel.Correlation.ChildField) != 1 {
		return nil, fmt.Errorf("only single-column relationships are supported")
	}
	pf, cf := rel.Correlation.ParentField[0], rel.Correlation.ChildField[0]
	want := parent[pf]
	sub := rel.Subquery
	eq := Condition{
		Type:  "simple",
		Op:    "=",
		Left:  &ValuePos{Type: "column", Name: cf},
		Right: &ValuePos{Type: "literal", Value: want},
	}
	if sub.Where == nil {
		sub.Where = &eq
	} else {
		sub.Where = &Condition{Type: "and", Conditions: []Condition{*sub.Where, eq}}
	}
	hits, err := eval(sub, db, parent)
	if err != nil {
		return nil, err
	}
	if rel.Hidden {
		return nil, nil
	}
	return hits, nil
}

func match(c *Condition, row, parent Row, db Table) (bool, error) {
	if c == nil {
		return true, nil
	}
	switch c.Type {
	case "simple":
		return matchSimple(c, row)
	case "and":
		for i := range c.Conditions {
			ok, err := match(&c.Conditions[i], row, parent, db)
			if err != nil || !ok {
				return false, err
			}
		}
		return true, nil
	case "or":
		if len(c.Conditions) == 0 {
			return false, nil
		}
		for i := range c.Conditions {
			ok, err := match(&c.Conditions[i], row, parent, db)
			if err != nil {
				return false, err
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	case "correlatedSubquery":
		if c.Related == nil {
			return false, fmt.Errorf("EXISTS without a related subquery")
		}
		// EXISTS is satisfied by any child hit. Force hidden so we only test.
		rel := *c.Related
		rel.Hidden = false
		hits, err := evalRelated(rel, row, db)
		if err != nil {
			return false, err
		}
		exists := len(hits) > 0
		op := c.Op
		if c.Flip {
			if op == "EXISTS" {
				op = "NOT EXISTS"
			} else {
				op = "EXISTS"
			}
		}
		if op == "NOT EXISTS" {
			return !exists, nil
		}
		if op != "EXISTS" {
			return false, fmt.Errorf("unsupported subquery op %q", c.Op)
		}
		return exists, nil
	default:
		return false, fmt.Errorf("unsupported condition %q", c.Type)
	}
}

func matchSimple(c *Condition, row Row) (bool, error) {
	if c.Left == nil || c.Right == nil {
		return false, fmt.Errorf("comparison is missing a side")
	}
	if c.Left.Type != "column" {
		return false, fmt.Errorf("only column comparisons are supported")
	}
	if c.Right.Type != "literal" {
		return false, fmt.Errorf("parameters and column-to-column comparisons are not supported")
	}
	left := row[c.Left.Name]
	right := c.Right.Value
	switch c.Op {
	case "=", "IS":
		return valuesEqual(left, right), nil
	case "!=", "IS NOT":
		return !valuesEqual(left, right), nil
	case "<", "<=", ">", ">=":
		cmp, ok := compare(left, right)
		if !ok {
			return false, nil
		}
		switch c.Op {
		case "<":
			return cmp < 0, nil
		case "<=":
			return cmp <= 0, nil
		case ">":
			return cmp > 0, nil
		default:
			return cmp >= 0, nil
		}
	case "LIKE", "NOT LIKE", "ILIKE", "NOT ILIKE":
		pat, ok := right.(string)
		val, ok2 := left.(string)
		if !ok || !ok2 {
			return false, nil
		}
		fold := c.Op == "ILIKE" || c.Op == "NOT ILIKE"
		hit := likeMatch(val, pat, fold)
		if c.Op == "NOT LIKE" || c.Op == "NOT ILIKE" {
			return !hit, nil
		}
		return hit, nil
	case "IN", "NOT IN":
		list, ok := right.([]any)
		if !ok {
			return false, fmt.Errorf("IN expects an array literal")
		}
		found := false
		for _, item := range list {
			if valuesEqual(left, item) {
				found = true
				break
			}
		}
		if c.Op == "NOT IN" {
			return !found, nil
		}
		return found, nil
	default:
		return false, fmt.Errorf("unsupported operator %q", c.Op)
	}
}

func valuesEqual(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	af, aok := asFloat(a)
	bf, bok := asFloat(b)
	if aok && bok {
		return af == bf
	}
	return fmt.Sprint(a) == fmt.Sprint(b)
}

func compare(a, b any) (int, bool) {
	if a == nil || b == nil {
		return 0, false
	}
	af, aok := asFloat(a)
	bf, bok := asFloat(b)
	if aok && bok {
		switch {
		case af < bf:
			return -1, true
		case af > bf:
			return 1, true
		default:
			return 0, true
		}
	}
	as, aok := a.(string)
	bs, bok := b.(string)
	if aok && bok {
		return strings.Compare(as, bs), true
	}
	return 0, false
}

func asFloat(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func likeMatch(val, pattern string, fold bool) bool {
	if fold {
		val = strings.ToLower(val)
		pattern = strings.ToLower(pattern)
	}
	return matchLike(val, pattern)
}

// matchLike is SQL LIKE: % any sequence, _ one rune, \ escapes. Case is the
// caller's problem. This is not SQLite LIKE (which is ASCII-case-insensitive).
func matchLike(val, pattern string) bool {
	return matchLikeRunes([]rune(val), []rune(pattern))
}

func matchLikeRunes(val, pat []rune) bool {
	for {
		if len(pat) == 0 {
			return len(val) == 0
		}
		if pat[0] == '\\' && len(pat) > 1 {
			if len(val) == 0 || val[0] != pat[1] {
				return false
			}
			val, pat = val[1:], pat[2:]
			continue
		}
		switch pat[0] {
		case '%':
			for i := 0; i <= len(val); i++ {
				if matchLikeRunes(val[i:], pat[1:]) {
					return true
				}
			}
			return false
		case '_':
			if len(val) == 0 {
				return false
			}
			val, pat = val[1:], pat[1:]
		default:
			if len(val) == 0 || val[0] != pat[0] {
				return false
			}
			val, pat = val[1:], pat[1:]
		}
	}
}

func completeOrder(in []OrderPart) []OrderPart {
	out := append([]OrderPart(nil), in...)
	hasID := false
	for _, p := range out {
		if p.Column == "id" {
			hasID = true
		}
	}
	if !hasID {
		out = append(out, OrderPart{Column: "id", Dir: "asc"})
	}
	return out
}

func sortRows(rows []Row, order []OrderPart) {
	// Small n (a channel window, or a few thousand on the slow path).
	for i := 1; i < len(rows); i++ {
		j := i
		for j > 0 && rowLess(rows[j], rows[j-1], order) {
			rows[j], rows[j-1] = rows[j-1], rows[j]
			j--
		}
	}
}

func rowLess(a, b Row, order []OrderPart) bool {
	for _, p := range order {
		cmp, ok := compare(a[p.Column], b[p.Column])
		if !ok {
			// Nulls sort last, matching a typical SQL NULLS LAST for our data
			// (chat columns are required, so this is only a backstop).
			an, bn := a[p.Column] == nil, b[p.Column] == nil
			if an && bn {
				continue
			}
			if an {
				return false
			}
			if bn {
				return true
			}
			continue
		}
		if cmp == 0 {
			continue
		}
		if strings.EqualFold(p.Dir, "desc") {
			return cmp > 0
		}
		return cmp < 0
	}
	return false
}

func applyStart(rows []Row, order []OrderPart, start Bound) []Row {
	for i, row := range rows {
		cmp := compareKeys(row, start.Row, order)
		if cmp > 0 || (cmp == 0 && !start.Exclusive) {
			return rows[i:]
		}
	}
	return nil
}

func compareKeys(a, b Row, order []OrderPart) int {
	for _, p := range order {
		cmp, ok := compare(a[p.Column], b[p.Column])
		if !ok {
			continue
		}
		if cmp == 0 {
			continue
		}
		if strings.EqualFold(p.Dir, "desc") {
			return -cmp
		}
		return cmp
	}
	return 0
}
