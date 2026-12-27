package sync

import (
	"database/sql"
	"encoding/json"
	"strconv"
	"strings"
)

// snap is one read transaction on the engine's own connection. Everything the
// sync loop reads in one iteration (log entries, query results, roles) comes
// from the same snapshot.
type snap struct{ tx *sql.Tx }

// qrow is a row read by a level query.
type qrow struct {
	id     string
	parent string // Many: the via value; otherwise ""
	r      row
}

func (l *level) orderSQL() string {
	dir := ""
	if l.desc {
		dir = " DESC"
	}
	if l.order == "" {
		return "t.id" + dir
	}
	return "t." + quoteIdent(l.order) + dir + ", t.id" + dir
}

func (l *level) whereSQL(args []any) (string, []any) {
	var parts []string
	for _, c := range l.where {
		parts = append(parts, "t."+quoteIdent(c.Field)+" "+c.Op+" ?")
		args = append(args, sqlValue(c.Value))
	}
	if len(parts) == 0 {
		return "1", args
	}
	return strings.Join(parts, " AND "), args
}

func jsonList(ids []string) string {
	b, _ := json.Marshal(ids)
	return string(b)
}

// readLevel returns the members of a Root level, or of a Many level under the
// given parents, each parent's rows in window order.
func (s *snap) readLevel(l *level, parents []string) ([]qrow, error) {
	tbl := quoteIdent(l.table.name)
	obj := l.table.jsonExpr("t", l.send)
	var q string
	var args []any
	switch {
	case l.kind == Root:
		var w string
		w, args = l.whereSQL(nil)
		q = "SELECT t.id, '', " + obj + " FROM " + tbl + " t WHERE " + w + " ORDER BY " + l.orderSQL()
		if l.limit > 0 {
			q += " LIMIT " + strconv.Itoa(l.limit)
		}
	case len(parents) == 0:
		return nil, nil
	case len(parents) > 1 && perParentReads:
		// turso-eval (query_turso.go): one indexed query per parent.
		var out []qrow
		for _, p := range parents {
			rs, err := s.readLevel(l, []string{p})
			if err != nil {
				return nil, err
			}
			out = append(out, rs...)
		}
		return out, nil
	case len(parents) == 1:
		via := "t." + quoteIdent(l.via)
		var w string
		w, args = l.whereSQL([]any{parents[0]})
		q = "SELECT t.id, " + via + ", " + obj + " FROM " + tbl + " t WHERE " + via + " = ? AND " + w +
			" ORDER BY " + l.orderSQL()
		if l.limit > 0 {
			q += " LIMIT " + strconv.Itoa(l.limit)
		}
	default:
		via := "t." + quoteIdent(l.via)
		var w string
		w, args = l.whereSQL([]any{jsonList(parents)})
		sel := "SELECT t.id AS id, " + via + " AS par, " + obj + " AS obj"
		from := " FROM " + tbl + " t WHERE " + via + " IN (SELECT value FROM json_each(?)) AND " + w
		if l.limit > 0 {
			// One index seek per parent: a correlated LIMIT subquery, with CROSS JOIN
			// to keep json_each as the outer loop. (row_number() OVER (PARTITION BY ...)
			// scans every row of every parent.)
			q = sel + " FROM json_each(?) p CROSS JOIN " + tbl + " t WHERE t.id IN (SELECT t.id FROM " + tbl +
				" t WHERE " + via + " = p.value AND " + w + " ORDER BY " + l.orderSQL() +
				" LIMIT " + strconv.Itoa(l.limit) + ")"
		} else {
			q = sel + from
		}
	}
	return s.scan(q, args)
}

// readByIds returns the rows of a One level with the given ids that match its where.
func (s *snap) readByIds(l *level, ids []string) ([]qrow, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if len(ids) > 1 && perParentReads {
		// turso-eval (query_turso.go): one indexed lookup per id.
		var out []qrow
		for _, id := range ids {
			rs, err := s.readByIds(l, []string{id})
			if err != nil {
				return nil, err
			}
			out = append(out, rs...)
		}
		return out, nil
	}
	w, args := l.whereSQL(nil)
	var q string
	if len(ids) == 1 {
		q = "SELECT t.id, '', " + l.table.jsonExpr("t", l.send) + " FROM " + quoteIdent(l.table.name) +
			" t WHERE t.id = ? AND " + w
		args = append([]any{ids[0]}, args...)
	} else {
		q = "SELECT t.id, '', " + l.table.jsonExpr("t", l.send) + " FROM " + quoteIdent(l.table.name) +
			" t WHERE t.id IN (SELECT value FROM json_each(?)) AND " + w
		args = append([]any{jsonList(ids)}, args...)
	}
	return s.scan(q, args)
}

func (s *snap) scan(q string, args []any) ([]qrow, error) {
	rows, err := s.tx.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []qrow
	for rows.Next() {
		var id string
		var par sql.NullString
		var obj []byte
		if err := rows.Scan(&id, &par, &obj); err != nil {
			return nil, err
		}
		r, err := parseRow(obj)
		if err != nil {
			return nil, err
		}
		out = append(out, qrow{id, par.String, r})
	}
	return out, rows.Err()
}
