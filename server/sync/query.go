package sync

import (
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"strconv"
	"strings"
)

// snap is one read transaction on the engine's own connection. Everything the
// sync loop reads in one iteration (log entries, query results, roles) comes
// from the same snapshot.
type snap struct {
	tx *sql.Tx
	d  *directConn // Options.Direct: tx's connection
}

// snap returns the snapshot of a read transaction that has just begun.
func (e *Engine) snap(tx *sql.Tx) *snap {
	s := &snap{tx: tx}
	if e.opts.Direct {
		s.d = directOf(tx)
	}
	return s
}

func (s *snap) query(q string, args []any, fn func(v []driver.Value) error) error {
	if s.d != nil {
		return s.d.query(q, args, fn)
	}
	rows, err := s.tx.Query(q, args...)
	if err != nil {
		return err
	}
	return scanRows(rows, fn)
}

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

func (l *level) whereSQL() string {
	if len(l.where) == 0 {
		return "1"
	}
	var parts []string
	for _, c := range l.where {
		parts = append(parts, "t."+quoteIdent(c.Field)+" "+c.Op+" ?")
	}
	return strings.Join(parts, " AND ")
}

func jsonList(ids []string) string {
	b, _ := json.Marshal(ids)
	return string(b)
}

// readLevel returns the members of a Root level, or of a Many level under the
// given parents, each parent's rows in window order.
func (s *snap) readLevel(l *level, parents []string) ([]qrow, error) {
	if l.kind != Root && len(parents) == 0 {
		return nil, nil
	}
	var args []any
	form := &l.sqlOne
	switch {
	case l.kind == Root:
	case len(parents) == 1:
		args = append(args, parents[0])
	default:
		form = &l.sqlMany
		args = append(args, jsonList(parents))
	}
	for _, c := range l.where {
		args = append(args, sqlValue(c.Value))
	}
	if *form == "" {
		*form = l.levelSQL(form == &l.sqlMany)
	}
	return s.scan(*form, args)
}

// levelSQL returns readLevel's statement: for one parent or the root, or for many parents.
func (l *level) levelSQL(many bool) string {
	tbl := quoteIdent(l.table.name)
	obj := l.table.jsonExpr("t", l.send)
	via := "t." + quoteIdent(l.via)
	w := l.whereSQL()
	var q string
	switch {
	case !many:
		par := "''"
		if l.kind == Many {
			par, w = via, via+" = ? AND "+w
		}
		q = "SELECT t.id, " + par + ", " + obj + " FROM " + tbl + " t WHERE " + w + " ORDER BY " + l.orderSQL()
		if l.limit > 0 {
			q += " LIMIT " + strconv.Itoa(l.limit)
		}
	case l.limit > 0:
		// One index seek per parent: a correlated LIMIT subquery, with CROSS JOIN
		// to keep json_each as the outer loop. (row_number() OVER (PARTITION BY ...)
		// scans every row of every parent.)
		q = "SELECT t.id, " + via + ", " + obj + " FROM json_each(?) p CROSS JOIN " + tbl +
			" t WHERE t.id IN (SELECT t.id FROM " + tbl + " t WHERE " + via + " = p.value AND " + w +
			" ORDER BY " + l.orderSQL() + " LIMIT " + strconv.Itoa(l.limit) + ")"
	default:
		q = "SELECT t.id, " + via + ", " + obj + " FROM " + tbl + " t WHERE " + via + " IN (SELECT value FROM json_each(?)) AND " + w
	}
	return q
}

// readByIds returns the rows of a One level with the given ids that match its where.
func (s *snap) readByIds(l *level, ids []string) ([]qrow, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	form, args, match := &l.sqlOne, []any{ids[0]}, "= ?"
	if len(ids) > 1 {
		form, args[0], match = &l.sqlMany, jsonList(ids), "IN (SELECT value FROM json_each(?))"
	}
	for _, c := range l.where {
		args = append(args, sqlValue(c.Value))
	}
	if *form == "" {
		*form = "SELECT t.id, '', " + l.table.jsonExpr("t", l.send) + " FROM " + quoteIdent(l.table.name) +
			" t WHERE t.id " + match + " AND " + l.whereSQL()
	}
	return s.scan(*form, args)
}

func (s *snap) scan(q string, args []any) ([]qrow, error) {
	var out []qrow
	err := s.query(q, args, func(v []driver.Value) error {
		r, err := parseRow(text(v[2]))
		out = append(out, qrow{text(v[0]), text(v[1]), r})
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
