package store

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/pocketbase/dbx"
	"zero-pocketbase/internal/zql"
)

type rowSet map[string]map[string]any // key table\x00pk -> row

func rowKey(table, pk string) string { return table + "\x00" + pk }

// snapshot is the replica as of version (inclusive). version == head reads
// the live tables. Older versions replay the changelog backwards.
type snapshot struct {
	tables map[string][]zql.Row
}

func (s snapshot) Scan(table string) ([]zql.Row, error) {
	return s.tables[table], nil
}

func (s *Store) snapshotAt(db dbx.Builder, version, head int64) (snapshot, error) {
	tables := map[string][]zql.Row{}
	live := map[string]map[string]map[string]any{}
	for table, cols := range replicaCols {
		rows, err := s.scanTable(db, table, cols)
		if err != nil {
			return snapshot{}, err
		}
		live[table] = map[string]map[string]any{}
		for _, row := range rows {
			pk, _ := row["id"].(string)
			live[table][pk] = row
		}
	}
	if version < head {
		if err := s.undo(db, version, live); err != nil {
			return snapshot{}, err
		}
	}
	for table, byPK := range live {
		list := make([]zql.Row, 0, len(byPK))
		for _, row := range byPK {
			list = append(list, row)
		}
		tables[table] = list
	}
	return snapshot{tables: tables}, nil
}

func (s *Store) scanTable(db dbx.Builder, table string, cols []string) ([]map[string]any, error) {
	switch table {
	case "author", "channel":
		type row struct {
			ID   string `db:"id"`
			Name string `db:"name"`
		}
		var rows []row
		q := fmt.Sprintf(`SELECT "id", "name" FROM "%s"`, table)
		if err := db.NewQuery(q).All(&rows); err != nil {
			return nil, err
		}
		out := make([]map[string]any, len(rows))
		for i, r := range rows {
			out[i] = map[string]any{"id": r.ID, "name": r.Name}
		}
		return out, nil
	case "message":
		type row struct {
			ID        string `db:"id"`
			ChannelID string `db:"channelID"`
			AuthorID  string `db:"authorID"`
			Body      string `db:"body"`
			CreatedAt int64  `db:"createdAt"`
		}
		var rows []row
		if err := db.NewQuery(`SELECT "id", "channelID", "authorID", "body", "createdAt" FROM "message"`).All(&rows); err != nil {
			return nil, err
		}
		out := make([]map[string]any, len(rows))
		for i, r := range rows {
			out[i] = map[string]any{
				"id": r.ID, "channelID": r.ChannelID, "authorID": r.AuthorID,
				"body": r.Body, "createdAt": r.CreatedAt,
			}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unknown table %s", table)
	}
}

type changeRow struct {
	Version int64  `db:"version"`
	Seq     int    `db:"seq"`
	Table   string `db:"table_name"`
	PK      string `db:"pk"`
	Op      string `db:"op"`
	Before  string `db:"before_json"`
	After   string `db:"after_json"`
}

func (s *Store) undo(db dbx.Builder, version int64, live map[string]map[string]map[string]any) error {
	var rows []changeRow
	err := db.NewQuery(`
		SELECT version, seq, table_name, pk, op,
			COALESCE(before_json, '') AS before_json,
			COALESCE(after_json, '') AS after_json
		FROM zero_change
		WHERE version > {:v}
		ORDER BY version DESC, seq DESC
	`).Bind(dbx.Params{"v": version}).All(&rows)
	if err != nil {
		return err
	}
	for _, ch := range rows {
		bucket := live[ch.Table]
		if bucket == nil {
			continue
		}
		switch ch.Op {
		case "del":
			if ch.Before == "" {
				continue
			}
			row, err := decodeRow(ch.Before)
			if err != nil {
				return err
			}
			bucket[ch.PK] = row
		default:
			if ch.Before == "" {
				delete(bucket, ch.PK)
				continue
			}
			row, err := decodeRow(ch.Before)
			if err != nil {
				return err
			}
			bucket[ch.PK] = row
		}
	}
	return nil
}

func decodeRow(s string) (map[string]any, error) {
	var raw map[string]any
	if err := json.Unmarshal([]byte(s), &raw); err != nil {
		return nil, err
	}
	for k, v := range raw {
		raw[k] = norm(v)
	}
	return raw, nil
}

func evalSet(db zql.Table, queries []desiredQuery) (rowSet, error) {
	set := rowSet{}
	for _, q := range queries {
		hits, err := zql.Eval(q.AST, db)
		if err != nil {
			return nil, err
		}
		for _, h := range hits {
			pk, ok := zql.PK(h.Row)
			if !ok {
				continue
			}
			cp := make(map[string]any, len(h.Row))
			for k, v := range h.Row {
				cp[k] = norm(v)
			}
			set[rowKey(h.Table, pk)] = cp
		}
	}
	return set, nil
}

// trySQLSet evaluates every query at the live head with SQL when it can.
// ok is false if any query needs the memory evaluator.
func (s *Store) trySQLSet(db dbx.Builder, queries []desiredQuery) (rowSet, bool, error) {
	set := rowSet{}
	for _, q := range queries {
		cols := replicaCols[q.AST.Table]
		plan, ok := zql.TryPlan(q.AST, cols)
		if !ok {
			return nil, false, nil
		}
		rows, err := s.queryPlan(db, plan)
		if err != nil {
			return nil, false, err
		}
		for _, row := range rows {
			pk, _ := row["id"].(string)
			set[rowKey(plan.Table, pk)] = row
			for _, rel := range plan.Related {
				relCols := replicaCols[rel.ChildTable]
				if relCols == nil {
					return nil, false, nil
				}
				child, err := s.lookupChild(db, rel, relCols, row[rel.ParentField])
				if err != nil {
					return nil, false, err
				}
				if child != nil {
					cpk, _ := child["id"].(string)
					set[rowKey(rel.ChildTable, cpk)] = child
				}
			}
		}
	}
	return set, true, nil
}

func (s *Store) queryPlan(db dbx.Builder, plan zql.Plan) ([]map[string]any, error) {
	q := db.NewQuery(plan.SQL)
	params := dbx.Params{}
	for i, arg := range plan.Args {
		params[fmt.Sprintf("p%d", i)] = norm(arg)
	}
	q.Bind(params)
	return scanDyn(q, plan.Table)
}

func (s *Store) lookupChild(db dbx.Builder, rel zql.RelPlan, cols []string, parentVal any) (map[string]any, error) {
	if parentVal == nil {
		return nil, nil
	}
	q := db.NewQuery(fmt.Sprintf(
		`SELECT %s FROM %s WHERE %s = {:v} LIMIT 1`,
		joinCols(cols), quote(rel.ChildTable), quote(rel.ChildField),
	)).Bind(dbx.Params{"v": norm(parentVal)})
	rows, err := scanDyn(q, rel.ChildTable)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, nil
	}
	return rows[0], nil
}

func joinCols(cols []string) string {
	out := ""
	for i, c := range cols {
		if i > 0 {
			out += ", "
		}
		out += quote(c)
	}
	return out
}

func quote(name string) string { return `"` + name + `"` }

func scanDyn(q *dbx.Query, table string) ([]map[string]any, error) {
	switch table {
	case "author", "channel":
		type row struct {
			ID   string `db:"id"`
			Name string `db:"name"`
		}
		var rows []row
		if err := q.All(&rows); err != nil {
			return nil, err
		}
		out := make([]map[string]any, len(rows))
		for i, r := range rows {
			out[i] = map[string]any{"id": r.ID, "name": r.Name}
		}
		return out, nil
	case "message":
		type row struct {
			ID        string `db:"id"`
			ChannelID string `db:"channelID"`
			AuthorID  string `db:"authorID"`
			Body      string `db:"body"`
			CreatedAt int64  `db:"createdAt"`
		}
		var rows []row
		if err := q.All(&rows); err != nil {
			return nil, err
		}
		out := make([]map[string]any, len(rows))
		for i, r := range rows {
			out[i] = map[string]any{
				"id": r.ID, "channelID": r.ChannelID, "authorID": r.AuthorID,
				"body": r.Body, "createdAt": norm(r.CreatedAt),
			}
		}
		return out, nil
	default:
		return nil, fmt.Errorf("unknown table %s", table)
	}
}

func diffRows(have, want rowSet) (dels, puts []RowPatch) {
	for k := range have {
		if _, ok := want[k]; !ok {
			table, pk := splitKey(k)
			dels = append(dels, RowPatch{Op: "del", Table: table, ID: pk})
		}
	}
	for k, row := range want {
		old, ok := have[k]
		if ok && canon(old) == canon(row) {
			continue
		}
		table, _ := splitKey(k)
		puts = append(puts, RowPatch{Op: "put", Table: table, Row: row})
	}
	sort.Slice(dels, func(i, j int) bool {
		if dels[i].Table != dels[j].Table {
			return dels[i].Table < dels[j].Table
		}
		return dels[i].ID < dels[j].ID
	})
	sort.Slice(puts, func(i, j int) bool {
		if puts[i].Table != puts[j].Table {
			return puts[i].Table < puts[j].Table
		}
		ai, _ := puts[i].Row["id"].(string)
		aj, _ := puts[j].Row["id"].(string)
		return ai < aj
	})
	return dels, puts
}

func splitKey(k string) (string, string) {
	for i := 0; i < len(k); i++ {
		if k[i] == 0 {
			return k[:i], k[i+1:]
		}
	}
	return k, ""
}
