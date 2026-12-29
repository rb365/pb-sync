package sync

import (
	"fmt"
	"sort"
	"strings"

	"github.com/pocketbase/pocketbase/core"
)

// How a column is rendered inside json_object(...).
const (
	renderPlain = iota // the column value as is (text, number)
	renderBool         // 0/1 rendered as JSON true/false
	renderJSON         // text holding JSON (multi relations, json fields)
)

type tableInfo struct {
	name   string
	render map[string]int // visible field -> render kind
	fields []string       // visible fields, id first
	auth   bool           // an auth collection

	// for describe mode and Engine.TypeScript
	ts          map[string]string // visible field -> TypeScript type of what is sent
	placeholder map[string]any    // visible field -> a value as QueryCtx.Field returns it
}

// schema describes every synced table: all non-system base and auth collections.
type schema map[string]*tableInfo

func loadSchema(app core.App) (schema, error) {
	cols, err := app.FindAllCollections(core.CollectionTypeBase, core.CollectionTypeAuth)
	if err != nil {
		return nil, err
	}
	s := schema{}
	for _, c := range cols {
		if c.System || strings.HasPrefix(c.Name, "_") {
			continue
		}
		t := &tableInfo{name: c.Name, render: map[string]int{}, auth: c.IsAuth(),
			ts: map[string]string{}, placeholder: map[string]any{}}
		for _, f := range c.Fields {
			if f.GetHidden() {
				continue // password, tokenKey, and fields marked hidden
			}
			kind := renderPlain
			switch ff := f.(type) {
			case *core.BoolField:
				kind = renderBool
			case *core.JSONField, *core.GeoPointField:
				kind = renderJSON
			case interface{ IsMultiple() bool }:
				if ff.IsMultiple() {
					kind = renderJSON
				}
			}
			t.render[f.GetName()] = kind
			t.ts[f.GetName()], t.placeholder[f.GetName()] = tsField(f)
			t.fields = append(t.fields, f.GetName())
		}
		sort.Slice(t.fields, func(i, j int) bool {
			if (t.fields[i] == "id") != (t.fields[j] == "id") {
				return t.fields[i] == "id"
			}
			return t.fields[i] < t.fields[j]
		})
		s[c.Name] = t
	}
	return s, nil
}

// lookupTable returns a table whose field QueryCtx.Field may read. Anything
// else is a mistake in the application's code and panics.
func (s schema) lookupTable(table, field string) *tableInfo {
	t := s[table]
	if t == nil {
		panic(fmt.Sprintf("QueryCtx.Field: %q is not a synced collection", table))
	}
	if _, ok := t.render[field]; !ok {
		panic(fmt.Sprintf("QueryCtx.Field: %s has no visible field %q", table, field))
	}
	return t
}

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
func quoteStr(s string) string   { return `'` + strings.ReplaceAll(s, `'`, `''`) + `'` }

// fieldExpr renders one column for json_object. Triggers (alias NEW/OLD) and
// query reads (alias t) use this same expression, so a row looks byte-identical
// whichever path it arrives by.
func (t *tableInfo) fieldExpr(alias, field string) string {
	col := alias + "." + quoteIdent(field)
	switch t.render[field] {
	case renderBool:
		return "json(CASE WHEN " + col + " THEN 'true' ELSE 'false' END)"
	case renderJSON:
		return "json(COALESCE(NULLIF(" + col + ", ''), 'null'))"
	}
	return col
}

// jsonExpr renders json_object('f', expr, ...) over the given fields.
func (t *tableInfo) jsonExpr(alias string, fields []string) string {
	var b strings.Builder
	b.WriteString("json_object(")
	for i, f := range fields {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteStr(f) + ", " + t.fieldExpr(alias, f))
	}
	b.WriteString(")")
	return b.String()
}

const triggerPrefix = "_pbsync_"

// changesDDL creates the change log and the method-call table.
const changesDDL = `
CREATE TABLE IF NOT EXISTS _changes (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	tbl TEXT NOT NULL,
	rid TEXT NOT NULL,
	old TEXT,
	new TEXT
);
CREATE TABLE IF NOT EXISTS _calls (
	id TEXT PRIMARY KEY,
	user TEXT NOT NULL,
	result TEXT NOT NULL,
	seq INTEGER NOT NULL,
	created INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS _calls_created ON _calls (created);
`

// triggerDDL returns the statements creating the three change-log triggers of a table.
func (t *tableInfo) triggerDDL() []string {
	tbl := quoteIdent(t.name)
	name := func(op string) string { return quoteIdent(triggerPrefix + t.name + "_" + op) }
	ins := "INSERT INTO _changes (tbl, rid, old, new) VALUES (" + quoteStr(t.name) + ", "
	return []string{
		fmt.Sprintf("CREATE TRIGGER %s AFTER INSERT ON %s BEGIN %sNEW.id, NULL, %s); END",
			name("ins"), tbl, ins, t.jsonExpr("NEW", t.fields)),
		fmt.Sprintf("CREATE TRIGGER %s AFTER UPDATE ON %s BEGIN %sNEW.id, %s, %s); END",
			name("upd"), tbl, ins, t.jsonExpr("OLD", t.fields), t.jsonExpr("NEW", t.fields)),
		fmt.Sprintf("CREATE TRIGGER %s AFTER DELETE ON %s BEGIN %sOLD.id, %s, NULL); END",
			name("del"), tbl, ins, t.jsonExpr("OLD", t.fields)),
	}
}

// DropTriggers removes every change-log trigger (used by --sync=off and by seed).
func DropTriggers(app core.App) error {
	var names []string
	err := app.DB().NewQuery("SELECT name FROM sqlite_master WHERE type = 'trigger' AND name LIKE '" +
		triggerPrefix + "%'").Column(&names)
	if err != nil {
		return err
	}
	for _, n := range names {
		if _, err := app.DB().NewQuery("DROP TRIGGER IF EXISTS " + quoteIdent(n)).Execute(); err != nil {
			return err
		}
	}
	return nil
}

// installTriggers (re)creates the change-log tables and triggers for every synced table.
func installTriggers(app core.App, s schema) error {
	return app.RunInTransaction(func(tx core.App) error {
		if _, err := tx.DB().NewQuery(changesDDL).Execute(); err != nil {
			return err
		}
		if err := DropTriggers(tx); err != nil {
			return err
		}
		for _, t := range s {
			for _, ddl := range t.triggerDDL() {
				if _, err := tx.DB().NewQuery(ddl).Execute(); err != nil {
					return fmt.Errorf("%s: %w", ddl, err)
				}
			}
		}
		return nil
	})
}
