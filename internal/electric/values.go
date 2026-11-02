package electric

import (
	"database/sql"
	"encoding/json"
	"strconv"

	"github.com/pocketbase/pocketbase/core"
)

type valuePair struct {
	proto map[string]any
	sql   map[string]any
	pk    string
}

func valuesFromRecord(fields []fieldInfo, rec *core.Record) valuePair {
	pair := valuePair{
		proto: make(map[string]any, len(fields)),
		sql:   make(map[string]any, len(fields)),
	}
	for _, f := range fields {
		p, s := valueFromRecord(f, rec)
		pair.proto[f.Name] = p
		pair.sql[f.Name] = s
		if f.Primary {
			pair.pk = stringify(p)
		}
	}
	if pair.pk == "" {
		pair.pk = rec.Id
	}
	return pair
}

func valueFromRecord(f fieldInfo, rec *core.Record) (proto any, sqlv any) {
	switch f.Kind {
	case "bool":
		if rec.GetBool(f.Name) {
			return "t", 1
		}
		return "f", 0
	case "number":
		n := rec.GetFloat(f.Name)
		return formatNum(n, f.OnlyInt), n
	case "date":
		dt := rec.GetDateTime(f.Name)
		if dt.IsZero() {
			return nil, nil
		}
		s := dt.String()
		return s, s
	case "json":
		raw := rec.Get(f.Name)
		if raw == nil {
			return nil, nil
		}
		switch t := raw.(type) {
		case string:
			if t == "" || t == "null" {
				return nil, nil
			}
			return t, t
		default:
			b, err := json.Marshal(t)
			if err != nil || string(b) == "null" {
				return nil, nil
			}
			s := string(b)
			return s, s
		}
	default:
		s := rec.GetString(f.Name)
		return s, s
	}
}

func protoFromScan(f fieldInfo, ns sql.NullString) any {
	if !ns.Valid {
		if f.Kind == "bool" {
			return "f"
		}
		if f.Kind == "number" {
			return formatNum(0, f.OnlyInt)
		}
		if f.Kind == "text" && f.NotNull {
			return ""
		}
		return nil
	}
	switch f.Kind {
	case "bool":
		if parseBool(ns.String) {
			return "t"
		}
		return "f"
	case "number":
		n, err := strconv.ParseFloat(ns.String, 64)
		if err != nil {
			return ns.String
		}
		return formatNum(n, f.OnlyInt)
	case "date":
		if ns.String == "" {
			return nil
		}
		return ns.String
	case "json":
		if ns.String == "" || ns.String == "null" {
			return nil
		}
		return ns.String
	default:
		return ns.String
	}
}

func project(fields []fieldInfo, all map[string]any) map[string]any {
	out := make(map[string]any, len(fields))
	for _, f := range fields {
		out[f.Name] = all[f.Name]
	}
	return out
}

func pkValue(fields []fieldInfo, pkName string, row map[string]any) map[string]any {
	v, ok := row[pkName]
	if !ok {
		for _, f := range fields {
			if f.Primary {
				v = row[f.Name]
				break
			}
		}
	}
	return map[string]any{pkName: v}
}

type changeEnc struct {
	op    string
	key   string
	value map[string]any
	old   map[string]any
	skip  bool
}

// encodeChange builds the shape-log operation for a row that moved relative
// to the shape's where clause. replica=default sends partial updates and
// primary-key deletes. replica=full sends the whole row and old_value.
func encodeChange(fields []fieldInfo, pkName, replica string, oldRow, newRow map[string]any, oldIn, newIn bool) changeEnc {
	if !oldIn && !newIn {
		return changeEnc{skip: true}
	}
	key := ""
	if newIn {
		key = stringify(newRow[pkName])
	} else {
		key = stringify(oldRow[pkName])
	}
	full := replica == "full"
	if !oldIn && newIn {
		return changeEnc{op: "insert", key: key, value: project(fields, newRow)}
	}
	if oldIn && !newIn {
		val := pkValue(fields, pkName, oldRow)
		if full {
			val = project(fields, oldRow)
		}
		return changeEnc{op: "delete", key: key, value: val}
	}
	// update inside the shape
	changed := map[string]any{}
	prev := map[string]any{}
	anyChange := false
	for _, f := range fields {
		if sameValue(oldRow[f.Name], newRow[f.Name]) {
			continue
		}
		anyChange = true
		changed[f.Name] = newRow[f.Name]
		prev[f.Name] = oldRow[f.Name]
	}
	if !anyChange {
		return changeEnc{skip: true}
	}
	value := changed
	if full {
		value = project(fields, newRow)
	} else {
		if _, ok := value[pkName]; !ok {
			value[pkName] = newRow[pkName]
		}
	}
	enc := changeEnc{op: "update", key: key, value: value}
	if full {
		enc.old = prev
	}
	return enc
}

func sameValue(a, b any) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	ab, aok := a.(string)
	bb, bok := b.(string)
	if aok && bok {
		return ab == bb
	}
	aj, _ := json.Marshal(a)
	bj, _ := json.Marshal(b)
	return string(aj) == string(bj)
}

func stringify(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	b, _ := json.Marshal(v)
	return string(b)
}
