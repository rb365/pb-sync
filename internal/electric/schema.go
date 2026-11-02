package electric

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/pocketbase/pocketbase/core"
)

// fieldInfo is the subset of a PocketBase field the shape protocol needs.
// PGType is what we put in the electric-schema header. Values are still
// strings (or null), which is what @electric-sql/client's parser expects.
type fieldInfo struct {
	Name    string `json:"name"`
	Kind    string `json:"kind"`
	PGType  string `json:"pg"`
	NotNull bool   `json:"not_null,omitempty"`
	OnlyInt bool   `json:"only_int,omitempty"`
	Primary bool   `json:"primary,omitempty"`
}

func inspectCollection(col *core.Collection) (all []fieldInfo, pk string, hash string) {
	for _, field := range col.Fields {
		if field.GetHidden() {
			continue
		}
		info := classifyField(field)
		all = append(all, info)
		if info.Primary {
			pk = info.Name
		}
	}
	if pk == "" {
		pk = "id"
	}
	sum, _ := json.Marshal(all)
	digest := sha256.Sum256(sum)
	return all, pk, hex.EncodeToString(digest[:])
}

func classifyField(field core.Field) fieldInfo {
	info := fieldInfo{Name: field.GetName(), Kind: "text", PGType: "text"}
	switch f := field.(type) {
	case *core.BoolField:
		info.Kind = "bool"
		info.PGType = "bool"
		info.NotNull = true
	case *core.NumberField:
		info.Kind = "number"
		info.OnlyInt = f.OnlyInt
		info.NotNull = true
		if f.OnlyInt {
			info.PGType = "int8"
		} else {
			info.PGType = "float8"
		}
	case *core.DateField:
		info.Kind = "date"
		info.PGType = "timestamptz"
		info.NotNull = f.Required
	case *core.AutodateField:
		info.Kind = "date"
		info.PGType = "timestamptz"
		info.NotNull = true
	case *core.JSONField:
		info.Kind = "json"
		info.PGType = "jsonb"
	case *core.RelationField:
		info.NotNull = f.Required
		if f.IsMultiple() {
			info.Kind = "json"
			info.PGType = "jsonb"
		}
	case *core.SelectField:
		info.NotNull = f.Required
		if f.IsMultiple() {
			info.Kind = "json"
			info.PGType = "jsonb"
		}
	case *core.TextField:
		info.NotNull = f.Required || f.PrimaryKey
		info.Primary = f.PrimaryKey
	default:
		// email, url, editor, file: plain text
	}
	return info
}

func selectFields(all []fieldInfo, columns []string) ([]fieldInfo, error) {
	if len(columns) == 0 {
		return all, nil
	}
	byName := make(map[string]fieldInfo, len(all))
	var pk string
	for _, f := range all {
		byName[f.Name] = f
		if f.Primary {
			pk = f.Name
		}
	}
	if pk == "" {
		pk = "id"
	}
	seen := map[string]bool{}
	out := make([]fieldInfo, 0, len(columns))
	hasPK := false
	for _, name := range columns {
		if seen[name] {
			return nil, fmt.Errorf("duplicate column %q", name)
		}
		seen[name] = true
		f, ok := byName[name]
		if !ok {
			return nil, fmt.Errorf("unknown column %q", name)
		}
		if f.Primary || name == pk {
			hasPK = true
		}
		out = append(out, f)
	}
	if !hasPK {
		return nil, fmt.Errorf("columns must include the primary key %q", pk)
	}
	return out, nil
}

func schemaJSON(fields []fieldInfo) string {
	obj := make(map[string]schemaCol, len(fields))
	for _, f := range fields {
		col := schemaCol{Type: f.PGType}
		if f.NotNull {
			col.NotNull = true
		}
		obj[f.Name] = col
	}
	b, _ := json.Marshal(obj)
	return string(b)
}

type schemaCol struct {
	Type    string `json:"type"`
	NotNull bool   `json:"not_null,omitempty"`
}

func knownColumns(all []fieldInfo) map[string]bool {
	m := make(map[string]bool, len(all))
	for _, f := range all {
		m[f.Name] = true
	}
	return m
}

func ParseColumns(raw string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	var cols []string
	var b strings.Builder
	inQuote := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if inQuote {
			if c == '"' {
				if i+1 < len(raw) && raw[i+1] == '"' {
					b.WriteByte('"')
					i++
					continue
				}
				inQuote = false
				continue
			}
			b.WriteByte(c)
			continue
		}
		switch c {
		case '"':
			inQuote = true
		case ',':
			name := strings.TrimSpace(b.String())
			b.Reset()
			if name == "" {
				return nil, fmt.Errorf("empty column name")
			}
			cols = append(cols, name)
		case ' ', '\t', '\n', '\r':
			if b.Len() > 0 {
				b.WriteByte(c)
			}
		default:
			b.WriteByte(c)
		}
	}
	if inQuote {
		return nil, fmt.Errorf("unterminated quoted column")
	}
	name := strings.TrimSpace(b.String())
	if name == "" {
		return nil, fmt.Errorf("empty column name")
	}
	cols = append(cols, name)
	return cols, nil
}

func formatNum(n float64, onlyInt bool) string {
	if math.IsNaN(n) || math.IsInf(n, 0) {
		return "0"
	}
	if onlyInt || (n == math.Trunc(n) && math.Abs(n) < 1e15) {
		return strconv.FormatInt(int64(n), 10)
	}
	return strconv.FormatFloat(n, 'f', -1, 64)
}

func parseBool(s string) bool {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "1", "t", "true":
		return true
	default:
		return false
	}
}
