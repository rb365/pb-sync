package sync

import (
	"bytes"
	"encoding/json"
	"hash/fnv"
	"strconv"
)

// row is a row as rendered by tableInfo.jsonExpr: field -> raw JSON value.
// Raw values are compared and hashed byte for byte; both read paths (change
// log and query) render them with the same SQL expression.
type row map[string]json.RawMessage

func parseRow(s []byte) (row, error) {
	if len(s) == 0 {
		return nil, nil
	}
	r := row{}
	if err := json.Unmarshal(s, &r); err != nil {
		return nil, err
	}
	return r, nil
}

// str returns the value of a text field ("" when missing or not a string).
func (r row) str(f string) string {
	var s string
	if raw, ok := r[f]; ok && len(raw) > 0 && raw[0] == '"' {
		_ = json.Unmarshal(raw, &s)
	}
	return s
}

// project renders the fields a level sends as a JSON object; its hash is the
// row's hash in the subscription state.
func (l *level) project(r row) ([]byte, uint64) {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, f := range l.send {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(jq(f))
		b.WriteByte(':')
		if v, ok := r[f]; ok {
			b.Write(v)
		} else {
			b.WriteString("null")
		}
	}
	b.WriteByte('}')
	h := fnv.New64a()
	h.Write(b.Bytes())
	return b.Bytes(), h.Sum64()
}

// matches evaluates the level's where conditions on a row.
func (l *level) matches(r row) bool {
	for _, c := range l.where {
		eq := valueEq(r[c.Field], c.Value)
		if eq != (c.Op == "=") {
			return false
		}
	}
	return true
}

func valueEq(raw json.RawMessage, want any) bool {
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return false
	}
	switch w := want.(type) {
	case string:
		s, ok := v.(string)
		return ok && s == w
	case bool:
		b, ok := v.(bool)
		return ok && b == w
	case int:
		f, ok := v.(float64)
		return ok && f == float64(w)
	case int64:
		f, ok := v.(float64)
		return ok && f == float64(w)
	case float64:
		f, ok := v.(float64)
		return ok && f == w
	}
	return false
}

// sqlValue converts a where constant to the value stored in the column.
func sqlValue(v any) any {
	if b, ok := v.(bool); ok {
		if b {
			return 1
		}
		return 0
	}
	return v
}

// sortKey mirrors SQLite's ordering of the column: NULL < numbers < text.
// Booleans are stored as 0/1 and compare as numbers.
type sortKey struct {
	class int // 0 null, 1 number, 2 text
	num   float64
	str   string
}

func keyOf(raw json.RawMessage) sortKey {
	if len(raw) == 0 {
		return sortKey{}
	}
	switch raw[0] {
	case '"':
		var s string
		_ = json.Unmarshal(raw, &s)
		return sortKey{class: 2, str: s}
	case 't':
		return sortKey{class: 1, num: 1}
	case 'f':
		return sortKey{class: 1, num: 0}
	case 'n':
		return sortKey{}
	}
	f, err := strconv.ParseFloat(string(raw), 64)
	if err != nil {
		return sortKey{class: 2, str: string(raw)}
	}
	return sortKey{class: 1, num: f}
}

func (a sortKey) cmp(b sortKey) int {
	switch {
	case a.class != b.class:
		return a.class - b.class
	case a.class == 1 && a.num < b.num:
		return -1
	case a.class == 1 && a.num > b.num:
		return 1
	case a.class == 2 && a.str < b.str:
		return -1
	case a.class == 2 && a.str > b.str:
		return 1
	}
	return 0
}

// sortKeyOf returns the level's sort key for a row (zero when unordered).
func (l *level) sortKeyOf(r row) sortKey {
	if l.order == "" {
		return sortKey{}
	}
	return keyOf(r[l.order])
}

// before reports whether (ka, a) sorts before (kb, b): by (order field, id),
// both in the level's direction. SQL uses ORDER BY field, id in the same direction.
func (l *level) before(ka sortKey, a string, kb sortKey, b string) bool {
	c := ka.cmp(kb)
	if c == 0 {
		c = cmpStr(a, b)
	}
	if l.desc {
		return c > 0
	}
	return c < 0
}

func cmpStr(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// jq quotes a string as JSON.
func jq(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}
