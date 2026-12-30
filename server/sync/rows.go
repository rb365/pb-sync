package sync

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
)

// row is a row as rendered by tableInfo.jsonExpr: field -> raw JSON value.
// Raw values are compared and hashed byte for byte; both read paths (change
// log and query) render them with the same SQL expression.
type row map[string]json.RawMessage

func parseRow(s string) (row, error) {
	if s == "" {
		return nil, nil
	}
	b := []byte(s) // the values are parts of this one copy
	if r, ok := splitObject(b); ok {
		return r, nil
	}
	r := row{}
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, err
	}
	return r, nil
}

// splitObject finds the members of an object as SQLite's json_object writes
// it: valid JSON without white space. It does not check the values, only finds
// where they end. ok is false for anything it does not expect.
func splitObject(b []byte) (r row, ok bool) {
	if len(b) < 2 || b[0] != '{' || b[len(b)-1] != '}' {
		return nil, false
	}
	r = make(row, 8)
	if len(b) == 2 {
		return r, true
	}
	for i := 1; ; i++ {
		if b[i] != '"' {
			return nil, false
		}
		k := i + 1
		for i = k; i < len(b) && b[i] != '"'; i++ {
			if b[i] == '\\' {
				return nil, false
			}
		}
		if i+2 >= len(b) || b[i+1] != ':' {
			return nil, false
		}
		name := string(b[k:i])
		v := i + 2
		if i = valueEnd(b, v); i <= v || i >= len(b) {
			return nil, false
		}
		r[name] = b[v:i:i]
		switch b[i] {
		case '}':
			return r, i == len(b)-1
		case ',':
		default:
			return nil, false
		}
	}
}

// valueEnd returns the index after the JSON value that starts at i.
func valueEnd(b []byte, i int) int {
	depth := 0
	for ; i < len(b); i++ {
		switch b[i] {
		case '"':
			for i++; i < len(b) && b[i] != '"'; i++ {
				if b[i] == '\\' {
					i++
				}
			}
		case '{', '[':
			depth++
		case '}', ']':
			if depth == 0 {
				return i
			}
			depth--
		case ',':
			if depth == 0 {
				return i
			}
		}
	}
	return i
}

// plainStr returns the contents of a JSON string without escapes; ok is false for any other value.
func plainStr(raw []byte) (s []byte, ok bool) {
	if len(raw) < 2 || raw[0] != '"' || bytes.IndexByte(raw, '\\') >= 0 {
		return nil, false
	}
	return raw[1 : len(raw)-1], true
}

// str returns the value of a text field ("" when missing or not a string).
func (r row) str(f string) string { return jsonStr(r[f]) }

func jsonStr(raw json.RawMessage) string {
	if s, ok := plainStr(raw); ok {
		return string(s)
	}
	var s string
	if len(raw) > 0 && raw[0] == '"' {
		_ = json.Unmarshal(raw, &s)
	}
	return s
}

// project renders the fields a level sends as a JSON object; its hash is the
// row's hash in the subscription state.
func (l *level) project(r row) ([]byte, uint64) {
	n := 2
	for i, f := range l.send {
		n += len(l.keys[i]) + max(len(r[f]), 4)
	}
	b := append(make([]byte, 0, n), '{')
	for i, f := range l.send {
		b = append(b, l.keys[i]...)
		if v, ok := r[f]; ok {
			b = append(b, v...)
		} else {
			b = append(b, "null"...)
		}
	}
	b = append(b, '}')
	h := uint64(14695981039346656037) // FNV-1a
	for _, c := range b {
		h = (h ^ uint64(c)) * 1099511628211
	}
	return b, h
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
	if w, ok := want.(string); ok {
		if s, ok := plainStr(raw); ok {
			return string(s) == w
		}
	}
	if w, ok := want.(bool); ok && len(raw) > 0 && (raw[0] == 't' || raw[0] == 'f') {
		return w == (raw[0] == 't')
	}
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
		return sortKey{class: 2, str: jsonStr(raw)}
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
	plain := true
	for i := 0; i < len(s); i++ {
		if c := s[i]; c < ' ' || c > '~' || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			plain = false
			break
		}
	}
	if plain {
		return `"` + s + `"`
	}
	b, _ := json.Marshal(s)
	return string(b)
}

// callMarker is the content of the '_call' log entry of a call: whom to tell, and what.
func callMarker(conn uint64, result []byte) string {
	return `{"conn":` + strconv.FormatUint(conn, 10) + `,"result":` + string(result) + `}`
}

func parseMarker(s string) (conn uint64, result string, ok bool) {
	s, ok1 := strings.CutPrefix(s, `{"conn":`)
	n, result, ok2 := strings.Cut(s, `,"result":`)
	conn, err := strconv.ParseUint(n, 10, 64)
	if !ok1 || !ok2 || err != nil || !strings.HasSuffix(result, "}") {
		return 0, "", false
	}
	return conn, result[:len(result)-1], true
}
