package store

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/text/collate"
	"golang.org/x/text/language"
)

// Error is a client-visible failure. Status, Type, and Hint are copied onto
// the websocket error op.
type Error struct {
	Status  int
	Type    string
	Message string
	Hint    map[string]any
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	return e.Message
}

func errf(typ, format string, args ...any) *Error {
	return &Error{
		Status:  400,
		Type:    typ,
		Message: fmt.Sprintf(format, args...),
	}
}

// Attr is one row in the attrs table, in the shape Instant's client expects.
type Attr struct {
	ID              string
	AppID           string
	ValueType       string // blob | ref
	Cardinality     string // one | many
	Unique          bool
	Indexed         bool
	Required        bool
	FwdIdent        [3]string
	RevIdent        *[3]string
	CheckedDataType string
	OnDelete        string
	OnDeleteReverse string
	Catalog         string
	CreatedAt       int64
}

func (a Attr) Etype() string { return a.FwdIdent[1] }
func (a Attr) Label() string { return a.FwdIdent[2] }

func (a Attr) RevEtype() string {
	if a.RevIdent == nil {
		return ""
	}
	return a.RevIdent[1]
}

func (a Attr) RevLabel() string {
	if a.RevIdent == nil {
		return ""
	}
	return a.RevIdent[2]
}

// ClientJSON is the attr object carried in init-ok and refresh-ok.
func (a Attr) ClientJSON() map[string]any {
	out := map[string]any{
		"id":               a.ID,
		"value-type":       a.ValueType,
		"cardinality":      a.Cardinality,
		"forward-identity": []any{a.FwdIdent[0], a.FwdIdent[1], a.FwdIdent[2]},
		"unique?":          a.Unique,
		"index?":           a.Indexed,
		"required?":        a.Required,
		"inferred-types":   nil,
		"catalog":          a.Catalog,
	}
	if a.RevIdent != nil {
		out["reverse-identity"] = []any{a.RevIdent[0], a.RevIdent[1], a.RevIdent[2]}
	}
	if a.CheckedDataType != "" {
		out["checked-data-type"] = a.CheckedDataType
	}
	if a.OnDelete != "" {
		out["on-delete"] = a.OnDelete
	}
	if a.OnDeleteReverse != "" {
		out["on-delete-reverse"] = a.OnDeleteReverse
	}
	return out
}

// Triple is one datom. Value is the decoded JSON value; ValueJSON is the
// canonical encoding stored in SQLite.
type Triple struct {
	EntityID  string
	AttrID    string
	Value     any
	ValueJSON string
	CreatedAt int64
}

// TxResult is the outcome of a committed transaction.
type TxResult struct {
	TxID         int64
	Touched      map[string]struct{}
	AttrsChanged bool
}

// Result is a query response. Wire is the join-rows structure the client
// feeds to extractTriples. The client re-runs InstaQL on those triples.
type Result struct {
	Wire    any
	Triples []Triple
	TxID    int64
}

type attrIndex struct {
	list  []Attr
	byID  map[string]Attr
	byFwd map[string]Attr
	byRev map[string]Attr
}

func newAttrIndex(list []Attr) *attrIndex {
	idx := &attrIndex{
		byID:  map[string]Attr{},
		byFwd: map[string]Attr{},
		byRev: map[string]Attr{},
	}
	for _, a := range list {
		idx.put(a)
	}
	return idx
}

func (idx *attrIndex) put(a Attr) {
	if prev, ok := idx.byID[a.ID]; ok {
		delete(idx.byFwd, fwdKey(prev))
		if prev.RevIdent != nil {
			delete(idx.byRev, revKey(prev))
		}
		for i := range idx.list {
			if idx.list[i].ID == a.ID {
				idx.list[i] = a
				break
			}
		}
	} else {
		idx.list = append(idx.list, a)
	}
	idx.byID[a.ID] = a
	idx.byFwd[fwdKey(a)] = a
	if a.RevIdent != nil {
		idx.byRev[revKey(a)] = a
	}
}

func (idx *attrIndex) remove(id string) {
	prev, ok := idx.byID[id]
	if !ok {
		return
	}
	delete(idx.byID, id)
	delete(idx.byFwd, fwdKey(prev))
	if prev.RevIdent != nil {
		delete(idx.byRev, revKey(prev))
	}
	out := idx.list[:0]
	for _, a := range idx.list {
		if a.ID != id {
			out = append(out, a)
		}
	}
	idx.list = out
}

func fwdKey(a Attr) string { return attrKey(a.Etype(), a.Label()) }
func revKey(a Attr) string { return attrKey(a.RevEtype(), a.RevLabel()) }

func attrKey(etype, label string) string { return etype + "\x00" + label }

// field finds a forward label first, then a reverse label.
func (idx *attrIndex) field(etype, label string) (Attr, bool, bool) {
	if a, ok := idx.byFwd[attrKey(etype, label)]; ok {
		return a, true, true
	}
	if a, ok := idx.byRev[attrKey(etype, label)]; ok {
		return a, false, true
	}
	return Attr{}, false, false
}

// link finds a ref attr by forward or reverse label.
func (idx *attrIndex) link(etype, label string) (Attr, bool, string, bool) {
	if a, ok := idx.byFwd[attrKey(etype, label)]; ok && a.ValueType == "ref" {
		return a, true, a.RevEtype(), true
	}
	if a, ok := idx.byRev[attrKey(etype, label)]; ok && a.ValueType == "ref" {
		return a, false, a.Etype(), true
	}
	return Attr{}, false, "", false
}

func (idx *attrIndex) idAttr(etype string) (Attr, bool) {
	a, ok := idx.byFwd[attrKey(etype, "id")]
	if !ok || a.ValueType != "blob" {
		return Attr{}, false
	}
	return a, true
}

// EncodeValue canonicalizes a JSON value for storage. Whole numbers are
// stored as integers so unique indexes and equality agree with the client.
func EncodeValue(v any) (string, any, error) {
	norm, err := normalize(v)
	if err != nil {
		return "", nil, err
	}
	b, err := marshalCanonical(norm)
	if err != nil {
		return "", nil, err
	}
	return string(b), norm, nil
}

func normalize(v any) (any, error) {
	switch t := v.(type) {
	case nil:
		return nil, nil
	case json.Number:
		if !strings.ContainsAny(t.String(), ".eE") {
			if i, err := t.Int64(); err == nil {
				return i, nil
			}
		}
		f, err := t.Float64()
		if err != nil {
			return nil, err
		}
		if whole, ok := floatToInt(f); ok {
			return whole, nil
		}
		return f, nil
	case float64:
		if whole, ok := floatToInt(t); ok {
			return whole, nil
		}
		return t, nil
	case float32:
		return normalize(float64(t))
	case int:
		return int64(t), nil
	case int64:
		return t, nil
	case int32:
		return int64(t), nil
	case uint64:
		if t > math.MaxInt64 {
			return float64(t), nil
		}
		return int64(t), nil
	case json.RawMessage:
		return decodeNormalized(t)
	case string, bool:
		return t, nil
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			n, err := normalize(val)
			if err != nil {
				return nil, err
			}
			out[k] = n
		}
		return out, nil
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			n, err := normalize(val)
			if err != nil {
				return nil, err
			}
			out[i] = n
		}
		return out, nil
	default:
		// Fall back through JSON so structs from callers still store.
		b, err := json.Marshal(t)
		if err != nil {
			return nil, err
		}
		return decodeNormalized(b)
	}
}

func floatToInt(f float64) (int64, bool) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return 0, false
	}
	if f != math.Trunc(f) {
		return 0, false
	}
	if f < math.MinInt64 || f > math.MaxInt64 {
		return 0, false
	}
	return int64(f), true
}

func decodeNormalized(raw []byte) (any, error) {
	if len(bytes.TrimSpace(raw)) == 0 || string(raw) == "null" {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, err
	}
	return normalize(v)
}

func marshalCanonical(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

// DecodeStored turns a canonical value_json back into a Go value.
func DecodeStored(s string) (any, error) {
	return decodeNormalized([]byte(s))
}

func valuesEqual(a, b any) bool {
	ab, _, errA := EncodeValue(a)
	bb, _, errB := EncodeValue(b)
	if errA != nil || errB != nil {
		return false
	}
	return ab == bb
}

var (
	collMu sync.Mutex
	coll   = collate.New(language.English)
)

func compareStrings(a, b string, order bool) int {
	if !order {
		return strings.Compare(a, b)
	}
	collMu.Lock()
	defer collMu.Unlock()
	return coll.CompareString(a, b)
}

func asFloat(v any) (float64, bool) {
	switch t := v.(type) {
	case int64:
		return float64(t), true
	case int:
		return float64(t), true
	case float64:
		if math.IsNaN(t) || math.IsInf(t, 0) {
			return 0, false
		}
		return t, true
	case json.Number:
		f, err := t.Float64()
		if err != nil {
			return 0, false
		}
		return f, true
	case string:
		f, err := strconv.ParseFloat(t, 64)
		if err != nil {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

const schemaSQL = `
CREATE TABLE IF NOT EXISTS apps (
  id TEXT PRIMARY KEY,
  title TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS app_users (
  id TEXT PRIMARY KEY,
  app_id TEXT NOT NULL,
  refresh_token TEXT NOT NULL UNIQUE,
  email TEXT,
  type TEXT NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_users_app ON app_users(app_id);
CREATE TABLE IF NOT EXISTS attrs (
  id TEXT PRIMARY KEY,
  app_id TEXT NOT NULL,
  value_type TEXT NOT NULL,
  cardinality TEXT NOT NULL,
  is_unique INTEGER NOT NULL DEFAULT 0,
  is_indexed INTEGER NOT NULL DEFAULT 0,
  is_required INTEGER NOT NULL DEFAULT 0,
  forward_ident TEXT NOT NULL,
  etype TEXT NOT NULL,
  label TEXT NOT NULL,
  reverse_ident TEXT,
  reverse_etype TEXT,
  reverse_label TEXT,
  checked_data_type TEXT,
  on_delete TEXT,
  on_delete_reverse TEXT,
  catalog TEXT NOT NULL DEFAULT 'user',
  created_at INTEGER NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_attrs_fwd ON attrs(app_id, etype, label);
CREATE INDEX IF NOT EXISTS idx_attrs_rev ON attrs(app_id, reverse_etype, reverse_label);
CREATE TABLE IF NOT EXISTS triples (
  app_id TEXT NOT NULL,
  entity_id TEXT NOT NULL,
  attr_id TEXT NOT NULL,
  value_json TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  PRIMARY KEY (app_id, entity_id, attr_id, value_json)
);
CREATE INDEX IF NOT EXISTS idx_triples_ae ON triples(app_id, attr_id, entity_id);
CREATE INDEX IF NOT EXISTS idx_triples_av ON triples(app_id, attr_id, value_json);
CREATE INDEX IF NOT EXISTS idx_triples_vae ON triples(app_id, value_json, attr_id, entity_id);
CREATE TABLE IF NOT EXISTS tx_log (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  app_id TEXT NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tx_app ON tx_log(app_id);
`
