package sync

import (
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// jsonType is a Go type that arrives as JSON from a client: the arguments of a
// typed query, method or presence, or a presence state. It is built from the
// Go type at registration, which is also when an unsupported type panics. The
// decoder is stricter than encoding/json (exact key case, no unknown keys, no
// missing or null values) and names the field in every error.
type jsonType struct {
	kind   jsonKind
	t      reflect.Type
	elem   *jsonType // of a pointer, slice or map
	fields []jsonField
}

type jsonKind int

const (
	kString jsonKind = iota
	kBool
	kInt
	kUint
	kFloat
	kAny // interface{}
	kRaw // json.RawMessage
	kPtr
	kSlice
	kMap
	kStruct
)

type jsonField struct {
	name     string
	index    []int // for reflect.Value.FieldByIndex: more than one step in an embedded struct
	typ      *jsonType
	optional bool
}

var (
	rawMessageType  = reflect.TypeFor[json.RawMessage]()
	unmarshalerType = reflect.TypeFor[json.Unmarshaler]()
	textUnmarshaler = reflect.TypeFor[encoding.TextUnmarshaler]()
)

// newJSONType describes t; the error names the part that is not supported.
func newJSONType(t reflect.Type) (*jsonType, error) { return buildJSONType(t, nil) }

func buildJSONType(t reflect.Type, outer []reflect.Type) (*jsonType, error) {
	if t == rawMessageType {
		return &jsonType{kind: kRaw, t: t}, nil
	}
	if slices.Contains(outer, t) {
		return nil, fmt.Errorf("%s contains itself; use json.RawMessage or any for the nested part", t)
	}
	if t.Kind() != reflect.Pointer { // a pointer has the methods of its element, which is checked below
		if pt := reflect.PointerTo(t); pt.Implements(unmarshalerType) || pt.Implements(textUnmarshaler) {
			return nil, fmt.Errorf("unsupported type %s: it decodes itself", t)
		}
	}
	outer = append(slices.Clone(outer), t)
	jt := &jsonType{t: t}
	var err error
	switch t.Kind() {
	case reflect.String:
		jt.kind = kString
	case reflect.Bool:
		jt.kind = kBool
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		jt.kind = kInt
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		jt.kind = kUint
	case reflect.Float32, reflect.Float64:
		jt.kind = kFloat
	case reflect.Interface:
		if t.NumMethod() > 0 {
			return nil, fmt.Errorf("unsupported type %s", t)
		}
		jt.kind = kAny
	case reflect.Pointer:
		jt.kind = kPtr
		jt.elem, err = buildJSONType(t.Elem(), outer)
	case reflect.Slice:
		if t.Elem().Kind() == reflect.Uint8 {
			return nil, fmt.Errorf("unsupported type %s: use string (base64) or another integer type", t)
		}
		jt.kind = kSlice
		jt.elem, err = buildJSONType(t.Elem(), outer)
	case reflect.Map:
		if k := t.Key(); k.Kind() != reflect.String || reflect.PointerTo(k).Implements(textUnmarshaler) {
			return nil, fmt.Errorf("unsupported type %s: map keys must be strings", t)
		}
		jt.kind = kMap
		jt.elem, err = buildJSONType(t.Elem(), outer)
	case reflect.Struct:
		jt.kind = kStruct
		var fs []goField
		if fs, err = structFields(t); err != nil {
			return nil, err
		}
		for _, f := range fs {
			ft, err := buildJSONType(f.typ, outer)
			if err != nil {
				return nil, fmt.Errorf("field %s: %w", f.name, err)
			}
			jt.fields = append(jt.fields, jsonField{f.name, f.index, ft,
				f.omitempty || f.omitzero || f.typ.Kind() == reflect.Pointer})
		}
	default:
		return nil, fmt.Errorf("unsupported type %s", t)
	}
	if err != nil {
		return nil, err
	}
	return jt, nil
}

// goField is a field of a Go struct as encoding/json sees it.
type goField struct {
	name                string // JSON key
	index               []int
	typ                 reflect.Type
	omitempty, omitzero bool
}

// structFields lists a struct's JSON fields in declared order, those of
// embedded structs in place. What encoding/json resolves by rules nobody
// remembers (two fields with one key, embedded pointers, ",string") is an error.
func structFields(t reflect.Type) ([]goField, error) {
	var out []goField
	seen := map[string]bool{}
	var walk func(t reflect.Type, index []int) error
	walk = func(t reflect.Type, index []int) error {
		for i := range t.NumField() {
			f := t.Field(i)
			tag := f.Tag.Get("json")
			if tag == "-" {
				continue
			}
			name, opts, _ := strings.Cut(tag, ",")
			at := append(slices.Clone(index), i)
			if f.Anonymous && name == "" {
				if f.Type.Kind() != reflect.Struct {
					return fmt.Errorf("embedded field %s: only a plain struct can be embedded", f.Name)
				}
				if err := walk(f.Type, at); err != nil {
					return err
				}
				continue
			}
			if !f.IsExported() {
				continue
			}
			if name == "" {
				name = f.Name
			}
			if seen[name] {
				return fmt.Errorf("field %s: two fields have the JSON key %q", f.Name, name)
			}
			seen[name] = true
			g := goField{name: name, index: at, typ: f.Type}
			for _, o := range strings.Split(opts, ",") {
				switch o {
				case "":
				case "omitempty":
					g.omitempty = true
				case "omitzero":
					g.omitzero = true
				default:
					return fmt.Errorf("field %s: unsupported json tag option %q", f.Name, o)
				}
			}
			out = append(out, g)
		}
		return nil
	}
	return out, walk(t, nil)
}

// decodeError is a value that does not fit its type.
type decodeError struct {
	path string // "items[2].name"; "" for the value as a whole
	msg  string
}

func (e *decodeError) Error() string { return e.msg }

// describe renders the error for the client; what is "argument" or "state".
func (e *decodeError) describe(what, whole string) string {
	if e.path == "" {
		return whole + " " + e.msg
	}
	p := e.path
	if len(p) > 100 { // a key the client made up
		p = strings.ToValidUTF8(p[:100], "") + "..."
	}
	return what + " " + jq(p) + " " + e.msg
}

func isNull(raw []byte) bool { return len(raw) == 0 || string(raw) == "null" }

// decode parses raw into v, a settable value of jt's type. At the top level a
// missing or null value counts as {} for a struct.
func (jt *jsonType) decode(raw json.RawMessage, v reflect.Value) error {
	if jt.kind == kStruct && isNull(raw) {
		raw = json.RawMessage("{}")
	}
	if len(raw) == 0 {
		raw = json.RawMessage("null")
	}
	return jt.decodeAt(raw, v, "")
}

func (jt *jsonType) decodeAt(raw json.RawMessage, v reflect.Value, path string) error {
	fail := func(msg string) error { return &decodeError{path, msg} }
	want := func(kind string) error { return fail("must be " + kind + ", not " + jsonKindOf(raw)) }
	switch jt.kind {
	case kAny, kRaw:
		// null is a value of these types; whether a field may be null is decided by the caller
		if err := json.Unmarshal(raw, v.Addr().Interface()); err != nil {
			return fail(err.Error())
		}
		return nil
	case kPtr:
		if isNull(raw) {
			v.SetZero()
			return nil
		}
		p := reflect.New(jt.t.Elem())
		if err := jt.elem.decodeAt(raw, p.Elem(), path); err != nil {
			return err
		}
		v.Set(p.Convert(jt.t))
		return nil
	}
	if isNull(raw) {
		return fail("must not be null")
	}
	c := raw[0]
	number := c == '-' || c >= '0' && c <= '9'
	switch jt.kind {
	case kString:
		if c != '"' {
			return want("a string")
		}
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return fail(err.Error())
		}
		v.SetString(s)
	case kBool:
		if c != 't' && c != 'f' {
			return want("a boolean")
		}
		v.SetBool(c == 't')
	case kInt, kUint:
		if !number {
			return want("an integer")
		}
		var err error
		if jt.kind == kInt {
			var n int64
			n, err = strconv.ParseInt(string(raw), 10, jt.t.Bits())
			v.SetInt(n)
		} else {
			var n uint64
			n, err = strconv.ParseUint(string(raw), 10, jt.t.Bits())
			v.SetUint(n)
		}
		switch {
		case errors.Is(err, strconv.ErrRange) || err != nil && jt.kind == kUint && c == '-':
			return fail("is out of range")
		case err != nil:
			return fail("must be an integer")
		}
	case kFloat:
		if !number {
			return want("a number")
		}
		f, err := strconv.ParseFloat(string(raw), jt.t.Bits())
		if err != nil {
			return fail("is out of range")
		}
		v.SetFloat(f)
	case kSlice:
		if c != '[' {
			return want("an array")
		}
		var items []json.RawMessage
		if err := json.Unmarshal(raw, &items); err != nil {
			return fail(err.Error())
		}
		s := reflect.MakeSlice(jt.t, len(items), len(items))
		for i, it := range items {
			if err := jt.elem.decodeAt(it, s.Index(i), path+"["+strconv.Itoa(i)+"]"); err != nil {
				return err
			}
		}
		v.Set(s)
	case kMap, kStruct:
		if c != '{' {
			return want("an object")
		}
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(raw, &obj); err != nil {
			return fail(err.Error())
		}
		if jt.kind == kMap {
			return jt.decodeMap(obj, v, path)
		}
		return jt.decodeStruct(obj, v, path)
	}
	return nil
}

func (jt *jsonType) decodeMap(obj map[string]json.RawMessage, v reflect.Value, path string) error {
	m := reflect.MakeMapWithSize(jt.t, len(obj))
	for _, k := range sortedKeys(obj) {
		e := reflect.New(jt.t.Elem()).Elem()
		if err := jt.elem.decodeAt(obj[k], e, joinPath(path, k)); err != nil {
			return err
		}
		m.SetMapIndex(reflect.ValueOf(k).Convert(jt.t.Key()), e)
	}
	v.Set(m)
	return nil
}

func (jt *jsonType) decodeStruct(obj map[string]json.RawMessage, v reflect.Value, path string) error {
	known := 0
	for _, f := range jt.fields {
		if _, ok := obj[f.name]; ok {
			known++
		}
	}
	if known < len(obj) { // before "is required", which a misspelled key would cause as well
		for _, k := range sortedKeys(obj) {
			if !slices.ContainsFunc(jt.fields, func(f jsonField) bool { return f.name == k }) {
				return &decodeError{joinPath(path, k), "is not known"}
			}
		}
	}
	for _, f := range jt.fields {
		raw, ok := obj[f.name]
		if f.optional && (!ok || isNull(raw)) {
			continue
		}
		p := joinPath(path, f.name)
		if !ok {
			return &decodeError{p, "is required"}
		}
		if isNull(raw) {
			return &decodeError{p, "must not be null"}
		}
		if err := f.typ.decodeAt(raw, v.FieldByIndex(f.index), p); err != nil {
			return err
		}
	}
	return nil
}

func joinPath(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

func sortedKeys[V any](m map[string]V) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

func jsonKindOf(raw []byte) string {
	switch raw[0] {
	case '"':
		return "a string"
	case 't', 'f':
		return "a boolean"
	case '{':
		return "an object"
	case '[':
		return "an array"
	case 'n':
		return "null"
	}
	return "a number"
}

// placeholderText is a non-empty string in the form of a record id.
const placeholderText = "placeholder0000"

// placeholders chooses the values the describe mode (describe.go) calls a query with.
type placeholders struct {
	bools  bool // value of every boolean
	absent bool // leave optional fields out
}

// fill sets v to the placeholder value of its type.
func (jt *jsonType) fill(v reflect.Value, p placeholders) {
	switch jt.kind {
	case kString:
		v.SetString(placeholderText)
	case kBool:
		v.SetBool(p.bools)
	case kInt:
		v.SetInt(1)
	case kUint:
		v.SetUint(1)
	case kFloat:
		v.SetFloat(1)
	case kAny:
		v.Set(reflect.ValueOf(placeholderText))
	case kRaw:
		v.SetBytes([]byte(jq(placeholderText)))
	case kPtr:
		v.Set(reflect.New(jt.t.Elem()).Convert(jt.t))
		jt.elem.fill(v.Elem(), p)
	case kSlice:
		v.Set(reflect.MakeSlice(jt.t, 1, 1))
		jt.elem.fill(v.Index(0), p)
	case kMap:
		e := reflect.New(jt.t.Elem()).Elem()
		jt.elem.fill(e, p)
		v.Set(reflect.MakeMap(jt.t))
		v.SetMapIndex(reflect.ValueOf(placeholderText).Convert(jt.t.Key()), e)
	case kStruct:
		for _, f := range jt.fields {
			if !(p.absent && f.optional) {
				f.typ.fill(v.FieldByIndex(f.index), p)
			}
		}
	}
}

// has reports whether the type contains a part for which ok is true.
func (jt *jsonType) has(ok func(jt *jsonType, optional bool) bool) bool {
	if ok(jt, false) || jt.elem != nil && jt.elem.has(ok) {
		return true
	}
	for _, f := range jt.fields {
		if ok(f.typ, f.optional) || f.typ.has(ok) {
			return true
		}
	}
	return false
}
