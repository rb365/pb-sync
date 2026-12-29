package sync

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/pocketbase/pocketbase/tools/types"
)

type embedded struct {
	Page int `json:"page"`
}

type allArgs struct {
	Str   string                `json:"str"`
	Bool  bool                  `json:"bool"`
	Int   int                   `json:"int"`
	I8    int8                  `json:"i8,omitempty"`
	U8    uint8                 `json:"u8,omitempty"`
	Float float64               `json:"float"`
	F32   float32               `json:"f32,omitzero"`
	List  []string              `json:"list"`
	Deep  [][]int               `json:"deep,omitempty"`
	Map   map[string]int        `json:"map"`
	Sub   struct{ Name string } `json:"sub"`
	Ptr   *int                  `json:"ptr"`
	Subs  []struct {
		Tag *string `json:"tag"`
		N   int     `json:"n"`
	} `json:"subs,omitempty"`
	Raw    json.RawMessage `json:"raw,omitempty"`
	Any    any             `json:"any,omitempty"`
	Hidden chan int        `json:"-"`
	embedded
}

const okArgs = `{"str":"s","bool":true,"int":-3,"float":1.5,"list":["a"],"map":{"k":1},"sub":{"Name":"n"},"page":2}`

// with returns okArgs with a key set to a raw value, or removed for "".
func with(t *testing.T, key, val string) json.RawMessage {
	t.Helper()
	m := map[string]json.RawMessage{}
	if err := json.Unmarshal([]byte(okArgs), &m); err != nil {
		t.Fatal(err)
	}
	if val == "" {
		delete(m, key)
	} else {
		m[key] = json.RawMessage(val)
	}
	b, _ := json.Marshal(m)
	return b
}

func TestDecodeArgs(t *testing.T) {
	at := argsType[allArgs]("query", "x")
	for _, tc := range []struct{ key, val, want string }{
		{"extra", `1`, `argument "extra" is not known`},
		{"Str", `"x"`, `argument "Str" is not known`}, // keys are case-sensitive
		{"Hidden", `1`, `argument "Hidden" is not known`},
		{"str", ``, `argument "str" is required`},
		{"bool", ``, `argument "bool" is required`},
		{"list", ``, `argument "list" is required`},
		{"page", ``, `argument "page" is required`},
		{"str", `null`, `argument "str" must not be null`},
		{"list", `null`, `argument "list" must not be null`},
		{"str", `5`, `argument "str" must be a string, not a number`},
		{"bool", `"true"`, `argument "bool" must be a boolean, not a string`},
		{"int", `"1"`, `argument "int" must be an integer, not a string`},
		{"int", `1.5`, `argument "int" must be an integer`},
		{"int", `99999999999999999999`, `argument "int" is out of range`},
		{"i8", `128`, `argument "i8" is out of range`},
		{"u8", `-1`, `argument "u8" is out of range`},
		{"float", `true`, `argument "float" must be a number, not a boolean`},
		{"float", `1e999`, `argument "float" is out of range`},
		{"f32", `1e39`, `argument "f32" is out of range`},
		{"list", `"a"`, `argument "list" must be an array, not a string`},
		{"list", `["a", 1]`, `argument "list[1]" must be a string, not a number`},
		{"list", `[null]`, `argument "list[0]" must not be null`},
		{"deep", `[[1],["x"]]`, `argument "deep[1][0]" must be an integer, not a string`},
		{"map", `[]`, `argument "map" must be an object, not an array`},
		{"map", `{"k":"v"}`, `argument "map.k" must be an integer, not a string`},
		{"sub", `{}`, `argument "sub.Name" is required`},
		{"sub", `{"Name":"n","x":1}`, `argument "sub.x" is not known`},
		{"ptr", `"1"`, `argument "ptr" must be an integer, not a string`},
		{"subs", `[{"n":1},{"tag":"x"}]`, `argument "subs[1].n" is required`},
	} {
		_, err := decodeArgs[allArgs](at, with(t, tc.key, tc.val))
		var e *Error
		if !errors.As(err, &e) || e.Code != "bad_args" || e.Message != tc.want {
			t.Errorf("%s=%s: got %v, want bad_args: %s", tc.key, tc.val, err, tc.want)
		}
	}
	if _, err := decodeArgs[allArgs](at, json.RawMessage(`[1]`)); err == nil || !strings.Contains(err.Error(), "the arguments must be an object, not an array") {
		t.Errorf("array: %v", err)
	}
	if _, err := decodeArgs[allArgs](at, with(t, strings.Repeat("k", 5000), "1")); err == nil || len(err.Error()) > 200 {
		t.Errorf("a long unknown key is echoed in full")
	}

	one := 1
	a, err := decodeArgs[allArgs](at, json.RawMessage(`{ "str":"é\n","bool" : false ,"int": 7 ,"float":2,"list":[ ],"map":{ "a" : 1 },
		"sub":{"Name":""},"page": 9 ,"ptr": 1 ,"raw":{"x": [1]},"any":[true],"subs":[{"n": 2 ,"tag":null}],"i8":null,"u8":255}`))
	if err != nil {
		t.Fatal(err)
	}
	want := allArgs{Str: "é\n", Int: 7, Float: 2, List: []string{}, Map: map[string]int{"a": 1}, Ptr: &one, U8: 255,
		Raw: json.RawMessage(`{"x": [1]}`), Any: []any{true}, embedded: embedded{9}}
	want.Subs = append(want.Subs, struct {
		Tag *string `json:"tag"`
		N   int     `json:"n"`
	}{nil, 2})
	if !reflect.DeepEqual(a, want) {
		t.Fatalf("got %+v\nwant %+v", a, want)
	}

	// missing or null arguments are an empty object
	none := argsType[struct{}]("query", "x")
	for _, raw := range []string{"", "null", "{}"} {
		if _, err := decodeArgs[struct{}](none, json.RawMessage(raw)); err != nil {
			t.Errorf("no arguments, sent as %q: %v", raw, err)
		}
	}
	if _, err := decodeArgs[struct{}](none, json.RawMessage(`{"a":1}`)); err == nil || err.(*Error).Message != `argument "a" is not known` {
		t.Errorf("argument for a function without any: %v", err)
	}
}

type valArgs struct {
	From int `json:"from"`
	To   int `json:"to"`
}

func (a valArgs) Validate() error {
	if a.From > a.To {
		return errors.New("from must not be after to")
	}
	return nil
}

type ptrValArgs struct {
	N int `json:"n"`
}

func (a *ptrValArgs) Validate() error {
	if a.N < 0 {
		return BadRequest("n must not be negative")
	}
	return nil
}

func TestValidate(t *testing.T) {
	at := argsType[valArgs]("query", "x")
	if _, err := decodeArgs[valArgs](at, json.RawMessage(`{"from":2,"to":1}`)); !reflect.DeepEqual(err, badArgs("from must not be after to")) {
		t.Errorf("got %v", err)
	}
	if _, err := decodeArgs[valArgs](at, json.RawMessage(`{"from":1,"to":1}`)); err != nil {
		t.Error(err)
	}
	pt := argsType[ptrValArgs]("query", "x")
	if _, err := decodeArgs[ptrValArgs](pt, json.RawMessage(`{"n":-1}`)); !reflect.DeepEqual(err, badArgs("n must not be negative")) {
		t.Errorf("got %v", err)
	}
}

type recursive struct {
	Next *recursive `json:"next"`
}

type (
	noArgs = struct{}
)

func TestRegistrationPanics(t *testing.T) {
	for what, reg := range map[string]struct {
		fn   func(e *Engine)
		want string
	}{
		"not a struct": {func(e *Engine) { Query(e, "q", func(*QueryCtx, Args) (*Node, error) { return nil, nil }) }, `query "q": the arguments must be a struct`},
		"pointer":      {func(e *Engine) { Query(e, "q", func(*QueryCtx, *noArgs) (*Node, error) { return nil, nil }) }, "must be a struct"},
		"channel": {func(e *Engine) {
			Method(e, "m", func(*MethodCtx, struct{ C chan int }) (int, error) { return 0, nil })
		}, `method "m": arguments: field C: unsupported type chan int`},
		"nested": {func(e *Engine) {
			Method(e, "m", func(*MethodCtx, struct {
				A []struct {
					F func() `json:"f"`
				} `json:"a"`
			}) (int, error) {
				return 0, nil
			})
		}, "field a: field f: unsupported type func()"},
		"time": {func(e *Engine) {
			Method(e, "m", func(*MethodCtx, struct{ T time.Time }) (int, error) { return 0, nil })
		}, "field T: unsupported type time.Time"},
		"bytes": {func(e *Engine) { Method(e, "m", func(*MethodCtx, struct{ B []byte }) (int, error) { return 0, nil }) }, "field B: unsupported type []uint8"},
		"array": {func(e *Engine) { Method(e, "m", func(*MethodCtx, struct{ B [2]int }) (int, error) { return 0, nil }) }, "unsupported type [2]int"},
		"int keys": {func(e *Engine) {
			Method(e, "m", func(*MethodCtx, struct{ M map[int]int }) (int, error) { return 0, nil })
		}, "map keys must be strings"},
		"interface": {func(e *Engine) { Method(e, "m", func(*MethodCtx, struct{ E error }) (int, error) { return 0, nil }) }, "unsupported type error"},
		"recursive": {func(e *Engine) { Method(e, "m", func(*MethodCtx, recursive) (int, error) { return 0, nil }) }, "contains itself"},
		"tag option": {func(e *Engine) {
			Method(e, "m", func(*MethodCtx, struct {
				N int `json:"n,string"`
			}) (int, error) {
				return 0, nil
			})
		}, `unsupported json tag option "string"`},
		"same key": {func(e *Engine) {
			Method(e, "m", func(*MethodCtx, struct {
				A int `json:"X"`
				X int
			}) (int, error) {
				return 0, nil
			})
		}, `two fields have the JSON key "X"`},
		"result": {func(e *Engine) { Method(e, "m", func(*MethodCtx, noArgs) (chan int, error) { return nil, nil }) }, `method "m": result: unsupported type chan int`},
		"state": {func(e *Engine) {
			Presence[chan int](e, "p", func(*QueryCtx, noArgs) (string, int, error) { return "", 0, nil })
		}, `presence "p": state: unsupported type chan int`},
		"info": {func(e *Engine) {
			Presence[int](e, "p", func(*QueryCtx, noArgs) (string, func(), error) { return "", nil, nil })
		}, `presence "p": info: unsupported type func()`},
	} {
		t.Run(what, func(t *testing.T) {
			e := &Engine{queries: map[string]*queryReg{}, methods: map[string]*methodReg{}, presence: &presence{fns: map[string]*presenceReg{}}}
			defer func() {
				if r, _ := recover().(string); !strings.Contains(r, reg.want) {
					t.Errorf("panic %q, want %q", r, reg.want)
				}
			}()
			reg.fn(e)
		})
	}
}

func TestTypeScriptOfArgs(t *testing.T) {
	jt := argsType[allArgs]("query", "x")
	want := `{ str: string; bool: boolean; int: number; i8?: number; u8?: number; float: number; f32?: number; list: Array<string>; ` +
		`deep?: Array<Array<number>>; map: Record<string, number>; sub: { Name: string }; ptr?: number; ` +
		`subs?: Array<{ tag?: string; n: number }>; raw?: unknown; any?: unknown; page: number }`
	if got := jt.ts(false); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	// a state reaches other clients as it was sent, with the nulls the decoder lets through
	st, _ := newJSONType(reflect.TypeFor[struct {
		A string `json:"a"`
		B bool   `json:"b,omitempty"`
		C *int   `json:"c"`
		D []*int `json:"d-e"`
		F struct{}
	}]())
	if got, want := st.ts(true), `{ a: string; b?: boolean | null; c?: number | null; "d-e": Array<number | null>; F: Record<string, never> }`; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}

type result struct {
	embedded
	ID    string             `json:"id"`
	At    time.Time          `json:"at"`
	Date  types.DateTime     `json:"date"`
	List  []int              `json:"list"`
	List2 []int              `json:"list2,omitempty"`
	Map   map[string]*string `json:"map"`
	Ptr   *embedded          `json:"ptr"`
	Ptr2  *embedded          `json:"ptr2,omitempty"`
	Raw   json.RawMessage    `json:"raw"`
	Any   any                `json:"any"`
	Bytes []byte             `json:"bytes"`
	Pair  [2]int             `json:"pair"`
	Keep  embedded           `json:"keep,omitempty"` // omitempty does nothing for a struct
	Zero  embedded           `json:"zero,omitzero"`
	IDs   map[int]bool       `json:"ids"`
}

func TestTypeScriptOfResults(t *testing.T) {
	got, err := tsGoType(reflect.TypeFor[result](), nil)
	want := `{ page: number; id: string; at: string; date: string; list: Array<number> | null; list2?: Array<number>; ` +
		`map: Record<string, string | null> | null; ptr: { page: number } | null; ptr2?: { page: number }; raw: unknown; any: unknown; ` +
		`bytes: string | null; pair: Array<number>; keep: { page: number }; zero?: { page: number }; ids: Record<string, boolean> | null }`
	if err != nil || got != want {
		t.Errorf("%v\ngot  %s\nwant %s", err, got, want)
	}
	// what encoding/json makes of the zero value fits: null and missing fields where the type says so
	b, _ := json.Marshal(result{Raw: json.RawMessage("0")})
	if want := `{"page":0,"id":"","at":"0001-01-01T00:00:00Z","date":"","list":null,"map":null,"ptr":null,"raw":0,"any":null,"bytes":null,"pair":[0,0],"keep":{"page":0},"ids":null}`; string(b) != want {
		t.Errorf("zero value is sent as %s", b)
	}
}
