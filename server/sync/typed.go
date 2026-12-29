package sync

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
)

// Typed registration: the functions Query, Method and Presence register like
// the Engine methods of the same names, but take a Go struct for the
// arguments. Arguments that do not fit it are refused with code bad_args
// before the function runs, and Engine.TypeScript describes the types to clients.
//
// The JSON keys of an argument struct come from its json tags. A field is
// optional if it is a pointer or its tag has omitempty (or omitzero); a missing
// or null optional field keeps its zero value. If the struct has a method
// Validate() error, it runs after decoding.

// queryReg is a registered query. run gets the arguments as received.
type queryReg struct {
	run      func(c *QueryCtx, raw json.RawMessage) (*Node, error)
	describe func(c *QueryCtx, p placeholders) (*Node, error)
	args     *jsonType // nil: untyped
	shapes   []*Node   // declared with QueryHandle.Shape
}

// methodReg is a registered method. bind checks the arguments and returns the
// call to make in the transaction.
type methodReg struct {
	bind   func(raw json.RawMessage) (boundMethod, error)
	args   *jsonType // nil: untyped
	result string    // TypeScript type
}

type boundMethod func(c *MethodCtx) (any, error)

// presenceReg is a registered presence.
type presenceReg struct {
	run   func(c *QueryCtx, raw json.RawMessage) (*Room, error)
	state func(raw []byte) ([]byte, error) // checks a member's state; nil: anything goes

	args      *jsonType // nil: untyped
	stateType *jsonType
	info      string // TypeScript type
}

func badArgs(msg string) error { return &Error{"bad_args", msg} }

// parseArgs decodes the arguments of an untyped registration.
func parseArgs(raw json.RawMessage) (Args, error) {
	if isNull(raw) {
		return nil, nil
	}
	if raw[0] != '{' {
		return nil, badArgs("the arguments must be an object, not " + jsonKindOf(raw))
	}
	var a Args
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, badArgs(err.Error())
	}
	return a, nil
}

func untypedQuery(fn QueryFunc) *queryReg {
	return &queryReg{
		run: func(c *QueryCtx, raw json.RawMessage) (*Node, error) {
			a, err := parseArgs(raw)
			if err != nil {
				return nil, err
			}
			return fn(c, a)
		},
		describe: func(c *QueryCtx, _ placeholders) (*Node, error) { return fn(c, Args{}) },
	}
}

func untypedMethod(fn MethodFunc) *methodReg {
	return &methodReg{result: "unknown", bind: func(raw json.RawMessage) (boundMethod, error) {
		a, err := parseArgs(raw)
		if err != nil {
			return nil, err
		}
		return func(c *MethodCtx) (any, error) { return fn(c, a) }, nil
	}}
}

func untypedPresence(fn PresenceFunc) *presenceReg {
	return &presenceReg{info: "unknown", run: func(c *QueryCtx, raw json.RawMessage) (*Room, error) {
		a, err := parseArgs(raw)
		if err != nil {
			return nil, err
		}
		return fn(c, a)
	}}
}

// QueryHandle is what Query returns, for options of the query.
type QueryHandle struct{ r *queryReg }

// Shape declares by hand which trees the query returns, for Engine.TypeScript.
// It is needed only if generation reports that it cannot find them out by
// running the function (describe.go). Only names, tables, fields, kinds, links
// and order matter; conditions and limits can be left out. With several trees,
// what is not in all of them is optional.
func (h *QueryHandle) Shape(trees ...*Node) *QueryHandle {
	h.r.shapes = append(h.r.shapes, trees...)
	return h
}

// Query registers a named query with typed arguments. Like all registrations
// it must happen before Start, and it panics if A is not a struct of
// supported types.
func Query[A any](e *Engine, name string, fn func(c *QueryCtx, a A) (*Node, error)) *QueryHandle {
	at := argsType[A]("query", name)
	r := &queryReg{args: at,
		run: func(c *QueryCtx, raw json.RawMessage) (*Node, error) {
			a, err := decodeArgs[A](at, raw)
			if err != nil {
				return nil, err
			}
			return fn(c, a)
		},
		describe: func(c *QueryCtx, p placeholders) (*Node, error) {
			var a A
			at.fill(reflect.ValueOf(&a).Elem(), p)
			return fn(c, a)
		},
	}
	e.queries[name] = r
	return &QueryHandle{r}
}

// Method registers a named method with typed arguments and result. The
// arguments are checked before the call is queued for the database's single
// writer. With Options.GroupCommit the function can run a second time after a
// rollback, with the same arguments: do not modify what they point to.
func Method[A, R any](e *Engine, name string, fn func(c *MethodCtx, a A) (R, error)) {
	at := argsType[A]("method", name)
	e.methods[name] = &methodReg{args: at, result: goTypeOf[R]("method", name, "result"),
		bind: func(raw json.RawMessage) (boundMethod, error) {
			a, err := decodeArgs[A](at, raw)
			if err != nil {
				return nil, err
			}
			return func(c *MethodCtx) (any, error) {
				res, err := fn(c, a)
				if err != nil {
					return nil, err
				}
				return res, nil
			}, nil
		}}
}

// PresenceHandle is what Presence returns, for options of the presence.
type PresenceHandle struct{ r *presenceReg }

// UncheckedState accepts any state from clients. S still describes the state
// in the generated types, so this is for a presence whose clients are not all
// generated from them yet; members can then see states that are not an S.
func (h *PresenceHandle) UncheckedState() *PresenceHandle {
	h.r.state = nil
	return h
}

// Presence registers a named presence. S is the state a member sets for
// itself (a state that does not fit is refused with code bad_state), I the
// info that fn returns about the member next to the key of its room:
//
//	pbsync.Presence[TypingState](eng, "conversation", func(c *pbsync.QueryCtx, a ConvArgs) (key string, info Who, err error) { ... })
func Presence[S, A, I any](e *Engine, name string, fn func(c *QueryCtx, a A) (key string, info I, err error)) *PresenceHandle {
	at := argsType[A]("presence", name)
	st, err := newJSONType(reflect.TypeFor[S]())
	if err != nil {
		panic(fmt.Sprintf("pbsync: presence %q: state: %v", name, err))
	}
	r := &presenceReg{args: at, stateType: st, info: goTypeOf[I]("presence", name, "info"),
		run: func(c *QueryCtx, raw json.RawMessage) (*Room, error) {
			a, err := decodeArgs[A](at, raw)
			if err != nil {
				return nil, err
			}
			key, info, err := fn(c, a)
			if err != nil {
				return nil, err
			}
			return &Room{Key: key, Info: info}, nil
		},
		state: func(raw []byte) ([]byte, error) {
			if _, msg := decodeInto[S](st, raw, "state", "the state"); msg != "" {
				return nil, &Error{"bad_state", msg}
			}
			if st.kind == kStruct && isNull(raw) {
				return []byte("{}"), nil // so that others see an S
			}
			return raw, nil
		},
	}
	e.presence.fns[name] = r
	return &PresenceHandle{r}
}

// argsType describes A, which must be a struct.
func argsType[A any](what, name string) *jsonType {
	t := reflect.TypeFor[A]()
	if t.Kind() != reflect.Struct {
		panic(fmt.Sprintf("pbsync: %s %q: the arguments must be a struct, not %s", what, name, t))
	}
	at, err := newJSONType(t)
	if err != nil {
		panic(fmt.Sprintf("pbsync: %s %q: arguments: %v", what, name, err))
	}
	return at
}

func goTypeOf[T any](what, name, part string) string {
	s, err := tsGoType(reflect.TypeFor[T](), nil)
	if err != nil {
		panic(fmt.Sprintf("pbsync: %s %q: %s: %v", what, name, part, err))
	}
	return s
}

func decodeArgs[A any](at *jsonType, raw json.RawMessage) (A, error) {
	a, msg := decodeInto[A](at, raw, "argument", "the arguments")
	if msg != "" {
		return a, badArgs(msg)
	}
	return a, nil
}

// decodeInto decodes and validates a T. The message is for the client; "" is success.
func decodeInto[T any](jt *jsonType, raw json.RawMessage, what, whole string) (v T, msg string) {
	if err := jt.decode(raw, reflect.ValueOf(&v).Elem()); err != nil {
		var de *decodeError
		if errors.As(err, &de) {
			return v, de.describe(what, whole)
		}
		return v, err.Error()
	}
	if val, ok := any(&v).(interface{ Validate() error }); ok { // *T has the methods of T too
		if err := val.Validate(); err != nil {
			_, msg := errorCode(err)
			if msg == "" {
				msg = whole + " are not valid"
			}
			return v, msg
		}
	}
	return v, ""
}
