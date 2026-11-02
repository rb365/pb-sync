package ddp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"

	"pocketddp/internal/ejson"
)

const protocolVersion = "1"

// Negotiate picks DDP version "1". The server speaks only that version.
// If the client can speak it but proposed something else first, ok is false
// and suggest is "1" so the client retries. The spec requires that failure
// when the proposed version is not the best one both sides share.
func Negotiate(version string, support []string) (ok bool, suggest string) {
	if version == protocolVersion {
		return true, ""
	}
	for _, v := range support {
		if v == protocolVersion {
			return false, protocolVersion
		}
	}
	return false, protocolVersion
}

type clientMsg struct {
	Msg        string
	ID         string
	HasID      bool
	Session    string
	Version    string
	Support    []string
	Name       string
	Method     string
	Params     []any
	RandomSeed any
	Raw        map[string]any
}

func parseClient(raw map[string]any) clientMsg {
	_, hasID := raw["id"]
	return clientMsg{
		Msg:        asString(raw["msg"]),
		ID:         idString(raw["id"]),
		HasID:      hasID && raw["id"] != nil,
		Session:    asString(raw["session"]),
		Version:    asString(raw["version"]),
		Support:    stringList(raw["support"]),
		Name:       asString(raw["name"]),
		Method:     asString(raw["method"]),
		Params:     decodeParams(raw["params"]),
		RandomSeed: ejson.Decode(raw["randomSeed"]),
		Raw:        raw,
	}
}

func decodeParams(v any) []any {
	decoded := ejson.Decode(v)
	list, ok := decoded.([]any)
	if !ok || list == nil {
		return nil
	}
	return list
}

func asString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case nil:
		return ""
	default:
		return fmt.Sprint(t)
	}
}

func idString(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case float64:
		if t == float64(int64(t)) {
			return strconv.FormatInt(int64(t), 10)
		}
		return strconv.FormatFloat(t, 'f', -1, 64)
	case nil:
		return ""
	default:
		return fmt.Sprint(t)
	}
}

func stringList(v any) []string {
	switch t := v.(type) {
	case []any:
		out := make([]string, 0, len(t))
		for _, item := range t {
			out = append(out, asString(item))
		}
		return out
	case []string:
		return t
	default:
		return nil
	}
}

func marshal(v any) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return []byte(`{"msg":"error","reason":"encode failed"}`)
	}
	b := buf.Bytes()
	if len(b) > 0 && b[len(b)-1] == '\n' {
		b = b[:len(b)-1]
	}
	return b
}

// Error is a Meteor.Error carried in result and nosub messages.
type Error struct {
	Code   any
	Reason string
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Reason != "" {
		return e.Reason
	}
	return fmt.Sprint(e.Code)
}

// Fail builds a Meteor.Error. Code is a string for new DDP (version 1);
// clients still accept numeric codes from older servers.
func Fail(code, reason string) *Error {
	return &Error{Code: code, Reason: reason}
}

func errorObject(err error) map[string]any {
	if me, ok := err.(*Error); ok {
		reason := me.Reason
		if reason == "" {
			reason = me.Error()
		}
		return map[string]any{
			"error":     me.Code,
			"reason":    reason,
			"message":   fmt.Sprintf("%s [%v]", reason, me.Code),
			"errorType": "Meteor.Error",
		}
	}
	reason := "internal error"
	if err != nil && err.Error() != "" {
		reason = err.Error()
	}
	return map[string]any{
		"error":     "internal",
		"reason":    reason,
		"message":   reason + " [internal]",
		"errorType": "Meteor.Error",
	}
}

func resultMessage(id string, result any, err error) map[string]any {
	msg := map[string]any{"msg": "result", "id": id}
	if err != nil {
		msg["error"] = errorObject(err)
		return msg
	}
	msg["result"] = ejson.Encode(result)
	return msg
}

func updatedMessage(ids ...string) map[string]any {
	return map[string]any{"msg": "updated", "methods": ids}
}

func protocolError(reason string, offending map[string]any) map[string]any {
	msg := map[string]any{"msg": "error", "reason": reason}
	if offending != nil {
		msg["offendingMessage"] = offending
	}
	return msg
}
