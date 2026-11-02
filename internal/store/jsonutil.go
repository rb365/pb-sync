package store

import (
	"bytes"
	"encoding/json"
	"strings"

	"github.com/vassili/instant-pb/internal/id"
)

func unmarshalJSON(raw []byte, dest any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	return dec.Decode(dest)
}

func parseObject(raw json.RawMessage) ([]string, map[string]json.RawMessage, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || string(raw) == "null" {
		return nil, map[string]json.RawMessage{}, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, nil, err
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return nil, nil, errf("validation-failed", "expected a JSON object")
	}
	keys := []string{}
	vals := map[string]json.RawMessage{}
	for dec.More() {
		kt, err := dec.Token()
		if err != nil {
			return nil, nil, err
		}
		key, ok := kt.(string)
		if !ok {
			return nil, nil, errf("validation-failed", "object key is not a string")
		}
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return nil, nil, err
		}
		keys = append(keys, key)
		vals[key] = bytes.TrimSpace(v)
	}
	if _, err := dec.Token(); err != nil {
		return nil, nil, err
	}
	return keys, vals, nil
}

func parseArray(raw json.RawMessage) ([]json.RawMessage, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 || string(raw) == "null" {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '[' {
		return nil, errf("validation-failed", "expected a JSON array")
	}
	var out []json.RawMessage
	for dec.More() {
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return nil, err
		}
		out = append(out, bytes.TrimSpace(v))
	}
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	return out, nil
}

func decodeAny(raw json.RawMessage) (any, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil
	}
	var v any
	if err := unmarshalJSON(raw, &v); err != nil {
		return nil, err
	}
	return normalize(v)
}

func asString(v any) (string, bool) {
	s, ok := v.(string)
	return s, ok
}

// lookupOf reports whether v is an Instant lookup ref [attrId, value].
// Blob arrays are not lookups: the first element must be a UUID attr id.
func lookupOf(v any) (attrID string, val any, ok bool) {
	arr, ok := v.([]any)
	if !ok || len(arr) != 2 {
		return "", nil, false
	}
	idStr, ok := arr[0].(string)
	if !ok || !id.Valid(idStr) {
		return "", nil, false
	}
	return idStr, arr[1], true
}

func boolField(m map[string]any, key string) (value bool, present bool) {
	v, ok := m[key]
	if !ok || v == nil {
		return false, false
	}
	switch t := v.(type) {
	case bool:
		return t, true
	case string:
		return strings.EqualFold(t, "true"), true
	default:
		return false, false
	}
}

func stringField(m map[string]any, key string) (string, bool) {
	v, ok := m[key]
	if !ok || v == nil {
		return "", false
	}
	s, ok := v.(string)
	return s, ok
}

func identOf(v any) ([3]string, bool) {
	arr, ok := v.([]any)
	if !ok || len(arr) != 3 {
		return [3]string{}, false
	}
	var out [3]string
	for i := 0; i < 3; i++ {
		s, ok := arr[i].(string)
		if !ok || s == "" {
			return [3]string{}, false
		}
		out[i] = s
	}
	return out, true
}

// CanonicalQuery is a key-sorted encoding used to tell two subscriptions apart.
// The client's weakHash sorts keys the same way, so key order in the original
// message does not matter. Callers still echo the original bytes.
func CanonicalQuery(raw json.RawMessage) (string, error) {
	v, err := decodeAny(raw)
	if err != nil {
		return "", err
	}
	b, err := marshalCanonical(v)
	if err != nil {
		return "", err
	}
	return string(b), nil
}
