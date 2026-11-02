// Package ejson implements the subset of Meteor EJSON used on the DDP wire.
// See https://github.com/meteor/meteor/blob/devel/packages/ddp/DDP.md
package ejson

import (
	"encoding/base64"
	"time"
)

// Decode walks a JSON-decoded value and replaces EJSON markers with Go values.
// Dates become time.Time (UTC). Binary becomes []byte. Escaped objects keep
// their keys literal for one level while nested values are still decoded.
func Decode(v any) any {
	switch t := v.(type) {
	case []any:
		out := make([]any, len(t))
		for i, item := range t {
			out[i] = Decode(item)
		}
		return out
	case map[string]any:
		if len(t) == 1 {
			if raw, ok := t["$date"]; ok {
				if ms, ok := asInt64(raw); ok {
					return time.UnixMilli(ms).UTC()
				}
			}
			if raw, ok := t["$binary"]; ok {
				if s, ok := raw.(string); ok {
					buf, err := base64.StdEncoding.DecodeString(s)
					if err == nil {
						return buf
					}
				}
			}
			if raw, ok := t["$escape"]; ok {
				return decodeEscaped(raw)
			}
		}
		if len(t) == 2 {
			if typ, ok := t["$type"]; ok {
				if val, ok := t["$value"]; ok {
					return map[string]any{"$type": typ, "$value": Decode(val)}
				}
			}
		}
		out := make(map[string]any, len(t))
		for k, item := range t {
			out[k] = Decode(item)
		}
		return out
	default:
		return v
	}
}

func decodeEscaped(v any) any {
	m, ok := v.(map[string]any)
	if !ok {
		return Decode(v)
	}
	out := make(map[string]any, len(m))
	for k, item := range m {
		out[k] = Decode(item)
	}
	return out
}

// Encode prepares a Go value for JSON so that time.Time and []byte survive as
// EJSON. Maps that would otherwise look like EJSON markers are escaped.
func Encode(v any) any {
	switch t := v.(type) {
	case time.Time:
		return map[string]any{"$date": t.UTC().UnixMilli()}
	case []byte:
		return map[string]any{"$binary": base64.StdEncoding.EncodeToString(t)}
	case []any:
		out := make([]any, len(t))
		for i, item := range t {
			out[i] = Encode(item)
		}
		return out
	case map[string]any:
		if isMarker(t) {
			return map[string]any{"$escape": encodeEscaped(t)}
		}
		out := make(map[string]any, len(t))
		for k, item := range t {
			out[k] = Encode(item)
		}
		return out
	default:
		return v
	}
}

func encodeEscaped(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, item := range m {
		out[k] = Encode(item)
	}
	return out
}

func isMarker(m map[string]any) bool {
	if len(m) == 1 {
		if _, ok := m["$date"]; ok {
			return true
		}
		if _, ok := m["$binary"]; ok {
			return true
		}
		if _, ok := m["$escape"]; ok {
			return true
		}
	}
	if len(m) == 2 {
		_, a := m["$type"]
		_, b := m["$value"]
		return a && b
	}
	return false
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case float32:
		return int64(n), true
	case int:
		return int64(n), true
	case int64:
		return n, true
	case int32:
		return int64(n), true
	case uint64:
		return int64(n), true
	case uint:
		return int64(n), true
	default:
		return 0, false
	}
}
