package store

import (
	"encoding/json"
	"math"
)

func norm(v any) any {
	switch n := v.(type) {
	case float64:
		if !math.IsInf(n, 0) && !math.IsNaN(n) && n == math.Trunc(n) && n <= 9007199254740992 && n >= -9007199254740992 {
			return int64(n)
		}
		return n
	case float32:
		return norm(float64(n))
	case int:
		return int64(n)
	case int32:
		return int64(n)
	case int64:
		return n
	case uint64:
		return int64(n)
	case json.Number:
		f, err := n.Float64()
		if err != nil {
			return v
		}
		return norm(f)
	default:
		return v
	}
}

func canon(row map[string]any) string {
	cp := make(map[string]any, len(row))
	for k, v := range row {
		cp[k] = norm(v)
	}
	b, err := json.Marshal(cp)
	if err != nil {
		return ""
	}
	return string(b)
}

func rowFromRecord(rec interface{ Get(string) any }, cols []string) map[string]any {
	m := make(map[string]any, len(cols))
	for _, c := range cols {
		m[c] = norm(rec.Get(c))
	}
	return m
}
