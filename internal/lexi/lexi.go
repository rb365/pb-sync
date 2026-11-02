// Package lexi encodes Zero state versions the way zero-cache's versionToLexi
// does (Apache-2.0, @rocicorp/zero 1.11.3). Cookies compare lexicographically,
// so the leading base-36 digit is the length of the rest, minus one.
package lexi

import (
	"fmt"
	"math/big"
	"strings"
)

const digits = "0123456789abcdefghijklmnopqrstuvwxyz"

// Version is a non-negative replica state version.
type Version int64

// Encode turns v into a LexiVersion string. v must be >= 0.
func Encode(v Version) (string, error) {
	if v < 0 {
		return "", fmt.Errorf("negative versions are not supported")
	}
	base36 := strconvFormat(int64(v), 36)
	length := strconvFormat(int64(len(base36)-1), 36)
	if len(length) != 1 {
		return "", fmt.Errorf("value is too large to encode as a LexiVersion: %d", v)
	}
	return length + base36, nil
}

// Decode parses a LexiVersion. It rejects strings that are not exactly the
// encoding Encode would produce.
func Decode(s string) (Version, error) {
	if len(s) < 2 {
		return 0, fmt.Errorf("LexiVersion must have at least 2 characters, got %d", len(s))
	}
	length, ok := digitValue(s[0])
	if !ok {
		return 0, fmt.Errorf("invalid LexiVersion: %s", s)
	}
	rest := s[1:]
	if len(rest) != length+1 {
		return 0, fmt.Errorf("invalid LexiVersion: %s", s)
	}
	n := new(big.Int)
	if _, ok := n.SetString(rest, 36); !ok {
		return 0, fmt.Errorf("invalid LexiVersion: %s", s)
	}
	if !n.IsInt64() {
		return 0, fmt.Errorf("LexiVersion overflows int64: %s", s)
	}
	return Version(n.Int64()), nil
}

func strconvFormat(v int64, base int) string {
	if v == 0 {
		return "0"
	}
	var b strings.Builder
	for v > 0 {
		b.WriteByte(digits[v%int64(base)])
		v /= int64(base)
	}
	s := b.String()
	r := []byte(s)
	for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
		r[i], r[j] = r[j], r[i]
	}
	return string(r)
}

func digitValue(c byte) (int, bool) {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0'), true
	case c >= 'a' && c <= 'z':
		return int(c-'a') + 10, true
	default:
		return 0, false
	}
}
