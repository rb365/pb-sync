package electric

import (
	"fmt"
	"strconv"
	"strings"
)

// Offset is an Electric shape-log cursor. The wire form is "-1", "now",
// or "{tx}_{op}". This server always writes op 0, so live cursors are "{tx}_0".
// The TypeScript client treats the string as opaque and sends it back unchanged.
type Offset struct {
	Kind string // "start", "now", "pos"
	Tx   int64
	Op   int64
	Raw  string
}

func ParseOffset(raw string) (Offset, error) {
	raw = strings.TrimSpace(raw)
	switch raw {
	case "":
		return Offset{}, fmt.Errorf("offset is required")
	case "-1":
		return Offset{Kind: "start", Raw: "-1", Tx: -1}, nil
	case "now":
		return Offset{Kind: "now", Raw: "now"}, nil
	}
	txStr, opStr, ok := strings.Cut(raw, "_")
	if !ok || txStr == "" || opStr == "" {
		return Offset{}, fmt.Errorf("invalid offset %q", raw)
	}
	if opStr == "inf" {
		tx, err := strconv.ParseInt(txStr, 10, 64)
		if err != nil || tx < 0 {
			return Offset{}, fmt.Errorf("invalid offset %q", raw)
		}
		// "{tx}_inf" means "end of this transaction". We store one op per tx,
		// so that is the same cursor as "{tx}_0".
		// Keep the caller's text when we have nothing new to report.
		// Comparison uses tx only; this server never emits "_inf".
		return Offset{Kind: "pos", Tx: tx, Op: 0, Raw: raw}, nil
	}
	tx, err := strconv.ParseInt(txStr, 10, 64)
	if err != nil || tx < 0 {
		return Offset{}, fmt.Errorf("invalid offset %q", raw)
	}
	op, err := strconv.ParseInt(opStr, 10, 64)
	if err != nil || op < 0 {
		return Offset{}, fmt.Errorf("invalid offset %q", raw)
	}
	return Offset{Kind: "pos", Tx: tx, Op: op, Raw: raw}, nil
}

func formatPos(tx int64) string {
	return strconv.FormatInt(tx, 10) + "_0"
}

// FormatPos is the cursor this server emits for a consumed transaction.
func FormatPos(tx int64) string {
	if tx < 0 {
		return "-1"
	}
	return formatPos(tx)
}

// After reports whether a log row at tx should be returned to a client
// that has already consumed off. op is always 0 here, so a positional
// cursor consumes that whole transaction.
func (o Offset) After(tx int64) bool {
	switch o.Kind {
	case "start":
		return true
	case "now":
		return false
	default:
		return tx > o.Tx || (tx == o.Tx && o.Op < 0)
	}
}
