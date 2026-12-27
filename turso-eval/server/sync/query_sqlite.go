//go:build !turso

package sync

// turso-eval: SQLite builds keep the original multi-parent queries (see query_turso.go).
const perParentReads = false
