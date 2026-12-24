//go:build !cgo_sqlite && !ncruces_sqlite && !tailscale_sqlite && !zombiezen_sqlite

package store

import _ "modernc.org/sqlite"

// sqliteDriver is the database/sql name registered by modernc.org/sqlite.
const sqliteDriver = "sqlite"

// sqliteDSN opens path with the same busy_timeout and foreign_keys values
// that init() applies with PRAGMA statements. modernc spells those as _pragma.
func sqliteDSN(path string) string {
	return "file:" + path + "?_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)"
}
