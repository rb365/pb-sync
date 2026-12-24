//go:build ncruces_sqlite

package store

import _ "github.com/ncruces/go-sqlite3/driver"

// sqliteDriver is the database/sql name registered by ncruces/go-sqlite3.
const sqliteDriver = "sqlite3"

// sqliteDSN opens path with the same busy_timeout and foreign_keys values
// that init() applies with PRAGMA statements. ncruces requires a file: URI
// before it will parse _pragma query parameters.
func sqliteDSN(path string) string {
	return "file:" + path + "?_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)"
}
