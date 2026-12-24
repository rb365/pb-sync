//go:build cgo_sqlite

package store

import _ "github.com/mattn/go-sqlite3"

// sqliteDriver is the database/sql name registered by mattn/go-sqlite3.
const sqliteDriver = "sqlite3"

// sqliteDSN opens path with the same busy_timeout, foreign_keys, WAL, and
// synchronous=NORMAL values that init() applies with PRAGMA statements.
// mattn uses its own DSN keys rather than modernc's _pragma= form.
func sqliteDSN(path string) string {
	return "file:" + path + "?_busy_timeout=5000&_foreign_keys=on&_journal_mode=WAL&_synchronous=NORMAL"
}
