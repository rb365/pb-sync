//go:build tailscale_sqlite

package store

import (
	_ "github.com/tailscale/sqlite"
	_ "github.com/tailscale/sqlite/cgoregister"
)

// sqliteDriver is the database/sql name registered by tailscale/sqlite.
const sqliteDriver = "sqlite3"

// sqliteDSN must be a file: URI. tailscale/sqlite does not parse mattn-style
// DSN pragmas; init() applies WAL, synchronous, busy_timeout, and foreign_keys
// with PRAGMA statements after Open.
func sqliteDSN(path string) string {
	return "file:" + path
}
