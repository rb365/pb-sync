//go:build mattn

package main

// Build with -tags mattn (needs cgo and a C compiler) to run PocketBase's
// connections and the sync loop's read connection on github.com/mattn/go-sqlite3
// (the C SQLite library) instead of modernc.org/sqlite (the pure-Go translation).
// Same pragmas as PocketBase's default connection; the --db-* flags are ignored.

import (
	"database/sql"

	"github.com/mattn/go-sqlite3"
	"github.com/pocketbase/dbx"
)

func init() {
	sql.Register("pb_sqlite3", &sqlite3.SQLiteDriver{
		ConnectHook: func(c *sqlite3.SQLiteConn) error {
			_, err := c.Exec(`PRAGMA busy_timeout=10000; PRAGMA journal_mode=WAL; PRAGMA journal_size_limit=200000000;
				PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON; PRAGMA temp_store=MEMORY; PRAGMA cache_size=-32000;`, nil)
			return err
		},
	})
	sql.Register("pb_sqlite3_read", &sqlite3.SQLiteDriver{
		ConnectHook: func(c *sqlite3.SQLiteConn) error {
			_, err := c.Exec(`PRAGMA busy_timeout=10000; PRAGMA query_only=1; PRAGMA cache_size=-32000;`, nil)
			return err
		},
	})
	dbx.BuilderFuncMap["pb_sqlite3"] = dbx.BuilderFuncMap["sqlite3"]
	driverName = "mattn"
	nativeConnect = func(dbPath string) (*dbx.DB, error) { return dbx.Open("pb_sqlite3", dbPath) }
	nativeOpenRead = func(dbPath string) (*sql.DB, error) { return sql.Open("pb_sqlite3_read", dbPath) }
}
