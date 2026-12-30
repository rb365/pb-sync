//go:build mattn

package main

// Build with ./build.sh c (needs cgo and a C compiler) to run PocketBase's
// connections and the sync loop's read connection on github.com/mattn/go-sqlite3
// (the C SQLite library) instead of modernc.org/sqlite (the pure-Go translation).
// Same pragmas as PocketBase's default connection; of the --db-* flags only --db-stmts counts.
//
// PocketBase also turns on SQLite's defensive mode (SQL cannot write to the
// schema table or otherwise damage the file) through a DSN flag of the pure-Go
// driver. This driver has no call for it, so the C library has to be compiled
// with -DSQLITE_DEFAULT_DEFENSIVE=1, which build.sh does; init warns if it was not.

import (
	"database/sql"
	"fmt"
	"log"

	"github.com/mattn/go-sqlite3"
	"github.com/pocketbase/dbx"

	pbsync "pbsync/sync"
)

func init() {
	sql.Register("pb_sqlite3", pbsync.WrapDriver(&sqlite3.SQLiteDriver{
		ConnectHook: func(c *sqlite3.SQLiteConn) error {
			_, err := c.Exec(`PRAGMA busy_timeout=10000; PRAGMA journal_mode=WAL; PRAGMA journal_size_limit=200000000;
				PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON; PRAGMA temp_store=MEMORY; PRAGMA cache_size=-32000;`, nil)
			return err
		},
	}))
	sql.Register("pb_sqlite3_read", pbsync.WrapDriver(&sqlite3.SQLiteDriver{
		ConnectHook: func(c *sqlite3.SQLiteConn) error {
			_, err := c.Exec(`PRAGMA busy_timeout=10000; PRAGMA query_only=1; PRAGMA cache_size=-32000;`, nil)
			return err
		},
	}))
	dbx.BuilderFuncMap["pb_sqlite3"] = dbx.BuilderFuncMap["sqlite3"]
	driverName = "mattn"
	connectFlags = func(dbPath string, f *dbFlags) (*dbx.DB, error) {
		// The driver keeps the statements PocketBase and dbx use, by their text.
		return dbx.Open("pb_sqlite3", fmt.Sprintf("%s?_stmt_cache_size=%d", dbPath, f.stmts))
	}
	nativeOpenWrite = func(dbPath string) (*sql.DB, error) { return sql.Open("pb_sqlite3", dbPath) }
	nativeOpenRead = func(dbPath string) (*sql.DB, error) {
		return sql.Open("pb_sqlite3_read", dbPath+"?_stmt_cache_size=100")
	}
	if on, err := defensiveMode(); err != nil {
		log.Printf("pbsync: could not check SQLite defensive mode: %v", err)
	} else if !on {
		log.Printf("pbsync: WARNING: this build's SQLite has defensive mode off; build with ./build.sh c")
	}
}

// defensiveMode reports whether the linked SQLite refuses a direct write to
// the schema table, which it does only in defensive mode.
func defensiveMode() (bool, error) {
	db, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		return false, err
	}
	defer db.Close()
	db.SetMaxOpenConns(1) // the PRAGMA and the write must share a connection
	if _, err := db.Exec(`CREATE TABLE t(a); PRAGMA writable_schema=ON`); err != nil {
		return false, err
	}
	_, err = db.Exec(`UPDATE sqlite_master SET sql = sql WHERE name = 't'`)
	return err != nil, nil
}
