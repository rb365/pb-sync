//go:build cgo_sqlite

package main

import (
	"database/sql"
	"sync"

	"github.com/mattn/go-sqlite3"
	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
)

// Driver name registered only for the CGO build. mattn already owns "sqlite3";
// this name carries a ConnectHook so every pooled connection gets PocketBase's
// default PRAGMA set, including keys mattn has no DSN shorthand for.
const cgoDriverName = "sqlite3_instant_pb"

// PocketBase v0.40.6 DefaultDBConnect uses:
//
//	busy_timeout=10000, journal_mode=WAL, journal_size_limit=200000000,
//	synchronous=NORMAL, foreign_keys=ON, temp_store=MEMORY, cache_size=-32000,
//	and modernc _defensive=1.
//
// mattn/go-sqlite3 has no _defensive DSN flag and no public db_config wrapper,
// so the CGO connector matches every PRAGMA and leaves defensive mode at the
// SQLite default.
var pocketBasePragmas = []string{
	"PRAGMA busy_timeout=10000",
	"PRAGMA journal_mode=WAL",
	"PRAGMA journal_size_limit=200000000",
	"PRAGMA synchronous=NORMAL",
	"PRAGMA foreign_keys=ON",
	"PRAGMA temp_store=MEMORY",
	"PRAGMA cache_size=-32000",
}

var registerCGODriver sync.Once

func pocketBaseDBConnect() core.DBConnectFunc {
	registerCGODriver.Do(func() {
		sql.Register(cgoDriverName, &sqlite3.SQLiteDriver{
			ConnectHook: applyPocketBasePragmas,
		})
	})
	return cgoDBConnect
}

func cgoDBConnect(dbPath string) (*dbx.DB, error) {
	// busy_timeout is first in the DSN as well, matching PocketBase's comment
	// that a connection must block on busy before WAL is set.
	dsn := dbPath + "?_busy_timeout=10000&_journal_mode=WAL&_synchronous=NORMAL&_foreign_keys=on&_cache_size=-32000"
	return dbx.Open(cgoDriverName, dsn)
}

func applyPocketBasePragmas(conn *sqlite3.SQLiteConn) error {
	for _, stmt := range pocketBasePragmas {
		if _, err := conn.Exec(stmt, nil); err != nil {
			return err
		}
	}
	return nil
}
