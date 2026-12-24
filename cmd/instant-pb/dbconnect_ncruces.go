//go:build ncruces_sqlite

package main

import (
	"github.com/ncruces/go-sqlite3"
	"github.com/ncruces/go-sqlite3/driver"
	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
)

// PocketBase v0.40.6 DefaultDBConnect uses:
//
//	busy_timeout=10000, journal_mode=WAL, journal_size_limit=200000000,
//	synchronous=NORMAL, foreign_keys=ON, temp_store=MEMORY, cache_size=-32000,
//	and modernc _defensive=1.
//
// ncruces accepts the same _pragma= DSN form. Defensive mode is set with
// sqlite3_db_config on each new connection.
func pocketBaseDBConnect() core.DBConnectFunc {
	return ncrucesDBConnect
}

func ncrucesDBConnect(dbPath string) (*dbx.DB, error) {
	dsn := "file:" + dbPath +
		"?_pragma=busy_timeout(10000)" +
		"&_pragma=journal_mode(WAL)" +
		"&_pragma=journal_size_limit(200000000)" +
		"&_pragma=synchronous(NORMAL)" +
		"&_pragma=foreign_keys(ON)" +
		"&_pragma=temp_store(MEMORY)" +
		"&_pragma=cache_size(-32000)"
	db, err := driver.Open(dsn, func(conn *sqlite3.Conn) error {
		_, err := conn.Config(sqlite3.DBCONFIG_DEFENSIVE, true)
		return err
	})
	if err != nil {
		return nil, err
	}
	return dbx.NewFromDB(db, "sqlite3"), nil
}
