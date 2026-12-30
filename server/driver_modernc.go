//go:build !mattn

package main

import (
	"database/sql"
	"fmt"
	"strings"

	"github.com/pocketbase/dbx"
	_ "github.com/pocketbase/pocketbase/core" // registers modernc.org/sqlite as "sqlite"

	pbsync "pbsync/sync"
)

func init() {
	plain, err := sql.Open("sqlite", "") // opens nothing yet
	if err != nil {
		panic(err)
	}
	sql.Register("pb_sqlite", pbsync.WrapDriver(plain.Driver()))
	dbx.BuilderFuncMap["pb_sqlite"] = dbx.BuilderFuncMap["sqlite"]
	driverName = "modernc"
	connectFlags = func(dbPath string, f *dbFlags) (*dbx.DB, error) {
		sync := "NORMAL"
		if f.sync != "" {
			sync = strings.ToUpper(f.sync)
		}
		// PocketBase v0.40's DefaultDBConnect.
		pragmas := "?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_pragma=journal_size_limit(200000000)" +
			"&_pragma=synchronous(" + sync + ")&_pragma=foreign_keys(ON)&_pragma=temp_store(MEMORY)&_pragma=cache_size(-32000)"
		if f.mmap > 0 {
			pragmas += fmt.Sprintf("&_pragma=mmap_size(%d)", f.mmap)
		}
		if f.checkpoint > 0 {
			pragmas += fmt.Sprintf("&_pragma=wal_autocheckpoint(%d)", f.checkpoint)
		}
		return dbx.Open("pb_sqlite", dbPath+pragmas+"&_defensive=1")
	}
	nativeOpenRead = func(dbPath string) (*sql.DB, error) {
		return sql.Open("pb_sqlite", dbPath+"?_pragma=busy_timeout(10000)&_pragma=query_only(1)&_pragma=cache_size(-32000)")
	}
	nativeOpenWrite = func(dbPath string) (*sql.DB, error) {
		return sql.Open("pb_sqlite", dbPath+"?_pragma=busy_timeout(10000)&_pragma=synchronous(NORMAL)")
	}
}
