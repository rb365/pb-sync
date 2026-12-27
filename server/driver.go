package main

import (
	"database/sql"

	"github.com/pocketbase/dbx"
)

// Set by driver_mattn.go when built with -tags mattn; nil means modernc.org/sqlite.
var (
	driverName     = "modernc"
	nativeConnect  func(dbPath string) (*dbx.DB, error)
	nativeOpenRead func(dbPath string) (*sql.DB, error)
)
