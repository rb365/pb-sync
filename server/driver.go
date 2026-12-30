package main

import (
	"database/sql"

	"github.com/pocketbase/dbx"
)

// How the server opens its database: set by driver_modernc.go (pure Go) or
// driver_mattn.go (C, built with -tags mattn). Both wrap the driver for the
// engine's direct statements (pbsync.WrapDriver).
var (
	driverName string
	// nativeConnect opens PocketBase's connections, with the pragmas of its default connection.
	nativeConnect func(dbPath string) (*dbx.DB, error)
	// nativeOpenRead opens the engine's read-only connections.
	nativeOpenRead func(dbPath string) (*sql.DB, error)
	// nativeOpenWrite opens the connection for WAL checkpoints.
	nativeOpenWrite func(dbPath string) (*sql.DB, error)
	// connectFlags is nativeConnect with the --db-* flags.
	connectFlags func(dbPath string, f *dbFlags) (*dbx.DB, error)
)

func init() {
	nativeConnect = func(dbPath string) (*dbx.DB, error) { return connectFlags(dbPath, &dbFlags{stmts: defaultStmts}) }
}
