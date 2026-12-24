//go:build tailscale_sqlite

package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"github.com/tailscale/sqlite"
	_ "github.com/tailscale/sqlite/cgoregister"
)

// PocketBase v0.40.6 DefaultDBConnect uses:
//
//	busy_timeout=10000, journal_mode=WAL, journal_size_limit=200000000,
//	synchronous=NORMAL, foreign_keys=ON, temp_store=MEMORY, cache_size=-32000,
//	and modernc _defensive=1.
//
// tailscale/sqlite has no DSN pragma shorthand. Each new connection runs the
// PRAGMA list below. The public driver API has no sqlite3_db_config wrapper,
// so defensive mode stays at the SQLite default.
var tailscalePocketBasePragmas = []string{
	"PRAGMA busy_timeout=10000",
	"PRAGMA journal_mode=WAL",
	"PRAGMA journal_size_limit=200000000",
	"PRAGMA synchronous=NORMAL",
	"PRAGMA foreign_keys=ON",
	"PRAGMA temp_store=MEMORY",
	"PRAGMA cache_size=-32000",
}

func pocketBaseDBConnect() core.DBConnectFunc {
	return tailscaleDBConnect
}

func tailscaleDBConnect(dbPath string) (*dbx.DB, error) {
	inner := sqlite.Connector("file:"+dbPath, applyTailscalePocketBasePragmas, nil)
	sqlDB := sql.OpenDB(splitConnector{inner: inner})
	return dbx.NewFromDB(sqlDB, "sqlite3"), nil
}

func applyTailscalePocketBasePragmas(ctx context.Context, conn driver.ConnPrepareContext) error {
	for _, stmt := range tailscalePocketBasePragmas {
		if err := execDriverStmt(ctx, conn, stmt); err != nil {
			return err
		}
	}
	return nil
}

func execDriverStmt(ctx context.Context, conn driver.ConnPrepareContext, query string) error {
	stmt, err := conn.PrepareContext(ctx, query)
	if err != nil {
		return err
	}
	defer stmt.Close()
	exec, ok := stmt.(driver.StmtExecContext)
	if !ok {
		return errors.New("tailscale/sqlite statement does not implement ExecContext")
	}
	_, err = exec.ExecContext(ctx, nil)
	return err
}
