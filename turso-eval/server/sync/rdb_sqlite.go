//go:build !turso

package sync

// turso-eval: the loop's read connection, unchanged (modernc SQLite).

import "database/sql"

func openReadDB(dsn string) (*sql.DB, error) { return sql.Open("sqlite", dsn) }
