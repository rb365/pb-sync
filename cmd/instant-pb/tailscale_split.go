//go:build tailscale_sqlite

package main

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
)

// tailscale/sqlite prepares one statement at a time and rejects trailing SQL.
// PocketBase migrations call Exec with multi-statement scripts, which modernc
// and mattn accept. This connector runs each statement separately.
type splitConnector struct {
	inner driver.Connector
}

func (c splitConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.inner.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return &splitConn{Conn: conn}, nil
}

func (c splitConnector) Driver() driver.Driver {
	return c.inner.Driver()
}

type splitConn struct {
	driver.Conn
}

func (c *splitConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if pc, ok := c.Conn.(driver.ConnPrepareContext); ok {
		return pc.PrepareContext(ctx, query)
	}
	return c.Conn.Prepare(query)
}

func (c *splitConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if bt, ok := c.Conn.(driver.ConnBeginTx); ok {
		return bt.BeginTx(ctx, opts)
	}
	return nil, errors.New("tailscale/sqlite connection does not implement BeginTx")
}

func (c *splitConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	stmts := splitSQLStatements(query)
	if len(stmts) == 0 {
		return driver.RowsAffected(0), nil
	}
	if len(stmts) > 1 && len(args) > 0 {
		return nil, errors.New("multi-statement exec with bound args is not supported")
	}
	var last driver.Result = driver.RowsAffected(0)
	for _, stmt := range stmts {
		res, err := execPrepared(ctx, c, stmt, args)
		if err != nil {
			return nil, err
		}
		last = res
	}
	return last, nil
}

func (c *splitConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	stmts := splitSQLStatements(query)
	if len(stmts) != 1 {
		return nil, fmt.Errorf("query expects one statement, got %d", len(stmts))
	}
	stmt, err := c.PrepareContext(ctx, stmts[0])
	if err != nil {
		return nil, err
	}
	q, ok := stmt.(driver.StmtQueryContext)
	if !ok {
		_ = stmt.Close()
		return nil, errors.New("tailscale/sqlite statement does not implement QueryContext")
	}
	rows, err := q.QueryContext(ctx, args)
	if err != nil {
		_ = stmt.Close()
		return nil, err
	}
	return &stmtRows{Rows: rows, stmt: stmt}, nil
}

func (c *splitConn) Ping(ctx context.Context) error {
	if p, ok := c.Conn.(driver.Pinger); ok {
		return p.Ping(ctx)
	}
	return nil
}

func (c *splitConn) ResetSession(ctx context.Context) error {
	if r, ok := c.Conn.(driver.SessionResetter); ok {
		return r.ResetSession(ctx)
	}
	return nil
}

func (c *splitConn) IsValid() bool {
	if v, ok := c.Conn.(driver.Validator); ok {
		return v.IsValid()
	}
	return true
}

func execPrepared(ctx context.Context, conn driver.ConnPrepareContext, query string, args []driver.NamedValue) (driver.Result, error) {
	stmt, err := conn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	exec, ok := stmt.(driver.StmtExecContext)
	if !ok {
		return nil, errors.New("tailscale/sqlite statement does not implement ExecContext")
	}
	return exec.ExecContext(ctx, args)
}

type stmtRows struct {
	driver.Rows
	stmt driver.Stmt
}

func (r *stmtRows) Close() error {
	err := r.Rows.Close()
	if cerr := r.stmt.Close(); err == nil {
		err = cerr
	}
	return err
}
