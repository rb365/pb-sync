//go:build zombiezen_sqlite

package store

import (
	"database/sql"
	"fmt"
	"time"

	"zombiezen.com/go/sqlite"
	"zombiezen.com/go/sqlite/sqlitex"
)

// sqliteDriver is reported by the pragma test. zombiezen is not a
// database/sql driver; PocketBase keeps modernc.org/sqlite.
const sqliteDriver = "zombiezen"

func openStoreDB(path string) (storeDB, error) {
	conn, err := sqlite.OpenConn(path)
	if err != nil {
		return nil, err
	}
	conn.SetBusyTimeout(5 * time.Second)
	db := &zzStore{conn: conn}
	for _, stmt := range []string{
		"PRAGMA busy_timeout=5000",
		"PRAGMA foreign_keys=ON",
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=NORMAL",
	} {
		if _, err := db.Exec(stmt); err != nil {
			_ = conn.Close()
			return nil, err
		}
	}
	return db, nil
}

type zzStore struct {
	conn *sqlite.Conn
}

func (s *zzStore) Close() error { return s.conn.Close() }

func (s *zzStore) Begin() (storeTx, error) {
	if _, err := s.Exec("BEGIN"); err != nil {
		return nil, err
	}
	return &zzTx{conn: s.conn}, nil
}

func (s *zzStore) Exec(query string, args ...any) (storeResult, error) {
	return zzExec(s.conn, query, args...)
}

func (s *zzStore) ExecScript(script string) error {
	return sqlitex.ExecuteScript(s.conn, script, nil)
}

func (s *zzStore) Query(query string, args ...any) (storeRows, error) {
	return zzQuery(s.conn, query, args...)
}

func (s *zzStore) QueryRow(query string, args ...any) storeRow {
	rows, err := s.Query(query, args...)
	return &zzRow{rows: rows, err: err}
}

type zzTx struct {
	conn *sqlite.Conn
	done bool
}

func (t *zzTx) Exec(query string, args ...any) (storeResult, error) {
	return zzExec(t.conn, query, args...)
}

func (t *zzTx) Query(query string, args ...any) (storeRows, error) {
	return zzQuery(t.conn, query, args...)
}

func (t *zzTx) QueryRow(query string, args ...any) storeRow {
	rows, err := t.Query(query, args...)
	return &zzRow{rows: rows, err: err}
}

func (t *zzTx) Commit() error {
	if t.done {
		return nil
	}
	t.done = true
	_, err := zzExec(t.conn, "COMMIT")
	return err
}

func (t *zzTx) Rollback() error {
	if t.done {
		return nil
	}
	t.done = true
	_, err := zzExec(t.conn, "ROLLBACK")
	return err
}

type zzResult struct {
	id      int64
	changes int64
}

func (r zzResult) LastInsertId() (int64, error) { return r.id, nil }
func (r zzResult) RowsAffected() (int64, error) { return r.changes, nil }

func zzPrepare(conn *sqlite.Conn, query string, args []any) (*sqlite.Stmt, error) {
	stmt, trailing, err := conn.PrepareTransient(query)
	if err != nil {
		return nil, err
	}
	if trailing != 0 {
		_ = stmt.Finalize()
		return nil, fmt.Errorf("prepare %q: statement has trailing bytes", query)
	}
	if err := zzBind(stmt, args); err != nil {
		_ = stmt.Finalize()
		return nil, err
	}
	return stmt, nil
}

func zzExec(conn *sqlite.Conn, query string, args ...any) (storeResult, error) {
	stmt, err := zzPrepare(conn, query, args)
	if err != nil {
		return nil, err
	}
	defer stmt.Finalize()
	for {
		row, err := stmt.Step()
		if err != nil {
			return nil, err
		}
		if !row {
			break
		}
	}
	return zzResult{id: conn.LastInsertRowID(), changes: int64(conn.Changes())}, nil
}

func zzQuery(conn *sqlite.Conn, query string, args ...any) (storeRows, error) {
	stmt, err := zzPrepare(conn, query, args)
	if err != nil {
		return nil, err
	}
	return &zzRows{stmt: stmt}, nil
}

type zzRows struct {
	stmt *sqlite.Stmt
	err  error
	done bool
	step bool
}

func (r *zzRows) Next() bool {
	if r.done || r.err != nil {
		return false
	}
	row, err := r.stmt.Step()
	if err != nil {
		r.err = err
		r.done = true
		return false
	}
	if !row {
		r.done = true
		return false
	}
	r.step = true
	return true
}

func (r *zzRows) Scan(dest ...any) error {
	if !r.step {
		return fmt.Errorf("Scan called without a current row")
	}
	if r.stmt.ColumnCount() < len(dest) {
		return fmt.Errorf("scan: %d columns, %d dests", r.stmt.ColumnCount(), len(dest))
	}
	for i, d := range dest {
		if err := zzScan(r.stmt, i, d); err != nil {
			return err
		}
	}
	return nil
}

func (r *zzRows) Close() error {
	if r.stmt == nil {
		return nil
	}
	err := r.stmt.Finalize()
	r.stmt = nil
	r.done = true
	return err
}

func (r *zzRows) Err() error { return r.err }

type zzRow struct {
	rows storeRows
	err  error
}

func (r *zzRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	defer r.rows.Close()
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return sql.ErrNoRows
	}
	if err := r.rows.Scan(dest...); err != nil {
		return err
	}
	return r.rows.Err()
}

func zzBind(stmt *sqlite.Stmt, args []any) error {
	if stmt.BindParamCount() != len(args) {
		return fmt.Errorf("bind: statement wants %d args, got %d", stmt.BindParamCount(), len(args))
	}
	for i, arg := range args {
		param := i + 1
		switch v := arg.(type) {
		case nil:
			stmt.BindNull(param)
		case string:
			stmt.BindText(param, v)
		case []byte:
			stmt.BindBytes(param, v)
		case int:
			stmt.BindInt64(param, int64(v))
		case int32:
			stmt.BindInt64(param, int64(v))
		case int64:
			stmt.BindInt64(param, v)
		case float64:
			stmt.BindFloat(param, v)
		case bool:
			stmt.BindBool(param, v)
		default:
			return fmt.Errorf("bind: unsupported arg type %T", arg)
		}
	}
	return nil
}

func zzScan(stmt *sqlite.Stmt, col int, dest any) error {
	switch d := dest.(type) {
	case *string:
		if stmt.ColumnIsNull(col) {
			*d = ""
			return nil
		}
		*d = stmt.ColumnText(col)
		return nil
	case *int:
		*d = stmt.ColumnInt(col)
		return nil
	case *int64:
		*d = stmt.ColumnInt64(col)
		return nil
	case *float64:
		*d = stmt.ColumnFloat(col)
		return nil
	case *bool:
		*d = stmt.ColumnBool(col)
		return nil
	case *[]byte:
		if stmt.ColumnIsNull(col) {
			*d = nil
			return nil
		}
		n := stmt.ColumnLen(col)
		buf := make([]byte, n)
		stmt.ColumnBytes(col, buf)
		*d = buf
		return nil
	case *sql.NullString:
		if stmt.ColumnIsNull(col) {
			*d = sql.NullString{}
			return nil
		}
		*d = sql.NullString{String: stmt.ColumnText(col), Valid: true}
		return nil
	case *sql.NullInt64:
		if stmt.ColumnIsNull(col) {
			*d = sql.NullInt64{}
			return nil
		}
		*d = sql.NullInt64{Int64: stmt.ColumnInt64(col), Valid: true}
		return nil
	default:
		return fmt.Errorf("scan: unsupported dest type %T", dest)
	}
}
