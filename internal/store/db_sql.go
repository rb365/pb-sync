//go:build !zombiezen_sqlite

package store

import "database/sql"

func openStoreDB(path string) (storeDB, error) {
	db, err := sql.Open(sqliteDriver, sqliteDSN(path))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	return &sqlStore{db: db}, nil
}

type sqlStore struct{ db *sql.DB }

func (s *sqlStore) Close() error { return s.db.Close() }

func (s *sqlStore) Begin() (storeTx, error) {
	tx, err := s.db.Begin()
	if err != nil {
		return nil, err
	}
	return &sqlStoreTx{tx: tx}, nil
}

func (s *sqlStore) Exec(query string, args ...any) (storeResult, error) {
	return s.db.Exec(query, args...)
}

func (s *sqlStore) ExecScript(script string) error {
	return execSQLScript(s.db, script)
}

// execSQLScript runs a multi-statement script. modernc, mattn, and ncruces
// accept the whole script in one Exec. tailscale/sqlite prepares one
// statement at a time and rejects trailing SQL, so each statement is run
// on its own.
func execSQLScript(db *sql.DB, script string) error {
	for _, stmt := range splitSQLStatements(script) {
		if _, err := db.Exec(stmt); err != nil {
			return err
		}
	}
	return nil
}

func splitSQLStatements(script string) []string {
	var out []string
	start := 0
	for i := 0; i < len(script); i++ {
		if script[i] != ';' {
			continue
		}
		stmt := trimSQL(script[start:i])
		if stmt != "" {
			out = append(out, stmt)
		}
		start = i + 1
	}
	if stmt := trimSQL(script[start:]); stmt != "" {
		out = append(out, stmt)
	}
	return out
}

func trimSQL(s string) string {
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\n' || s[0] == '\t' || s[0] == '\r') {
		s = s[1:]
	}
	for len(s) > 0 && (s[len(s)-1] == ' ' || s[len(s)-1] == '\n' || s[len(s)-1] == '\t' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	return s
}

func (s *sqlStore) Query(query string, args ...any) (storeRows, error) {
	return s.db.Query(query, args...)
}

func (s *sqlStore) QueryRow(query string, args ...any) storeRow {
	return s.db.QueryRow(query, args...)
}

type sqlStoreTx struct{ tx *sql.Tx }

func (t *sqlStoreTx) Exec(query string, args ...any) (storeResult, error) {
	return t.tx.Exec(query, args...)
}

func (t *sqlStoreTx) Query(query string, args ...any) (storeRows, error) {
	return t.tx.Query(query, args...)
}

func (t *sqlStoreTx) QueryRow(query string, args ...any) storeRow {
	return t.tx.QueryRow(query, args...)
}

func (t *sqlStoreTx) Commit() error   { return t.tx.Commit() }
func (t *sqlStoreTx) Rollback() error { return t.tx.Rollback() }
