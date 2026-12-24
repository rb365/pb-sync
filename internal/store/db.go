package store

// storeDB is the tiny database surface the triples store uses. The
// database/sql drivers share one adapter. zombiezen.com/go/sqlite implements
// the same surface directly, because it is not a database/sql driver.
type storeDB interface {
	Close() error
	Begin() (storeTx, error)
	Exec(query string, args ...any) (storeResult, error)
	ExecScript(script string) error
	Query(query string, args ...any) (storeRows, error)
	QueryRow(query string, args ...any) storeRow
}

type storeTx interface {
	Exec(query string, args ...any) (storeResult, error)
	Query(query string, args ...any) (storeRows, error)
	QueryRow(query string, args ...any) storeRow
	Commit() error
	Rollback() error
}

type storeRows interface {
	Next() bool
	Scan(dest ...any) error
	Close() error
	Err() error
}

type storeRow interface {
	Scan(dest ...any) error
}

type storeResult interface {
	LastInsertId() (int64, error)
	RowsAffected() (int64, error)
}
