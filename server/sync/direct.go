package sync

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
)

// Direct statements (Options.Direct). The engine's own statements, and those
// of the thin record API (thin.go), go to the SQLite driver without
// database/sql and dbx in between, and stay prepared for the life of the
// connection. They run in the transaction PocketBase has begun, on its
// connection, so they mix freely with writes through MethodCtx.App.
//
// To find the driver's connection under a transaction, the application opens
// PocketBase's database, and the engine's read connections, with a driver
// wrapped by WrapDriver. Without that the engine uses dbx, as without the option.

// WrapDriver makes a driver's connections available to Options.Direct.
// Everything else is passed on unchanged.
func WrapDriver(d driver.Driver) driver.Driver { return wrapDriver{d} }

type wrapDriver struct{ d driver.Driver }

func (w wrapDriver) Open(name string) (driver.Conn, error) {
	c, err := w.d.Open(name)
	if err != nil {
		return nil, err
	}
	return &directConn{Conn: c, stmts: map[string]*directStmt{}}, nil
}

// directConn is a driver connection with the statements prepared on it. Like
// any driver connection it is used by one goroutine at a time.
type directConn struct {
	driver.Conn
	stmts map[string]*directStmt
}

type directStmt struct {
	s    driver.Stmt
	exec driver.StmtExecContext
	qry  driver.StmtQueryContext
	args []driver.NamedValue // reused
	row  []driver.Value      // reused
	busy bool
}

// maxStmts bounds the cache; only SQL texts built from data could reach it.
const maxStmts = 1000

var errProbe = errors.New("pbsync: connection found")

// CheckNamedValue implements the probe: a *directProbe argument is told the
// connection, and the statement it came with is not run.
func (c *directConn) CheckNamedValue(nv *driver.NamedValue) error {
	if p, ok := nv.Value.(*directProbe); ok {
		p.c = c
		return errProbe
	}
	if ch, ok := c.Conn.(driver.NamedValueChecker); ok {
		return ch.CheckNamedValue(nv)
	}
	return driver.ErrSkip // the default conversion
}

func (c *directConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	if x, ok := c.Conn.(driver.ExecerContext); ok {
		return x.ExecContext(ctx, q, args)
	}
	return nil, driver.ErrSkip
}

func (c *directConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if x, ok := c.Conn.(driver.QueryerContext); ok {
		return x.QueryContext(ctx, q, args)
	}
	return nil, driver.ErrSkip
}

func (c *directConn) PrepareContext(ctx context.Context, q string) (driver.Stmt, error) {
	if x, ok := c.Conn.(driver.ConnPrepareContext); ok {
		return x.PrepareContext(ctx, q)
	}
	return c.Conn.Prepare(q)
}

func (c *directConn) BeginTx(ctx context.Context, o driver.TxOptions) (driver.Tx, error) {
	if x, ok := c.Conn.(driver.ConnBeginTx); ok {
		return x.BeginTx(ctx, o)
	}
	return c.Conn.Begin() //nolint:staticcheck // the only other way
}

func (c *directConn) Ping(ctx context.Context) error {
	if x, ok := c.Conn.(driver.Pinger); ok {
		return x.Ping(ctx)
	}
	return nil
}

func (c *directConn) ResetSession(ctx context.Context) error {
	if x, ok := c.Conn.(driver.SessionResetter); ok {
		return x.ResetSession(ctx)
	}
	return nil
}

func (c *directConn) IsValid() bool {
	if x, ok := c.Conn.(driver.Validator); ok {
		return x.IsValid()
	}
	return true
}

func (c *directConn) Close() error {
	c.dropStmts()
	return c.Conn.Close()
}

func (c *directConn) dropStmts() {
	for _, st := range c.stmts {
		st.s.Close()
	}
	clear(c.stmts)
}

type directProbe struct{ c *directConn }

// directOf returns the wrapped connection of a transaction, nil if its driver is not wrapped.
func directOf(tx *sql.Tx) *directConn {
	p := &directProbe{}
	_, _ = tx.Exec("SELECT ?", p)
	return p.c
}

// stmt returns the cached statement for q, preparing it at first use. SQLite
// itself prepares a statement again when the schema has changed since.
func (c *directConn) stmt(q string) (st *directStmt, err error) {
	if st = c.stmts[q]; st != nil && !st.busy {
		return st, nil
	}
	s, err := c.PrepareContext(context.Background(), q)
	if err != nil {
		return nil, err
	}
	st2 := &directStmt{s: s}
	var ok1, ok2 bool
	st2.exec, ok1 = s.(driver.StmtExecContext)
	st2.qry, ok2 = s.(driver.StmtQueryContext)
	if !ok1 || !ok2 {
		s.Close()
		return nil, errors.New("pbsync: the SQLite driver has no context methods on statements")
	}
	if st == nil { // else: in use further up the stack; the second one is not kept
		if len(c.stmts) >= maxStmts {
			for k, o := range c.stmts {
				if !o.busy {
					o.s.Close()
					delete(c.stmts, k)
				}
			}
		}
		c.stmts[q] = st2
	}
	return st2, nil
}

func (st *directStmt) bind(args []any) error {
	st.args = st.args[:0]
	for i, a := range args {
		v, err := driverValue(a)
		if err != nil {
			return fmt.Errorf("argument %d: %w", i+1, err)
		}
		st.args = append(st.args, driver.NamedValue{Ordinal: i + 1, Value: v})
	}
	return nil
}

func driverValue(a any) (driver.Value, error) {
	switch v := a.(type) {
	case nil, string, int64, float64, []byte:
		return v, nil
	case bool:
		if v {
			return int64(1), nil
		}
		return int64(0), nil
	case int:
		return int64(v), nil
	case uint64:
		return int64(v), nil
	}
	return driver.DefaultParameterConverter.ConvertValue(a)
}

// done makes the statement available again; one that is not in the cache is closed.
func (c *directConn) done(q string, st *directStmt) {
	st.busy = false
	if c.stmts[q] != st {
		st.s.Close()
	}
}

func (c *directConn) exec(q string, args ...any) (id, n int64, err error) {
	st, err := c.stmt(q)
	if err != nil {
		return 0, 0, err
	}
	st.busy = true
	defer c.done(q, st)
	if err := st.bind(args); err != nil {
		return 0, 0, err
	}
	res, err := st.exec.ExecContext(context.Background(), st.args)
	if err != nil {
		return 0, 0, err
	}
	id, _ = res.LastInsertId()
	n, _ = res.RowsAffected()
	return id, n, nil
}

// query calls fn with every row. The slice is reused; its values are the row's own.
func (c *directConn) query(q string, args []any, fn func(v []driver.Value) error) error {
	st, err := c.stmt(q)
	if err != nil {
		return err
	}
	st.busy = true
	defer c.done(q, st)
	if err := st.bind(args); err != nil {
		return err
	}
	rows, err := st.qry.QueryContext(context.Background(), st.args)
	if err != nil {
		return err
	}
	if n := len(rows.Columns()); len(st.row) != n {
		st.row = make([]driver.Value, n)
	}
	for {
		if err = rows.Next(st.row); err != nil {
			break
		}
		if err = fn(st.row); err != nil {
			break
		}
	}
	cerr := rows.Close()
	if err == nil || err == io.EOF {
		err = cerr
	}
	return err
}

// stmts runs the engine's and the thin API's statements in one write
// transaction, with ? placeholders.
type stmts interface {
	exec(q string, args ...any) (lastID, changes int64, err error)
	query(q string, args []any, fn func(v []driver.Value) error) error
}

// stmts returns how to run statements in tx: directly on the driver
// (Options.Direct), or through dbx.
func (e *Engine) stmts(tx core.App) stmts {
	if e.opts.Direct {
		p := &directProbe{}
		_, _ = tx.DB().NewQuery("SELECT {:p}").Bind(dbx.Params{"p": p}).Execute()
		if p.c != nil {
			return p.c
		}
	}
	return &dbxStmts{db: tx.DB(), keep: e.opts.PrepareStmts, m: map[string]*dbx.Query{}}
}

// dbxStmts prepares each statement once per transaction and reuses it for
// every call in it (Options.PrepareStmts; it pays off with group commit). The
// statements belong to the transaction and are closed with it.
type dbxStmts struct {
	db   dbx.Builder
	keep bool
	m    map[string]*dbx.Query
}

func (s *dbxStmts) bind(q string, args []any) *dbx.Query {
	x := s.m[q]
	if x == nil {
		x = s.db.NewQuery(namedParams(q))
		if s.keep {
			x = x.Prepare()
			s.m[q] = x
		}
	}
	p := make(dbx.Params, len(args))
	for i, a := range args {
		p["p"+strconv.Itoa(i)] = a
	}
	return x.Bind(p)
}

// namedParams turns ? into dbx's {:p0}, {:p1}, ... outside of string literals and quoted names.
func namedParams(q string) string {
	var b strings.Builder
	n, quote := 0, byte(0)
	for i := 0; i < len(q); i++ {
		c := q[i]
		switch {
		case quote != 0:
			if c == quote {
				quote = 0
			}
		case c == '\'' || c == '"' || c == '`':
			quote = c
		case c == '?':
			b.WriteString("{:p" + strconv.Itoa(n) + "}")
			n++
			continue
		}
		b.WriteByte(c)
	}
	return b.String()
}

func (s *dbxStmts) exec(q string, args ...any) (int64, int64, error) {
	r, err := s.bind(q, args).Execute()
	if err != nil {
		return 0, 0, err
	}
	id, _ := r.LastInsertId()
	n, _ := r.RowsAffected()
	return id, n, nil
}

func (s *dbxStmts) query(q string, args []any, fn func(v []driver.Value) error) error {
	rows, err := s.bind(q, args).Rows()
	if err != nil {
		return err
	}
	return scanRows(rows.Rows, fn)
}

// scanRows is directConn.query's loop over a *sql.Rows.
func scanRows(rows *sql.Rows, fn func(v []driver.Value) error) error {
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return err
	}
	v, scan, ptr := make([]driver.Value, len(cols)), make([]any, len(cols)), make([]any, len(cols))
	for i := range v {
		ptr[i] = &scan[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptr...); err != nil {
			return err
		}
		for i, x := range scan {
			v[i] = x
		}
		if err := fn(v); err != nil {
			return err
		}
	}
	return rows.Err()
}

// text returns a TEXT value; "" for NULL.
func text(v driver.Value) string {
	switch s := v.(type) {
	case string:
		return s
	case []byte:
		return string(s)
	case nil:
		return ""
	}
	return fmt.Sprint(v)
}

func integer(v driver.Value) int64 {
	n, _ := v.(int64)
	return n
}
