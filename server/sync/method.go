package sync

import (
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
)

// callJob is one method call on its way to the database.
type callJob struct {
	c    *conn
	id   string
	name string
	fn   boundMethod
	t0   time.Time // arrival (Options.Timing)

	dupSeq    uint64 // a retried call id: the seq of the original commit
	dupResult string
	err       error
	settled   bool          // the outcome is known: committed, or err is set
	done      chan struct{} // group commit: closed when the job is finished
}

// call runs a method for a connection. On commit the same transaction has
// stored the result in _calls and appended a '_call' marker to the log; the
// loop delivers the ack when it reads the marker, in the frame that carries
// the transaction's effects. A call id seen before returns the stored result,
// delivered once the loop has passed the original commit. Errors (nothing
// committed) are answered without waiting for the log.
func (e *Engine) call(c *conn, id, name string, args json.RawMessage) {
	defer e.Notify()
	answer := func(seq uint64, msg []byte) {
		e.push(request{kind: reqAck, c: c, seq: seq, msg: msg})
	}
	if id == "" {
		answer(0, ackError(id, "bad_request", "missing call id"))
		return
	}
	m := e.methods[name]
	if m == nil {
		answer(0, ackError(id, "not_found", "unknown method "+jq(name)))
		return
	}
	j := &callJob{c: c, id: id, name: name, t0: time.Now()}
	// Here, on the connection's goroutine: a call with bad arguments must not
	// take the database's single writer.
	if j.fn, j.err = e.bind(m, name, args); j.err != nil {
		e.findRefused(j)
	} else if e.writer != nil {
		e.writer.submit(j)
	} else {
		e.runSolo(j)
	}
	switch {
	case j.err != nil:
		code, msg := errorCode(j.err)
		answer(0, ackError(id, code, msg))
	case j.dupSeq > 0:
		answer(j.dupSeq, ackResult(id, json.RawMessage(j.dupResult)))
	}
	// otherwise the loop answers from the marker
}

// bind checks a call's arguments.
func (e *Engine) bind(m *methodReg, name string, args json.RawMessage) (fn boundMethod, err error) {
	defer func() {
		if r := recover(); r != nil { // in Validate
			e.panicked("the argument check of method "+name, r)
			fn, err = nil, errPanic()
		}
	}()
	return m.bind(args)
}

// findRefused looks for the call among the committed ones after its arguments
// were refused. Nothing is stored for a refused call, so a retry is normally
// just refused again. But a call can have committed before the server was
// replaced by one with other argument rules, and be sent again because its
// acknowledgement was lost: the client must not be told that it failed.
func (e *Engine) findRefused(j *callJob) {
	refused := j.err
	if j.err = storedCall(e.app.ConcurrentDB().NewQuery(storedCallSQL), j); errors.Is(j.err, sql.ErrNoRows) {
		j.err = refused
	}
}

const storedCallSQL = "SELECT user, result, seq FROM _calls WHERE id = {:id}"

// storedCall loads the outcome of an earlier call with the job's id;
// sql.ErrNoRows: there is none.
func storedCall(q *dbx.Query, j *callJob) error {
	var user string
	err := q.Bind(dbx.Params{"id": j.id}).Row(&user, &j.dupResult, &j.dupSeq)
	if err == nil && user != j.c.user {
		j.dupSeq = 0
		return &Error{"conflict", "call id used by another user"}
	}
	return err
}

// runSolo runs one call in a transaction of its own.
func (e *Engine) runSolo(j *callJob) {
	var tt txTimes
	err := e.inTx(&tt, func(tx core.App) error { return e.runCall(tx, e.newStmtCache(tx), j) })
	if j.err == nil {
		j.err = err // the commit failed
	}
	j.settled = true
	if err == nil {
		e.timing.calls([]*callJob{j}, &tt)
	}
}

// inTx runs fn in a write transaction. The error says whether it committed:
// PocketBase runs its after-commit hooks inside RunInTransaction, and an error
// or a panic in one of them is only logged. The calls have taken effect then,
// and the loop will acknowledge them.
func (e *Engine) inTx(tt *txTimes, fn func(tx core.App) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			e.panicked("a write transaction", r)
			err = errPanic()
		}
		if err != nil && !tt.committed.IsZero() {
			e.app.Logger().Error("pbsync: after-commit hook failed", "error", err)
			err = nil
		}
	}()
	return e.app.RunInTransaction(func(tx core.App) error {
		tt.begin(tx)
		defer tt.end()
		return fn(tx)
	})
}

// stmtCache prepares the engine's own statements (duplicate check, marker,
// _calls row, MethodCtx.HasRole) once per transaction and reuses them for
// every call in it (Options.PrepareStmts; it pays off with group commit).
// The statements belong to the transaction and are closed with it.
type stmtCache struct {
	tx core.App
	m  map[string]*dbx.Query
}

func (e *Engine) newStmtCache(tx core.App) *stmtCache {
	if !e.opts.PrepareStmts {
		return nil
	}
	return &stmtCache{tx: tx, m: map[string]*dbx.Query{}}
}

// query returns a query for sql in tx: prepared once per transaction with a
// cache, built anew without one.
func (sc *stmtCache) query(tx core.App, sql string) *dbx.Query {
	if sc == nil {
		return tx.DB().NewQuery(sql)
	}
	q := sc.m[sql]
	if q == nil {
		q = sc.tx.DB().NewQuery(sql).Prepare()
		sc.m[sql] = q
	}
	return q
}

// runCall runs one call inside tx: the duplicate check, the method, and the
// '_call' marker and _calls row. A method error is stored in j.err and returned.
func (e *Engine) runCall(tx core.App, sc *stmtCache, j *callJob) (err error) {
	defer func() {
		if r := recover(); r != nil {
			e.panicked("method "+j.name, r)
			err = errPanic()
		}
		j.err = err
	}()
	// nil: a retried call, no new effects
	if err = storedCall(sc.query(tx, storedCallSQL), j); !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	res, err := j.fn(&MethodCtx{App: tx, User: j.c.user, CallID: j.id, stmts: sc})
	if err != nil {
		return err
	}
	result, err := json.Marshal(res)
	if err != nil {
		return err
	}
	marker, _ := json.Marshal(map[string]any{"conn": j.c.id, "result": json.RawMessage(result)})
	r, err := sc.query(tx, "INSERT INTO _changes (tbl, rid, old, new) VALUES ('_call', {:id}, NULL, {:m})").
		Bind(dbx.Params{"id": j.id, "m": string(marker)}).Execute()
	if err != nil {
		return err
	}
	seq, err := r.LastInsertId()
	if err != nil {
		return err
	}
	_, err = sc.query(tx, "INSERT INTO _calls (id, user, result, seq, created) VALUES ({:id}, {:u}, {:r}, {:s}, {:t})").
		Bind(dbx.Params{"id": j.id, "u": j.c.user, "r": string(result), "s": seq, "t": time.Now().UnixMilli()}).Execute()
	return err
}
