package sync

import (
	"database/sql/driver"
	"encoding/json"
	"time"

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
	done      chan struct{} // group commit: closed when the job is finished; nil with Options.QueueCalls
}

// call runs a method for a connection. On commit the same transaction has
// stored the result in _calls and appended a '_call' marker to the log; the
// loop delivers the ack when it reads the marker, in the frame that carries
// the transaction's effects. A call id seen before returns the stored result,
// delivered once the loop has passed the original commit. Errors (nothing
// committed) are answered without waiting for the log.
func (e *Engine) call(c *conn, id, name string, args json.RawMessage) {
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
	} else if e.writer == nil {
		e.runSolo(j)
	} else if c.slots != nil {
		e.writer.enqueue(j) // which answers, too
		return
	} else {
		e.writer.submit(j)
	}
	e.Notify()
	e.answer(j)
}

// answer has the loop send the acknowledgement of a finished call, except of
// one that has just committed: the loop finds its marker.
func (e *Engine) answer(j *callJob) {
	answer := func(seq uint64, msg []byte) {
		e.push(request{kind: reqAck, c: j.c, seq: seq, msg: msg})
	}
	switch {
	case j.err != nil:
		code, msg := errorCode(j.err)
		answer(0, ackError(j.id, code, msg))
	case j.dupSeq > 0:
		answer(j.dupSeq, ackResult(j.id, j.dupResult))
	}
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
	st := &dbxStmts{db: e.app.ConcurrentDB()}
	if found, err := storedCall(st, j); found || err != nil {
		j.err = err
	} else {
		j.err = refused
	}
}

// storedCall loads the outcome of an earlier call with the job's id.
func storedCall(st stmts, j *callJob) (found bool, err error) {
	var user string
	err = st.query("SELECT user, result, seq FROM _calls WHERE id = ?", []any{j.id}, func(v []driver.Value) error {
		found, user, j.dupResult, j.dupSeq = true, text(v[0]), text(v[1]), uint64(integer(v[2]))
		return nil
	})
	if err == nil && found && user != j.c.user {
		j.dupSeq = 0
		return true, &Error{"conflict", "call id used by another user"}
	}
	return found, err
}

// runSolo runs one call in a transaction of its own.
func (e *Engine) runSolo(j *callJob) {
	var tt txTimes
	err := e.inTx(&tt, func(tx core.App) error { return e.runCall(tx, e.stmts(tx), j) })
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
	thin := e.thinVersion.Load()
	defer func() {
		if r := recover(); r != nil {
			e.panicked("a write transaction", r)
			err = errPanic()
		}
		if err != nil && !tt.committed.IsZero() {
			e.app.Logger().Error("pbsync: after-commit hook failed", "error", err)
			err = nil
		}
		if err != nil {
			e.forgetThin(thin)
		}
	}()
	return e.app.RunInTransaction(func(tx core.App) error {
		tt.begin(tx)
		defer tt.end()
		return fn(tx)
	})
}

// runCall runs one call inside tx: the duplicate check, the method, and the
// '_call' marker and _calls row. A method error is stored in j.err and returned.
func (e *Engine) runCall(tx core.App, st stmts, j *callJob) (err error) {
	thin := e.thinVersion.Load()
	defer func() {
		if r := recover(); r != nil {
			e.panicked("method "+j.name, r)
			err = errPanic()
		}
		if err != nil {
			e.forgetThin(thin)
		}
		j.err = err
	}()
	if found, err := storedCall(st, j); found || err != nil {
		return err // nil: a retried call, no new effects
	}
	ctx := &MethodCtx{App: tx, User: j.c.user, CallID: j.id, e: e, st: st}
	t0 := e.timing.now()
	res, err := j.fn(ctx)
	ctx.end = true
	e.timing.method(t0)
	if err != nil {
		return err
	}
	result, err := json.Marshal(res)
	if err != nil {
		return err
	}
	seq, _, err := st.exec("INSERT INTO _changes (tbl, rid, old, new) VALUES ('_call', ?, NULL, ?)", j.id, callMarker(j.c.id, result))
	if err != nil {
		return err
	}
	_, _, err = st.exec("INSERT INTO _calls (id, user, result, seq, created) VALUES (?, ?, ?, ?, ?)",
		j.id, j.c.user, string(result), seq, time.Now().UnixMilli())
	return err
}
