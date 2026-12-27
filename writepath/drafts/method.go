package sync

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
)

// callJob is one method call on its way to the database.
type callJob struct {
	c    *conn
	id   string
	name string
	fn   MethodFunc
	args Args
	t0   time.Time // arrival (Options.Timing)

	dupSeq    uint64 // a retried call id: the seq of the original commit
	dupResult string
	err       error
	done      chan struct{} // group commit: closed when the job is finished
}

// call runs a method for a connection. On commit the same transaction has
// stored the result in _calls and appended a '_call' marker to the log; the
// loop delivers the ack when it reads the marker, in the frame that carries
// the transaction's effects. A call id seen before returns the stored result,
// delivered once the loop has passed the original commit. Errors (nothing
// committed) are answered without waiting for the log.
func (e *Engine) call(c *conn, id, name string, args Args) {
	defer e.Notify()
	answer := func(seq uint64, msg []byte) {
		e.push(request{kind: reqAck, c: c, seq: seq, msg: msg})
	}
	if id == "" {
		answer(0, ackError(id, "bad_request", "missing call id"))
		return
	}
	fn := e.methods[name]
	if fn == nil {
		answer(0, ackError(id, "not_found", "unknown method "+jq(name)))
		return
	}
	j := &callJob{c: c, id: id, name: name, fn: fn, args: args, t0: time.Now()}
	if e.writer != nil {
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

// runSolo runs one call in a transaction of its own.
func (e *Engine) runSolo(j *callJob) {
	var began, ended time.Time
	err := e.app.RunInTransaction(func(tx core.App) error {
		began = time.Now()
		defer func() { ended = time.Now() }()
		return e.runCall(tx, j)
	})
	if j.err == nil {
		j.err = err // the commit failed
	}
	if err == nil {
		e.timing.calls([]*callJob{j}, began, ended, time.Now())
	}
}

// runCall runs one call inside tx: the duplicate check, the method, and the
// '_call' marker and _calls row. A method error is stored in j.err and returned.
func (e *Engine) runCall(tx core.App, j *callJob) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("method %s panicked: %v", j.name, r)
		}
		j.err = err
	}()
	var user string
	err = tx.DB().NewQuery("SELECT user, result, seq FROM _calls WHERE id = {:id}").
		Bind(dbx.Params{"id": j.id}).Row(&user, &j.dupResult, &j.dupSeq)
	if err == nil {
		if user != j.c.user {
			j.dupSeq = 0
			return &Error{"conflict", "call id used by another user"}
		}
		return nil // retried call: no new effects
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	res, err := j.fn(&MethodCtx{App: tx, User: j.c.user, CallID: j.id}, j.args)
	if err != nil {
		return err
	}
	result, err := json.Marshal(res)
	if err != nil {
		return err
	}
	marker, _ := json.Marshal(map[string]any{"conn": j.c.id, "result": json.RawMessage(result)})
	r, err := tx.DB().NewQuery("INSERT INTO _changes (tbl, rid, old, new) VALUES ('_call', {:id}, NULL, {:m})").
		Bind(dbx.Params{"id": j.id, "m": string(marker)}).Execute()
	if err != nil {
		return err
	}
	seq, err := r.LastInsertId()
	if err != nil {
		return err
	}
	_, err = tx.DB().NewQuery("INSERT INTO _calls (id, user, result, seq, created) VALUES ({:id}, {:u}, {:r}, {:s}, {:t})").
		Bind(dbx.Params{"id": j.id, "u": j.c.user, "r": string(result), "s": seq, "t": time.Now().UnixMilli()}).Execute()
	return err
}
