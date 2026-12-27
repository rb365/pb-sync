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
	var dupSeq uint64
	var dupResult string
	err := e.app.RunInTransaction(func(tx core.App) (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("method %s panicked: %v", name, r)
			}
		}()
		var user string
		err = tx.DB().NewQuery("SELECT user, result, seq FROM _calls WHERE id = {:id}").
			Bind(dbx.Params{"id": id}).Row(&user, &dupResult, &dupSeq)
		if err == nil {
			if user != c.user {
				return &Error{"conflict", "call id used by another user"}
			}
			return nil // retried call: no new effects
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		res, err := fn(&MethodCtx{App: tx, User: c.user, CallID: id}, args)
		if err != nil {
			return err
		}
		result, err := json.Marshal(res)
		if err != nil {
			return err
		}
		marker, _ := json.Marshal(map[string]any{"conn": c.id, "result": json.RawMessage(result)})
		r, err := tx.DB().NewQuery("INSERT INTO _changes (tbl, rid, old, new) VALUES ('_call', {:id}, NULL, {:m})").
			Bind(dbx.Params{"id": id, "m": string(marker)}).Execute()
		if err != nil {
			return err
		}
		seq, err := r.LastInsertId()
		if err != nil {
			return err
		}
		_, err = tx.DB().NewQuery("INSERT INTO _calls (id, user, result, seq, created) VALUES ({:id}, {:u}, {:r}, {:s}, {:t})").
			Bind(dbx.Params{"id": id, "u": c.user, "r": string(result), "s": seq, "t": time.Now().UnixMilli()}).Execute()
		return err
	})
	switch {
	case err != nil:
		code, msg := errorCode(err)
		answer(0, ackError(id, code, msg))
	case dupSeq > 0:
		answer(dupSeq, ackResult(id, json.RawMessage(dupResult)))
	}
	// otherwise the loop answers from the marker
}
