package sync

import (
	"encoding/json"
	"fmt"
	"runtime/debug"
	"time"
)

// A panic must not end the process: it holds every client's connection. Each
// goroutine and timer runs its work through guard, and user functions have a
// guard of their own, so that a panic costs one subscription, join, call or
// connection. Only a panic in the loop itself costs more: see resetLoop.

// guard runs fn and reports whether it returned; a panic is logged and counted.
func (e *Engine) guard(where string, fn func()) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			e.panicked(where, r)
		}
	}()
	fn()
	return true
}

// panicked records a recovered panic. Call it in the deferred function that
// recovered, where the stack still shows the origin.
func (e *Engine) panicked(where string, r any) {
	e.panics.Add(1)
	e.app.Logger().Error("pbsync: panic in "+where, "panic", fmt.Sprint(r), "stack", string(debug.Stack()))
}

// errPanic is what a client is told: the panic's text stays in the server's log.
func errPanic() error { return &Error{"internal", "internal error"} }

// resolve runs a query function and validates its tree. Both are covered: a
// malformed tree would otherwise panic in the loop each time a client asks.
func (e *Engine) resolve(name string, q *queryReg, c *QueryCtx, args json.RawMessage) (node *Node, p *plan, err error) {
	defer func() {
		if r := recover(); r != nil {
			e.panicked("query "+name, r)
			node, p, err = nil, nil, errPanic()
		}
	}()
	if node, err = q.run(c, args); err != nil {
		return nil, nil, err
	}
	if p, err = newPlan(node, e.schema); err != nil {
		return nil, nil, &Error{"bad_query", err.Error()}
	}
	return node, p, nil
}

// resetLoop follows a panic in iterate, which can have left any of the loop's
// state half changed. It does what a restart of the process would: close every
// connection, forget all subscriptions, go to the end of the log. Clients
// reconnect and load everything again; unacknowledged calls are resent and
// found in _calls.
func (e *Engine) resetLoop() {
	e.dropAll(e.conns)
	e.subs, e.subList, e.ix, e.idle = map[string]*sub{}, nil, newIndex(), map[*sub]struct{}{}
	e.conns, e.pending, e.roleSeq, e.nConnSubs = map[uint64]*conn{}, nil, map[string]uint64{}, 0

	e.lookups.subs, e.lookups.changedAt = newLoopLookups().subs, newLoopLookups().changedAt

	var pos uint64
	for {
		err := e.rdb.QueryRow("SELECT COALESCE(MAX(seq), 0) FROM _changes").Scan(&pos)
		if err == nil {
			break
		}
		e.app.Logger().Error("pbsync: reset after a panic", "error", err)
		select {
		case <-e.stop:
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
	// Connections that arrived meanwhile go too: the markers of their calls may
	// be among the entries skipped here. (After the read of MAX(seq): one that
	// arrives later can only commit later entries.)
	e.mu.Lock()
	reqs := e.reqs
	e.reqs = nil
	e.mu.Unlock()
	late := map[uint64]*conn{}
	for _, r := range reqs {
		if r.kind == reqConn {
			late[r.c.id] = r.c
		}
	}
	e.dropAll(late)

	e.pos.Store(pos)
	e.floor = int64(pos)
	e.authSeq = pos // the skipped entries may be changes of auth rows
	st := e.stats.Load().(Stats)
	e.stats.Store(Stats{Pos: pos, Iterations: st.Iterations, LoopTime: st.LoopTime})
}

// dropAll closes connections without touching the subscriptions' state, and
// at once: what is still queued for them may come from the broken iteration.
func (e *Engine) dropAll(cs map[uint64]*conn) {
	for _, c := range cs {
		c.closed = true
		c.subs = map[string]*connSub{}
		c.send.close()
		c.closeNow()
	}
}

// PanicNextBatch makes the next loop iteration that reads log entries panic,
// after it has applied them and before it sends anything. For tests only.
func (e *Engine) PanicNextBatch() { e.testPanic.Store(true) }
