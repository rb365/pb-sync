package sync

import (
	"errors"
	"reflect"
	gosync "sync"
	"unsafe"

	"github.com/pocketbase/pocketbase/core"
)

// Group commit (Options.GroupCommit > 1): calls are handed to one writer
// goroutine, which runs every call waiting at that moment (up to
// GroupCommit) in one transaction and commits once. Nothing waits for a
// batch to fill: a call that finds the writer idle runs alone at once. Each
// call still writes its own effects, '_call' marker and _calls row, so the
// loop reads the same log as with one transaction per call, and seq order
// is commit order.
//
// Each call of a batch runs in a savepoint: one that fails takes back only its
// own writes, and the others commit. PocketBase knows transactions but not
// savepoints: the after-success hooks of records saved through App are kept
// with the transaction and run when it commits. So those of a failed call are
// taken out of PocketBase's list (hookList) and told that they failed.
//
// Only when the transaction itself breaks (the disk is full, COMMIT fails) is
// nothing of it left, and then every call runs again in a transaction of its
// own. That is the one case in which a method runs twice, the first time
// without effect.

type groupWriter struct {
	e     *Engine
	max   int
	q     chan *callJob
	ended chan struct{} // closed when the writer has stopped
}

func (e *Engine) startWriter() {
	if e.opts.GroupCommit <= 1 {
		return
	}
	if !hookListKnown {
		e.app.Logger().Warn("pbsync: this version of PocketBase keeps after-commit hooks in an unknown way; " +
			"a batch with a failed call that saved records will run again")
	}
	e.writer = &groupWriter{e: e, max: e.opts.GroupCommit, q: make(chan *callJob, 1024), ended: make(chan struct{})}
	go e.writer.run()
}

// submit hands a call to the writer and waits until it has committed or failed.
func (w *groupWriter) submit(j *callJob) {
	j.done = make(chan struct{})
	select {
	case w.q <- j:
	case <-w.ended:
		j.err = errStopping
		return
	}
	select {
	case <-j.done:
	case <-w.ended:
		select {
		case <-j.done: // in the last batch
		default:
			j.err = errStopping
		}
	}
}

var errStopping = errors.New("server stopping")

// enqueue hands a call to the writer, which answers it (Options.QueueCalls).
// It waits only while the connection has its share of calls in the queue: the
// calls of one connection run in the order they were sent, and one that sends
// very many does not make the others wait behind all of them.
func (w *groupWriter) enqueue(j *callJob) {
	select {
	case j.c.slots <- struct{}{}:
	case <-w.ended:
		return // the connection is about to be closed; the client sends the call again
	}
	select {
	case w.q <- j:
	case <-w.ended:
	}
}

func (w *groupWriter) run() {
	defer close(w.ended)
	for {
		var first *callJob
		select {
		case <-w.e.stop:
			return
		case first = <-w.q:
		}
		batch := []*callJob{first}
	fill:
		for len(batch) < w.max {
			select {
			case j := <-w.q:
				batch = append(batch, j)
			default:
				break fill
			}
		}
		ok := w.e.guard("the group-commit writer", func() { w.runBatch(batch) })
		for _, j := range batch {
			if !ok && !j.settled {
				j.err = errPanic()
			}
			if j.done != nil {
				close(j.done)
			} else {
				<-j.c.slots
				w.e.answer(j)
			}
		}
		w.e.Notify()
	}
}

// errInBatch aborts a batch transaction.
var errInBatch = errors.New("the transaction of the batch cannot go on")

// runBatch commits the batch's calls in one transaction.
func (w *groupWriter) runBatch(batch []*callJob) {
	e := w.e
	if len(batch) == 1 {
		e.runSolo(batch[0])
		return
	}
	var tt txTimes
	var failed []failedHooks
	err := e.inTx(&tt, func(tx core.App) error {
		st := e.stmts(tx)
		for _, j := range batch {
			if e.opts.NoSavepoint {
				if e.runCall(tx, st, j) != nil {
					return errInBatch
				}
				continue
			}
			if _, _, err := st.exec("SAVEPOINT call"); err != nil {
				return errInBatch
			}
			before := hookList(tx).len()
			if err := e.runCall(tx, st, j); err != nil {
				if _, _, err := st.exec("ROLLBACK TO call"); err != nil {
					return errInBatch // SQLite has rolled the transaction back itself
				}
				hooks, ok := hookList(tx).cut(before)
				if !ok {
					return errInBatch
				}
				if len(hooks) > 0 {
					failed = append(failed, failedHooks{err, hooks})
				}
			}
			if _, _, err := st.exec("RELEASE call"); err != nil {
				return errInBatch
			}
		}
		return nil
	})
	// Whatever became of the transaction, these calls were rolled back to their
	// savepoints, and their hooks are no longer in PocketBase's list.
	for _, f := range failed {
		f.run(e)
	}
	if err == nil {
		for _, j := range batch {
			j.settled = true
		}
		e.timing.calls(batch, &tt)
		return
	}
	e.timing.replay()
	for _, j := range batch {
		j.dupSeq, j.dupResult, j.err = 0, "", nil
		e.runSolo(j)
	}
}

// failedHooks are the after-commit hooks of a call that was rolled back to its
// savepoint. With an error, PocketBase's hooks run the "after error" handlers
// instead (the file field, for one, then removes the uploaded files). They run
// once the write connection is free, as after a rolled back transaction.
type failedHooks struct {
	err   error
	hooks []func(error) error
}

func (f failedHooks) run(e *Engine) {
	e.guard("the hooks of a failed call", func() {
		for _, h := range f.hooks {
			if err := h(f.err); err != nil {
				e.app.Logger().Warn("pbsync: after-error hook failed", "error", err)
			}
		}
	})
}

// afterHooks is PocketBase's list of functions to run when a transaction ends
// (core.TxAppInfo.afterFuncs, filled by OnComplete). The field is not exported;
// hookListKnown checks that it is what it was in v0.40. If it is not, or there
// is no list, a failed call that may have added to it has its batch replayed.
type afterHooks struct {
	mu   *gosync.Mutex
	list *[]func(error) error
}

var hooksField, hooksMu, hookListKnown = func() (list, mu reflect.StructField, ok bool) {
	t := reflect.TypeFor[core.TxAppInfo]()
	list, ok1 := t.FieldByName("afterFuncs")
	mu, ok2 := t.FieldByName("mu")
	return list, mu, ok1 && ok2 && list.Type == reflect.TypeFor[[]func(error) error]() && mu.Type == reflect.TypeFor[gosync.Mutex]()
}()

func hookList(tx core.App) afterHooks {
	info := tx.TxInfo()
	if !hookListKnown || info == nil {
		return afterHooks{}
	}
	p := unsafe.Pointer(info)
	return afterHooks{(*gosync.Mutex)(unsafe.Add(p, hooksMu.Offset)), (*[]func(error) error)(unsafe.Add(p, hooksField.Offset))}
}

func (h afterHooks) len() int {
	if h.list == nil {
		return -1
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(*h.list)
}

// cut removes and returns the functions added since the list had n.
func (h afterHooks) cut(n int) (cut []func(error) error, ok bool) {
	if h.list == nil {
		return nil, false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	cut = append(cut, (*h.list)[n:]...)
	clear((*h.list)[n:])
	*h.list = (*h.list)[:n]
	return cut, true
}
