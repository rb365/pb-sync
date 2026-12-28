package sync

import (
	"errors"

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
// If a call of a batch fails, the batch is rolled back and each of its calls
// runs again in a transaction of its own; the error a client gets always
// comes from such a solo run. A method of a batched call can therefore run
// twice (the first run rolled back), as with any optimistic retry, so it must
// not have effects outside the transaction. A SAVEPOINT per call would avoid
// the re-run, but PocketBase registers a saved record's after-success hooks
// on the transaction, not on the savepoint, so a call rolled back to its
// savepoint would still fire them when the batch commits.

type groupWriter struct {
	e   *Engine
	max int
	q   chan *callJob
}

func (e *Engine) startWriter() {
	if e.opts.GroupCommit <= 1 {
		return
	}
	e.writer = &groupWriter{e: e, max: e.opts.GroupCommit, q: make(chan *callJob, 1024)}
	go e.writer.run()
}

// submit hands a call to the writer and waits until it has committed or failed.
func (w *groupWriter) submit(j *callJob) {
	j.done = make(chan struct{})
	select {
	case w.q <- j:
	case <-w.e.stop:
		j.err = errors.New("server stopping")
		return
	}
	select {
	case <-j.done:
	case <-w.e.stop:
		<-j.done // the writer finishes the batch it has started
	}
}

func (w *groupWriter) run() {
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
			close(j.done)
		}
	}
}

// errInBatch aborts a batch transaction when one of its calls failed.
var errInBatch = errors.New("a call of the batch failed")

// runBatch commits the batch's calls in one transaction. If one of them
// fails, the batch is rolled back and every call runs alone. (Running the
// batch again without the failed call was tried and was slower: with 5% of
// calls failing, 1,650 against 2,050 writes/s. The method's reads, not the
// commit, are most of a call's cost, and a retry repeats them for the whole
// batch.)
func (w *groupWriter) runBatch(batch []*callJob) {
	e := w.e
	if len(batch) == 1 {
		e.runSolo(batch[0])
		return
	}
	var tt txTimes
	err := e.inTx(&tt, func(tx core.App) error {
		sc := e.newStmtCache(tx)
		for _, j := range batch {
			if err := e.runCall(tx, sc, j); err != nil {
				return errInBatch
			}
		}
		return nil
	})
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
