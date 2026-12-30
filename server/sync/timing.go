package sync

import (
	"sync/atomic"
	"time"

	"github.com/pocketbase/pocketbase/core"
)

// timing accumulates where the write path and the loop spend their time
// (Options.Timing). A nil *timing records nothing.
type timing struct {
	nCalls, nTxs, nReplays        atomic.Int64
	callWait, callRun, callCommit atomic.Int64 // ns
	callHooks, callMethod         atomic.Int64 // ns
	nIters, nEntries, nFrames     atomic.Int64
	frameBytes                    atomic.Int64
	loopRead, loopApply           atomic.Int64 // ns
	loopRest, loopSend, loopTotal atomic.Int64 // ns
}

// txTimes are the moments of one write transaction.
type txTimes struct {
	began, ended, committed time.Time // committed stays zero after a rollback
}

// begin is called first thing inside the transaction. Its OnComplete
// callback is the transaction's first, so it runs right after COMMIT and
// before the after-commit hooks PocketBase registered for saved records.
func (tt *txTimes) begin(tx core.App) {
	tt.began = time.Now()
	if info := tx.TxInfo(); info != nil {
		info.OnComplete(func(err error) error {
			if err == nil {
				tt.committed = time.Now()
			}
			return nil
		})
	}
}

func (tt *txTimes) end() { tt.ended = time.Now() }

// calls records a committed transaction holding jobs: wait is arrival to
// transaction start (writer queue and write connection), run is the calls'
// work inside the transaction, commit is COMMIT, hooks are PocketBase's
// after-commit callbacks (they run after the write connection is released).
func (t *timing) calls(jobs []*callJob, tt *txTimes) {
	if t == nil {
		return
	}
	done := time.Now()
	if tt.committed.IsZero() {
		tt.committed = done
	}
	t.nTxs.Add(1)
	t.nCalls.Add(int64(len(jobs)))
	for _, j := range jobs {
		t.callWait.Add(int64(tt.began.Sub(j.t0)))
	}
	t.callRun.Add(int64(tt.ended.Sub(tt.began)))
	t.callCommit.Add(int64(tt.committed.Sub(tt.ended)))
	t.callHooks.Add(int64(done.Sub(tt.committed)))
}

func (t *timing) now() (now time.Time) {
	if t != nil {
		now = time.Now()
	}
	return now
}

func (t *timing) method(began time.Time) {
	if t != nil {
		t.callMethod.Add(int64(time.Since(began)))
	}
}

func (t *timing) replay() {
	if t != nil {
		t.nReplays.Add(1)
	}
}

// loopPhases are the moments of one loop iteration that read log entries.
type loopPhases struct {
	start, read, applied, requests, sent time.Time
	entries, frames, bytes               int
}

func (t *timing) loop(p *loopPhases) {
	if t == nil || p.entries == 0 {
		return
	}
	t.nIters.Add(1)
	t.nEntries.Add(int64(p.entries))
	t.nFrames.Add(int64(p.frames))
	t.frameBytes.Add(int64(p.bytes))
	t.loopRead.Add(int64(p.read.Sub(p.start)))
	t.loopApply.Add(int64(p.applied.Sub(p.read)))
	t.loopRest.Add(int64(p.requests.Sub(p.applied)))
	t.loopSend.Add(int64(p.sent.Sub(p.requests)))
	t.loopTotal.Add(int64(p.sent.Sub(p.start)))
}

// TimingReport is a snapshot of the counters (Options.Timing). Call times
// are microseconds per call; loop times are microseconds per log entry.
type TimingReport struct {
	Calls, Transactions, Replays int64
	CallsPerTx                   float64
	WaitUs                       float64 // arrival to transaction start
	RunUs                        float64 // dup check, method, marker and _calls row
	MethodUs                     float64 // the method's part of RunUs (of all calls, also failed ones)
	CommitUs                     float64 // COMMIT
	HooksUs                      float64 // PocketBase's after-commit hooks (outside the write connection)

	Iterations, Entries, Frames int64
	FrameBytes                  int64
	EntriesPerIteration         float64
	ReadUs                      float64 // begin the read snapshot, read and parse the entries
	ApplyUs                     float64 // apply to subscriptions, encode their changes
	RestUs                      float64 // revocation, requests, pending acks, grace
	SendUs                      float64 // encode and queue frames
	LoopUs                      float64 // whole iteration
}

// Timing returns the counters (zero without Options.Timing); reset zeroes them.
func (e *Engine) Timing(reset bool) TimingReport {
	t := e.timing
	if t == nil {
		return TimingReport{}
	}
	per := func(v *atomic.Int64, n int64) float64 {
		if n == 0 {
			return 0
		}
		return float64(v.Load()) / float64(n) / 1e3
	}
	calls, en := t.nCalls.Load(), t.nEntries.Load()
	r := TimingReport{
		Calls: calls, Transactions: t.nTxs.Load(), Replays: t.nReplays.Load(),
		WaitUs: per(&t.callWait, calls), RunUs: per(&t.callRun, calls), MethodUs: per(&t.callMethod, calls), CommitUs: per(&t.callCommit, calls), HooksUs: per(&t.callHooks, calls),
		Iterations: t.nIters.Load(), Entries: en, Frames: t.nFrames.Load(), FrameBytes: t.frameBytes.Load(),
		ReadUs: per(&t.loopRead, en), ApplyUs: per(&t.loopApply, en), RestUs: per(&t.loopRest, en),
		SendUs: per(&t.loopSend, en), LoopUs: per(&t.loopTotal, en),
	}
	if r.Transactions > 0 {
		r.CallsPerTx = float64(calls) / float64(r.Transactions)
	}
	if r.Iterations > 0 {
		r.EntriesPerIteration = float64(en) / float64(r.Iterations)
	}
	if reset {
		for _, v := range []*atomic.Int64{&t.nCalls, &t.nTxs, &t.nReplays, &t.callWait, &t.callRun, &t.callCommit, &t.callHooks, &t.callMethod,
			&t.nIters, &t.nEntries, &t.nFrames, &t.frameBytes, &t.loopRead, &t.loopApply, &t.loopRest, &t.loopSend, &t.loopTotal} {
			v.Store(0)
		}
	}
	return r
}
