package sync

import (
	"sync/atomic"
	"time"
)

// timing accumulates where the write path and the loop spend their time
// (Options.Timing). A nil *timing records nothing.
type timing struct {
	calls_, txs, replays_                      atomic.Int64
	callWait, callRun, callCommit              atomic.Int64 // ns
	iters, entries, frames, frameBytes         atomic.Int64
	loopRead, loopApply, loopReqs, loopSend    atomic.Int64 // ns
	loopTotal                                  atomic.Int64 // ns
}

// calls records a committed transaction holding jobs: wait is arrival to
// transaction start (queue and write connection), run is the calls' work
// inside the transaction, commit is COMMIT plus PocketBase's after-commit hooks.
func (t *timing) calls(jobs []*callJob, began, ended, committed time.Time) {
	if t == nil {
		return
	}
	t.txs.Add(1)
	t.calls_.Add(int64(len(jobs)))
	for _, j := range jobs {
		t.callWait.Add(int64(began.Sub(j.t0)))
	}
	t.callRun.Add(int64(ended.Sub(began)))
	t.callCommit.Add(int64(committed.Sub(ended)))
}

func (t *timing) replay() {
	if t != nil {
		t.replays_.Add(1)
	}
}

func (t *timing) add(f *atomic.Int64, d time.Duration) {
	if t != nil {
		f.Add(int64(d))
	}
}

// TimingReport is a snapshot of the counters (Options.Timing), in microseconds
// per call or per log entry.
type TimingReport struct {
	Calls, Transactions, Replays      int64
	CallsPerTx                        float64
	WaitUs, RunUs, CommitUs           float64 // per call; run and commit are per transaction / calls in it
	Iterations, Entries, Frames       int64
	FrameBytes                        int64
	ReadUs, ApplyUs, RequestsUs       float64 // per log entry
	SendUs, LoopUs                    float64 // per log entry
	EntriesPerIteration               float64
}

// Timing returns the counters; reset zeroes them afterwards.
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
	calls, en := t.calls_.Load(), t.entries.Load()
	r := TimingReport{
		Calls: calls, Transactions: t.txs.Load(), Replays: t.replays_.Load(),
		WaitUs: per(&t.callWait, calls), RunUs: per(&t.callRun, calls), CommitUs: per(&t.callCommit, calls),
		Iterations: t.iters.Load(), Entries: en, Frames: t.frames.Load(), FrameBytes: t.frameBytes.Load(),
		ReadUs: per(&t.loopRead, en), ApplyUs: per(&t.loopApply, en), RequestsUs: per(&t.loopReqs, en),
		SendUs: per(&t.loopSend, en), LoopUs: per(&t.loopTotal, en),
	}
	if r.Transactions > 0 {
		r.CallsPerTx = float64(calls) / float64(r.Transactions)
	}
	if r.Iterations > 0 {
		r.EntriesPerIteration = float64(en) / float64(r.Iterations)
	}
	if reset {
		for _, v := range []*atomic.Int64{&t.calls_, &t.txs, &t.replays_, &t.callWait, &t.callRun, &t.callCommit,
			&t.iters, &t.entries, &t.frames, &t.frameBytes, &t.loopRead, &t.loopApply, &t.loopReqs, &t.loopSend, &t.loopTotal} {
			v.Store(0)
		}
	}
	return r
}
