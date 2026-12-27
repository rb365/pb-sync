package main

import (
	"fmt"
	gosync "sync"
	"testing"

	"github.com/pocketbase/pocketbase/core"

	pbsync "pbsync/sync"
)

// TestGroupCommit runs concurrent calls through the group-commit writer:
// calls that write and then fail (forcing a batch to be rolled back and
// replayed), retried call ids inside and across batches, and plain sends.
// Every successful call must be committed exactly once with its marker,
// every failed one not at all, the log must have no gaps, and a
// subscriber's store must match the oracle.
func TestGroupCommit(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{GroupCommit: 16, Timing: true}, 8, 4, 2, func(eng *pbsync.Engine) {
		// writes a message, then fails if asked: the write must not survive
		eng.Method("test.writeThenFail", func(c *pbsync.MethodCtx, a pbsync.Args) (any, error) {
			col, err := c.App.FindCachedCollectionByNameOrId("messages")
			if err != nil {
				return nil, err
			}
			m := core.NewRecord(col)
			m.Set("conversation", cid(1))
			m.Set("author", c.User)
			m.Set("text", a.Str("text"))
			if err := c.App.Save(m); err != nil {
				return nil, err
			}
			if a.Bool("fail") {
				return nil, pbsync.BadRequest("failed on purpose")
			}
			return map[string]any{"id": m.Id}, nil
		})
	})
	logBefore := countRows(t, ts, "SELECT count(*) FROM _changes", nil)
	watcher := dial(t, ts, uid(1))
	watcher.subWait("conv", "conversation", map[string]any{"conversation": cid(1)})

	// Eight users, each with two connections: the second sends a copy of
	// every fifth call of the first (same id, same user) at the same time, so
	// retried ids land in the same batch or in a neighbouring one.
	const perClient = 30
	var clients, twins []*client
	for i := 1; i <= 8; i++ {
		clients = append(clients, dial(t, ts, uid(i)))
		twins = append(twins, dial(t, ts, uid(i)))
	}
	type sent struct {
		id   string
		fail bool
		twin bool // also sent by the twin connection
		m    string
		args map[string]any
	}
	calls := make([][]sent, len(clients))
	for i := range clients {
		for k := 0; k < perClient; k++ {
			s := sent{id: fmt.Sprintf("gc-%d-%d", i, k), m: "test.writeThenFail"}
			s.args = map[string]any{"text": s.id}
			switch {
			case k%7 == 3:
				s.fail, s.args["fail"] = true, true
			case k%2 == 0:
				s.m = "messages.send"
				s.args["conversation"] = cid(1 + k%4)
			}
			s.twin = k%5 == 4
			calls[i] = append(calls[i], s)
		}
	}
	var wg gosync.WaitGroup
	send := func(c *client, list []sent, twinOnly bool) {
		defer wg.Done()
		for _, s := range list {
			if !twinOnly || s.twin {
				c.send(map[string]any{"t": "call", "id": s.id, "m": s.m, "args": s.args})
			}
		}
	}
	for i := range clients {
		wg.Add(2)
		go send(clients[i], calls[i], false)
		go send(twins[i], calls[i], true)
	}
	wg.Wait()

	okCalls := 0
	check := func(c *client, list []sent, twinOnly bool) {
		n := 0
		for _, s := range list {
			if !twinOnly || s.twin {
				n++
			}
		}
		c.wait("all acks", func() bool { return len(c.acks) >= n })
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, s := range list {
			if twinOnly && !s.twin {
				continue
			}
			a := c.acks[s.id]
			switch {
			case s.fail && (a.err == nil || a.err.Code != "bad_request"):
				t.Errorf("call %s: want bad_request, got %+v", s.id, a)
			case !s.fail && a.err != nil:
				t.Errorf("call %s: %+v", s.id, a.err)
			case !s.fail && !twinOnly:
				okCalls++
			}
		}
	}
	for i := range clients {
		check(clients[i], calls[i], false)
		check(twins[i], calls[i], true)
	}
	if n := countRows(t, ts, "SELECT count(*) FROM messages WHERE text LIKE 'gc-%'", nil); n != okCalls {
		t.Errorf("%d messages written, want %d (one per successful call id)", n, okCalls)
	}
	if n := countRows(t, ts, "SELECT count(*) FROM _calls WHERE id LIKE 'gc-%'", nil); n != okCalls {
		t.Errorf("%d _calls rows, want %d", n, okCalls)
	}
	// two log entries per successful call (the message and the marker), no gaps
	if n := countRows(t, ts, "SELECT count(*) FROM _changes", nil) - logBefore; n != 2*okCalls {
		t.Errorf("%d new log entries, want %d", n, 2*okCalls)
	}
	if gaps := countRows(t, ts, "SELECT max(seq) - min(seq) + 1 - count(*) FROM _changes", nil); gaps != 0 {
		t.Errorf("log has %d gaps", gaps)
	}
	// batching depends on scheduling; the checks above hold either way
	tm := ts.eng.Timing(false)
	t.Logf("%d calls in %d transactions, %d batches replayed", tm.Calls, tm.Transactions, tm.Replays)
	watcher.call("test.barrier", nil)
	checkSub(t, ts, watcher, "conv", "conversation", map[string]any{"conversation": cid(1)})
	ts.checkVerify()
}
