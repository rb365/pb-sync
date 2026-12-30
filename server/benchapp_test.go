package main

// The bench app's queries and methods. server-bun/test/bench.test.ts asserts
// the same of the other server.

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	pbsync "pbsync/sync"
)

func TestBenchApp(t *testing.T) {
	bench.on, bench.items, bench.bigItems = true, 3, 700
	defer func() { bench.on = false }()
	for _, group := range []int{0, 32} {
		t.Run(fmt.Sprint("group-commit ", group), func(t *testing.T) {
			ts := newTestServer(t, pbsync.Options{Verify: true, GroupCommit: group}, 3, 2, 1, nil)
			ts.exec("DELETE FROM roles WHERE user = '"+uid(3)+"'", nil)
			a, b, outsider := dial(t, ts, uid(1)), dial(t, ts, uid(2)), dial(t, ts, uid(3))
			list := map[string]any{"workspace": ws1}
			b.subWait("l", "items.list", list)
			b.subWait("top", "items.list", map[string]any{"workspace": ws1, "limit": 2})
			b.subWait("big", "items.list", map[string]any{"workspace": bigWorkspaceID})
			b.subWait("slow", "bench.slowList", map[string]any{"workspace": ws1, "ms": 5})
			size := func(id string) int { return len(b.subs[id].levels[0]) }
			if size("l") != 3 || size("top") != 2 || size("big") != 700 || size("slow") != 3 {
				t.Fatal("sizes", size("l"), size("top"), size("big"), size("slow"))
			}
			text := func(id string) string { s, _ := b.subs["l"].levels[0][id].row["text"].(string); return s }

			id := resultID(t, a.call("items.add", map[string]any{"workspace": ws1, "text": "new"}))
			b.wait("the new item", func() bool { return text(id) == "new" })
			if r := b.subs["l"].levels[0][id].row; r["pos"] != 4.0 || r["done"] != false || r["note"] != "" {
				t.Fatal(r)
			}
			note := strings.Repeat("n", 300_000)
			resultID(t, a.call("items.update", map[string]any{"id": id, "done": true, "note": note, "pos": 0.5}))
			b.wait("the change", func() bool {
				r := b.subs["l"].levels[0][id].row
				_, top := b.subs["top"].levels[0][id]
				return r["done"] == true && r["note"] == note && r["text"] == "new" && top
			})
			resultID(t, a.call("items.remove", map[string]any{"id": id}))
			b.wait("the removal", func() bool { return size("l") == 3 && size("top") == 2 })

			var n CountResult
			if r := a.call("items.bulkAdd", map[string]any{"workspace": ws1, "n": 250}); r.err != nil || json.Unmarshal(r.result, &n) != nil || n.Count != 250 {
				t.Fatal(r)
			}
			b.wait("all rows in one frame", func() bool { return size("l") == 253 })
			if got := b.subs["l"].lastCh; got != 250 {
				t.Fatal("changes in the last frame:", got)
			}

			for _, m := range []string{"bench.burn", "bench.sleep"} {
				start := time.Now()
				resultID(t, a.call(m, map[string]any{"ms": 60}))
				if d := time.Since(start); d < 55*time.Millisecond {
					t.Error(m, "took only", d)
				}
			}

			for _, x := range []struct {
				c    *client
				m    string
				args map[string]any
				code string
			}{
				{outsider, "items.add", map[string]any{"workspace": ws1, "text": "x"}, "forbidden"},
				{outsider, "items.update", map[string]any{"id": "i00000000000001", "text": "x"}, "forbidden"},
				{outsider, "items.remove", map[string]any{"id": "i00000000000001"}, "forbidden"},
				{outsider, "items.bulkAdd", map[string]any{"workspace": ws1, "n": 1}, "forbidden"},
				{a, "items.update", map[string]any{"id": "nope", "text": "x"}, "not_found"},
				{a, "items.bulkAdd", map[string]any{"workspace": ws1, "n": 0}, "bad_args"},
				{a, "bench.burn", map[string]any{"ms": -1}, "bad_args"},
			} {
				if r := x.c.call(x.m, x.args); r.err == nil || r.err.Code != x.code {
					t.Errorf("%s %v: %+v, want %s", x.m, x.args, r.err, x.code)
				}
			}
			outsider.subWait("l", "items.list", list)
			if e := outsider.subs["l"].err; e == nil || e.Code != "forbidden" {
				t.Error("an outsider reads the list:", e)
			}
			ts.checkVerify()
		})
	}
}

// Without the flag there is no trace of the bench app.
func TestNoBenchApp(t *testing.T) {
	ts := newTestServer(t, pbsync.Options{}, 1, 1, 1, nil)
	if c, _ := ts.app.FindCollectionByNameOrId("items"); c != nil {
		t.Error("the collection exists")
	}
	if r := dial(t, ts, uid(1)).call("bench.burn", map[string]any{"ms": 1}); r.err == nil || r.err.Code != "not_found" {
		t.Error(r)
	}
}
