package main

import (
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/pocketbase/dbx"

	pbsync "pbsync/sync"
)

// TestIndexScale measures the loop's time per applied write with N
// conversation subscriptions over distinct roots, with the routing index on
// and off. It is skipped unless INDEX_BENCH is set (INDEX_BENCH=20000).
func TestIndexScale(t *testing.T) {
	n, _ := strconv.Atoi(os.Getenv("INDEX_BENCH"))
	if n == 0 {
		t.Skip("set INDEX_BENCH=<subscriptions>, e.g. 20000")
	}
	const writes = 300
	for _, noIndex := range []bool{false, true} {
		t.Run(fmt.Sprintf("noindex=%v", noIndex), func(t *testing.T) {
			// n conversations in all: n*4/5 open plus n/5 closed, 3 messages each
			ts := newTestServer(t, pbsync.Options{Poll: -1, NoIndex: noIndex, Queue: 1 << 16}, 20, n*4/5, 3, nil)
			c := dial(t, ts, uid(1))
			start := time.Now()
			for i := 1; i <= n; i++ {
				c.sub(fmt.Sprint("s", i), "conversation", map[string]any{"conversation": cid(i)}, nil)
			}
			ready := 0
			c.waitFor(10*time.Minute, "all subscriptions", func() bool {
				for ; ready < n; ready++ {
					if s := c.subs[fmt.Sprint("s", ready+1)]; !s.ready {
						return false
					}
				}
				return true
			})
			if st := ts.eng.Stats(); st.Subscriptions != n {
				t.Fatalf("%d subscriptions, want %d", st.Subscriptions, n)
			}
			setup := time.Since(start)

			r := rand.New(rand.NewSource(1))
			before := ts.eng.Stats()
			wall := time.Now()
			for w := 0; w < writes; w++ {
				conv := cid(1 + r.Intn(n))
				ts.exec("INSERT INTO messages (id, conversation, author, text, internal, created) VALUES ({:id}, {:c}, {:a}, 'bench', 0, {:cr})",
					dbx.Params{"id": fmt.Sprintf("b%014d", w), "c": conv, "a": uid(1 + r.Intn(20)),
						"cr": time.Now().UTC().Format("2006-01-02 15:04:05.000Z")})
				if a := c.call("test.barrier", nil); a.err != nil { // one batch: the insert and the call marker
					t.Fatal(a.err)
				}
			}
			after := ts.eng.Stats()
			iters := after.Iterations - before.Iterations
			loop := after.LoopTime - before.LoopTime
			t.Logf("%d subscriptions (setup %s), index=%v: %d writes in %d loop iterations, loop time %s per write, wall %s per write (write + call + ack)",
				n, setup.Round(time.Millisecond), !noIndex, writes, iters, (loop / writes).Round(time.Microsecond),
				(time.Since(wall) / writes).Round(time.Microsecond))
		})
	}
}
