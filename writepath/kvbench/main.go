// Command kvbench is a ceiling measurement for an LSM key-value store in
// place of SQLite: one messages.send modelled as two point reads (the
// conversation row, the caller's role key) and one atomic batch (message row,
// index key (conversation, created, id), change-log entry under a
// monotonically increasing sequence). Also the sync engine's three read
// shapes. Store: Pebble (default) or RocksDB (-tags rocks, cgo).
//
//	kvbench -dir /path -conc 8 -sync=false -order locked
//	kvbench -dir /path -reads
package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// store is the minimal interface both engines implement.
type store interface {
	Get(key []byte) ([]byte, error) // nil, nil when missing
	// Write applies sets atomically; sync makes the commit durable before returning.
	Write(kvs [][2][]byte, sync bool) error
	// Scan visits keys with prefix in order (reverse: descending), until fn returns false.
	Scan(prefix []byte, reverse bool, fn func(k, v []byte) bool) error
	Close() error
}

var openStore func(dir string) (store, error) // set by the engine file
var engineName string

var (
	dir    = flag.String("dir", "", "directory (required; wiped)")
	conc   = flag.Int("conc", 1, "concurrent writers")
	writes = flag.Int("writes", 20000, "writes")
	syncF  = flag.Bool("sync", false, "sync (fsync) on every commit")
	order  = flag.String("order", "locked", "locked: log seq assigned and batch committed under one mutex (log order = commit order) | free: seq from an atomic counter, commits run concurrently (log order may differ from commit order)")
	reads  = flag.Bool("reads", false, "measure the three read shapes instead of writes")
)

const tsLayout = "2006-01-02 15:04:05.000Z"

func main() {
	flag.Parse()
	if *dir == "" {
		fmt.Fprintln(os.Stderr, "need -dir")
		os.Exit(2)
	}
	os.RemoveAll(*dir)
	s, err := openStore(*dir)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer s.Close()
	if err := seed(s); err != nil {
		fmt.Fprintln(os.Stderr, "seed:", err)
		os.Exit(1)
	}
	if *reads {
		readShapes(s)
		return
	}
	writeBench(s)
}

func seqKey(seq uint64) []byte {
	k := make([]byte, 4+8)
	copy(k, "log/")
	binary.BigEndian.PutUint64(k[4:], seq)
	return k
}

func seed(s store) error {
	now := time.Now().UTC()
	ts := now.Format(tsLayout)
	var kvs [][2][]byte
	flush := func() error {
		err := s.Write(kvs, false)
		kvs = kvs[:0]
		return err
	}
	put := func(k string, v any) error {
		b, _ := json.Marshal(v)
		if v == nil {
			b = nil
		}
		kvs = append(kvs, [2][]byte{[]byte(k), b})
		if len(kvs) >= 1000 {
			return flush()
		}
		return nil
	}
	for i := 1; i <= 500; i++ {
		u := fmt.Sprintf("u%014d", i)
		put("u/"+u, map[string]any{"id": u, "name": fmt.Sprintf("Agent %d", i), "created": ts})
		put("r/"+u+"/ws0000000000001/agent", nil)
	}
	for j := 1; j <= 250; j++ {
		c := fmt.Sprintf("c%014d", j)
		status := "open"
		if j > 200 {
			status = "closed"
		}
		put("c/"+c, map[string]any{"id": c, "workspace": "ws0000000000001", "status": status, "subject": fmt.Sprintf("Conversation %d", j), "customer": "u00000000000001", "created": ts, "updated": ts})
		put("ci/ws0000000000001/"+status+"/"+c, nil)
	}
	for k := 1; k <= 25000; k++ {
		id := fmt.Sprintf("m%014d", k)
		c := fmt.Sprintf("c%014d", (k-1)%250+1)
		created := now.Add(-time.Duration(25000-k) * time.Second).Format(tsLayout)
		put("m/"+id, map[string]any{"id": id, "conversation": c, "author": fmt.Sprintf("u%014d", (k-1)%500+1), "text": fmt.Sprintf("Message %d", k), "internal": false, "created": created})
		put("mi/"+c+"/"+created+"/"+id, nil)
	}
	return flush()
}

func writeBench(s store) {
	var mu sync.Mutex
	var seq atomic.Uint64
	var next atomic.Int64
	lat := make([]int64, *writes)
	committed := make([]uint64, 0, *writes) // log seqs in commit order
	var cmu sync.Mutex
	var wg sync.WaitGroup
	var failed atomic.Value
	start := time.Now()
	for g := 0; g < *conc; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(g)))
			for {
				n := int(next.Add(1) - 1)
				if n >= *writes {
					return
				}
				t0 := time.Now()
				conv := fmt.Sprintf("c%014d", rng.Intn(200)+1)
				author := fmt.Sprintf("u%014d", rng.Intn(500)+1)
				// the method's reads
				cv, err := s.Get([]byte("c/" + conv))
				if err != nil || cv == nil {
					failed.CompareAndSwap(nil, fmt.Errorf("conv %s: %v", conv, err))
					return
				}
				if r, err := s.Get([]byte("r/" + author + "/ws0000000000001/agent")); err != nil || r == nil {
					failed.CompareAndSwap(nil, fmt.Errorf("role: %v", err))
					return
				}
				id := fmt.Sprintf("w%014d", n)
				created := time.Now().UTC().Format(tsLayout)
				row, _ := json.Marshal(map[string]any{"id": id, "conversation": conv, "author": author,
					"text": fmt.Sprintf("bench:%d:%d", time.Now().UnixNano(), n), "internal": false, "created": created})
				entry, _ := json.Marshal(map[string]any{"tbl": "messages", "rid": id, "old": nil, "new": json.RawMessage(row)})
				kvs := [][2][]byte{
					{[]byte("m/" + id), row},
					{[]byte("mi/" + conv + "/" + created + "/" + id), nil},
					{}, // log entry, keyed below
				}
				var q uint64
				if *order == "locked" {
					mu.Lock()
					q = seq.Add(1)
					kvs[2] = [2][]byte{seqKey(q), entry}
					err = s.Write(kvs, *syncF)
					mu.Unlock()
				} else {
					q = seq.Add(1)
					kvs[2] = [2][]byte{seqKey(q), entry}
					err = s.Write(kvs, *syncF)
				}
				if err != nil {
					failed.CompareAndSwap(nil, err)
					return
				}
				cmu.Lock()
				committed = append(committed, q)
				cmu.Unlock()
				lat[n] = int64(time.Since(t0))
			}
		}(g)
	}
	wg.Wait()
	el := time.Since(start)
	if e := failed.Load(); e != nil {
		fmt.Fprintln(os.Stderr, "failed:", e)
		os.Exit(1)
	}
	inv := 0
	var mx uint64
	for _, q := range committed {
		if q < mx {
			inv++
		}
		mx = max(mx, q)
	}
	// the log must hold every seq 1..writes
	nlog := 0
	s.Scan([]byte("log/"), false, func(k, v []byte) bool { nlog++; return true })
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	fmt.Printf("kv engine=%s conc=%d sync=%v order=%s | %.0f writes/s | p50 %.3f p99 %.3f ms | log entries %d | commit-order inversions %d\n",
		engineName, *conc, *syncF, *order, float64(*writes)/el.Seconds(), float64(lat[len(lat)/2])/1e6,
		float64(lat[len(lat)*99/100])/1e6, nlog, inv)
}

// readShapes measures the sync engine's three read shapes.
func readShapes(s store) {
	bench := func(name string, fn func(i int) int) {
		const dur = 2 * time.Second
		n, rows := 0, 0
		start := time.Now()
		for time.Since(start) < dur {
			rows += fn(n)
			n++
		}
		el := time.Since(start)
		fmt.Printf("kv engine=%s read %-24s %8.0f ops/s %7.1f us/op (%d rows/op)\n", engineName, name, float64(n)/el.Seconds(), float64(el.Microseconds())/float64(n), rows/n)
	}
	bench("root-filter(200 rows)", func(int) int {
		n := 0
		s.Scan([]byte("ci/ws0000000000001/open/"), false, func(k, _ []byte) bool {
			id := k[bytes.LastIndexByte(k, '/')+1:]
			if v, _ := s.Get(append([]byte("c/"), id...)); v != nil {
				n++
			}
			return true
		})
		return n
	})
	bench("latest-50-of-parent", func(i int) int {
		c := fmt.Sprintf("c%014d", i%200+1)
		n := 0
		s.Scan([]byte("mi/"+c+"/"), true, func(k, _ []byte) bool {
			id := k[bytes.LastIndexByte(k, '/')+1:]
			if v, _ := s.Get(append([]byte("m/"), id...)); v != nil {
				n++
			}
			return n < 50
		})
		return n
	})
	bench("row-by-id", func(i int) int {
		if v, _ := s.Get([]byte(fmt.Sprintf("m/m%014d", i%25000+1))); v != nil {
			return 1
		}
		return 0
	})
}
