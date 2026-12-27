package main

import (
	"bytes"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var benchPrefix = []byte("bench:")

// scanMarkers finds every `bench:<unix nanos>:<n>` in data.
func scanMarkers(data []byte, fn func(sent int64, n int)) {
	for {
		i := bytes.Index(data, benchPrefix)
		if i < 0 {
			return
		}
		data = data[i+len(benchPrefix):]
		var sent int64
		j := 0
		for j < len(data) && data[j] >= '0' && data[j] <= '9' {
			sent = sent*10 + int64(data[j]-'0')
			j++
		}
		if j == 0 || j >= len(data) || data[j] != ':' {
			continue
		}
		j++
		k := j
		n := 0
		for k < len(data) && data[k] >= '0' && data[k] <= '9' {
			n = n*10 + int(data[k]-'0')
			k++
		}
		if k == j {
			continue
		}
		fn(sent, n)
		data = data[k:]
	}
}

// tracker records, per client, the first time each bench message n was received
// and whether the client's expected set is complete. Maps rather than slices
// sized by the number of writes, so that clients that see few messages (large N,
// isolated workspaces) cost little memory.
type tracker struct {
	mu        sync.Mutex
	total     int
	seen      map[int32]seenRec
	expect    map[int32]struct{}
	hasExpect bool
	remaining int
	doneAt    int64
	extra     int // markers with n out of range (should be 0)
	group     *completion
}

type seenRec struct {
	first int64 // receive time (unix nanos) of first receipt
	lat   int64 // latency in ns at first receipt
}

// completion counts clients whose expected set is not yet complete.
type completion struct {
	incomplete atomic.Int64
	ch         chan struct{}
	once       sync.Once
}

func newCompletion(n int) *completion {
	c := &completion{ch: make(chan struct{})}
	c.incomplete.Store(int64(n))
	if n == 0 {
		c.once.Do(func() { close(c.ch) })
	}
	return c
}

func (c *completion) dec() {
	if c.incomplete.Add(-1) == 0 {
		c.once.Do(func() { close(c.ch) })
	}
}

func newTracker(total int) *tracker {
	return &tracker{total: total}
}

func (t *tracker) onData(data []byte, recv time.Time) {
	if !bytes.Contains(data, benchPrefix) {
		return
	}
	now := recv.UnixNano()
	t.mu.Lock()
	scanMarkers(data, func(sent int64, n int) {
		if n < 0 || n >= t.total {
			t.extra++
			return
		}
		if _, ok := t.seen[int32(n)]; ok {
			return
		}
		if t.seen == nil {
			t.seen = map[int32]seenRec{}
		}
		t.seen[int32(n)] = seenRec{first: now, lat: now - sent}
		if t.hasExpect {
			if _, ok := t.expect[int32(n)]; ok {
				t.remaining--
				if t.remaining == 0 {
					t.doneAt = now
					if t.group != nil {
						t.group.dec()
					}
				}
			}
		}
	})
	t.mu.Unlock()
}

// setExpected declares which n this client must receive. Messages already
// received count immediately.
func (t *tracker) setExpected(ns []int, group *completion) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.expect = make(map[int32]struct{}, len(ns))
	t.hasExpect = true
	t.group = group
	t.remaining = 0
	var last int64
	for _, n := range ns {
		if _, dup := t.expect[int32(n)]; dup {
			continue
		}
		t.expect[int32(n)] = struct{}{}
		if r, ok := t.seen[int32(n)]; !ok {
			t.remaining++
		} else if r.first > last {
			last = r.first
		}
	}
	if t.remaining == 0 {
		t.doneAt = last
		group.dec()
	}
}

type trackerStats struct {
	expected, received int
	missing            []int
	seen               []int // every n received (expected or not)
	lats               []int64
	doneAt             int64
	complete           bool
	totalSeen          int
}

func (t *tracker) stats() trackerStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	var s trackerStats
	for n, r := range t.seen {
		s.totalSeen++
		s.seen = append(s.seen, int(n))
		if _, ok := t.expect[n]; ok {
			s.received++
			s.lats = append(s.lats, r.lat)
		}
	}
	for n := range t.expect {
		s.expected++
		if _, ok := t.seen[n]; !ok {
			s.missing = append(s.missing, int(n))
		}
	}
	sort.Ints(s.missing)
	s.complete = t.remaining == 0
	s.doneAt = t.doneAt
	return s
}

type LatencyMS struct {
	Count int     `json:"count"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
	Max   float64 `json:"max"`
	Mean  float64 `json:"mean"`
}

func latencyStats(all []int64) LatencyMS {
	if len(all) == 0 {
		return LatencyMS{}
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	q := func(p float64) float64 {
		idx := int(p*float64(len(all))+0.999999) - 1 // nearest-rank
		if idx < 0 {
			idx = 0
		}
		if idx >= len(all) {
			idx = len(all) - 1
		}
		return round3(float64(all[idx]) / 1e6)
	}
	var sum float64
	for _, v := range all {
		sum += float64(v)
	}
	return LatencyMS{Count: len(all), P50: q(0.50), P95: q(0.95), P99: q(0.99), Max: round3(float64(all[len(all)-1]) / 1e6), Mean: round3(sum / float64(len(all)) / 1e6)}
}
