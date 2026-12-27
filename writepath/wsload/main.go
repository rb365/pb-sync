// Command wsload drives a running pbsync server for write-path measurements:
// N reader clients subscribed to inbox + one conversation (as the benchmark's
// clients), and K writer connections that keep up to -window calls of
// messages.send outstanding each (-window 1 is the benchmark's closed loop;
// a larger window measures the server's capacity rather than the round trip).
//
//	wsload -url http://127.0.0.1:18190 -readers 100 -writers 8 -window 1 -writes 4000 -pid <server pid>
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
)

var (
	base     = flag.String("url", "http://127.0.0.1:18190", "server base URL")
	nReaders = flag.Int("readers", 100, "subscribed reader clients (agents 1..N)")
	nWriters = flag.Int("writers", 8, "writer connections (agents N+1..N+K)")
	window   = flag.Int("window", 1, "outstanding calls per writer")
	nWrites  = flag.Int("writes", 4000, "measured writes")
	warm     = flag.Int("warm", 200, "unmeasured warm-up writes")
	convs    = flag.Int("convs", 200, "open conversations")
	pid      = flag.Int("pid", 0, "server pid (for CPU accounting)")
	settle   = flag.Duration("settle", 60*time.Second, "max wait for deliveries")
	label    = flag.String("label", "", "label printed with the result")
	failPct  = flag.Int("fail-pct", 0, "percent of calls sent with an unknown conversation (they fail with not_found)")
	agents   = flag.Int("agents", 500, "seeded agents; writer k logs in as agent (N+k) mod agents + 1")
)

type client struct {
	ws    *websocket.Conn
	wmu   sync.Mutex
	seq   atomic.Int64
	bytes atomic.Int64
	ready chan struct{}
	subs  atomic.Int32
	onAck func(id string)
}

func login(i int) (string, error) {
	body, _ := json.Marshal(map[string]string{"identity": fmt.Sprintf("agent%04d@bench.test", i), "password": "benchpass123"})
	resp, err := http.Post(*base+"/api/collections/users/auth-with-password", "application/json", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	var r struct{ Token string }
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil || r.Token == "" {
		return "", fmt.Errorf("login %d: %v (status %d)", i, err, resp.StatusCode)
	}
	return r.Token, nil
}

func dial(token string) (*client, error) {
	u := "ws" + strings.TrimPrefix(*base, "http") + "/sync"
	ws, _, err := websocket.DefaultDialer.Dial(u, nil)
	if err != nil {
		return nil, err
	}
	c := &client{ws: ws, ready: make(chan struct{})}
	if err := c.send(map[string]any{"t": "auth", "token": token}); err != nil {
		return nil, err
	}
	if _, data, err := ws.ReadMessage(); err != nil || !bytes.Contains(data, []byte(`"hello"`)) {
		return nil, fmt.Errorf("hello: %v %s", err, data)
	}
	go c.read()
	return c, nil
}

func (c *client) send(m any) error {
	b, _ := json.Marshal(m)
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return c.ws.WriteMessage(websocket.TextMessage, b)
}

type frame struct {
	T    string `json:"t"`
	Seq  int64  `json:"seq"`
	Subs []struct {
		ID string `json:"id"`
	} `json:"subs"`
	Acks []struct {
		ID    string          `json:"id"`
		Error json.RawMessage `json:"error"`
	} `json:"acks"`
}

func (c *client) read() {
	for {
		_, data, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		c.bytes.Add(int64(len(data)))
		var f frame
		// Only the head of the frame is needed; decoding the whole frame is
		// what a real client does too, so the cost stays comparable.
		if json.Unmarshal(data, &f) != nil || f.T != "sync" {
			continue
		}
		if f.Seq > c.seq.Load() {
			c.seq.Store(f.Seq)
		}
		if c.subs.Load() < 2 {
			if c.subs.Add(int32(len(f.Subs))) >= 2 {
				close(c.ready)
			}
		}
		for _, a := range f.Acks {
			if len(a.Error) > 0 && string(a.Error) != "null" && *failPct == 0 {
				fmt.Fprintln(os.Stderr, "call error:", string(a.Error))
			}
			if c.onAck != nil {
				c.onAck(a.ID)
			}
		}
	}
}

func cpu(p int) float64 {
	if p == 0 {
		return 0
	}
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", p))
	if err != nil {
		return 0
	}
	s := string(data)
	f := strings.Fields(s[strings.LastIndexByte(s, ')')+2:])
	ut, _ := strconv.ParseFloat(f[11], 64)
	st, _ := strconv.ParseFloat(f[12], 64)
	return (ut + st) / 100
}

func selfCPU() float64 {
	var ru syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return float64(ru.Utime.Nano()+ru.Stime.Nano()) / 1e9
}

func parallel(n, limit int, fn func(i int) error) error {
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
	var first atomic.Value
	for i := 0; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := fn(i); err != nil {
				first.CompareAndSwap(nil, err)
			}
		}(i)
	}
	wg.Wait()
	if e := first.Load(); e != nil {
		return e.(error)
	}
	return nil
}

func main() {
	flag.Parse()
	readers := make([]*client, *nReaders)
	writers := make([]*client, *nWriters)
	err := parallel(*nReaders+*nWriters, 16, func(i int) error {
		tok, err := login(i%*agents + 1)
		if err != nil {
			return err
		}
		c, err := dial(tok)
		if err != nil {
			return err
		}
		if i < *nReaders {
			readers[i] = c
		} else {
			writers[i-*nReaders] = c
		}
		return nil
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "setup:", err)
		os.Exit(1)
	}
	// Subscribe readers one at a time (as run_matrix's -connect-parallel 1).
	for i, c := range readers {
		c.send(map[string]any{"t": "sub", "id": "inbox", "q": "inbox", "args": map[string]string{"workspace": "ws0000000000001"}})
		c.send(map[string]any{"t": "sub", "id": "conv", "q": "conversation", "args": map[string]string{"conversation": fmt.Sprintf("c%014d", i%*convs+1)}})
		select {
		case <-c.ready:
		case <-time.After(30 * time.Second):
			fmt.Fprintln(os.Stderr, "reader not ready", i)
			os.Exit(1)
		}
	}

	runWrites := func(total int, measure bool) (time.Duration, []int64) {
		var next atomic.Int64
		lats := make([]int64, total)
		var wg sync.WaitGroup
		start := time.Now()
		for k, w := range writers {
			wg.Add(1)
			var mu sync.Mutex
			sent := map[string]time.Time{}
			slots := make(chan struct{}, *window)
			w.onAck = func(id string) {
				mu.Lock()
				t, ok := sent[id]
				delete(sent, id)
				mu.Unlock()
				if ok {
					var n int
					fmt.Sscanf(id[strings.LastIndexByte(id, '-')+1:], "%d", &n)
					lats[n] = int64(time.Since(t))
					<-slots
				}
			}
			go func(k int, w *client) {
				defer wg.Done()
				for i := 0; ; i++ {
					slots <- struct{}{}
					n := int(next.Add(1) - 1)
					if n >= total {
						<-slots
						break
					}
					// writer k owns conversations k, k+K, ... (one writer per conversation)
					conv := fmt.Sprintf("c%014d", (k+i**nWriters)%*convs+1)
					if n%100 < *failPct {
						conv = "c-missing"
					}
					id := fmt.Sprintf("%s-%d-%d", *label, time.Now().UnixNano(), n)
					mu.Lock()
					sent[id] = time.Now()
					mu.Unlock()
					w.send(map[string]any{"t": "call", "id": id, "m": "messages.send",
						"args": map[string]any{"conversation": conv, "text": fmt.Sprintf("bench:%d:%d", time.Now().UnixNano(), n), "internal": false}})
				}
				for j := 0; j < *window; j++ { // wait for the outstanding calls
					slots <- struct{}{}
				}
			}(k, w)
		}
		wg.Wait()
		return time.Since(start), lats
	}

	if *warm > 0 {
		runWrites(*warm, false)
		time.Sleep(500 * time.Millisecond)
	}
	var rb0 int64
	for _, r := range readers {
		rb0 += r.bytes.Load()
	}
	c0, l0 := cpu(*pid), selfCPU()
	el, lats := runWrites(*nWrites, true)
	wc1 := cpu(*pid)
	// deliveries: every reader reaches the last seq a writer saw
	var final int64
	for _, w := range writers {
		if s := w.seq.Load(); s > final {
			final = s
		}
	}
	t0 := time.Now()
	deadline := t0.Add(*settle)
	behind := 0
	for {
		behind = 0
		for _, r := range readers {
			if r.seq.Load() < final {
				behind++
			}
		}
		if behind == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	drain := time.Since(t0)
	c1, l1 := cpu(*pid), selfCPU()
	var rb1 int64
	for _, r := range readers {
		rb1 += r.bytes.Load()
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	ms := func(p float64) float64 { return float64(lats[int(p*float64(len(lats)-1))]) / 1e6 }
	rate := float64(*nWrites) / el.Seconds()
	fmt.Printf("%s readers=%d writers=%d window=%d writes=%d | %.0f writes/s | ack p50 %.2f p99 %.2f ms | drain %.0f ms (behind %d) | server cpu %.2fs = %.0f us/write (writes phase %.0f us/write) | loadgen cpu %.2fs | reader bytes/write %.0f\n",
		*label, *nReaders, *nWriters, *window, *nWrites, rate, ms(.5), ms(.99), float64(drain.Microseconds())/1e3, behind,
		c1-c0, (c1-c0)/float64(*nWrites)*1e6, (wc1-c0)/float64(*nWrites)*1e6, l1-l0, float64(rb1-rb0)/float64(*nWrites))
	for _, c := range append(readers, writers...) {
		c.ws.Close()
	}
}
