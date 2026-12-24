// Command bench measures instant-pb the same way the sibling bake-off
// measures the other PocketBase backends.
//
//	go build -ldflags "-s -w" -o instant-pb ./cmd/instant-pb
//	go run ./bench -bin ./instant-pb
//
// The client speaks the Instant session protocol directly. The Node e2e
// covers the vendored SDK. Numbers land in bench/last-run.json and
// docs/RESULTS.md. SQLite synchronous stays at NORMAL.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
)

var serverCmd *exec.Cmd

func main() {
	bin := flag.String("bin", "./instant-pb", "path to the instant-pb binary")
	port := flag.Int("port", 18457, "port for the bench server")
	repo := flag.String("repo", ".", "repository root for docs and bench output")
	attach := flag.Bool("attach", false, "use an already running server instead of starting -bin")
	workload := flag.String("workload", "full", "full, burst, or query")
	loops := flag.Int("loops", 1, "repeat burst or query when profiling")
	flag.Parse()

	if *loops < 1 {
		fatal(fmt.Errorf("loops must be >= 1"))
	}
	switch *workload {
	case "full", "burst", "query":
	default:
		fatal(fmt.Errorf("workload must be full, burst, or query"))
	}

	absRepo, err := filepath.Abs(*repo)
	if err != nil {
		fatal(err)
	}

	var infoSize int64
	var cold time.Duration
	var rss int64
	if !*attach {
		absBin, err := filepath.Abs(*bin)
		if err != nil {
			fatal(err)
		}
		info, err := os.Stat(absBin)
		if err != nil {
			fatal(err)
		}
		infoSize = info.Size()

		dir, err := os.MkdirTemp("", "instant-pb-bench-")
		if err != nil {
			fatal(err)
		}
		defer os.RemoveAll(dir)

		logPath := filepath.Join(absRepo, "bench", "server.log")
		logFile, err := os.Create(logPath)
		if err != nil {
			fatal(err)
		}
		defer logFile.Close()

		cmd := exec.Command(absBin, "serve", "--http", fmt.Sprintf("127.0.0.1:%d", *port), "--dir", dir)
		serverCmd = cmd
		cmd.Stdout = logFile
		cmd.Stderr = logFile
		started := time.Now()
		if err := cmd.Start(); err != nil {
			fatal(err)
		}
		defer func() {
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
				_, _ = cmd.Process.Wait()
			}
		}()

		healthURL := fmt.Sprintf("http://127.0.0.1:%d/_instant/health", *port)
		cold, err = waitHealth(healthURL, started, 30*time.Second)
		if err != nil {
			fatal(fmt.Errorf("cold start: %w", err))
		}
		fmt.Printf("cold start %s\n", cold)
		time.Sleep(time.Second)
		rss, err = readRSS(cmd.Process.Pid)
		if err != nil {
			fatal(err)
		}
		fmt.Printf("idle rss %d bytes\n", rss)
	} else {
		healthURL := fmt.Sprintf("http://127.0.0.1:%d/_instant/health", *port)
		if _, err := waitHealth(healthURL, time.Now(), 30*time.Second); err != nil {
			fatal(fmt.Errorf("attach health: %w", err))
		}
	}

	base := fmt.Sprintf("ws://127.0.0.1:%d/runtime/session", *port)
	hw := hardware()

	if *workload == "burst" {
		for i := 1; i <= *loops; i++ {
			fmt.Printf("burst loop %d/%d: 1000 messages\n", i, *loops)
			ack, visible := must2(burst(base, 1000))
			fmt.Printf("burst ack %s visible %s\n", ack, visible)
		}
		return
	}
	if *workload == "query" {
		fmt.Println("query profile: seed 5000, then newest 120")
		if err := queryLoop(base, 5000, 120, *loops); err != nil {
			fatal(err)
		}
		return
	}

	fmt.Println("latency: 200 sequential writes")
	p50, p95 := must2(latency(base, 200))
	fmt.Printf("latency p50 %s p95 %s\n", p50, p95)

	fmt.Println("burst: 1000 messages")
	ack, visible := must2(burst(base, 1000))
	fmt.Printf("burst ack %s visible %s\n", ack, visible)

	fmt.Println("initial load: newest 120 of 5000")
	load := must(initialLoad(base, 5000, 120))
	fmt.Printf("initial load dial %s query %s rows %d bytes %d\n", load.dial, load.query, load.rows, load.bytes)

	fmt.Println("reconnect: 500 missed messages")
	catchup := must(reconnect(base, 500))
	fmt.Printf("reconnect dial %s query %s rows %d\n", catchup.dial, catchup.query, catchup.rows)

	report := map[string]any{
		"hardware":     hw,
		"go":           runtime.Version(),
		"binaryBytes":  infoSize,
		"idleRSSBytes": rss,
		"coldStartMs":  ms(cold),
		"latency": map[string]any{
			"n":     200,
			"p50Ms": ms(p50),
			"p95Ms": ms(p95),
		},
		"burst": map[string]any{
			"n":             1000,
			"ackMs":         ms(ack),
			"ackPerSec":     perSec(1000, ack),
			"visibleMs":     ms(visible),
			"visiblePerSec": perSec(1000, visible),
		},
		"initialLoad": map[string]any{
			"seeded":       5000,
			"limit":        120,
			"returned":     load.rows,
			"payloadBytes": load.bytes,
			"dialMs":       ms(load.dial),
			"queryMs":      ms(load.query),
		},
		"reconnect": map[string]any{
			"missed":   500,
			"returned": catchup.rows,
			"dialMs":   ms(catchup.dial),
			"queryMs":  ms(catchup.query),
		},
		"notes": []string{
			"Go protocol client, not the JavaScript SDK. The SDK path is e2e/run.ts.",
			"SQLite synchronous=NORMAL. Sync was not disabled.",
			"Catch-up is a fresh add-query of the newest rows, not an oplog replay.",
			"Order key is the numeric createdAt attribute.",
			"Idle RSS is VmRSS one second after the first healthy response, before the load phases.",
			"Cold start is process start until GET /_instant/health returns 200, including PocketBase migrations.",
			"Initial load and reconnect dial times include the websocket handshake and init.",
		},
	}
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		fatal(err)
	}
	raw = append(raw, '\n')
	if err := os.MkdirAll(filepath.Join(absRepo, "docs"), 0o755); err != nil {
		fatal(err)
	}
	if err := os.WriteFile(filepath.Join(absRepo, "bench", "last-run.json"), raw, 0o644); err != nil {
		fatal(err)
	}
	md := renderMarkdown(report, infoSize, rss, cold, p50, p95, ack, visible, load, catchup, hw)
	if err := os.WriteFile(filepath.Join(absRepo, "docs", "RESULTS.md"), []byte(md), 0o644); err != nil {
		fatal(err)
	}
	fmt.Println("wrote bench/last-run.json and docs/RESULTS.md")
}

type loadResult struct {
	dial  time.Duration
	query time.Duration
	rows  int
	bytes int
}

type hwInfo struct {
	Uname    string `json:"uname"`
	CPU      string `json:"cpu"`
	NCPU     int    `json:"ncpu"`
	MemTotal string `json:"memTotal"`
}

func hardware() hwInfo {
	uname, _ := exec.Command("uname", "-a").Output()
	cpu := "unknown"
	if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "model name") {
				cpu = strings.TrimSpace(strings.SplitN(line, ":", 2)[1])
				break
			}
		}
	}
	mem := "unknown"
	if b, err := os.ReadFile("/proc/meminfo"); err == nil {
		for _, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "MemTotal:") {
				mem = strings.TrimSpace(strings.TrimPrefix(line, "MemTotal:"))
				break
			}
		}
	}
	return hwInfo{
		Uname:    strings.TrimSpace(string(uname)),
		CPU:      cpu,
		NCPU:     runtime.NumCPU(),
		MemTotal: mem,
	}
}

func waitHealth(url string, started time.Time, timeout time.Duration) (time.Duration, error) {
	client := &http.Client{Timeout: 200 * time.Millisecond}
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return time.Since(started), nil
			}
			last = fmt.Errorf("status %d", resp.StatusCode)
		} else {
			last = err
		}
		time.Sleep(5 * time.Millisecond)
	}
	if last == nil {
		last = fmt.Errorf("timeout")
	}
	return 0, last
}

func readRSS(pid int) (int64, error) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, err
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				return 0, fmt.Errorf("bad VmRSS line %q", line)
			}
			kb, err := strconv.ParseInt(fields[1], 10, 64)
			if err != nil {
				return 0, err
			}
			return kb * 1024, nil
		}
	}
	return 0, fmt.Errorf("VmRSS missing")
}

type schemaIDs struct {
	idAttr, idIdent           string
	bodyAttr, bodyIdent       string
	createdAttr, createdIdent string
}

func newSchema() schemaIDs {
	return schemaIDs{
		idAttr: uuid.NewString(), idIdent: uuid.NewString(),
		bodyAttr: uuid.NewString(), bodyIdent: uuid.NewString(),
		createdAttr: uuid.NewString(), createdIdent: uuid.NewString(),
	}
}

func (s schemaIDs) steps() []any {
	return []any{
		[]any{"add-attr", blobAttr(s.idAttr, s.idIdent, "messages", "id", "", true, true)},
		[]any{"add-attr", blobAttr(s.bodyAttr, s.bodyIdent, "messages", "body", "string", false, false)},
		[]any{"add-attr", blobAttr(s.createdAttr, s.createdIdent, "messages", "createdAt", "number", false, true)},
	}
}

func blobAttr(id, ident, etype, label, checked string, unique, indexed bool) map[string]any {
	m := map[string]any{
		"id":               id,
		"value-type":       "blob",
		"cardinality":      "one",
		"forward-identity": []any{ident, etype, label},
		"unique?":          unique,
		"index?":           indexed,
		"catalog":          "user",
	}
	if checked != "" {
		m["checked-data-type"] = checked
	}
	return m
}

func messageSteps(s schemaIDs, eid string, created int) []any {
	return []any{
		[]any{"add-triple", eid, s.idAttr, eid},
		[]any{"add-triple", eid, s.bodyAttr, "m"},
		[]any{"add-triple", eid, s.createdAttr, created},
	}
}

func query(limit int) map[string]any {
	return map[string]any{
		"messages": map[string]any{
			"$": map[string]any{
				"order": map[string]any{"createdAt": "desc"},
				"limit": limit,
			},
		},
	}
}

type handler struct {
	id int
	fn func([]byte) bool
}

type wsClient struct {
	conn   *websocket.Conn
	mu     sync.Mutex
	next   int
	hands  []handler
	closed chan struct{}
	once   sync.Once
}

func dial(base, appID string) (*wsClient, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, base+"?app_id="+appID, nil)
	if err != nil {
		return nil, err
	}
	conn.SetReadLimit(8 << 20)
	c := &wsClient{conn: conn, closed: make(chan struct{})}
	go c.loop()
	if _, err := c.roundTrip(func(b []byte) bool {
		return bytes.Contains(b, []byte(`"op":"init-ok"`))
	}, 10*time.Second, func() error {
		return c.send(map[string]any{
			"op":              "init",
			"app-id":          appID,
			"client-event-id": uuid.NewString(),
			"versions":        map[string]any{"@instantdb/core": "v1.0.67"},
		})
	}); err != nil {
		c.close()
		return nil, fmt.Errorf("init: %w", err)
	}
	return c, nil
}

func (c *wsClient) loop() {
	for {
		_, data, err := c.conn.Read(context.Background())
		if err != nil {
			c.once.Do(func() { close(c.closed) })
			return
		}
		if bytes.Contains(data, []byte(`"op":"error"`)) {
			fmt.Fprintf(os.Stderr, "server error frame: %s\n", truncate(data, 500))
		}
		c.mu.Lock()
		snapshot := append([]handler{}, c.hands...)
		c.mu.Unlock()
		drop := map[int]bool{}
		for _, h := range snapshot {
			if h.fn(data) {
				drop[h.id] = true
			}
		}
		if len(drop) == 0 {
			continue
		}
		c.mu.Lock()
		next := c.hands[:0]
		for _, h := range c.hands {
			if !drop[h.id] {
				next = append(next, h)
			}
		}
		c.hands = next
		c.mu.Unlock()
	}
}

func (c *wsClient) add(h func([]byte) bool) {
	c.mu.Lock()
	c.next++
	c.hands = append(c.hands, handler{id: c.next, fn: h})
	c.mu.Unlock()
}

func (c *wsClient) roundTrip(pred func([]byte) bool, timeout time.Duration, send func() error) ([]byte, error) {
	ch := make(chan []byte, 1)
	c.add(func(b []byte) bool {
		if pred(b) {
			select {
			case ch <- bytes.Clone(b):
			default:
			}
			return true
		}
		return false
	})
	if err := send(); err != nil {
		return nil, err
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case b := <-ch:
		return b, nil
	case <-timer.C:
		return nil, fmt.Errorf("timeout after %s", timeout)
	case <-c.closed:
		return nil, fmt.Errorf("socket closed")
	}
}

func (c *wsClient) send(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return c.conn.Write(ctx, websocket.MessageText, b)
}

func (c *wsClient) transact(steps []any) error {
	_, err := c.roundTrip(func(b []byte) bool {
		return bytes.Contains(b, []byte(`"op":"transact-ok"`))
	}, 30*time.Second, func() error {
		return c.send(map[string]any{
			"op":              "transact",
			"tx-steps":        steps,
			"client-event-id": uuid.NewString(),
		})
	})
	return err
}

func (c *wsClient) close() {
	_ = c.conn.Close(websocket.StatusNormalClosure, "bench")
}

func latency(base string, n int) (time.Duration, time.Duration, error) {
	appID := uuid.NewString()
	schema := newSchema()
	writer, err := dial(base, appID)
	if err != nil {
		return 0, 0, err
	}
	defer writer.close()
	if err := writer.transact(schema.steps()); err != nil {
		return 0, 0, err
	}
	reader, err := dial(base, appID)
	if err != nil {
		return 0, 0, err
	}
	defer reader.close()
	if _, err := reader.roundTrip(func(b []byte) bool {
		return bytes.Contains(b, []byte(`"op":"add-query-ok"`))
	}, 15*time.Second, func() error {
		return reader.send(map[string]any{
			"op":              "add-query",
			"q":               query(20),
			"client-event-id": uuid.NewString(),
		})
	}); err != nil {
		return 0, 0, fmt.Errorf("subscribe: %w", err)
	}

	samples := make([]time.Duration, 0, n)
	for i := 1; i <= n; i++ {
		eid := uuid.NewString()
		needle := []byte(eid)
		start := time.Now()
		// The waiter is registered inside roundTrip before send, so a fast
		// refresh cannot arrive before we are listening for it.
		if _, err := reader.roundTrip(func(b []byte) bool {
			return bytes.Contains(b, []byte(`"op":"refresh-ok"`)) && bytes.Contains(b, needle)
		}, 15*time.Second, func() error {
			return writer.send(map[string]any{
				"op":              "transact",
				"tx-steps":        messageSteps(schema, eid, i),
				"client-event-id": uuid.NewString(),
			})
		}); err != nil {
			return 0, 0, fmt.Errorf("sample %d: %w", i, err)
		}
		samples = append(samples, time.Since(start))
		if i%50 == 0 {
			fmt.Printf("  latency %d/%d\n", i, n)
		}
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	return nearest(samples, 50), nearest(samples, 95), nil
}

func burst(base string, n int) (time.Duration, time.Duration, error) {
	appID := uuid.NewString()
	schema := newSchema()
	writer, err := dial(base, appID)
	if err != nil {
		return 0, 0, err
	}
	defer writer.close()
	if err := writer.transact(schema.steps()); err != nil {
		return 0, 0, err
	}
	reader, err := dial(base, appID)
	if err != nil {
		return 0, 0, err
	}
	defer reader.close()
	if _, err := reader.roundTrip(func(b []byte) bool {
		return bytes.Contains(b, []byte(`"op":"add-query-ok"`))
	}, 15*time.Second, func() error {
		return reader.send(map[string]any{
			"op":              "add-query",
			"q":               query(20),
			"client-event-id": uuid.NewString(),
		})
	}); err != nil {
		return 0, 0, err
	}

	ids := make([]string, n)
	for i := range ids {
		ids[i] = uuid.NewString()
	}
	last := ids[n-1]
	visibleCh := make(chan struct{}, 1)
	reader.add(func(b []byte) bool {
		if bytes.Contains(b, []byte(`"op":"refresh-ok"`)) && bytes.Contains(b, []byte(last)) {
			select {
			case visibleCh <- struct{}{}:
			default:
			}
			return true
		}
		return false
	})
	var acks atomic.Int64
	ackCh := make(chan struct{}, 1)
	writer.add(func(b []byte) bool {
		if bytes.Contains(b, []byte(`"op":"transact-ok"`)) {
			if acks.Add(1) == int64(n) {
				select {
				case ackCh <- struct{}{}:
				default:
				}
				return true
			}
		}
		return false
	})

	start := time.Now()
	for i, eid := range ids {
		if err := writer.send(map[string]any{
			"op":              "transact",
			"tx-steps":        messageSteps(schema, eid, i+1),
			"client-event-id": uuid.NewString(),
		}); err != nil {
			return 0, 0, err
		}
	}
	timer := time.NewTimer(120 * time.Second)
	defer timer.Stop()
	var ackAt, visibleAt time.Duration
	gotAck, gotVisible := false, false
	for !gotAck || !gotVisible {
		select {
		case <-ackCh:
			ackAt = time.Since(start)
			gotAck = true
		case <-visibleCh:
			visibleAt = time.Since(start)
			gotVisible = true
		case <-timer.C:
			return 0, 0, fmt.Errorf("burst timeout acks=%d visible=%v", acks.Load(), gotVisible)
		case <-writer.closed:
			return 0, 0, fmt.Errorf("writer closed acks=%d", acks.Load())
		case <-reader.closed:
			return 0, 0, fmt.Errorf("reader closed")
		}
	}
	return ackAt, visibleAt, nil
}

func initialLoad(base string, total, limit int) (loadResult, error) {
	appID := uuid.NewString()
	schema := newSchema()
	writer, err := dial(base, appID)
	if err != nil {
		return loadResult{}, err
	}
	defer writer.close()
	if err := writer.transact(schema.steps()); err != nil {
		return loadResult{}, err
	}
	const batch = 100
	var last string
	for off := 0; off < total; off += batch {
		steps := make([]any, 0, batch*3)
		n := batch
		if off+n > total {
			n = total - off
		}
		for i := 0; i < n; i++ {
			eid := uuid.NewString()
			last = eid
			created := off + i + 1
			steps = append(steps, messageSteps(schema, eid, created)...)
		}
		if err := writer.transact(steps); err != nil {
			return loadResult{}, fmt.Errorf("seed %d: %w", off, err)
		}
		if (off+n)%1000 == 0 {
			fmt.Printf("  seeded %d/%d\n", off+n, total)
		}
	}

	dialAt := time.Now()
	reader, err := dial(base, appID)
	if err != nil {
		return loadResult{}, err
	}
	defer reader.close()
	qStart := time.Now()
	raw, err := reader.roundTrip(func(b []byte) bool {
		return bytes.Contains(b, []byte(`"op":"add-query-ok"`))
	}, 30*time.Second, func() error {
		return reader.send(map[string]any{
			"op":              "add-query",
			"q":               query(limit),
			"client-event-id": uuid.NewString(),
		})
	})
	if err != nil {
		return loadResult{}, err
	}
	rows, err := countIDTriples(raw, schema.idAttr)
	if err != nil {
		return loadResult{}, err
	}
	if rows != limit {
		return loadResult{}, fmt.Errorf("expected %d id triples, got %d", limit, rows)
	}
	if !bytes.Contains(raw, []byte(last)) {
		return loadResult{}, fmt.Errorf("newest id %s missing from the first page", last)
	}
	return loadResult{
		dial:  time.Since(dialAt),
		query: time.Since(qStart),
		rows:  rows,
		bytes: len(raw),
	}, nil
}

func queryLoop(base string, total, limit, loops int) error {
	appID := uuid.NewString()
	schema := newSchema()
	writer, err := dial(base, appID)
	if err != nil {
		return err
	}
	defer writer.close()
	if err := writer.transact(schema.steps()); err != nil {
		return err
	}
	const batch = 100
	var last string
	for off := 0; off < total; off += batch {
		steps := make([]any, 0, batch*3)
		n := batch
		if off+n > total {
			n = total - off
		}
		for i := 0; i < n; i++ {
			eid := uuid.NewString()
			last = eid
			created := off + i + 1
			steps = append(steps, messageSteps(schema, eid, created)...)
		}
		if err := writer.transact(steps); err != nil {
			return fmt.Errorf("seed %d: %w", off, err)
		}
	}

	reader, err := dial(base, appID)
	if err != nil {
		return err
	}
	defer reader.close()
	fmt.Println("query-ready")

	q := query(limit)
	for i := 1; i <= loops; i++ {
		qStart := time.Now()
		raw, err := reader.roundTrip(func(b []byte) bool {
			return bytes.Contains(b, []byte(`"op":"add-query-ok"`))
		}, 30*time.Second, func() error {
			return reader.send(map[string]any{
				"op":              "add-query",
				"q":               q,
				"client-event-id": uuid.NewString(),
			})
		})
		elapsed := time.Since(qStart)
		if err != nil {
			return err
		}
		rows, err := countIDTriples(raw, schema.idAttr)
		if err != nil {
			return err
		}
		if rows != limit {
			return fmt.Errorf("expected %d id triples, got %d", limit, rows)
		}
		if !bytes.Contains(raw, []byte(last)) {
			return fmt.Errorf("newest id %s missing from the first page", last)
		}
		if _, err := reader.roundTrip(func(b []byte) bool {
			return bytes.Contains(b, []byte(`"op":"remove-query-ok"`))
		}, 15*time.Second, func() error {
			return reader.send(map[string]any{
				"op":              "remove-query",
				"q":               q,
				"client-event-id": uuid.NewString(),
			})
		}); err != nil {
			return err
		}
		fmt.Printf("  query loop %d/%d %s rows %d\n", i, loops, elapsed, rows)
	}
	return nil
}

func reconnect(base string, missed int) (loadResult, error) {
	appID := uuid.NewString()
	schema := newSchema()
	writer, err := dial(base, appID)
	if err != nil {
		return loadResult{}, err
	}
	defer writer.close()
	if err := writer.transact(schema.steps()); err != nil {
		return loadResult{}, err
	}
	watcher, err := dial(base, appID)
	if err != nil {
		return loadResult{}, err
	}
	if _, err := watcher.roundTrip(func(b []byte) bool {
		return bytes.Contains(b, []byte(`"op":"add-query-ok"`))
	}, 15*time.Second, func() error {
		return watcher.send(map[string]any{
			"op":              "add-query",
			"q":               query(missed),
			"client-event-id": uuid.NewString(),
		})
	}); err != nil {
		watcher.close()
		return loadResult{}, err
	}
	watcher.close()

	steps := make([]any, 0, missed*3)
	var last string
	for i := 1; i <= missed; i++ {
		eid := uuid.NewString()
		last = eid
		steps = append(steps, messageSteps(schema, eid, i)...)
	}
	// One transaction keeps the 500 writes atomic. The catch-up timer starts
	// after this commit, at the new socket.
	if err := writer.transact(steps); err != nil {
		return loadResult{}, err
	}

	dialAt := time.Now()
	reader, err := dial(base, appID)
	if err != nil {
		return loadResult{}, err
	}
	defer reader.close()
	qStart := time.Now()
	raw, err := reader.roundTrip(func(b []byte) bool {
		return bytes.Contains(b, []byte(`"op":"add-query-ok"`))
	}, 30*time.Second, func() error {
		return reader.send(map[string]any{
			"op":              "add-query",
			"q":               query(missed),
			"client-event-id": uuid.NewString(),
		})
	})
	if err != nil {
		return loadResult{}, err
	}
	rows, err := countIDTriples(raw, schema.idAttr)
	if err != nil {
		return loadResult{}, err
	}
	if rows != missed || !bytes.Contains(raw, []byte(last)) {
		return loadResult{}, fmt.Errorf("catch-up returned %d rows, wanted %d including %s", rows, missed, last)
	}
	return loadResult{
		dial:  time.Since(dialAt),
		query: time.Since(qStart),
		rows:  rows,
		bytes: len(raw),
	}, nil
}

func truncate(b []byte, n int) string {
	if len(b) <= n {
		return string(b)
	}
	return string(b[:n]) + "…"
}

func countIDTriples(raw []byte, idAttr string) (int, error) {
	var msg struct {
		Result json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(raw, &msg); err != nil {
		return 0, err
	}
	var result []struct {
		Data struct {
			Datalog struct {
				JoinRows [][][]any `json:"join-rows"`
			} `json:"datalog-result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(msg.Result, &result); err != nil {
		return 0, err
	}
	n := 0
	for _, block := range result {
		for _, row := range block.Data.Datalog.JoinRows {
			for _, triple := range row {
				if len(triple) >= 2 {
					if s, ok := triple[1].(string); ok && s == idAttr {
						n++
					}
				}
			}
		}
	}
	return n, nil
}

func nearest(sorted []time.Duration, pct float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	rank := int(math.Ceil(pct / 100 * float64(len(sorted))))
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

func ms(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}

func perSec(n int, d time.Duration) float64 {
	if d <= 0 {
		return 0
	}
	return float64(n) / d.Seconds()
}

func renderMarkdown(report map[string]any, binSize, rss int64, cold, p50, p95, ack, visible time.Duration, load, catchup loadResult, hw hwInfo) string {
	_ = report
	return fmt.Sprintf(`# Results

Measured by `+"`bench/main.go`"+` against one `+"`instant-pb`"+` process. The client is a Go speaker of the Instant session protocol, so these numbers describe the server. `+"`npm run e2e`"+` is the run that drives the vendored `+"`@instantdb/core`"+` SDK.

SQLite stays at `+"`synchronous=NORMAL`"+`. Sync was not turned off.

## Hardware

| | |
| --- | --- |
| uname | %s |
| CPU | %s |
| CPUs | %d |
| MemTotal | %s |
| Go | %s |

## Summary

| Measurement | Result |
| --- | --- |
| Binary size (`+"`-ldflags \"-s -w\"`"+`) | %s (%d bytes) |
| Idle RSS | %s (%d bytes) |
| Cold start to first `+"`GET /_instant/health`"+` | %s |
| Write to second client, p50 (n=200) | %s |
| Write to second client, p95 (n=200) | %s |
| 1,000-message burst, ack throughput | %.1f msg/s (%s until 1,000 `+"`transact-ok`"+`) |
| 1,000-message burst, visible throughput | %.1f msg/s (%s until the subscriber's refresh contains the last id) |
| Initial load, newest 120 of 5,000 | %s dial-to-result, %s query-only, %d rows, %d payload bytes |
| Reconnect catch-up after 500 missed | %s dial-to-result, %s query-only, %d rows |

Idle RSS is `+"`VmRSS`"+` one second after the first healthy response, before the latency, burst, load, and reconnect phases. Cold start includes PocketBase opening its data directory and applying migrations, then `+"`instant.db`"+` answering `+"`SELECT 1`"+`.

## How each number is taken

- **Latency.** Two sockets. The writer commits one message (three triples: id, body, numeric `+"`createdAt`"+`) and the timer stops when the subscriber's `+"`refresh-ok`"+` contains that entity id. The subscriber's query is `+"`order createdAt desc limit 20`"+`. n=200, nearest rank: p50 is sample 100, p95 is sample 190.
- **Burst.** The writer pipelines 1,000 transactions without waiting for each ack. Ack throughput is 1,000 divided by the time until the 1,000th `+"`transact-ok`"+`. Visible throughput waits until the subscriber sees the last id. Each commit still invalidates and re-runs the live query.
- **Initial load.** 5,000 messages are committed in batches of 100, then a new socket runs `+"`order createdAt desc limit 120`"+`. The result must contain 120 id triples and the newest entity id. Dial time includes the websocket handshake and `+"`init`"+`. Query time starts at `+"`add-query`"+`.
- **Reconnect catch-up.** A socket subscribes and is closed. 500 messages are then committed. A new socket subscribes with `+"`limit 500`"+`. There is no oplog; catch-up is that fresh query. The result must contain all 500 id triples, including the last id.

Raw JSON from this run is `+"`bench/last-run.json`"+`.
`,
		hw.Uname,
		hw.CPU,
		hw.NCPU,
		hw.MemTotal,
		runtime.Version(),
		humanBytes(binSize), binSize,
		humanBytes(rss), rss,
		cold.Round(time.Microsecond),
		p50.Round(time.Microsecond),
		p95.Round(time.Microsecond),
		perSec(1000, ack), ack.Round(time.Microsecond),
		perSec(1000, visible), visible.Round(time.Microsecond),
		load.dial.Round(time.Microsecond), load.query.Round(time.Microsecond), load.rows, load.bytes,
		catchup.dial.Round(time.Microsecond), catchup.query.Round(time.Microsecond), catchup.rows,
	)
}

func humanBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for v := n / unit; v >= unit; v /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

func must[T any](v T, err error) T {
	if err != nil {
		fatal(err)
	}
	return v
}

func must2(a, b time.Duration, err error) (time.Duration, time.Duration) {
	if err != nil {
		fatal(err)
	}
	return a, b
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "bench:", err)
	if serverCmd != nil && serverCmd.Process != nil {
		_ = serverCmd.Process.Kill()
		_, _ = serverCmd.Process.Wait()
	}
	os.Exit(1)
}
