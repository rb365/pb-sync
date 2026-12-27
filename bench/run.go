package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

type Phase struct {
	Name           string             `json:"name"`
	Seconds        float64            `json:"seconds"`
	ServerCPU      map[string]float64 `json:"server_cpu_s"`
	LoadgenCPU     float64            `json:"loadgen_cpu_s"`
	ReaderBytes    int64              `json:"reader_bytes"`
	BytesPerClient float64            `json:"bytes_per_client"`
	Errors         int                `json:"errors"`
}

type Deliveries struct {
	Expected          int      `json:"expected"`
	Received          int      `json:"received"`
	Missing           int      `json:"missing"`
	ClientsIncomplete int      `json:"clients_incomplete"`
	MissingSample     []string `json:"missing_sample,omitempty"` // "client:n"
	TotalMarkersSeen  int      `json:"total_distinct_seen"`      // includes superseded intermediate writes
	// Isolated-workspaces layout: bench messages a client received from a
	// workspace other than its own. For every system except pocketbase-simple this
	// is a "leak" (an access-control bug); pocketbase-simple's rule does not isolate
	// workspaces and its SSE subscription is filtered by workspace instead, so
	// there it is reported as "extra".
	ForeignReceived int      `json:"foreign_received"`
	ForeignKind     string   `json:"foreign_kind,omitempty"` // "leak" or "extra"
	ForeignSample   []string `json:"foreign_sample,omitempty"`
}

type Writes struct {
	Attempted int      `json:"attempted"`
	OK        int      `json:"ok"`
	Failed    int      `json:"failed"`
	ErrSample []string `json:"error_sample,omitempty"`
	// Accept latency of the write call itself (send to ack/result/response).
	AckLatency LatencyMS `json:"ack_latency_ms"`
}

type Result struct {
	System   string         `json:"system"`
	Scenario string         `json:"scenario"`
	Rep      int            `json:"rep"`
	Started  time.Time      `json:"started"`
	Sizes    map[string]int `json:"sizes"`
	// Layout: "single" (one workspace, PLAN.md default) or
	// "isolated-w<W>-c<C>-m<M>" (C open conversations and M messages per workspace).
	Layout string `json:"layout"`
	// SystemActual is the -system run; System is -label when given.
	SystemActual string `json:"system_actual"`
	LoginMode    string `json:"login_mode"` // "password" or "fast" (see -fast-login)
	SourceAddrs  int    `json:"source_addrs"`
	// Load generator peak RSS (VmHWM of its own process) at the end of the run.
	LoadgenPeakRSS int64             `json:"loadgen_peak_rss_bytes"`
	Machine        map[string]any    `json:"machine"`
	ServerInfo     map[string]string `json:"server_info"`
	ServerPIDs     map[string]int    `json:"server_pids"`

	LoginSeconds float64 `json:"login_seconds"` // untimed setup (password logins)
	IdleWaitPre  float64 `json:"idle_wait_pre_s"`
	IdlePreOK    bool    `json:"idle_pre_ok"`
	Load         *Phase  `json:"load"` // S2's measured phase; setup for others
	IdleWait     float64 `json:"idle_wait_s"`
	IdleOK       bool    `json:"idle_ok"`

	RSSIdle        map[string]int64 `json:"rss_idle_bytes"` // all clients loaded, server idle
	RSSPeakSampled map[string]int64 `json:"rss_peak_sampled_bytes"`
	RSSHWM         map[string]int64 `json:"rss_hwm_bytes"` // VmHWM per process at the end (sum is an upper bound)

	Phases     []*Phase    `json:"phases"`
	Writes     *Writes     `json:"writes,omitempty"`
	Deliveries *Deliveries `json:"deliveries,omitempty"`
	Latency    *LatencyMS  `json:"latency_ms,omitempty"` // delivery latency (S1)

	// Headline numbers per scenario.
	ReadySeconds           float64  `json:"ready_seconds,omitempty"`              // S2: until all clients ready
	CurrentSeconds         float64  `json:"current_seconds,omitempty"`            // S3: reconnect until all current
	BytesPerClient         float64  `json:"bytes_per_client,omitempty"`           // S2/S3
	BytesPerClientPerWrite float64  `json:"bytes_per_client_per_write,omitempty"` // S1
	WritesPerSecond        float64  `json:"writes_per_second,omitempty"`          // S4
	DeliveredSeconds       float64  `json:"delivered_seconds,omitempty"`          // S4: until all deliveries
	ServerCPUSeconds       float64  `json:"server_cpu_s"`                         // measured phase, all server processes
	LoadgenCPUSeconds      float64  `json:"loadgen_cpu_s"`                        // measured phase
	LoadgenCPUTotal        float64  `json:"loadgen_cpu_total_s"`
	Errors                 []string `json:"errors,omitempty"`
}

type run struct {
	cfg     *Config
	srv     *Server
	readers []Client
	trk     []*tracker
	writers []Client
	total   int // number of bench writes (n range)
	res     *Result
}

func conv(n int) string  { return fmt.Sprintf("c%014d", n) }
func agent(n int) string { return fmt.Sprintf("u%014d", n) }

func runOne(cfg *Config) (*Result, error) {
	cpu0 := selfCPU()
	res := &Result{
		System: cfg.System, Scenario: cfg.Scenario, Rep: cfg.Rep, Started: time.Now().UTC(),
		Sizes: map[string]int{"A": cfg.A, "C": cfg.C, "M": cfg.M, "N": cfg.N, "R": cfg.R, "T": cfg.T,
			"W": cfg.W, "X": cfg.X, "K": cfg.K, "S1_writers": cfg.S1W,
			"workspaces": cfg.Workspaces, "writers_seeded": cfg.seededWriters(),
			"open_conversations_total": cfg.C * cfg.Workspaces},
		Layout:  cfg.layout(),
		Machine: map[string]any{"cpus": runtime.NumCPU(), "shared_with_loadgen": true, "nofile": nofile(), "go": runtime.Version()},
	}
	res.SystemActual, res.SourceAddrs, res.LoginMode = cfg.System, cfg.SourceAddrs, "password"
	if cfg.Label != "" {
		res.System = cfg.Label
	}
	if cfg.FastLogin {
		res.LoginMode = "fast"
	}
	defer func() {
		res.LoadgenCPUTotal = round3(selfCPU() - cpu0)
		_, res.LoadgenPeakRSS, _ = procMem(os.Getpid())
	}()
	if cfg.Workspaces > cfg.A {
		return res, fmt.Errorf("workspaces (%d) > agents (%d)", cfg.Workspaces, cfg.A)
	}
	if cfg.N > cfg.A {
		return res, fmt.Errorf("N (%d) > A (%d)", cfg.N, cfg.A)
	}
	runDir := filepath.Join(cfg.WorkDir, fmt.Sprintf("run-%s-%s-%d", cfg.System, cfg.Scenario, os.Getpid()))
	if !cfg.KeepRunDir {
		defer os.RemoveAll(runDir)
	}
	ctx := context.Background()
	srv, err := startSystem(ctx, cfg, runDir)
	if err != nil {
		return res, fmt.Errorf("start %s: %w", cfg.System, err)
	}
	currentServer.Store(srv)
	defer func() { currentServer.Store(nil); srv.Stop() }()
	res.ServerInfo, res.ServerPIDs = srv.Info, srv.Procs
	sampler := startMemSampler(srv.Procs, 100*time.Millisecond)

	r := &run{cfg: cfg, srv: srv, res: res}
	switch cfg.Scenario {
	case "s1":
		r.total = cfg.R * cfg.T
	case "s3":
		r.total = cfg.W
	case "s4":
		r.total = cfg.X
	}
	err = r.execute(ctx)
	res.RSSPeakSampled = sampler.Stop()
	_, res.RSSHWM = srv.Procs.Mem()
	if err != nil {
		res.Errors = append(res.Errors, err.Error())
	}
	for _, c := range r.readers {
		c.Disconnect()
	}
	for _, c := range r.writers {
		c.Disconnect()
	}
	return res, err
}

func (r *run) execute(ctx context.Context) error {
	cfg, res := r.cfg, r.res
	nWriters := 0
	switch cfg.Scenario {
	case "s1":
		nWriters = cfg.S1W
	case "s3":
		nWriters = 1
	case "s4":
		nWriters = cfg.K
	case "s2":
	default:
		return fmt.Errorf("unknown scenario %q", cfg.Scenario)
	}
	// Single layout: reader i is agent i+1 and views conversation (i mod C)+1;
	// writers are agents after the readers (wrapping), separate connections without
	// subscriptions.
	// Isolated layout: reader i is agent i+1, a member of workspace i mod W only; it
	// loads that workspace's inbox and views its first open conversation. Writers
	// are the seeded writer users (role agent on every workspace), no subscriptions.
	for i := 0; i < cfg.N; i++ {
		t := newTracker(r.total)
		r.trk = append(r.trk, t)
		spec := ClientSpec{
			Index: i, BaseURL: r.srv.BaseURL, Email: fmt.Sprintf("agent%04d@bench.test", i+1),
			Password: cfg.Password, UserID: agent(i + 1), Workspace: cfg.Workspace,
			ViewConv: conv(i%cfg.C + 1), OnData: t.onData, FastLogin: cfg.FastLogin,
		}
		if cfg.Workspaces > 1 {
			w := r.readerWS(i)
			spec.Workspace = wsID(w)
			spec.ViewConv = conv(w*cfg.perWS() + 1)
			spec.FilterWorkspace = cfg.System == "pocketbase-simple"
		}
		r.readers = append(r.readers, newClient(cfg.System, spec))
	}
	if cfg.Workspaces > 1 && nWriters > cfg.seededWriters() {
		return fmt.Errorf("need %d writers, only %d seeded", nWriters, cfg.seededWriters())
	}
	for k := 0; k < nWriters; k++ {
		a := (cfg.N+k)%cfg.A + 1
		email := fmt.Sprintf("agent%04d@bench.test", a)
		if cfg.Workspaces > 1 {
			a = cfg.A + k + 1
			email = fmt.Sprintf("writer%02d@bench.test", k+1)
		}
		r.writers = append(r.writers, newClient(cfg.System, ClientSpec{
			Index: -1 - k, BaseURL: r.srv.BaseURL, Email: email,
			Password: cfg.Password, UserID: agent(a), Workspace: cfg.Workspace, ViewConv: conv(1),
			FastLogin: cfg.FastLogin,
		}))
	}

	// Untimed: password logins (bcrypt cost is not what we compare).
	t0 := time.Now()
	all := append(append([]Client{}, r.readers...), r.writers...)
	if errs := parallel(len(all), cfg.LoginParallel, func(i int) error { return all[i].Login(ctx) }); len(errs) > 0 {
		return fmt.Errorf("login: %d failures, first: %v", len(errs), errs[0])
	}
	res.LoginSeconds = round3(time.Since(t0).Seconds())
	d, ok := waitIdle(r.srv.Procs, 500*time.Millisecond, 3, 0.04, time.Duration(cfg.IdleTimeout*float64(time.Second)))
	res.IdleWaitPre, res.IdlePreOK = round3(d.Seconds()), ok

	// Load phase: all readers connect + load concurrently (S2's measured phase).
	ph := r.phase("load", func() int {
		pctx, cancel := context.WithTimeout(ctx, time.Duration(cfg.PhaseTimeout*float64(time.Second)))
		defer cancel()
		errs := parallel(len(r.readers), cfg.ConnectParallel, func(i int) error {
			if err := r.readers[i].Connect(pctx); err != nil {
				return err
			}
			return r.readers[i].Load(pctx)
		})
		for _, e := range errs[:min(len(errs), 5)] {
			res.Errors = append(res.Errors, "load: "+e.Error())
		}
		return len(errs)
	})
	res.Load = ph
	if ph.Errors > 0 {
		return fmt.Errorf("load: %d clients failed", ph.Errors)
	}
	for _, w := range r.writers {
		if err := w.Connect(ctx); err != nil {
			return fmt.Errorf("writer connect: %w", err)
		}
	}
	d, ok = waitIdle(r.srv.Procs, 500*time.Millisecond, 3, 0.04, time.Duration(cfg.IdleTimeout*float64(time.Second)))
	res.IdleWait, res.IdleOK = round3(d.Seconds()), ok
	res.RSSIdle, _ = r.srv.Procs.Mem()

	switch cfg.Scenario {
	case "s2":
		res.ReadySeconds = ph.Seconds
		res.BytesPerClient = ph.BytesPerClient
		res.ServerCPUSeconds = ph.ServerCPU["total"]
		res.LoadgenCPUSeconds = ph.LoadgenCPU
		return nil
	case "s1":
		return r.s1(ctx)
	case "s3":
		return r.s3(ctx)
	case "s4":
		return r.s4(ctx)
	}
	return nil
}

// phase measures wall time, server CPU, load generator CPU and reader bytes of fn.
func (r *run) phase(name string, fn func() (errors int)) *Phase {
	b0 := r.readerBytes()
	c0 := r.srv.Procs.CPU()
	l0 := selfCPU()
	t0 := time.Now()
	errs := fn()
	p := &Phase{Name: name, Seconds: round3(time.Since(t0).Seconds())}
	p.ServerCPU = cpuDelta(c0, r.srv.Procs.CPU())
	p.LoadgenCPU = round3(selfCPU() - l0)
	p.ReaderBytes = r.readerBytes() - b0
	p.BytesPerClient = round3(float64(p.ReaderBytes) / float64(len(r.readers)))
	p.Errors = errs
	r.res.Phases = append(r.res.Phases, p)
	return p
}

func (r *run) readerBytes() int64 {
	var b int64
	for _, c := range r.readers {
		b += c.Bytes()
	}
	return b
}

func parallel(n, limit int, fn func(i int) error) []error {
	if limit <= 0 {
		limit = n
	}
	sem := make(chan struct{}, limit)
	var mu sync.Mutex
	var errs []error
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		sem <- struct{}{}
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := fn(i); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	return errs
}

func benchText(n int) string {
	return fmt.Sprintf("bench:%d:%d", time.Now().UnixNano(), n)
}

// writeLog records the outcome of every bench write.
type writeLog struct {
	mu   sync.Mutex
	ok   []bool
	conv []string
	acks []int64
	errs []string
	last time.Time
}

func newWriteLog(n int) *writeLog {
	return &writeLog{ok: make([]bool, n), conv: make([]string, n)}
}

func (w *writeLog) send(ctx context.Context, c Client, n int, conversation string) {
	t := time.Now()
	err := c.Send(ctx, conversation, benchText(n))
	now := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.conv[n] = conversation
	if err != nil {
		if len(w.errs) < 10 {
			w.errs = append(w.errs, err.Error())
		}
		return
	}
	w.ok[n] = true
	w.acks = append(w.acks, now.Sub(t).Nanoseconds())
	if now.After(w.last) {
		w.last = now
	}
}

func (w *writeLog) summary() *Writes {
	w.mu.Lock()
	defer w.mu.Unlock()
	s := &Writes{Attempted: len(w.ok), ErrSample: w.errs}
	for _, ok := range w.ok {
		if ok {
			s.OK++
		}
	}
	s.Failed = s.Attempted - s.OK
	s.AckLatency = latencyStats(append([]int64(nil), w.acks...))
	return s
}

// readerWS is the workspace (0-based) of reader i; always 0 in the single layout.
func (r *run) readerWS(i int) int {
	if r.cfg.Workspaces <= 1 {
		return 0
	}
	return i % r.cfg.Workspaces
}

// convWS is the workspace (0-based) owning conversation id c%014d.
func (r *run) convWS(id string) int {
	if r.cfg.Workspaces <= 1 {
		return 0
	}
	var n int
	fmt.Sscanf(id, "c%d", &n)
	return (n - 1) / r.cfg.perWS()
}

// s1Expected: every successful write to a conversation of the reader's workspace
// (in the single layout: every successful write).
func (r *run) s1Expected(wl *writeLog) [][]int {
	byWS := map[int][]int{}
	for n, ok := range wl.ok {
		if ok {
			w := r.convWS(wl.conv[n])
			byWS[w] = append(byWS[w], n)
		}
	}
	out := make([][]int, len(r.readers))
	for i := range r.readers {
		out[i] = byWS[r.readerWS(i)]
	}
	return out
}

// finalState returns, per reader, the bench writes it must hold once current:
// the last write of every touched conversation of its workspace (inbox slot)
// plus the last min(50, count) writes of its viewed conversation. Writes to one
// conversation are strictly sequential in n order (see the scenarios), so "last"
// is well defined.
func (r *run) finalState(wl *writeLog) [][]int {
	byConv := map[string][]int{}
	for n, ok := range wl.ok {
		if ok {
			byConv[wl.conv[n]] = append(byConv[wl.conv[n]], n)
		}
	}
	latest := map[int][]int{} // workspace -> latest write per touched conversation
	for c, ns := range byConv {
		w := r.convWS(c)
		latest[w] = append(latest[w], ns[len(ns)-1])
	}
	out := make([][]int, len(r.readers))
	for i, c := range r.readers {
		_ = c
		v := conv(i%r.cfg.C + 1)
		if r.cfg.Workspaces > 1 {
			v = conv(r.readerWS(i)*r.cfg.perWS() + 1)
		}
		set := append([]int(nil), latest[r.readerWS(i)]...)
		ns := byConv[v]
		if len(ns) > 50 {
			ns = ns[len(ns)-50:]
		}
		set = append(set, ns...)
		out[i] = set
	}
	return out
}

// shuffledConvs is a random permutation of all open conversations (of every
// workspace). Scenarios walk it so the same conversation is not written twice
// within one cycle, which keeps "latest message" unambiguous (no equal `created`
// timestamps).
func (r *run) shuffledConvs() []string {
	var open []string
	if r.cfg.Workspaces <= 1 {
		for j := 1; j <= r.cfg.C; j++ {
			open = append(open, conv(j))
		}
	} else {
		for w := 0; w < r.cfg.Workspaces; w++ {
			for j := 1; j <= r.cfg.C; j++ {
				open = append(open, conv(w*r.cfg.perWS()+j))
			}
		}
	}
	perm := rand.Perm(len(open))
	out := make([]string, len(perm))
	for i, p := range perm {
		out[i] = open[p]
	}
	return out
}

func (r *run) collectDeliveries(group *completion, wl *writeLog) (*Deliveries, []int64, int64) {
	d := &Deliveries{}
	if r.cfg.Workspaces > 1 {
		d.ForeignKind = "leak"
		if r.cfg.System == "pocketbase-simple" {
			d.ForeignKind = "extra"
		}
	}
	var lats []int64
	var lastDone int64
	for i, t := range r.trk {
		s := t.stats()
		d.Expected += s.expected
		d.Received += s.received
		d.TotalMarkersSeen += s.totalSeen
		lats = append(lats, s.lats...)
		if !s.complete {
			d.ClientsIncomplete++
		} else if s.doneAt > lastDone {
			lastDone = s.doneAt
		}
		for _, n := range s.missing {
			if len(d.MissingSample) < 20 {
				d.MissingSample = append(d.MissingSample, fmt.Sprintf("%d:%d", i, n))
			}
		}
		if r.cfg.Workspaces > 1 {
			for _, n := range s.seen {
				if r.convWS(wl.conv[n]) != r.readerWS(i) {
					d.ForeignReceived++
					if len(d.ForeignSample) < 20 {
						d.ForeignSample = append(d.ForeignSample, fmt.Sprintf("%d:%d", i, n))
					}
				}
			}
		}
	}
	d.Missing = d.Expected - d.Received
	return d, lats, lastDone
}

func (r *run) waitComplete(group *completion, timeout time.Duration) bool {
	select {
	case <-group.ch:
		return true
	case <-time.After(timeout):
		return false
	}
}

// S1 steady fan-out: R writes/s for T s, round-robin over S1W writers, open loop.
// Every reader is expected to receive every message of its workspace (inbox
// latest-message slot); in the single layout that is every message.
func (r *run) s1(ctx context.Context) error {
	cfg, res := r.cfg, r.res
	wl := newWriteLog(r.total)
	convs := r.shuffledConvs()
	group := newCompletion(len(r.readers))
	var lastWrite time.Time
	ph := r.phase("s1-writes", func() int {
		var wg sync.WaitGroup
		start := time.Now()
		interval := time.Second / time.Duration(cfg.R)
		for n := 0; n < r.total; n++ {
			if d := time.Until(start.Add(time.Duration(n) * interval)); d > 0 {
				time.Sleep(d)
			}
			wg.Add(1)
			go func(n int) {
				defer wg.Done()
				wl.send(ctx, r.writers[n%len(r.writers)], n, convs[n%len(convs)])
			}(n)
		}
		wg.Wait()
		lastWrite = time.Now()
		for i, set := range r.s1Expected(wl) {
			r.trk[i].setExpected(set, group)
		}
		r.waitComplete(group, time.Until(lastWrite.Add(time.Duration(cfg.Settle*float64(time.Second)))))
		return 0
	})
	res.Writes = wl.summary()
	d, lats, _ := r.collectDeliveries(group, wl)
	res.Deliveries = d
	l := latencyStats(lats)
	res.Latency = &l
	if res.Writes.OK > 0 {
		res.BytesPerClientPerWrite = round3(float64(ph.ReaderBytes) / float64(len(r.readers)) / float64(res.Writes.OK))
	}
	res.ServerCPUSeconds = ph.ServerCPU["total"]
	res.LoadgenCPUSeconds = ph.LoadgenCPU
	return nil
}

// S3 reconnect: all readers drop, W writes happen (one writer, sequential),
// all readers reconnect; measure until every reader is ready and current.
func (r *run) s3(ctx context.Context) error {
	cfg, res := r.cfg, r.res
	for _, c := range r.readers {
		c.Disconnect()
	}
	wl := newWriteLog(r.total)
	convs := r.shuffledConvs()
	wph := r.phase("s3-writes-while-disconnected", func() int {
		for n := 0; n < r.total; n++ {
			wl.send(ctx, r.writers[0], n, convs[n%len(convs)])
		}
		return 0
	})
	_ = wph
	res.Writes = wl.summary()
	group := newCompletion(len(r.readers))
	for i, set := range r.finalState(wl) {
		r.trk[i].setExpected(set, group)
	}
	readyAt := make([]int64, len(r.readers))
	var start time.Time
	var failed atomic.Int64
	ph := r.phase("s3-reconnect", func() int {
		start = time.Now()
		pctx, cancel := context.WithTimeout(ctx, time.Duration(cfg.PhaseTimeout*float64(time.Second)))
		defer cancel()
		errs := parallel(len(r.readers), cfg.ConnectParallel, func(i int) error {
			err := r.readers[i].Reconnect(pctx)
			readyAt[i] = time.Now().UnixNano()
			if err != nil {
				failed.Add(1)
			}
			return err
		})
		for _, e := range errs[:min(len(errs), 5)] {
			res.Errors = append(res.Errors, "reconnect: "+e.Error())
		}
		r.waitComplete(group, time.Until(time.Now().Add(time.Duration(cfg.Settle*float64(time.Second)))))
		return len(errs)
	})
	d, _, lastDone := r.collectDeliveries(group, wl)
	res.Deliveries = d
	last := lastDone
	for _, t := range readyAt {
		if t > last {
			last = t
		}
	}
	if d.ClientsIncomplete == 0 && failed.Load() == 0 {
		res.CurrentSeconds = round3(float64(last-start.UnixNano()) / 1e9)
	} else {
		res.Errors = append(res.Errors, fmt.Sprintf("s3: %d clients not current, %d reconnect failures", d.ClientsIncomplete, failed.Load()))
	}
	// Bytes until every client is current = bytes read during the reconnect phase
	// (the phase ends at completion or timeout).
	res.BytesPerClient = ph.BytesPerClient
	res.ServerCPUSeconds = ph.ServerCPU["total"]
	res.LoadgenCPUSeconds = ph.LoadgenCPU
	return nil
}

// S4 burst: K writers send X writes as fast as possible (each waits for its
// previous write to be accepted). Writer k owns every K-th conversation of a
// shuffled order and cycles through them, so each conversation has one writer.
func (r *run) s4(ctx context.Context) error {
	cfg, res := r.cfg, r.res
	wl := newWriteLog(r.total)
	convs := r.shuffledConvs()
	group := newCompletion(len(r.readers))
	var start time.Time
	var writesDone time.Time
	ph := r.phase("s4-burst", func() int {
		var next atomic.Int64
		var wg sync.WaitGroup
		start = time.Now()
		for k := range r.writers {
			var mine []string
			for j := k; j < len(convs); j += len(r.writers) {
				mine = append(mine, convs[j])
			}
			wg.Add(1)
			go func(w Client, mine []string) {
				defer wg.Done()
				for i := 0; ; i++ {
					n := int(next.Add(1) - 1)
					if n >= r.total {
						return
					}
					wl.send(ctx, w, n, mine[i%len(mine)])
				}
			}(r.writers[k], mine)
		}
		wg.Wait()
		writesDone = time.Now()
		for i, set := range r.finalState(wl) {
			r.trk[i].setExpected(set, group)
		}
		r.waitComplete(group, time.Until(writesDone.Add(time.Duration(cfg.Settle*float64(time.Second)))))
		return 0
	})
	res.Writes = wl.summary()
	d, _, lastDone := r.collectDeliveries(group, wl)
	res.Deliveries = d
	if el := wl.last.Sub(start).Seconds(); el > 0 {
		res.WritesPerSecond = round3(float64(res.Writes.OK) / el)
	}
	if d.ClientsIncomplete == 0 {
		res.DeliveredSeconds = round3(float64(lastDone-start.UnixNano()) / 1e9)
	}
	res.ServerCPUSeconds = ph.ServerCPU["total"]
	res.LoadgenCPUSeconds = ph.LoadgenCPU
	return nil
}

func writeResult(cfg *Config, res *Result) (string, error) {
	if err := os.MkdirAll(cfg.OutDir, 0o755); err != nil {
		return "", err
	}
	layout := ""
	if res.Layout != "single" {
		layout = "_" + res.Layout
	}
	name := fmt.Sprintf("%s%s_%s_N%d_rep%d_%s.json", res.System, layout, cfg.Scenario, cfg.N, cfg.Rep, res.Started.Format("20060102T150405"))
	path := filepath.Join(cfg.OutDir, name)
	data, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return "", err
	}
	return path, os.WriteFile(path, data, 0o644)
}

func printBrief(res *Result) {
	fmt.Printf("%s %s N=%d rep=%d layout=%s\n", res.System, res.Scenario, res.Sizes["N"], res.Rep, res.Layout)
	fmt.Printf("  setup: seed %s, login %.1fs (%s), loadgen peak rss %.1f MB\n", res.ServerInfo["seed_time"], res.LoginSeconds, res.LoginMode, float64(res.LoadgenPeakRSS)/1e6)
	if res.Load != nil {
		fmt.Printf("  load: %.3fs, %.0f B/client, server cpu %.2fs, loadgen cpu %.2fs, idle_ok=%v\n",
			res.Load.Seconds, res.Load.BytesPerClient, res.Load.ServerCPU["total"], res.Load.LoadgenCPU, res.IdleOK)
	}
	if res.Writes != nil {
		fmt.Printf("  writes: %d/%d ok, ack p50 %.2fms p99 %.2fms\n", res.Writes.OK, res.Writes.Attempted, res.Writes.AckLatency.P50, res.Writes.AckLatency.P99)
	}
	if res.Deliveries != nil {
		fmt.Printf("  deliveries: %d/%d (missing %d, clients incomplete %d, foreign %d %s)\n", res.Deliveries.Received, res.Deliveries.Expected, res.Deliveries.Missing, res.Deliveries.ClientsIncomplete, res.Deliveries.ForeignReceived, res.Deliveries.ForeignKind)
	}
	if res.Latency != nil {
		fmt.Printf("  latency ms: p50 %.2f p95 %.2f p99 %.2f max %.2f\n", res.Latency.P50, res.Latency.P95, res.Latency.P99, res.Latency.Max)
	}
	fmt.Printf("  headline: ready=%.3fs current=%.3fs B/client=%.0f B/client/write=%.1f writes/s=%.1f delivered=%.3fs\n",
		res.ReadySeconds, res.CurrentSeconds, res.BytesPerClient, res.BytesPerClientPerWrite, res.WritesPerSecond, res.DeliveredSeconds)
	fmt.Printf("  server cpu %.3fs, loadgen cpu %.3fs (total %.3fs), rss idle %.1f MB, peak sampled %.1f MB\n",
		res.ServerCPUSeconds, res.LoadgenCPUSeconds, res.LoadgenCPUTotal, float64(res.RSSIdle["total"])/1e6, float64(res.RSSPeakSampled["total"])/1e6)
	for _, e := range res.Errors {
		fmt.Println("  error:", e)
	}
}
