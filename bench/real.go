package main

// `pbsyncbench real`: what real apps do to a server on a small machine.
// See README.md; real_run_matrix.sh runs the experiments.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type realConfig struct {
	label, kind, bin, exp, out, work string
	rep, port                        int
	serve, cpus                      string
	env                              []string
	memMB                            int
	users                            int
	think                            time.Duration
	minutes                          float64
	steps                            []int
	events                           []string
	times                            int
	rate                             int
	subs                             int
	sparse                           bool
	keep, quick                      bool
}

type realRun struct {
	cfg    *realConfig
	t0     time.Time
	srv    *rserver
	tokens []string
	net    *netStats
	lat    *latencies
	canary *rcanary
	ws     []*rws
	ledger ledger
	onLive func(u *vuser, kind string, at time.Time, reset bool)

	nextWrite                      atomic.Int64
	expected, missing, interrupted atomic.Int64
	acked, ackedAll, actions       atomic.Int64

	mu       sync.Mutex
	users    []*vuser
	series   []rsample
	errs     map[string]int
	errNotes []string
	unseen   map[string]int // messages that did not reach inboxes, and how many
	killed   time.Time      // restart: when
	down     time.Time      // the server is not running since; zero: it runs
}

func (r *realRun) base() string { return fmt.Sprintf("http://127.0.0.1:%d", r.cfg.port) }

func (r *realRun) serveArgs(data, more string) []string {
	return append([]string{"serve", "--dev=false", "--bench-app", "--http=127.0.0.1:" + fmt.Sprint(r.cfg.port), "--dir=" + data}, strings.Fields(more)...)
}

func (r *realRun) logf(format string, a ...any) {
	fmt.Printf("%s %s\n", time.Now().Format("15:04:05.000"), fmt.Sprintf(format, a...))
}

func (r *realRun) fail(what string, err error) {
	r.mu.Lock()
	r.errs[what]++
	if len(r.errNotes) < 12 {
		r.errNotes = append(r.errNotes, fmt.Sprintf("%.1fs %s: %v", time.Since(r.t0).Seconds(), what, err))
	}
	r.mu.Unlock()
}

func (r *realRun) nErrs() (n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, k := range r.errs {
		n += k
	}
	return n
}

// ---- latencies ----

type latSample struct {
	at time.Time
	ms float32
}

type latencies struct {
	mu sync.Mutex
	m  map[string][]latSample
}

func (l *latencies) add(kind string, at time.Time, d time.Duration) {
	l.mu.Lock()
	l.m[kind] = append(l.m[kind], latSample{at, float32(d.Seconds() * 1000)})
	l.mu.Unlock()
}

// stats of all kinds that start with prefix, for what arrived in [a, b); a zero b: until now.
func (l *latencies) stats(prefix string, a, b time.Time) LatencyMS {
	var v []float64
	sum := 0.0
	l.mu.Lock()
	for k, ss := range l.m {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		for _, s := range ss {
			if !s.at.Before(a) && (b.IsZero() || s.at.Before(b)) {
				v = append(v, float64(s.ms))
				sum += float64(s.ms)
			}
		}
	}
	l.mu.Unlock()
	q := quantiles(v, 0.5, 0.95, 0.99, 1)
	return LatencyMS{Count: len(v), P50: q[0], P95: q[1], P99: q[2], Max: q[3], Mean: round3(sum / float64(max(1, len(v))))}
}

// quantiles sorts v; zeros without samples.
func quantiles(v []float64, qs ...float64) []float64 {
	out := make([]float64, len(qs))
	if len(v) == 0 {
		return out
	}
	sort.Float64s(v)
	for i, q := range qs {
		out[i] = round3(v[min(len(v)-1, int(q*float64(len(v))))])
	}
	return out
}

// ---- the ledger: every write, for comparison with the database ----

type ledger struct {
	mu sync.Mutex
	e  map[int64]*ledgerEntry
}
type ledgerEntry struct {
	mu    *sync.Mutex
	kind  string
	start time.Time
	ack   time.Time // zero: not acknowledged
}

func (l *ledger) begin(kind string, id int64) *ledgerEntry {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.e == nil {
		l.e = map[int64]*ledgerEntry{}
	}
	e := &ledgerEntry{mu: &l.mu, kind: kind, start: time.Now()}
	l.e[id] = e
	return e
}

func (e *ledgerEntry) acked(at time.Time) {
	e.mu.Lock()
	e.ack = at
	e.mu.Unlock()
}

// LedgerCheck compares the messages and items written with the rows in the database.
type LedgerCheck struct {
	Writes       int      `json:"writes"` // messages sent
	Acked        int      `json:"acked"`
	AckedMissing int      `json:"acked_missing"`                   // acknowledged but not there: must be 0
	Twice        int      `json:"twice"`                           // there more than once: must be 0
	Unheard      int      `json:"applied_before_kill_acked_after"` // the answer was lost, the client sent the call again: must not be there twice
	Resent       int      `json:"applied_after_kill_sent_before"`  // the call was lost, or its transaction
	UnackedThere int      `json:"unacked_applied"`                 // applied, though the client never heard
	UnackedNot   int      `json:"unacked_not_applied"`
	Sample       []string `json:"sample,omitempty"`
}

func (r *realRun) checkLedger(db *sql.DB) (LedgerCheck, error) {
	var out LedgerCheck
	there := map[string]int{}
	created := map[string]time.Time{}
	for _, table := range []string{"messages"} { // items may have been edited or removed since
		rows, err := db.Query("SELECT text, created FROM " + table)
		if err != nil {
			return out, err
		}
		for rows.Next() {
			var t, at string
			if err := rows.Scan(&t, &at); err != nil {
				return out, err
			}
			fs := strings.Fields(t)
			if len(fs) > 1 {
				there[fs[1]]++
				created[fs[1]], _ = time.Parse("2006-01-02 15:04:05.000Z", at)
			}
		}
		rows.Close()
	}
	r.ledger.mu.Lock()
	defer r.ledger.mu.Unlock()
	for id, e := range r.ledger.e {
		var key string
		switch e.kind {
		case "send":
			key = fmt.Sprint("m", id)
		default:
			continue
		}
		out.Writes++
		n := there[key]
		if n > 1 {
			out.Twice++
			out.Sample = append(out.Sample, fmt.Sprintf("%s is there %d times", key, n))
		}
		switch acked := !e.ack.IsZero(); {
		case acked && n == 0:
			out.AckedMissing++
			out.Sample = append(out.Sample, key+" was acknowledged and is not there")
		case acked:
			out.Acked++
			if at := created[key]; !r.killed.IsZero() && e.start.Before(r.killed) && e.ack.After(r.killed) {
				if at.Before(r.killed) {
					out.Unheard++
				} else {
					out.Resent++
				}
			}
		case n > 0:
			out.UnackedThere++
		default:
			out.UnackedNot++
		}
	}
	out.Sample = out.Sample[:min(len(out.Sample), 10)]
	return out, nil
}

// hidden counts the missing deliveries that nobody was owed: an inbox shows
// the last message of a conversation, by time and then by id. A message that got the
// same millisecond as another one of its conversation, and the smaller id, is never the last.
func (r *realRun) hidden(db *sql.DB) (n int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for m, k := range r.unseen {
		var there int
		_ = db.QueryRow(`SELECT count(*) FROM messages a JOIN messages b ON b.conversation = a.conversation AND b.created = a.created AND b.id > a.id
			WHERE a.text LIKE '% ' || ? || ' %'`, m).Scan(&there)
		if there > 0 {
			n += int64(k)
		}
	}
	return n
}

// ---- the result ----

type realResult struct {
	Label     string               `json:"label"`
	Kind      string               `json:"kind"`
	Exp       string               `json:"exp"`
	Rep       int                  `json:"rep"`
	Serve     string               `json:"serve"`
	Env       []string             `json:"env,omitempty"`
	CPUs      string               `json:"cpus"`
	MemMB     int                  `json:"mem_mb"`
	Users     int                  `json:"users"`
	ThinkS    float64              `json:"think_s"`
	Started   time.Time            `json:"started"`
	Seconds   float64              `json:"seconds"`
	StartsMS  []float64            `json:"starts_ms"`
	Deaths    []rdeath             `json:"deaths,omitempty"`
	Actions   int64                `json:"actions"`
	Acked     int64                `json:"writes_acked"`
	Deliver   map[string]int64     `json:"deliveries"`
	Net       map[string]any       `json:"net"`
	Errors    map[string]int       `json:"errors"`
	ErrSample []string             `json:"error_sample,omitempty"`
	Compared  map[string]any       `json:"compared"`
	Ledger    *LedgerCheck         `json:"ledger,omitempty"`
	Latency   map[string]LatencyMS `json:"latency_ms"`
	Canary    *CanaryStats         `json:"canary,omitempty"`
	CanaryEnd json.RawMessage      `json:"canary_end,omitempty"`
	Memory    map[string]float64   `json:"memory_mb"`
	Machine   map[string]float64   `json:"machine"` // what others used of the machine: a run with much of it does not count
	DB        map[string]float64   `json:"db"`
	Data      any                  `json:"data"`
	Series    []rsample            `json:"series"`
}

var healthClient = &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{DisableKeepAlives: true, DialContext: dialTCP, Proxy: nil}}

func realMain(argv []string) {
	cfg := &realConfig{}
	fs := flag.NewFlagSet("real", flag.ExitOnError)
	fs.StringVar(&cfg.kind, "kind", "", "go|bun: which server -server-bin is")
	fs.StringVar(&cfg.bin, "server-bin", "", "the server's binary, built with the bench app")
	fs.StringVar(&cfg.label, "label", "", "name of the configuration in the result")
	fs.StringVar(&cfg.exp, "exp", "slow", "slow|idle|capacity|rate|restart|day")
	fs.StringVar(&cfg.out, "out", "../results-real", "folder for the result")
	fs.StringVar(&cfg.work, "work", "", "scratch folder for the data (kept between runs: the seeded templates)")
	fs.IntVar(&cfg.rep, "rep", 1, "round (recorded only)")
	fs.IntVar(&cfg.port, "port", 18090, "port of the server")
	fs.StringVar(&cfg.serve, "serve", "", "more flags for the server, e.g. \"--group-commit 32\"")
	env := fs.String("env", "", "environment for the server, e.g. \"BUN_OPTIONS=--smol\"")
	fs.StringVar(&cfg.cpus, "cpus", "", "CPUs of the server for taskset; empty: any")
	fs.IntVar(&cfg.memMB, "mem", 0, "memory limit of the server in MB; 0: none")
	fs.IntVar(&cfg.users, "users", 50, "virtual users (slow, rate, restart, day)")
	fs.DurationVar(&cfg.think, "think", 10*time.Second, "mean time between two actions of a user")
	fs.Float64Var(&cfg.minutes, "minutes", 10, "day: length")
	steps := fs.String("steps", "", "idle, capacity: numbers of users; rate: writes per second; comma separated")
	events := fs.String("events", "burn:50,burn:200,burn:1000,sleep:300,sleep:2000,slowlist:200", "slow: what happens, comma separated; see real_exp.go")
	fs.IntVar(&cfg.times, "times", 5, "slow: how often each event happens")
	fs.IntVar(&cfg.rate, "rate", 100, "restart: writes per second on top of the users' own")
	fs.IntVar(&cfg.subs, "subs", 2, "idle: queries each user has open: 0 (only connected), 1 (the inbox) or 2")
	fs.BoolVar(&cfg.sparse, "sparse", false, "idle: one user in each workspace, not ten; at most 1,900")
	fs.BoolVar(&cfg.quick, "quick", false, "idle, capacity: look at what happens at the limit for a shorter time")
	fs.BoolVar(&cfg.keep, "keep", false, "keep the run's data folder")
	fs.Parse(argv)
	cfg.env = strings.Fields(*env)
	for _, s := range strings.Split(*steps, ",") {
		var n int
		if _, err := fmt.Sscan(s, &n); err == nil {
			cfg.steps = append(cfg.steps, n)
		}
	}
	cfg.events = strings.Split(*events, ",")
	if cfg.label == "" {
		cfg.label = cfg.kind
	}
	if (cfg.kind != "go" && cfg.kind != "bun") || cfg.bin == "" || cfg.work == "" {
		fmt.Fprintln(os.Stderr, "need -kind go|bun, -server-bin and -work")
		os.Exit(2)
	}
	for _, p := range []*string{&cfg.bin, &cfg.out, &cfg.work} {
		*p, _ = filepath.Abs(*p)
	}
	raiseNofile()
	if err := realRunOne(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "real:", err)
		os.Exit(1)
	}
}

func realRunOne(cfg *realConfig) error {
	r := &realRun{cfg: cfg, net: &netStats{}, lat: &latencies{m: map[string][]latSample{}}, errs: map[string]int{}, unseen: map[string]int{}}
	tmpl, tokens, err := r.template()
	if err != nil {
		return err
	}
	r.tokens = tokens
	for i := 0; i < realLayout.Workspaces; i++ {
		r.ws = append(r.ws, r.workspace(i))
	}
	dir := filepath.Join(cfg.work, "run")
	os.RemoveAll(dir)
	if out, err := exec.Command("cp", "-r", filepath.Join(tmpl, "data"), dir).CombinedOutput(); err != nil {
		return fmt.Errorf("copy: %v %s", err, out)
	}
	if !cfg.keep {
		defer os.RemoveAll(dir)
	}
	r.srv = &rserver{bin: cfg.bin, dir: dir, base: r.base(), logPath: filepath.Join(cfg.work, "server.log"), args: r.serveArgs(dir, cfg.serve),
		env: cfg.env, cpus: cfg.cpus, memMB: cfg.memMB}
	os.Remove(r.srv.logPath)
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	go func() {
		<-sigs
		r.srv.kill()
		os.Exit(130)
	}()
	if err := r.srv.prepare(); err != nil {
		return err
	}
	// As a container platform would: when the server dies it is started again after a second.
	r.srv.onDeath = func(d rdeath) {
		r.logf("THE SERVER DIED: %s oom=%v", d.How, d.OOM)
		r.mu.Lock()
		r.down = d.At
		r.mu.Unlock()
		time.Sleep(time.Second)
		if err := r.srv.start(); err != nil {
			r.logf("restart: %v", err)
			return
		}
		r.mu.Lock()
		r.down = time.Time{}
		r.mu.Unlock()
	}
	if err := r.srv.start(); err != nil {
		return err
	}
	defer r.srv.kill()
	r.t0 = time.Now()
	r.logf("%s %s rep %d: started in %.0f ms", cfg.exp, cfg.label, cfg.rep, r.srv.Starts[0])
	stop, watched := make(chan struct{}), make(chan struct{})
	go r.srv.watch(r, stop, watched)

	exps := map[string]func() (any, error){"slow": r.expSlow, "idle": r.expIdle, "capacity": r.expCapacity, "rate": r.expRate, "restart": r.expRestart, "day": r.expDay}
	fn := exps[cfg.exp]
	if fn == nil {
		return fmt.Errorf("unknown -exp %q", cfg.exp)
	}
	data, err := fn()
	if err != nil {
		return err
	}
	res := &realResult{Label: cfg.label, Kind: cfg.kind, Exp: cfg.exp, Rep: cfg.rep, Serve: cfg.serve, Env: cfg.env, CPUs: cfg.cpus, MemMB: cfg.memMB,
		Users: cfg.users, ThinkS: cfg.think.Seconds(), Started: r.t0, Data: data}
	res.Compared = r.finish()
	if r.canary != nil {
		r.canary.stop()
		s := beatStats(r.canary.between(time.Time{}, time.Now().Add(time.Hour)))
		res.Canary, res.CanaryEnd = &s, r.canary.End
	}
	res.Seconds = round3(time.Since(r.t0).Seconds())
	res.Memory = map[string]float64{"hwm": mb(readProc(r.srv.alive()).hwm)}
	if cg := r.srv.cgroup(); cg != "" {
		res.Memory["cgroup_max"] = mb(cgroupInt(cg, "memory.max_usage_in_bytes"))
		res.Memory["cgroup_failcnt"] = float64(cgroupInt(cg, "memory.failcnt"))
	}
	// before the end of the server, which everybody still connected would count as a loss
	res.Net = map[string]any{"drops": r.net.drops.Load(), "dial_errors": r.net.dialErrors.Load(), "protocol_errors": r.net.protoErrs.Load(),
		"bytes": r.net.bytes.Load(), "sample": r.net.sample}
	close(stop)
	<-watched
	r.srv.stop()
	res.Machine = map[string]float64{}
	res.StartsMS, res.Deaths, res.Series = r.srv.Starts, r.srv.Deaths, r.series
	busy, stolen := 0.0, 0.0
	for _, s := range r.series {
		busy, stolen = busy+s.Other, stolen+s.Steal
		res.Machine["other_cores_max"] = max(res.Machine["other_cores_max"], s.Other)
		res.Memory["rss_peak"] = max(res.Memory["rss_peak"], s.RSS)
		res.Memory["anon_peak"] = max(res.Memory["anon_peak"], s.Anon)
	}
	res.Machine["other_cores"], res.Machine["steal_cores"] = round3(busy/float64(max(1, len(r.series)))), round3(stolen/float64(max(1, len(r.series))))
	var hidden int64
	if db, err := sql.Open("sqlite", "file:"+dir+"/data.db"); err == nil {
		res.DB, hidden = dbSizes(db, dir), r.hidden(db)
		l, err := r.checkLedger(db)
		if err != nil {
			r.logf("ledger: %v", err)
		} else if l.Writes > 0 {
			res.Ledger = &l
		}
		db.Close()
	}
	res.Actions, res.Acked = r.actions.Load(), r.ackedAll.Load()
	res.Deliver = map[string]int64{"expected": r.expected.Load(), "missing": r.missing.Load(), "missing_not_owed": hidden, "interrupted": r.interrupted.Load(), "foreign": r.net.foreign.Load()}
	res.Errors, res.ErrSample = r.errs, r.errNotes
	res.Latency = map[string]LatencyMS{"deliver": r.lat.stats("deliver ", r.t0, time.Time{}), "ack": r.lat.stats("ack ", r.t0, time.Time{})}
	for k := range r.lat.m {
		res.Latency[k] = r.lat.stats(k, r.t0, time.Time{})
	}
	if err := os.MkdirAll(cfg.out, 0o755); err != nil {
		return err
	}
	b, _ := json.Marshal(res)
	name := filepath.Join(cfg.out, fmt.Sprintf("%s-%s-rep%d.json", cfg.exp, cfg.label, cfg.rep))
	if err := os.WriteFile(name, append(b, '\n'), 0o644); err != nil {
		return err
	}
	r.logf("deliver p50 %.1f p95 %.1f p99 %.1f max %.0f ms; expected %d missing %d (%d not owed) foreign %d; errors %d; drops %d; deaths %d; compared %v",
		res.Latency["deliver"].P50, res.Latency["deliver"].P95, res.Latency["deliver"].P99, res.Latency["deliver"].Max, r.expected.Load(), r.missing.Load(), hidden,
		r.net.foreign.Load(), r.nErrs(), res.Net["drops"], len(r.srv.Deaths), res.Compared)
	r.logf("wrote %s", name)
	return nil
}

func dbSizes(db *sql.DB, dir string) map[string]float64 {
	out := map[string]float64{}
	for _, t := range []string{"_changes", "_calls"} {
		var n float64
		if db.QueryRow("SELECT count(*) FROM "+t).Scan(&n) == nil {
			out[t] = n
		}
	}
	for _, f := range []string{"data.db", "data.db-wal"} {
		if fi, err := os.Stat(filepath.Join(dir, f)); err == nil {
			out[f+"_mb"] = mb(fi.Size())
		}
	}
	return out
}

// ---- users ----

// addUsers opens users until there are n, at most pace per second, and waits
// until all have their data. think: how they behave then; 0: they do nothing.
func (r *realRun) addUsers(n int, pace int, think time.Duration, timeout time.Duration) error {
	n = min(n, realLayout.users())
	if r.cfg.sparse {
		n = min(n, realLayout.Workspaces)
	}
	r.mu.Lock()
	have := len(r.users)
	r.mu.Unlock()
	start := time.Now()
	var fresh []*vuser
	for i := have + 1; i <= n; i++ {
		id := i
		if r.cfg.sparse {
			id = (i-1)*realLayout.UsersPer + 1
		}
		u := r.user(id)
		fresh = append(fresh, u)
		r.mu.Lock()
		r.users = append(r.users, u)
		r.mu.Unlock()
		u.open()
		if think > 0 {
			go u.run(think)
		} else {
			close(u.ended)
		}
		if d := time.Until(start.Add(time.Duration(i-have) * time.Second / time.Duration(pace))); d > time.Millisecond {
			time.Sleep(d)
		}
	}
	return r.waitLive(fresh, timeout)
}

// waitLive waits until each of us has had its data at some moment. (Not all at
// the same one: active users reconnect and navigate on purpose.)
func (r *realRun) waitLive(us []*vuser, timeout time.Duration) error {
	left := append([]*vuser(nil), us...)
	for end := time.Now().Add(timeout); ; time.Sleep(5 * time.Millisecond) {
		n := 0
		for _, u := range left {
			if !u.live() {
				left[n] = u
				n++
			}
		}
		left = left[:n]
		if n == 0 {
			return nil
		}
		if time.Now().After(end) {
			return fmt.Errorf("%d of %d users have no data after %v", n, len(us), timeout)
		}
	}
}

// back waits until 97 of 100 users have their data (some reconnect on
// purpose), and returns after how many seconds; -1: not within the timeout.
func (r *realRun) back(timeout time.Duration) float64 {
	start := time.Now()
	for time.Since(start) < timeout {
		r.mu.Lock()
		us, n := r.users, 0
		r.mu.Unlock()
		for _, u := range us {
			if u.live() {
				n++
			}
		}
		if n*100 >= len(us)*97 {
			return round3(time.Since(start).Seconds())
		}
		time.Sleep(100 * time.Millisecond)
	}
	return -1
}

// removeUsers ends users until n are left.
func (r *realRun) removeUsers(n int) {
	r.mu.Lock()
	gone := append([]*vuser(nil), r.users[n:]...)
	r.users = r.users[:n]
	r.mu.Unlock()
	for _, u := range gone {
		u.end()
		u.c.close()
	}
}

// finish ends the actions, waits for what is on its way, and compares a
// sample of the users with a fresh load of the same queries.
func (r *realRun) finish() map[string]any {
	r.mu.Lock()
	us := append([]*vuser(nil), r.users...)
	r.mu.Unlock()
	for _, u := range us {
		u.end()
	}
	for _, u := range us {
		select {
		case <-u.ended:
		case <-time.After(70 * time.Second):
		}
	}
	liveErr := r.waitLive(us, 30*time.Second)
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		if r.nPending() == 0 {
			break
		}
	}
	for _, w := range r.ws {
		w.overdue(0)
	}
	time.Sleep(300 * time.Millisecond)
	out := map[string]any{}
	if liveErr != nil {
		out["not_live"] = liveErr.Error()
	}
	compared := 0
	var diffs []string
	rand.Shuffle(len(us), func(i, j int) { us[i], us[j] = us[j], us[i] })
	for _, u := range us[:min(len(us), 40)] {
		if !u.live() {
			continue
		}
		c := newRclient(r.base(), r.tokens[u.n], userID(u.n), r.net)
		c.connect()
		for _, s := range []*rsub{u.inbox, u.items} {
			if s == nil {
				continue
			}
			fresh := &rsub{query: s.query, args: s.args}
			if _, err := c.subWait(fresh, 20*time.Second); err != nil {
				diffs = append(diffs, "fresh load: "+err.Error())
				continue
			}
			compared++
			d := sameStore(s, fresh)
			for try := 0; try < 2 && d != ""; try++ { // it may be reconnecting just now
				time.Sleep(3 * time.Second)
				fresh = &rsub{query: s.query, args: s.args}
				if _, err := c.subWait(fresh, 20*time.Second); err == nil {
					d = sameStore(s, fresh)
				}
			}
			if d != "" {
				diffs = append(diffs, userID(u.n)+": "+d)
			}
		}
		c.close()
	}
	out["subscriptions"], out["different"] = compared, len(diffs)
	if len(diffs) > 0 {
		out["sample"] = diffs[:min(len(diffs), 8)]
	}
	return out
}

func (r *realRun) nPending() (n int) {
	for _, w := range r.ws {
		w.mu.Lock()
		n += len(w.pending)
		w.mu.Unlock()
	}
	return n
}

// writeAt writes at a steady rate, whatever becomes of the writes, by random
// users of the first n, until the time is over.
func (r *realRun) writeAt(rate int, d time.Duration) (skipped int) {
	r.mu.Lock()
	us := r.users
	r.mu.Unlock()
	start := time.Now()
	for i := 0; ; i++ {
		t := start.Add(time.Duration(i) * time.Second / time.Duration(rate))
		if t.Sub(start) >= d {
			return skipped
		}
		if w := time.Until(t); w > 200*time.Microsecond {
			time.Sleep(w)
		}
		kind := "send"
		switch n := rand.IntN(100); {
		case n < 35:
			kind = "edit"
		case n < 45:
			kind = "add"
		case n < 55:
			kind = "remove"
		}
		ok := false
		for try := 0; try < 8 && !ok; try++ {
			ok = us[rand.IntN(len(us))].write(kind, false)
		}
		if !ok {
			skipped++
		}
	}
}

// login does what a login form does.
func (r *realRun) login(n int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var ctr atomic.Int64
	_, id, err := pbAuth(ctx, r.base(), userEmail(n), "benchpass123", &ctr)
	if err == nil && id != userID(n) {
		err = errors.New("logged in as " + id)
	}
	return err
}
