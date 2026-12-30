package main

// The experiments of `pbsyncbench real`.

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// ---- slow: what one slow thing does to everybody else ----

// EventResult is one slow thing with the canary's view of it.
type EventResult struct {
	Name      string         `json:"name"`
	N         int            `json:"n"`
	T         float64        `json:"t"` // seconds since the start of the run
	TookMS    float64        `json:"took_ms"`
	Err       string         `json:"error,omitempty"`
	Canary    CanaryStats    `json:"canary"`     // of the beats due from the event's start until all was calm
	RecoverMS float64        `json:"recover_ms"` // from the event's start to the arrival of the last beat that was over 50 ms late; 0: none was
	Calm      bool           `json:"calm"`       // calm came back within the wait
	Others    LatencyMS      `json:"others_ms"`  // deliveries to the virtual users meanwhile
	Drops     int64          `json:"drops"`
	Deaths    int            `json:"deaths"`
	RSSBefore float64        `json:"rss_before_mb"`
	RSSPeak   float64        `json:"rss_peak_mb"`
	Extra     map[string]any `json:"extra,omitempty"`
}

func (r *realRun) probe(i int, connect bool) *rclient {
	n := realLayout.probeUser(i)
	c := newRclient(r.base(), r.tokens[n], userID(n), r.net)
	if connect {
		c.connect()
	}
	return c
}

func (r *realRun) expSlow() (any, error) {
	if err := r.addUsers(r.cfg.users, 200, r.cfg.think, time.Minute); err != nil {
		return nil, err
	}
	var err error
	if r.canary, err = startCanary(r.base(), r.tokens); err != nil {
		return nil, err
	}
	time.Sleep(2 * time.Second)
	if !r.canary.calm(20 * time.Second) {
		return nil, fmt.Errorf("no calm before the first event %s", r.canary.fail)
	}
	from := time.Now()
	time.Sleep(8 * time.Second)
	quiet := beatStats(r.canary.between(from, time.Now().Add(-time.Second)))
	r.logf("quiet: %+v", quiet)
	var out []EventResult
	for _, spec := range r.cfg.events {
		name, arg, _ := strings.Cut(spec, ":")
		ms, _ := strconv.Atoi(arg)
		times := r.cfg.times
		switch name {
		case "stalled", "doc", "toolarge":
			times = 1
		case "bigload", "bigloads", "bulk", "arg1m", "logins":
			times = min(times, 2)
		}
		for n := 1; n <= times; n++ {
			fn, cleanup, err := r.event(name, ms, n)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", spec, err)
			}
			r.canary.calm(30 * time.Second)
			time.Sleep(time.Duration(300+137*n%100) * time.Millisecond)
			drops, deaths := r.net.drops.Load(), len(r.srv.Deaths)
			ev := EventResult{Name: spec, N: n, RSSBefore: mb(readProc(r.srv.alive()).rss), Extra: map[string]any{}}
			peakStop, peak := r.watchRSS()
			start := time.Now()
			ev.T = round3(start.Sub(r.t0).Seconds())
			by := r.bystander(name)
			if err := fn(ev.Extra); err != nil {
				ev.Err = err.Error()
			}
			ev.TookMS = round3(float64(time.Since(start).Microseconds()) / 1000)
			for k, v := range <-by {
				ev.Extra[k] = v
			}
			end := time.Now()
			ev.Calm = r.canary.calm(40 * time.Second)
			beats := r.canary.between(start.Add(-100*time.Millisecond), maxTime(end, time.Now().Add(-time.Second)))
			ev.Canary = beatStats(beats)
			for _, b := range beats {
				if b.ms > 50 {
					ev.RecoverMS = max(ev.RecoverMS, round3(float64(b.due.Sub(start).Microseconds())/1000+b.ms))
				}
			}
			ev.Others = r.lat.stats("deliver ", start, time.Now())
			ev.Drops, ev.Deaths = r.net.drops.Load()-drops, len(r.srv.Deaths)-deaths
			close(peakStop)
			ev.RSSPeak = <-peak
			if cleanup != nil {
				cleanup()
			}
			b, _ := json.Marshal(ev.Extra)
			r.logf("%s #%d took %.0f ms; canary p50 %.1f p99 %.0f max %.0f, over 100 ms: %d, recovered at %.0f ms; drops %d deaths %d; rss %.0f > %.0f; %s %s",
				spec, n, ev.TookMS, ev.Canary.P50, ev.Canary.P99, ev.Canary.Max, ev.Canary.Over100, ev.RecoverMS, ev.Drops, ev.Deaths, ev.RSSBefore, ev.RSSPeak, ev.Err, b)
			out = append(out, ev)
			time.Sleep(700 * time.Millisecond)
		}
	}
	return map[string]any{"quiet": quiet, "events": out}, nil
}

// bystander is somebody who comes 10 ms after the event has begun: how long do
// a plain HTTP request, a login (with a cheap password hash) and a new
// connection with its first data take?
func (r *realRun) bystander(event string) chan map[string]any {
	out := make(chan map[string]any, 1)
	switch event {
	case "stalled", "doc", "toolarge", "logins":
		out <- nil
		return out
	}
	go func() {
		time.Sleep(10 * time.Millisecond)
		var mu sync.Mutex
		var wg sync.WaitGroup
		m := map[string]any{}
		timed := func(name string, fn func() error) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				t0 := time.Now()
				err := fn()
				mu.Lock()
				defer mu.Unlock()
				m[name] = round3(float64(time.Since(t0).Microseconds()) / 1000)
				if err != nil {
					m[name+"_error"] = err.Error()
				}
			}()
		}
		timed("by_health_ms", func() error {
			resp, err := (&http.Client{Timeout: time.Minute, Transport: healthClient.Transport}).Get(r.base() + "/api/health")
			if err == nil {
				resp.Body.Close()
			}
			return err
		})
		timed("by_login_ms", func() error { return r.login(realLayout.probeUser(nProbes - 2)) })
		timed("by_connect_ms", func() error {
			c := r.probe(nProbes-3, true)
			defer c.close()
			return c.waitOpen(time.Minute)
		})
		timed("by_first_data_ms", func() error {
			c := r.probe(nProbes-4, true)
			defer c.close()
			_, err := c.subWait(&rsub{query: "conversation", args: map[string]any{"conversation": convID(realLayout.probeWS(), 0)}}, time.Minute)
			return err
		})
		wg.Wait()
		out <- m
	}()
	return out
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// watchRSS samples the server's memory every 20 ms until its first channel is closed.
func (r *realRun) watchRSS() (chan struct{}, chan float64) {
	stop, out := make(chan struct{}), make(chan float64, 1)
	go func() {
		peak := 0.0
		for {
			peak = max(peak, mb(readProc(r.srv.alive()).rss))
			select {
			case <-stop:
				out <- peak
				return
			case <-time.After(20 * time.Millisecond):
			}
		}
	}()
	return stop, out
}

// event prepares one event: what it returns first is measured.
//
//	burn:MS, sleep:MS   a method that computes, or waits without computing
//	sleepAction:MS      the same wait in an action (only the Bun server has it)
//	slowlist:MS         a query function that computes
//	slowlists:MS        20 users subscribe to that query at once
//	bigload             one user loads the list of 20,000 items for the first time
//	bigloads            50 users do, at once
//	bulk                5,000 rows in one transaction, into a list with 50 subscribers
//	logins              100 logins at once
//	arg1m               an argument just under 1 MiB, into a list with 10 subscribers
//	toolarge            a call over the size limit of a message, by a client that tries again
//	stalled             10 clients stop reading while a list changes by 1 MB/s for 25 s
//	doc                 a text of 100 KB is saved 10 times a second for 30 s; 5 subscribers
func (r *realRun) event(name string, ms, n int) (fn func(extra map[string]any) error, cleanup func(), err error) {
	l := realLayout
	var cs []*rclient
	cleanup = func() {
		for _, c := range cs {
			c.close()
		}
	}
	// probes connects k clients, which subscribe to a list if ws is not "".
	probes := func(k int, ws string) ([]*rsub, error) {
		var subs []*rsub
		for i := 0; i < k; i++ {
			c := r.probe(i, true)
			cs = append(cs, c)
			if ws != "" {
				subs = append(subs, &rsub{query: "items.list", args: map[string]any{"workspace": ws}, light: i > 1})
			}
		}
		for i, c := range cs {
			if err := c.waitOpen(30 * time.Second); err != nil {
				return nil, err
			}
			if ws != "" {
				if _, err := c.subWait(subs[i], 30*time.Second); err != nil {
					return nil, err
				}
			}
		}
		return subs, nil
	}
	// sameAsFresh compares the first subscriber with a fresh load.
	sameAsFresh := func(s *rsub, extra map[string]any) {
		time.Sleep(300 * time.Millisecond)
		c := r.probe(nProbes-1, true)
		defer c.close()
		fresh := &rsub{query: s.query, args: s.args}
		if _, err := c.subWait(fresh, 30*time.Second); err != nil {
			extra["compare"] = err.Error()
			return
		}
		if d := sameStore(s, fresh); d != "" {
			extra["compare"] = d
		} else {
			extra["compare"] = "same"
		}
	}
	const wait = 2 * time.Minute
	switch name {
	case "burn", "sleep", "sleepAction":
		_, err = probes(1, "")
		fn = func(map[string]any) error {
			_, _, err := cs[0].callWait("bench."+name, map[string]any{"ms": ms}, wait)
			return err
		}
	case "slowlist", "slowlists":
		k := 1
		if name == "slowlists" {
			k = 20
		}
		_, err = probes(k, "")
		fn = func(extra map[string]any) error {
			var wg sync.WaitGroup
			errs := make(chan error, k)
			for _, c := range cs {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if _, err := c.subWait(&rsub{query: "bench.slowList", args: map[string]any{"workspace": wsID(l.probeWS()), "ms": ms}, light: true}, wait); err != nil {
						errs <- err
					}
				}()
			}
			wg.Wait()
			close(errs)
			return <-errs
		}
	case "bigload", "bigloads":
		k := 1
		if name == "bigloads" {
			k = 50
		}
		_, err = probes(k, "")
		fn = func(extra map[string]any) error {
			// a limit nobody has used: a tree of its own, which the server does not hold yet
			args := map[string]any{"workspace": wsID(l.bigWS()), "limit": l.Big + 10*n + k}
			var wg sync.WaitGroup
			var mu sync.Mutex
			var first error
			var took []float64
			var size int64
			t0 := time.Now()
			for _, c := range cs {
				wg.Add(1)
				go func() {
					defer wg.Done()
					s := &rsub{query: "items.list", args: args, light: true}
					at, err := c.subWait(s, wait)
					mu.Lock()
					defer mu.Unlock()
					if err != nil {
						first = err
						return
					}
					took, size = append(took, float64(at.Sub(t0).Microseconds())/1000), s.bytes
				}()
			}
			wg.Wait()
			q := quantiles(took, 0, 0.5, 1)
			extra["loaded"], extra["data_ms_min"], extra["data_ms_p50"], extra["data_ms_max"], extra["mb_each"] = len(took), q[0], q[1], q[2], mb(size)
			return first
		}
	case "bulk":
		var subs []*rsub
		subs, err = probes(50, wsID(l.bulkWS()))
		fn = func(extra map[string]any) error {
			var mu sync.Mutex
			var last time.Time
			all := make(chan struct{})
			got := 0
			t0 := time.Now()
			before := make([]int64, len(subs))
			for i, s := range subs {
				before[i] = s.bytes
			}
			_, at, err := cs[0].callWait("items.bulkAdd", map[string]any{"workspace": wsID(l.bulkWS()), "n": 5000}, wait)
			extra["ack_ms"] = round3(float64(at.Sub(t0).Microseconds()) / 1000)
			if err != nil {
				return err
			}
			go func() { // the rows come in one frame
				for i, s := range subs {
					for s.bytes == before[i] && time.Since(t0) < wait {
						time.Sleep(time.Millisecond)
					}
					mu.Lock()
					got, last = got+1, time.Now()
					mu.Unlock()
				}
				close(all)
			}()
			<-all
			extra["all_have_it_ms"], extra["mb_each"] = round3(float64(last.Sub(t0).Microseconds())/1000), mb(subs[1].bytes-before[1])
			sameAsFresh(subs[1], extra)
			return nil
		}
	case "logins":
		fn = func(extra map[string]any) error {
			var wg sync.WaitGroup
			var mu sync.Mutex
			var took []float64
			var first error
			for i := 0; i < nLoggers; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					t0 := time.Now()
					err := r.login(l.logger(i))
					mu.Lock()
					defer mu.Unlock()
					if err != nil {
						first = err
					} else {
						took = append(took, float64(time.Since(t0).Microseconds())/1000)
					}
				}()
			}
			wg.Wait()
			q := quantiles(took, 0, 0.5, 1)
			extra["ok"], extra["ms_min"], extra["ms_p50"], extra["ms_max"] = len(took), q[0], q[1], q[2]
			return first
		}
	case "arg1m":
		var subs []*rsub
		subs, err = probes(10, wsID(l.probeWS()))
		fn = func(extra map[string]any) error {
			t0 := time.Now()
			_, _, err := cs[0].callWait("items.update", map[string]any{"id": itemID(l.probeWS(), 0), "note": strings.Repeat("x", 1_040_000+n)}, wait)
			for _, s := range subs {
				for s.bytes < 1_000_000 && time.Since(t0) < wait && err == nil {
					time.Sleep(time.Millisecond)
				}
			}
			extra["all_have_it_ms"] = round3(float64(time.Since(t0).Microseconds()) / 1000)
			sameAsFresh(subs[1], extra)
			if _, _, err := cs[0].callWait("items.update", map[string]any{"id": itemID(l.probeWS(), 0), "note": ""}, wait); err != nil {
				return err
			}
			return err
		}
	case "toolarge":
		_, err = probes(1, "")
		fn = func(extra map[string]any) error {
			before := r.net.drops.Load()
			_, _, err := cs[0].callWait("items.update", map[string]any{"id": itemID(l.probeWS(), 0), "note": strings.Repeat("x", 1_100_000)}, 12*time.Second)
			extra["connections_lost_in_12s"] = r.net.drops.Load() - before
			extra["answer"] = fmt.Sprint(err)
			return nil
		}
	case "stalled":
		_, err = probes(2, wsID(l.probeWS()))
		var stuck []*websocket.Conn
		for i := 0; i < 10 && err == nil; i++ {
			var ws *websocket.Conn
			n := l.probeUser(20 + i)
			if ws, _, err = wsDialer().DialContext(context.Background(), "ws"+strings.TrimPrefix(r.base(), "http")+"/sync", nil); err != nil {
				break
			}
			_ = ws.WriteJSON(map[string]any{"t": "auth", "token": r.tokens[n]})
			_ = ws.WriteJSON(map[string]any{"t": "sub", "id": "s", "q": "items.list", "args": map[string]any{"workspace": wsID(l.probeWS())}})
			stuck = append(stuck, ws)
		}
		fn = func(extra map[string]any) error {
			writes := r.saver(cs[0], itemID(l.probeWS(), 1), 20_000, 50, 25*time.Second)
			extra["writes_acked"] = writes
			// who is still connected? read what is there until it ends or nothing comes
			closed := 0
			var got int64
			for _, ws := range stuck {
				for {
					_ = ws.SetReadDeadline(time.Now().Add(1500 * time.Millisecond))
					_, b, err := ws.ReadMessage()
					got += int64(len(b))
					if err != nil {
						if !strings.Contains(err.Error(), "timeout") {
							closed++
						}
						break
					}
				}
				ws.Close()
			}
			extra["stalled"], extra["closed_by_server"], extra["mb_read_after_each"] = len(stuck), closed, mb(got/int64(len(stuck)))
			return nil
		}
	case "doc":
		_, err = probes(5, wsID(l.probeWS()))
		fn = func(extra map[string]any) error {
			size := func(k string) {
				db, err := sql.Open("sqlite", "file:"+r.srv.dir+"/data.db?mode=ro")
				if err != nil {
					return
				}
				defer db.Close()
				d := dbSizes(db, r.srv.dir)
				extra["db_mb_"+k], extra["wal_mb_"+k] = d["data.db_mb"], d["data.db-wal_mb"]
			}
			size("before")
			extra["saves_acked"] = r.saver(cs[0], itemID(l.probeWS(), 2), 100_000, 10, 30*time.Second)
			size("after")
			return nil
		}
	default:
		return nil, nil, fmt.Errorf("unknown event")
	}
	return fn, cleanup, err
}

// saver writes an item's note of size characters rate times a second, without
// waiting for the answers, and returns how many were acknowledged.
func (r *realRun) saver(c *rclient, item string, size, rate int, d time.Duration) int {
	var mu sync.Mutex
	ok, sent := 0, 0
	for start := time.Now(); time.Since(start) < d; {
		sent++
		c.call("items.update", map[string]any{"id": item, "note": fmt.Sprint(sent, strings.Repeat("x", size))}, func(_ time.Time, _ json.RawMessage, err error) {
			mu.Lock()
			if err == nil {
				ok++
			}
			mu.Unlock()
		})
		time.Sleep(time.Until(start.Add(time.Duration(sent) * time.Second / time.Duration(rate))))
	}
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		mu.Lock()
		done := ok == sent
		mu.Unlock()
		if done {
			break
		}
	}
	mu.Lock()
	defer mu.Unlock()
	return ok
}

// ---- idle: what connected users cost ----

// StepResult is one number of users, or one write rate.
type StepResult struct {
	Users    int       `json:"users"`
	Rate     int       `json:"rate,omitempty"` // writes per second asked for
	T        float64   `json:"t"`
	OK       bool      `json:"ok"`
	Why      string    `json:"why,omitempty"`
	ConnectS float64   `json:"connect_s,omitempty"` // to open the users added and give them their data
	Open     int64     `json:"open"`
	RSS      float64   `json:"rss_mb"`
	Anon     float64   `json:"anon_mb"`
	Cgroup   float64   `json:"cgroup_mb,omitempty"`
	HealthMS float64   `json:"health_ms"`
	Deliver  LatencyMS `json:"deliver_ms"`
	Ack      LatencyMS `json:"ack_ms"`
	Writes   float64   `json:"writes_per_s"`
	CPU      float64   `json:"cores"`
	Threads  []rthread `json:"threads,omitempty"`
	Drops    int64     `json:"drops"`
	Deaths   int       `json:"deaths"`
	Errors   int       `json:"errors"`
	Majflt   float64   `json:"major_faults_per_s"`
	LoadCPU  float64   `json:"loadgen_cores"`
}

func (r *realRun) nDeaths() int {
	r.srv.mu.Lock()
	defer r.srv.mu.Unlock()
	return len(r.srv.Deaths)
}

func (r *realRun) nUsers() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.users)
}

// measure runs fn (nil: waits) for d and describes the server meanwhile.
func (r *realRun) measure(d time.Duration, fn func()) (s StepResult) {
	pid := r.srv.alive()
	cpu, _ := procCPU(pid)
	self, flt := selfCPU(), majorFaults(pid)
	th := threadCPU(pid)
	drops, deaths, errs, acked := r.net.drops.Load(), r.nDeaths(), r.nErrs(), r.ackedAll.Load()
	from := time.Now()
	s.T = round3(from.Sub(r.t0).Seconds())
	if fn != nil {
		go fn()
	}
	time.Sleep(d)
	now := time.Now()
	sec := now.Sub(from).Seconds()
	s.Users = r.nUsers()
	s.Deliver, s.Ack = r.lat.stats("deliver ", from, now), r.lat.stats("ack ", from, now)
	s.Writes = round3(float64(r.ackedAll.Load()-acked) / sec)
	if r.srv.alive() == pid && pid != 0 {
		c2, _ := procCPU(pid)
		s.CPU = round3((c2 - cpu) / sec)
		s.Majflt = round3(float64(majorFaults(pid)-flt) / sec)
		s.Threads = threadDelta(th, threadCPU(pid))
	}
	s.LoadCPU = round3((selfCPU() - self) / sec)
	p := readProc(r.srv.alive())
	s.RSS, s.Anon, s.Open = mb(p.rss), mb(p.anon), r.net.open.Load()
	if cg := r.srv.cgroup(); cg != "" {
		s.Cgroup = mb(cgroupInt(cg, "memory.usage_in_bytes"))
	}
	t0 := time.Now()
	if resp, err := healthClient.Get(r.base() + "/api/health"); err == nil {
		resp.Body.Close()
		s.HealthMS = round3(float64(time.Since(t0).Microseconds()) / 1000)
	} else {
		s.HealthMS = -1
	}
	s.Drops, s.Deaths, s.Errors = r.net.drops.Load()-drops, r.nDeaths()-deaths, r.nErrs()-errs
	return s
}

func (r *realRun) logStep(what string, s StepResult) {
	r.logf("%s: users %d rate %d open %d ok=%v %s | rss %.0f cg %.0f MB, cores %.2f (load %.2f), %.0f writes/s, deliver p50 %.1f p95 %.1f max %.0f, health %.0f ms, disk faults %.0f/s, drops %d deaths %d errors %d",
		what, s.Users, s.Rate, s.Open, s.OK, s.Why, s.RSS, s.Cgroup, s.CPU, s.LoadCPU, s.Writes, s.Deliver.P50, s.Deliver.P95, s.Deliver.Max, s.HealthMS, s.Majflt, s.Drops, s.Deaths, s.Errors)
}

// afterLimit: what people see at the limit, and whether halving the users helps.
func (r *realRun) afterLimit(at int, hold time.Duration) map[string]any {
	patience := time.Minute
	if r.cfg.quick {
		patience, hold = 20*time.Second, 5*time.Second
	}
	heldBack := r.back(patience)
	h := r.measure(hold, nil)
	r.logStep(fmt.Sprintf("at the limit (all back after %.1f s)", heldBack), h)
	r.removeUsers(at / 2)
	halfBack := r.back(2 * patience)
	time.Sleep(3 * time.Second)
	err := r.waitLive(r.users, 10*time.Second)
	a := r.measure(10*time.Second, nil)
	a.OK = err == nil && a.Deaths == 0 && a.Open >= int64(a.Users)*97/100 && // some are reconnecting on purpose
		a.HealthMS >= 0 && a.HealthMS < 100
	if err != nil {
		a.Why = err.Error()
	}
	r.logStep(fmt.Sprintf("half the users (all back after %.1f s)", halfBack), a)
	return map[string]any{"held": h, "held_back_s": heldBack, "halved": a, "halved_back_s": halfBack}
}

func (r *realRun) expIdle() (any, error) {
	var steps []StepResult
	out := map[string]any{}
	for _, n := range r.cfg.steps {
		t0, deaths, drops := time.Now(), r.nDeaths(), r.net.drops.Load()
		err := r.addUsers(n, 500, 0, 45*time.Second)
		took := time.Since(t0)
		s := r.measure(4*time.Second, nil)
		s.ConnectS = round3(took.Seconds())
		s.Deaths, s.Drops = r.nDeaths()-deaths, r.net.drops.Load()-drops
		switch {
		case s.Deaths > 0:
			s.Why = "the server died"
		case err != nil:
			s.Why = err.Error()
		case s.HealthMS < 0 || s.HealthMS > 2000:
			s.Why = "no answer in 2 s"
		case s.Drops > 0:
			s.Why = "connections lost"
		default:
			s.OK = true
		}
		steps = append(steps, s)
		r.logStep("idle", s)
		if !s.OK {
			out["limit"] = r.afterLimit(n, 25*time.Second)
			break
		}
	}
	out["steps"] = steps
	if _, hit := out["limit"]; !hit {
		r.removeUsers(0)
		time.Sleep(5 * time.Second)
		s := r.measure(time.Second, nil)
		r.logStep("5 s after all left", s)
		out["left_5s"] = s
		time.Sleep(54 * time.Second) // past the 30 s that unused subscriptions are kept and the next sweep
		s = r.measure(time.Second, nil)
		r.logStep("60 s after all left", s)
		out["left_60s"] = s
	}
	return out, nil
}

// ---- capacity: active users ----

func (r *realRun) expCapacity() (any, error) {
	var steps []StepResult
	out := map[string]any{}
	for _, n := range r.cfg.steps {
		t0, deaths, drops, errs := time.Now(), r.nDeaths(), r.net.drops.Load(), r.nErrs()
		err := r.addUsers(n, 500, r.cfg.think, 45*time.Second)
		took := time.Since(t0)
		time.Sleep(3 * time.Second)
		s := r.measure(12*time.Second, nil)
		s.ConnectS = round3(took.Seconds())
		s.Deaths, s.Drops, s.Errors = r.nDeaths()-deaths, r.net.drops.Load()-drops, r.nErrs()-errs
		switch {
		case s.Deaths > 0:
			s.Why = "the server died"
		case err != nil:
			s.Why = err.Error()
		case s.Errors > 0:
			s.Why = "errors"
		case s.Drops > 0:
			s.Why = "connections lost"
		case s.Deliver.P95 > 100:
			s.Why = "p95 over 100 ms"
		default:
			s.OK = true
		}
		steps = append(steps, s)
		r.logStep("active", s)
		if !s.OK {
			out["limit"] = r.afterLimit(n, 15*time.Second)
			break
		}
	}
	out["steps"] = steps
	return out, nil
}

// ---- rate: the highest steady write rate ----

func (r *realRun) expRate() (any, error) {
	if err := r.addUsers(r.cfg.users, 300, 0, time.Minute); err != nil {
		return nil, err
	}
	var steps []StepResult
	for _, rate := range r.cfg.steps {
		skipped := 0
		done := make(chan struct{})
		go func() { skipped = r.writeAt(rate, 11*time.Second); close(done) }()
		time.Sleep(3 * time.Second)
		s := r.measure(8*time.Second, nil)
		s.Rate = rate
		<-done
		switch {
		case s.Deaths > 0:
			s.Why = "the server died"
		case s.Errors > 0 || s.Drops > 0:
			s.Why = "errors or lost connections"
		case s.Deliver.P95 > 50:
			s.Why = "p95 over 50 ms"
		case s.Writes < 0.95*float64(rate):
			s.Why = fmt.Sprintf("falls behind (%d not sent: everything was being changed)", skipped)
		default:
			s.OK = true
		}
		steps = append(steps, s)
		r.logStep("rate", s)
		if !s.OK {
			break
		}
		time.Sleep(time.Second)
	}
	// does it recover with less to do?
	time.Sleep(5 * time.Second)
	done := make(chan struct{})
	go func() { r.writeAt(r.cfg.steps[0], 9*time.Second); close(done) }()
	time.Sleep(time.Second)
	after := r.measure(8*time.Second, nil)
	<-done
	after.Rate = r.cfg.steps[0]
	after.OK = after.Deliver.P95 <= 50 && after.Errors == 0 && after.Drops == 0 && after.Deaths == 0
	r.logStep("the first rate again", after)
	return map[string]any{"steps": steps, "after": after}, nil
}

// ---- restart: kill -9 with everybody connected ----

func (r *realRun) expRestart() (any, error) {
	if err := r.addUsers(r.cfg.users, 400, r.cfg.think, time.Minute); err != nil {
		return nil, err
	}
	var err error
	if r.canary, err = startCanary(r.base(), r.tokens); err != nil {
		return nil, err
	}
	go r.writeAt(r.cfg.rate, 10*time.Second)
	time.Sleep(10*time.Second - 300*time.Millisecond) // while writes are on their way
	before := r.measure(200*time.Millisecond, nil)
	var mu sync.Mutex
	liveAt := map[*vuser]map[string]time.Time{}
	resets := 0
	r.onLive = func(u *vuser, kind string, at time.Time, reset bool) {
		if kind == "detail" {
			return
		}
		mu.Lock()
		if liveAt[u] == nil {
			liveAt[u] = map[string]time.Time{}
		}
		if liveAt[u][kind].IsZero() {
			liveAt[u][kind] = at
			if reset {
				resets++
			}
		}
		mu.Unlock()
	}
	// The kill comes into a burst, so that calls are on their way.
	go func() {
		r.mu.Lock()
		us := r.users
		r.mu.Unlock()
		for i := 0; i < 400; i++ {
			us[(i*7)%len(us)].write("send", false)
		}
	}()
	time.Sleep(15 * time.Millisecond)
	r.ledger.mu.Lock()
	var unanswered, answered int
	for _, e := range r.ledger.e {
		if e.ack.IsZero() {
			unanswered++
		} else {
			answered++
		}
	}
	r.ledger.mu.Unlock()
	killed := time.Now()
	bytesBefore := r.net.bytes.Load()
	r.srv.kill()
	r.killed = killed
	if err := r.srv.start(); err != nil {
		return nil, err
	}
	up := time.Now()
	stop, peak := r.watchRSS()
	n := r.nUsers()
	var all time.Time
	for end := time.Now().Add(90 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		mu.Lock()
		k := 0
		for _, m := range liveAt {
			if len(m) == 2 {
				k++
			}
		}
		mu.Unlock()
		if k == n {
			all = time.Now()
			break
		}
	}
	mu.Lock()
	var v []float64
	for _, m := range liveAt {
		if len(m) == 2 {
			v = append(v, maxTime(m["inbox"], m["items"]).Sub(killed).Seconds())
		}
	}
	mu.Unlock()
	q := quantiles(v, 0.5, 0.95, 1)
	calm := r.canary.calm(60 * time.Second)
	calmAt := time.Now()
	time.Sleep(5 * time.Second)
	after := r.measure(8*time.Second, nil)
	close(stop)
	out := map[string]any{
		"before": before, "after": after, "server_up_s": round3(up.Sub(killed).Seconds()),
		"users_back": len(v), "back_s_p50": q[0], "back_s_p95": q[1], "back_s_max": q[2], "resets": resets,
		"mb_sent": mb(r.net.bytes.Load() - bytesBefore), "peak_rss_mb": <-peak,
		"in_flight_at_kill": unanswered, "acked_at_kill": answered,
		"canary_calm": calm, "canary_calm_s": round3(calmAt.Sub(killed).Seconds()),
	}
	if all.IsZero() {
		out["not_all_back"] = true
	}
	peakCPU, busy := 0.0, 0.0
	r.mu.Lock()
	for _, s := range r.series {
		if s.T > killed.Sub(r.t0).Seconds() {
			peakCPU = max(peakCPU, s.CPU)
			if s.T < after.T-5 {
				busy += s.CPU
			}
		}
	}
	r.mu.Unlock()
	out["peak_cores"], out["cpu_s_until_calm"] = peakCPU, round3(busy)
	b, _ := json.Marshal(out)
	r.logf("restart: %s", b)
	return out, nil
}

// ---- day: the full mix for a while (also the soak) ----

type MinuteResult struct {
	T       float64            `json:"t"`
	Deliver LatencyMS          `json:"deliver_ms"`
	Canary  CanaryStats        `json:"canary"`
	RSS     float64            `json:"rss_mb"`
	Anon    float64            `json:"anon_mb"`
	Cgroup  float64            `json:"cgroup_mb,omitempty"`
	Cores   float64            `json:"cores"`
	FDs     int                `json:"fds"`
	Open    int64              `json:"open"`
	DB      map[string]float64 `json:"db"`
}

func (r *realRun) expDay() (any, error) {
	if err := r.addUsers(r.cfg.users, 200, r.cfg.think, time.Minute); err != nil {
		return nil, err
	}
	var err error
	if r.canary, err = startCanary(r.base(), r.tokens); err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", "file:"+r.srv.dir+"/data.db?mode=ro")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var out []MinuteResult
	th := threadCPU(r.srv.alive())
	start := time.Now()
	total := time.Duration(r.cfg.minutes * float64(time.Minute))
	for next := start.Add(time.Minute); time.Since(start) < total; next = next.Add(time.Minute) {
		from := time.Now()
		cpu, _ := procCPU(r.srv.alive())
		time.Sleep(min(time.Until(next), total-time.Since(start)))
		now := time.Now()
		c2, _ := procCPU(r.srv.alive())
		p := readProc(r.srv.alive())
		m := MinuteResult{T: round3(now.Sub(r.t0).Seconds()), Deliver: r.lat.stats("deliver ", from, now), Canary: beatStats(r.canary.between(from, now.Add(-2*time.Second))),
			RSS: mb(p.rss), Anon: mb(p.anon), Cores: round3((c2 - cpu) / now.Sub(from).Seconds()), Open: r.net.open.Load(), DB: dbSizes(db, r.srv.dir)}
		if cg := r.srv.cgroup(); cg != "" {
			m.Cgroup = mb(cgroupInt(cg, "memory.usage_in_bytes"))
		}
		r.mu.Lock()
		for i := len(r.series) - 1; i >= 0 && m.FDs == 0; i-- {
			m.FDs = r.series[i].FDs
		}
		r.mu.Unlock()
		out = append(out, m)
		for _, w := range r.ws {
			w.overdue(time.Minute)
		}
		b, _ := json.Marshal(m)
		r.logf("minute %d: %s", len(out), b)
	}
	return map[string]any{"minutes": out, "threads": threadDelta(th, threadCPU(r.srv.alive()))}, nil
}
