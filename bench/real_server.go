package main

// The server under test as a small machine would run it: in a memory cgroup,
// pinned to some CPUs, watched every second, started again when it dies.

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

type rserver struct {
	bin, dir, base, logPath string
	args, env               []string
	cpus                    string // for taskset; "": not pinned
	memMB                   int    // 0: no limit

	mu       sync.Mutex
	cmd      *exec.Cmd
	pid      int // 0: not running
	exited   chan struct{}
	stopping bool
	onDeath  func(d rdeath)

	Deaths []rdeath
	Starts []float64 // ms from exec to the first healthy answer
}

type rdeath struct {
	At      time.Time `json:"at"`
	How     string    `json:"how"`
	OOM     bool      `json:"oom"`
	LogTail string    `json:"log_tail,omitempty"`
}

const memRoot = "/sys/fs/cgroup/memory"

func (s *rserver) cgroup() string {
	if s.memMB == 0 {
		return ""
	}
	return filepath.Join(memRoot, "pbsync-real")
}

// prepare makes an empty cgroup, so that its peak is this run's, and forgets
// the page cache, so that the pages the server reads are charged to it.
func (s *rserver) prepare() error {
	syscall.Sync()
	_ = os.WriteFile("/proc/sys/vm/drop_caches", []byte("3"), 0o644)
	cg := s.cgroup()
	if cg == "" {
		return nil
	}
	_ = os.Remove(cg)
	if err := os.Mkdir(cg, 0o755); err != nil {
		return err
	}
	return os.WriteFile(cg+"/memory.limit_in_bytes", []byte(strconv.Itoa(s.memMB<<20)), 0o644)
}

func (s *rserver) oomKills() int {
	b, _ := os.ReadFile(s.cgroup() + "/memory.oom_control")
	for _, l := range strings.Split(string(b), "\n") {
		if n, ok := strings.CutPrefix(l, "oom_kill "); ok {
			v, _ := strconv.Atoi(n)
			return v
		}
	}
	return 0
}

// start runs the server and returns when it answers /api/health.
func (s *rserver) start() error {
	lf, err := os.OpenFile(s.logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	script := `exec "$@"`
	if cg := s.cgroup(); cg != "" {
		script = "echo $$ > " + cg + "/cgroup.procs && " + script
	}
	argv := []string{"-c", script, "sh"}
	if s.cpus != "" {
		argv = append(argv, "taskset", "-c", s.cpus)
	}
	argv = append(append(argv, s.bin), s.args...)
	cmd := exec.Command("sh", argv...)
	cmd.Stdout, cmd.Stderr = lf, lf
	for _, e := range os.Environ() {
		if !strings.HasPrefix(e, "BUN_OPTIONS=") { // set on some machines; only -env gives it to a server
			cmd.Env = append(cmd.Env, e)
		}
	}
	cmd.Env = append(cmd.Env, s.env...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	killsBefore := s.oomKills()
	t0 := time.Now()
	if err := cmd.Start(); err != nil {
		lf.Close()
		return err
	}
	exited := make(chan struct{})
	s.mu.Lock()
	s.cmd, s.pid, s.exited, s.stopping = cmd, cmd.Process.Pid, exited, false
	s.mu.Unlock()
	go func() {
		cmd.Wait()
		lf.Close()
		s.mu.Lock()
		s.pid = 0
		var d *rdeath
		if !s.stopping {
			d = &rdeath{At: time.Now(), How: cmd.ProcessState.String(), OOM: s.cgroup() != "" && s.oomKills() > killsBefore, LogTail: jwt.ReplaceAllString(tail(s.logPath, 1200), "TOKEN")}
			s.Deaths = append(s.Deaths, *d)
		}
		s.mu.Unlock()
		close(exited)
		if d != nil && s.onDeath != nil {
			s.onDeath(*d)
		}
	}()
	for time.Since(t0) < 60*time.Second {
		resp, err := healthClient.Get(s.base + "/api/health")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				s.mu.Lock()
				s.Starts = append(s.Starts, round3(float64(time.Since(t0).Microseconds())/1000))
				s.mu.Unlock()
				return nil
			}
		}
		select {
		case <-exited:
			return fmt.Errorf("the server ended at its start: %s", tail(s.logPath, 600))
		case <-time.After(2 * time.Millisecond):
		}
	}
	return fmt.Errorf("the server does not answer")
}

func tail(path string, n int) string {
	b, _ := os.ReadFile(path)
	if len(b) > n {
		b = b[len(b)-n:]
	}
	return strings.TrimSpace(string(b))
}

func (s *rserver) signal(sig syscall.Signal, expected bool) {
	s.mu.Lock()
	pid, exited := s.pid, s.exited
	if expected {
		s.stopping = true
	}
	s.mu.Unlock()
	if pid == 0 {
		return
	}
	syscall.Kill(-pid, sig)
	select {
	case <-exited:
	case <-time.After(20 * time.Second):
		syscall.Kill(-pid, syscall.SIGKILL)
		<-exited
	}
}

func (s *rserver) stop() { s.signal(syscall.SIGTERM, true) }
func (s *rserver) kill() { s.signal(syscall.SIGKILL, true) }

func (s *rserver) alive() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pid
}

// rsample is one second of the server's life. Memory in MB.
// PocketBase prints a link with a login token at its first start.
var jwt = regexp.MustCompile(`[\w-]{10,}\.[\w-]{10,}\.[\w-]{10,}|ey[\w-]{10,}[\w.-]*|[\w-]{40,}`)

// majorFaults is how often the process waited for a page from the disk. Close
// to a memory limit that is its own program, dropped to make room.
func majorFaults(pid int) int64 {
	data, _ := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	f := strings.Fields(string(data[strings.LastIndexByte(string(data), ')')+1:]))
	if len(f) < 10 {
		return 0
	}
	n, _ := strconv.ParseInt(f[9], 10, 64)
	return n
}

type rsample struct {
	T       float64 `json:"t"`
	CPU     float64 `json:"cpu"` // cores used since the sample before
	RSS     float64 `json:"rss"`
	Anon    float64 `json:"anon"` // RSS without file pages
	Cgroup  float64 `json:"cgroup,omitempty"`
	Threads int     `json:"threads"`
	Conns   int64   `json:"conns"`
	FDs     int     `json:"fds,omitempty"`
	Majflt  int64   `json:"majflt"` // pages read from the disk since the sample before
	WAL     float64 `json:"wal"`
	Writes  int     `json:"writes"` // acknowledged in this second
	Other   float64 `json:"other"`  // cores used by neither the server nor the load generator
	Steal   float64 `json:"steal"`  // cores the host took away
}

type procNow struct {
	rss, anon, hwm int64
	threads        int
}

func readProc(pid int) (p procNow) {
	f, err := os.Open(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return p
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		k, v, _ := strings.Cut(sc.Text(), ":")
		fs := strings.Fields(v)
		if len(fs) == 0 {
			continue
		}
		n, _ := strconv.ParseInt(fs[0], 10, 64)
		switch k {
		case "VmRSS":
			p.rss = n << 10
		case "RssAnon":
			p.anon = n << 10
		case "VmHWM":
			p.hwm = n << 10
		case "Threads":
			p.threads = int(n)
		}
	}
	return p
}

func cgroupInt(cg, file string) int64 {
	b, _ := os.ReadFile(cg + "/" + file)
	n, _ := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	return n
}

func mb(n int64) float64 { return round3(float64(n) / (1 << 20)) }

// rthread is what one thread of the server has used, in seconds of CPU.
type rthread struct {
	TID  int     `json:"tid"`
	Name string  `json:"name"`
	CPU  float64 `json:"cpu_s"`
}

func threadCPU(pid int) map[int]rthread {
	out := map[int]rthread{}
	dirs, _ := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid))
	for _, d := range dirs {
		b, err := os.ReadFile(fmt.Sprintf("/proc/%d/task/%s/stat", pid, d.Name()))
		if err != nil {
			continue
		}
		st := string(b)
		i, j := strings.IndexByte(st, '('), strings.LastIndexByte(st, ')')
		fs := strings.Fields(st[j+2:])
		ut, _ := strconv.ParseFloat(fs[11], 64)
		sy, _ := strconv.ParseFloat(fs[12], 64)
		tid, _ := strconv.Atoi(d.Name())
		out[tid] = rthread{tid, st[i+1 : j], (ut + sy) / clkTck}
	}
	return out
}

// threadDelta lists the threads that worked between two readings, busiest first.
func threadDelta(a, b map[int]rthread) []rthread {
	var out []rthread
	for tid, t := range b {
		t.CPU = round3(t.CPU - a[tid].CPU)
		if t.CPU > 0 {
			out = append(out, t)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CPU > out[j].CPU })
	return out[:min(len(out), 12)]
}

// machineCPU is what all processes have used, and what the host has kept from
// this machine, in seconds of CPU.
func machineCPU() (busy, steal float64) {
	b, _ := os.ReadFile("/proc/stat")
	line, _, _ := strings.Cut(string(b), "\n")
	for i, f := range strings.Fields(line) {
		v, _ := strconv.ParseFloat(f, 64)
		switch i {
		case 1, 2, 3, 6, 7: // user, nice, system, irq, softirq
			busy += v / clkTck
		case 8:
			steal = v / clkTck
		}
	}
	return busy, steal
}

// watch samples the server until stop is closed.
func (s *rserver) watch(r *realRun, stop, done chan struct{}) {
	defer close(done)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var lastCPU float64
	var lastFlt int64
	lastPid, last := 0, time.Now()
	lastBusy, lastSteal := machineCPU()
	lastOurs := selfCPU()
	cg := s.cgroup()
	for n := 0; ; n++ {
		pid := s.alive()
		p := readProc(pid)
		cpu, _ := procCPU(pid)
		now := time.Now()
		sm := rsample{T: round3(now.Sub(r.t0).Seconds()), RSS: mb(p.rss), Anon: mb(p.anon), Threads: p.threads, Conns: r.net.open.Load(),
			Writes: int(r.acked.Swap(0))}
		flt := majorFaults(pid)
		if pid == lastPid && pid != 0 {
			sm.Majflt = flt - lastFlt
			sm.CPU = round3((cpu - lastCPU) / now.Sub(last).Seconds())
		}
		busy, steal := machineCPU()
		ours := selfCPU()
		if r.canary != nil {
			c, _ := procCPU(r.canary.cmd.Process.Pid)
			ours += c
		}
		if sec := now.Sub(last).Seconds(); sec > 0.5 && pid == lastPid {
			sm.Other = round3(max(0, (busy-lastBusy-(ours-lastOurs))/sec-sm.CPU))
			sm.Steal = round3((steal - lastSteal) / sec)
		}
		lastBusy, lastSteal, lastOurs = busy, steal, ours
		lastCPU, lastPid, last, lastFlt = cpu, pid, now, flt
		if cg != "" {
			sm.Cgroup = mb(cgroupInt(cg, "memory.usage_in_bytes"))
		}
		if fi, err := os.Stat(s.dir + "/data.db-wal"); err == nil {
			sm.WAL = mb(fi.Size())
		}
		if pid != 0 && n%5 == 0 {
			fds, _ := os.ReadDir(fmt.Sprintf("/proc/%d/fd", pid))
			sm.FDs = len(fds)
		}
		r.mu.Lock()
		r.series = append(r.series, sm)
		r.mu.Unlock()
		select {
		case <-stop:
			return
		case <-tick.C:
		}
	}
}
