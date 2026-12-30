package main

// The canary: one client sends a small message every 100 ms into a workspace
// of its own, whatever happened to the ones before, and another one there
// measures from the time each was due to its arrival. So a stall of a second
// shows as ten late messages, as it would to people. It runs in a process of
// its own, so that a busy load generator does not count as a slow server.

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"time"
)

func canaryMain(argv []string) {
	fs := flag.NewFlagSet("real-canary", flag.ExitOnError)
	base := fs.String("base", "", "")
	users := fs.String("users", "", "")
	conv := fs.String("conv", "", "")
	every := fs.Duration("every", 100*time.Millisecond, "")
	fs.Parse(argv)
	tokens := strings.Fields(os.Getenv("CANARY_TOKENS"))
	ids := strings.Split(*users, ",")
	st := &netStats{}
	var mu sync.Mutex
	due := map[int]time.Time{}
	out := bufio.NewWriter(os.Stdout)
	reader := newRclient(*base, tokens[1], ids[1], st)
	reader.connect()
	writer := newRclient(*base, tokens[0], ids[0], st)
	writer.connect()
	_, err := reader.subWait(&rsub{query: "conversation", args: map[string]any{"conversation": *conv},
		onChange: func(op byte, level int, id string, row []byte, at time.Time) {
			if op != 'a' {
				return
			}
			_, num, ok := strings.Cut(textOf(row), " canary ")
			n, err := strconv.Atoi(num)
			if !ok || err != nil {
				return
			}
			mu.Lock()
			if t, ok := due[n]; ok {
				delete(due, n)
				fmt.Fprintf(out, "%d %.3f\n", t.UnixMicro(), float64(at.Sub(t).Microseconds())/1000)
				out.Flush()
			}
			mu.Unlock()
		}}, time.Minute)
	if err == nil {
		err = writer.waitOpen(time.Minute)
	}
	if err != nil {
		fmt.Println("error:", err, st.sample)
		os.Exit(1)
	}
	end := make(chan struct{})
	go func() { io.Copy(io.Discard, os.Stdin); close(end) }()
	start := time.Now()
	errs := 0
	for n := 0; ; n++ {
		t := start.Add(time.Duration(n) * *every)
		select {
		case <-end:
			deadline := time.Now().Add(20 * time.Second)
			for {
				mu.Lock()
				left := len(due)
				mu.Unlock()
				if left == 0 || time.Now().After(deadline) {
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			mu.Lock()
			for _, t := range due {
				fmt.Fprintf(out, "%d -1\n", t.UnixMicro())
			}
			b, _ := json.Marshal(map[string]any{"sent": n, "drops": st.drops.Load(), "errors": errs, "sample": st.sample})
			fmt.Fprintf(out, "end %s\n", b)
			out.Flush()
			return
		case <-time.After(time.Until(t)):
		}
		mu.Lock()
		due[n] = t
		mu.Unlock()
		writer.call("messages.send", map[string]any{"conversation": *conv, "text": fmt.Sprintf("canary canary %d", n)}, func(_ time.Time, _ json.RawMessage, err error) {
			if err != nil {
				mu.Lock()
				errs++
				mu.Unlock()
			}
		})
	}
}

type rbeat struct {
	due time.Time
	ms  float64 // -1: never arrived
}

// rcanary is the parent's side of it.
type rcanary struct {
	in   io.WriteCloser
	cmd  *exec.Cmd
	done chan struct{}
	mu   sync.Mutex
	b    []rbeat
	End  json.RawMessage
	fail string
}

func startCanary(base string, tokens []string) (*rcanary, error) {
	l := realLayout
	a, b := l.canaryUser(0), l.canaryUser(1)
	cmd := exec.Command(os.Args[0], "real-canary", "-base", base, "-users", userID(a)+","+userID(b), "-conv", convID(l.canaryWS(), 0))
	cmd.Env = append(os.Environ(), "CANARY_TOKENS="+tokens[a]+" "+tokens[b])
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	c := &rcanary{in: in, cmd: cmd, done: make(chan struct{})}
	go func() {
		defer close(c.done)
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			x, y, _ := strings.Cut(sc.Text(), " ")
			c.mu.Lock()
			if x == "end" {
				c.End = json.RawMessage(y)
			} else if x == "error:" {
				c.fail = sc.Text()
			} else {
				us, _ := strconv.ParseInt(x, 10, 64)
				ms, _ := strconv.ParseFloat(y, 64)
				c.b = append(c.b, rbeat{time.UnixMicro(us), ms})
			}
			c.mu.Unlock()
		}
		cmd.Wait()
	}()
	return c, nil
}

func (c *rcanary) stop() {
	c.in.Close()
	select {
	case <-c.done:
	case <-time.After(40 * time.Second):
		c.cmd.Process.Kill()
	}
}

// between returns the beats due in [a, b).
func (c *rcanary) between(a, b time.Time) (out []rbeat) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, x := range c.b {
		if !x.due.Before(a) && x.due.Before(b) {
			out = append(out, x)
		}
	}
	return out
}

// calm waits until the messages of the last second have all come within 50 ms,
// but not longer than timeout.
func (c *rcanary) calm(timeout time.Duration) bool {
	for end := time.Now().Add(timeout); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		now := time.Now()
		last := c.between(now.Add(-1100*time.Millisecond), now.Add(-50*time.Millisecond))
		ok := len(last) >= 10
		for _, b := range last {
			ok = ok && b.ms >= 0 && b.ms < 50
		}
		if ok {
			return true
		}
	}
	return false
}

// CanaryStats describes a stretch of time. A message that never arrived counts as the longest delay.
type CanaryStats struct {
	N       int     `json:"n"`
	P50     float64 `json:"p50"`
	P99     float64 `json:"p99"`
	Max     float64 `json:"max"`
	Over100 int     `json:"over_100ms"`
	Over1s  int     `json:"over_1s"`
	Lost    int     `json:"lost"`
}

func beatStats(bs []rbeat) (s CanaryStats) {
	var v []float64
	for _, b := range bs {
		if b.ms < 0 {
			s.Lost++
			continue
		}
		v = append(v, b.ms)
		if b.ms > 100 {
			s.Over100++
		}
		if b.ms > 1000 {
			s.Over1s++
		}
	}
	s.N = len(bs)
	q := quantiles(v, 0.5, 0.99, 1)
	s.P50, s.P99, s.Max = q[0], q[1], q[2]
	return s
}
