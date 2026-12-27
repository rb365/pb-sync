package main

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// clkTck is USER_HZ; it is 100 on every Linux build we care about.
const clkTck = 100

// procCPU returns utime+stime of a process in seconds (from /proc/<pid>/stat).
func procCPU(pid int) (float64, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return 0, err
	}
	s := string(data)
	// comm may contain spaces; fields start after the last ')'.
	i := strings.LastIndexByte(s, ')')
	if i < 0 {
		return 0, fmt.Errorf("bad stat")
	}
	f := strings.Fields(s[i+2:])
	// f[0] is field 3 (state); utime is field 14, stime field 15.
	ut, err1 := strconv.ParseFloat(f[11], 64)
	st, err2 := strconv.ParseFloat(f[12], 64)
	if err1 != nil || err2 != nil {
		return 0, fmt.Errorf("bad stat fields")
	}
	return (ut + st) / clkTck, nil
}

// procMem returns VmRSS and VmHWM (peak RSS) in bytes.
func procMem(pid int) (rss, hwm int64, err error) {
	f, err := os.Open(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "VmRSS:") || strings.HasPrefix(line, "VmHWM:") {
			fs := strings.Fields(line)
			kb, _ := strconv.ParseInt(fs[1], 10, 64)
			if fs[0] == "VmRSS:" {
				rss = kb * 1024
			} else {
				hwm = kb * 1024
			}
		}
	}
	return rss, hwm, sc.Err()
}

// selfCPU is the load generator's own user+system CPU seconds.
func selfCPU() float64 {
	var ru syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	return float64(ru.Utime.Sec+ru.Stime.Sec) + float64(ru.Utime.Usec+ru.Stime.Usec)/1e6
}

// ProcSet is the server's processes (pbsync/PocketBase: one; Meteor: node + mongod).
type ProcSet map[string]int

type CPUSnap map[string]float64

func (p ProcSet) CPU() CPUSnap {
	s := CPUSnap{}
	for name, pid := range p {
		v, err := procCPU(pid)
		if err == nil {
			s[name] = v
		}
	}
	return s
}

// CPUDelta per process and total.
func cpuDelta(a, b CPUSnap) map[string]float64 {
	d := map[string]float64{}
	total := 0.0
	for k, v := range b {
		d[k] = round3(v - a[k])
		total += v - a[k]
	}
	d["total"] = round3(total)
	return d
}

func (p ProcSet) Mem() (rss map[string]int64, hwm map[string]int64) {
	rss, hwm = map[string]int64{}, map[string]int64{}
	var tr, th int64
	for name, pid := range p {
		r, h, err := procMem(pid)
		if err == nil {
			rss[name], hwm[name] = r, h
			tr += r
			th += h
		}
	}
	rss["total"], hwm["total"] = tr, th
	return
}

// memSampler samples the summed RSS every interval and keeps the maximum.
type memSampler struct {
	mu   sync.Mutex
	peak map[string]int64
	stop chan struct{}
	done chan struct{}
}

func startMemSampler(p ProcSet, every time.Duration) *memSampler {
	m := &memSampler{peak: map[string]int64{}, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(m.done)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			rss, _ := p.Mem()
			m.mu.Lock()
			for k, v := range rss {
				if v > m.peak[k] {
					m.peak[k] = v
				}
			}
			m.mu.Unlock()
			select {
			case <-m.stop:
				return
			case <-t.C:
			}
		}
	}()
	return m
}

func (m *memSampler) Stop() map[string]int64 {
	close(m.stop)
	<-m.done
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.peak
}

// waitIdle waits until the server processes use less than maxFrac of one core
// over `need` consecutive windows of length win.
func waitIdle(p ProcSet, win time.Duration, need int, maxFrac float64, timeout time.Duration) (time.Duration, bool) {
	start := time.Now()
	ok := 0
	prev := p.CPU()
	for time.Since(start) < timeout {
		time.Sleep(win)
		cur := p.CPU()
		d := cpuDelta(prev, cur)["total"]
		prev = cur
		if d < maxFrac*win.Seconds() {
			ok++
			if ok >= need {
				return time.Since(start), true
			}
		} else {
			ok = 0
		}
	}
	return time.Since(start), false
}

func round3(v float64) float64 {
	return float64(int64(v*1000+0.5)) / 1000
}
