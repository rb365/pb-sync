package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// summarize prints median / min / max per (scenario, N, system) for the
// headline metrics of every raw result JSON in a directory.
func summarizeMain(argv []string) {
	fs := flag.NewFlagSet("summarize", flag.ExitOnError)
	fs.Parse(argv)
	dir := "../results"
	if fs.NArg() > 0 {
		dir = fs.Arg(0)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	type key struct {
		layout   string
		scenario string
		n        int
		system   string
	}
	groups := map[key][]*Result{}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		var r Result
		if json.Unmarshal(data, &r) != nil || r.System == "" {
			continue
		}
		if r.Layout == "" {
			r.Layout = "single" // results written before layouts existed
		}
		k := key{r.Layout, r.Scenario, r.Sizes["N"], r.System}
		groups[k] = append(groups[k], &r)
	}
	var keys []key
	for k := range groups {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.layout != b.layout {
			return a.layout < b.layout
		}
		if a.scenario != b.scenario {
			return a.scenario < b.scenario
		}
		if a.n != b.n {
			return a.n < b.n
		}
		return a.system < b.system
	})

	metrics := map[string][]struct {
		name string
		get  func(*Result) (float64, bool)
	}{
		"s1": {
			{"lat_p50_ms", func(r *Result) (float64, bool) { return lat(r, "p50") }},
			{"lat_p95_ms", func(r *Result) (float64, bool) { return lat(r, "p95") }},
			{"lat_p99_ms", func(r *Result) (float64, bool) { return lat(r, "p99") }},
			{"lat_max_ms", func(r *Result) (float64, bool) { return lat(r, "max") }},
			{"B/client/write", func(r *Result) (float64, bool) { return r.BytesPerClientPerWrite, true }},
			{"missing", missing},
			{"foreign", foreign},
		},
		"s2": {
			{"ready_s", func(r *Result) (float64, bool) { return r.ReadySeconds, r.ReadySeconds > 0 }},
			{"B/client", func(r *Result) (float64, bool) { return r.BytesPerClient, true }},
		},
		"s3": {
			{"current_s", func(r *Result) (float64, bool) { return r.CurrentSeconds, r.CurrentSeconds > 0 }},
			{"B/client", func(r *Result) (float64, bool) { return r.BytesPerClient, true }},
			{"missing", missing},
			{"foreign", foreign},
		},
		"s4": {
			{"writes/s", func(r *Result) (float64, bool) { return r.WritesPerSecond, r.WritesPerSecond > 0 }},
			{"delivered_s", func(r *Result) (float64, bool) { return r.DeliveredSeconds, r.DeliveredSeconds > 0 }},
			{"missing", missing},
		},
	}
	common := []struct {
		name string
		get  func(*Result) (float64, bool)
	}{
		{"srv_cpu_s", func(r *Result) (float64, bool) { return r.ServerCPUSeconds, true }},
		{"gen_cpu_s", func(r *Result) (float64, bool) { return r.LoadgenCPUSeconds, true }},
		{"rss_idle_MB", func(r *Result) (float64, bool) { return float64(r.RSSIdle["total"]) / 1e6, r.RSSIdle != nil }},
		{"rss_peak_MB", func(r *Result) (float64, bool) {
			return float64(r.RSSPeakSampled["total"]) / 1e6, r.RSSPeakSampled != nil
		}},
	}

	cur := ""
	for _, k := range keys {
		ms := append(append([]struct {
			name string
			get  func(*Result) (float64, bool)
		}{}, metrics[k.scenario]...), common...)
		head := fmt.Sprintf("[%s] %s N=%d", k.layout, strings.ToUpper(k.scenario), k.n)
		if head != cur {
			cur = head
			fmt.Printf("\n== %s  (median [min..max]; runs) ==\n", head)
			fmt.Printf("%-32s %4s", "system", "runs")
			for _, m := range ms {
				fmt.Printf(" %26s", m.name)
			}
			fmt.Println()
		}
		rs := groups[k]
		errs := 0
		for _, r := range rs {
			if len(r.Errors) > 0 {
				errs++
			}
		}
		fmt.Printf("%-32s %4d", k.system, len(rs))
		for _, m := range ms {
			var vals []float64
			for _, r := range rs {
				if v, ok := m.get(r); ok {
					vals = append(vals, v)
				}
			}
			fmt.Printf(" %26s", medMinMax(vals))
		}
		if errs > 0 {
			fmt.Printf("  (%d runs with errors)", errs)
		}
		fmt.Println()
	}
}

func lat(r *Result, which string) (float64, bool) {
	if r.Latency == nil || r.Latency.Count == 0 {
		return 0, false
	}
	switch which {
	case "p50":
		return r.Latency.P50, true
	case "p95":
		return r.Latency.P95, true
	case "p99":
		return r.Latency.P99, true
	}
	return r.Latency.Max, true
}

// foreign: bench messages received from another workspace (isolated layout).
func foreign(r *Result) (float64, bool) {
	if r.Deliveries == nil || r.Layout == "single" {
		return 0, false
	}
	return float64(r.Deliveries.ForeignReceived), true
}

func missing(r *Result) (float64, bool) {
	if r.Deliveries == nil {
		return 0, false
	}
	return float64(r.Deliveries.Missing), true
}

func medMinMax(v []float64) string {
	if len(v) == 0 {
		return "-"
	}
	sort.Float64s(v)
	var med float64
	if len(v)%2 == 1 {
		med = v[len(v)/2]
	} else {
		med = (v[len(v)/2-1] + v[len(v)/2]) / 2
	}
	return fmt.Sprintf("%s [%s..%s]", fmtNum(med), fmtNum(v[0]), fmtNum(v[len(v)-1]))
}

func fmtNum(f float64) string {
	switch {
	case f >= 1000:
		return fmt.Sprintf("%.0f", f)
	case f >= 10:
		return fmt.Sprintf("%.1f", f)
	default:
		return fmt.Sprintf("%.2f", f)
	}
}
