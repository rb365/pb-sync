#!/usr/bin/env python3
"""Medians (and ranges) of run records: table.py one-thread|threads [cell ...]"""
import glob, json, os, statistics as st, sys

here = os.path.join(os.path.dirname(os.path.abspath(__file__)), sys.argv[1])
runs = {}
for f in sorted(glob.glob(os.path.join(here, "*.json"))):
    d = json.load(open(f))
    names = ["c-raw", "c", "go", "bun-w1cp", "bun-w2cp", "bun-cp", "bun-w1", "bun-w2", "bun-w3", "bun-w4", "bun"]
    name = next(n for n in names if d["system"].startswith(n + "-") and d["system"][len(n) + 1:].split("-")[0] in ("iso", "shared", "big"))
    runs.setdefault(d["system"][len(name) + 1:], {}).setdefault(name, []).append(d)

def phase(d):  # the measured part: the last phase, or the writes of s1
    return d["phases"][-1]
def seconds(d):
    return d.get("delivered_seconds") or phase(d).get("seconds")

COLS = {
    "writes/s": lambda d: d.get("writes_per_second"),
    "p50 ms": lambda d: d.get("latency_ms", {}).get("p50"),
    "p95 ms": lambda d: d.get("latency_ms", {}).get("p95"),
    "load s": lambda d: d["load"]["seconds"],
    "load cpu s": lambda d: d["load"]["server_cpu_s"]["total"],
    "cpu s": lambda d: d["server_cpu_s"],
    "cores": lambda d: d["server_cpu_s"] / seconds(d) if d["scenario"] != "s2" else None,
    "idle MB": lambda d: d["rss_idle_bytes"]["total"] / 1e6,
    "peak MB": lambda d: d["rss_hwm_bytes"]["total"] / 1e6,
}

def cell(vals):
    vals = [v for v in vals if v is not None]
    if not vals or (max(vals) == 0):
        return ""
    f = (lambda v: f"{v:,.0f}") if max(vals) >= 100 else (lambda v: f"{v:.1f}") if max(vals) >= 10 else (lambda v: f"{v:.2f}")
    return f"{f(st.median(vals))} ({f(min(vals))}–{f(max(vals))})"

for c in sys.argv[2:] or runs:
    print(f"\n### {c}\n\n| | n | " + " | ".join(COLS) + " |\n|" + "---|" * (len(COLS) + 2))
    for name, ds in sorted(runs[c].items()):
        bad = sum(d["deliveries"]["missing"] + d["deliveries"]["foreign_received"] + d["writes"]["failed"] for d in ds if d.get("deliveries"))
        print(f"| {name}{' BAD RUNS: %d' % bad if bad else ''} | {len(ds)} | " + " | ".join(cell([f(d) for d in ds]) for f in COLS.values()) + " |")
