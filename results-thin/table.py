#!/usr/bin/env python3
"""Medians (and ranges) of run records: table.py <folder> [cell ...]"""
import glob, json, os, re, statistics as st, sys

here = os.path.join(os.path.dirname(os.path.abspath(__file__)), sys.argv[1])
runs, order = {}, ["go", "go-pb", "go-stmts", "go-direct", "go-thin", "go-cp", "go-queue", "go-new", "go-new-thin", "go-all", "go-all-ld", "bun", "bun-cp"]
for f in sorted(glob.glob(os.path.join(here, "*.json"))):
    d = json.load(open(f))
    name, cell = re.fullmatch(r"(.+?)-((?:iso|shared|big)-.*)", d["system"]).groups()
    runs.setdefault(cell, {}).setdefault(name, []).append(d)

def seconds(d):
    return d.get("delivered_seconds") or d["phases"][-1].get("seconds")

COLS = {
    "writes/s": lambda d: d.get("writes_per_second"),
    "p50 ms": lambda d: d.get("latency_ms", {}).get("p50"),
    "p95 ms": lambda d: d.get("latency_ms", {}).get("p95"),
    "cpu s": lambda d: d["server_cpu_s"],
    "cpu µs/write": lambda d: d["server_cpu_s"] / d["writes"]["ok"] * 1e6 if d.get("writes", {}).get("ok") else None,
    "cores": lambda d: d["server_cpu_s"] / seconds(d),
    "load s": lambda d: d["load"]["seconds"],
    "idle MB": lambda d: d["rss_idle_bytes"]["total"] / 1e6,
    "peak MB": lambda d: d["rss_hwm_bytes"]["total"] / 1e6,
}

def fmt(vals):
    vals = [v for v in vals if v is not None]
    if not vals or max(vals) == 0:
        return ""
    f = (lambda v: f"{v:,.0f}") if max(vals) >= 100 else (lambda v: f"{v:.1f}") if max(vals) >= 10 else (lambda v: f"{v:.2f}")
    return f"{f(st.median(vals))} ({f(min(vals))}–{f(max(vals))})"

for c in sys.argv[2:] or runs:
    print(f"\n### {c}\n\n| | n | " + " | ".join(COLS) + " |\n|" + "---|" * (len(COLS) + 2))
    for name, ds in sorted(runs[c].items(), key=lambda x: order.index(x[0])):
        bad = sum(d["deliveries"]["missing"] + d["deliveries"]["foreign_received"] + d["writes"]["failed"] for d in ds if d.get("deliveries"))
        print(f"| {name}{' BAD RUNS: %d' % bad if bad else ''} | {len(ds)} | " + " | ".join(fmt([f(d) for d in ds]) for f in COLS.values()) + " |")
