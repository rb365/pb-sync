#!/usr/bin/env python3
"""Tables of bench/threads_run_matrix.sh: table.py [stall|memory|cost|rate|checks ...] [--dir folder]
Medians with (lowest–highest)."""
import glob, json, os, statistics as st, sys

args = sys.argv[1:]
here = os.path.dirname(os.path.abspath(__file__))
if "--dir" in args:
    here = args.pop(args.index("--dir") + 1)
    args.remove("--dir")
ORDER = ["one", "one-gc", "one-cp-gc", "readers", "readers2", "writer", "writer-gc", "both", "both2", "both-gc", "both-cp-gc"]
rank = lambda s: (ORDER.index(s) if s in ORDER else 99, s)

def load(part):
    out = []
    for f in sorted(glob.glob(os.path.join(here, part, "*.json"))):
        d = json.load(open(f))
        parts = d["label"].split("-")
        d["cfg"], d["profile"] = "-".join(parts[:-2]), "-".join(parts[-2:])
        out.append(d)
    return out

def num(v):
    return f"{v:,.0f}" if abs(v) >= 10 else f"{v:.1f}"

def cell(vals, f=num):
    vals = [v for v in vals if v is not None]
    if not vals:
        return ""
    m, lo, hi = f(st.median(vals)), f(min(vals)), f(max(vals))
    return m if lo == hi else f"{m} ({lo}–{hi})"

def table(title, cols, rows):
    print(f"\n### {title}\n\n| " + " | ".join(cols) + " |\n|" + "---|" * len(cols))
    for r in rows:
        print("| " + " | ".join(str(x) for x in r) + " |")

def by(ds, *keys):
    out = {}
    for d in ds:
        out.setdefault(tuple(d[k] for k in keys), []).append(d)
    return out

def stall():
    for (profile,), ds in sorted(by(load("e1"), "profile").items()):
        names = list(dict.fromkeys(e["name"] for d in ds for e in d["data"]["events"]))
        rows = []
        for name in names:
            for (cfg,), cds in sorted(by(ds, "cfg").items(), key=lambda x: rank(x[0][0])):
                es = [e for d in cds for e in d["data"]["events"] if e["name"] == name]
                if not es:
                    continue
                x = lambda k: cell([e["extra"].get(k) for e in es])
                rows.append([name, cfg, len(es), cell([e["canary"]["max"] for e in es]), cell([e["recover_ms"] for e in es]), x("by_health_ms"), x("by_login_ms"), x("by_first_data_ms"),
                             cell([e["took_ms"] for e in es]), cell([e["rss_peak_mb"] for e in es]), "; ".join(sorted({e["error"] for e in es if e.get("error")}))[:60]])
        table(f"Stalls, {profile}; ms", ["event", "threads", "n", "canary max", "stall", "bystander: HTTP", "login", "new client's first data", "the event itself", "peak RSS MB", "errors"], rows)
        table(f"The canary before anything happens, {profile}; ms", ["threads", "runs", "p50", "p99", "max"],
              [[cfg, len(cds)] + [cell([d["data"]["quiet"][k] for d in cds], lambda v: f"{v:.2f}") for k in ("p50", "p99", "max")] for (cfg,), cds in sorted(by(ds, "cfg").items(), key=lambda x: rank(x[0][0]))])

def memory():
    for (profile,), ds in sorted(by(load("e2"), "profile").items()):
        rows = []
        for (cfg,), cds in sorted(by(ds, "cfg").items(), key=lambda x: rank(x[0][0])):
            steps = {}
            for d in cds:
                for s in d["data"]["steps"]:
                    steps.setdefault(s["users"], []).append(s)
            row = [cfg, len(cds), cell([d["starts_ms"][0] for d in cds])]
            for n in (0, 100, 1000):
                row += [cell([s["rss_mb"] for s in steps.get(n, [])]), cell([s["anon_mb"] for s in steps.get(n, [])])]
            rows.append(row + [cell([s.get("cgroup_mb") for s in steps.get(1000, [])]), sum(len(d.get("deaths") or []) for d in cds)])
        table(f"Memory in MB by connected idle users, {profile}", ["threads", "runs", "start ms", "RSS, 0", "anon", "RSS, 100", "anon", "RSS, 1,000", "anon", "cgroup, 1,000", "died"], rows)

def cost():
    runs = {}
    for f in sorted(glob.glob(os.path.join(here, "cost", "*", "*.json"))):
        d = json.load(open(f))
        cfg = os.path.basename(os.path.dirname(f))
        runs.setdefault(d["system"].removeprefix("bun-"), {}).setdefault(cfg, []).append(d)
    for c, cfgs in runs.items():
        rows = []
        for cfg, ds in sorted(cfgs.items(), key=lambda x: rank(x[0])):
            bad = sum(d["deliveries"]["missing"] + d["deliveries"]["foreign_received"] + d["writes"]["failed"] for d in ds)
            two = lambda v: f"{v:.2f}"
            rows.append([cfg, len(ds), cell([d.get("writes_per_second") for d in ds]), cell([(d.get("latency_ms") or {}).get("p50") for d in ds], two), cell([(d.get("latency_ms") or {}).get("p95") for d in ds], two),
                         cell([d["load"]["seconds"] for d in ds], two), cell([d["server_cpu_s"] for d in ds], two), cell([d["rss_idle_bytes"]["total"] / 1e6 for d in ds]), cell([d["rss_hwm_bytes"]["total"] / 1e6 for d in ds]), bad])
        table(c, ["threads", "runs", "writes/s", "p50 ms", "p95 ms", "load s", "CPU s", "idle MB", "peak MB", "bad"], rows)

def rate():
    for p, ds in sorted(by(load("e3"), "profile").items()):
        steps, top = {}, {}
        for d in ds:
            good = [s["rate"] for s in d["data"]["steps"] if s["ok"]]
            top.setdefault(d["cfg"], []).append(max(good, default=0))
            for s in d["data"]["steps"]:
                steps.setdefault((s["rate"], d["cfg"]), []).append(s)
        two = lambda v: f"{v:.2f}"
        rows = [[f"{r:,}", cfg, len(ss), cell([s["cores"] for s in ss], two), cell([s["deliver_ms"]["p50"] for s in ss], two), cell([s["deliver_ms"]["p95"] for s in ss]),
                 cell([s["deliver_ms"]["p99"] for s in ss]), cell([s["rss_mb"] for s in ss]), sum(s["ok"] for s in ss)] for (r, cfg), ss in sorted(steps.items(), key=lambda x: (x[0][0], rank(x[0][1])))]
        table(f"500 users, writes at a fixed rate, {p[0] if isinstance(p, tuple) else p}; latency write to delivery", ["writes/s", "threads", "runs", "CPU cores used", "p50 ms", "p95 ms", "p99 ms", "RSS MB", "kept up"], rows)
        print("\nHighest rate kept up with (p95 under 50 ms): " + "; ".join(f"{c} {cell(v)}" for c, v in sorted(top.items(), key=lambda x: rank(x[0]))))

def checks():
    rows = []
    for part in ("e1", "e2"):
        for (cfg, p), ds in sorted(by(load(part), "cfg", "profile").items(), key=lambda x: rank(x[0][0])):
            t = lambda f: sum(f(d) for d in ds)
            rows.append([part, cfg, p, len(ds), t(lambda d: d["deliveries"]["expected"]), t(lambda d: d["deliveries"]["missing"]), t(lambda d: d["deliveries"]["foreign"]), t(lambda d: sum(d["errors"].values())),
                         t(lambda d: d["compared"]["subscriptions"]), t(lambda d: d["compared"]["different"]), t(lambda d: len(d.get("deaths") or [])),
                         t(lambda d: (d.get("ledger") or {}).get("acked_missing", 0)), t(lambda d: (d.get("ledger") or {}).get("twice", 0))])
    table("Correctness", ["", "threads", "machine", "runs", "deliveries owed", "missing", "misdirected", "failed calls", "subscriptions compared", "different", "server died", "acked but lost", "twice"], rows)

for name in args or ["stall", "memory", "cost", "rate", "checks"]:
    {"stall": stall, "memory": memory, "cost": cost, "rate": rate, "checks": checks}[name]()
