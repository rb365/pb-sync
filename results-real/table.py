#!/usr/bin/env python3
"""Tables of the real-life scenarios: table.py grid|cpu|percost|e1|e2|e3|e4|e5|e6|checks|noise [folder]"""
import glob, json, os, re, statistics as st, sys

here = os.path.dirname(os.path.abspath(__file__))

def load(part, exp=None):
    out = []
    for f in sorted(glob.glob(os.path.join(sys.argv[2] if len(sys.argv) > 2 else here, part, "*.json"))):
        d = json.load(open(f))
        if exp and d["exp"] != exp:
            continue
        d["sys"] = re.split(r"-(?=\d+m-\dcpu|nolimit-)", d["label"])[0]
        d["profile"] = ("%d MB" % d["mem_mb"] if d["mem_mb"] else "no limit") + ", " + {"0": "1 CPU", "0,1": "2 CPUs"}.get(d["cpus"], "4 CPUs")
        out.append(d)
    return out

ORDER = ["c", "c-gc", "c-lim", "bun", "bun-gc", "bun-cp", "bun-w1", "bun-smol"]
rank = lambda s: (ORDER.index(s) if s in ORDER else 99, s)

def num(v):
    return f"{v:,.0f}" if abs(v) >= 100 else f"{v:.1f}" if abs(v) >= 10 else f"{v:.2f}".rstrip("0").rstrip(".") if v else "0"

def cell(vals):
    vals = [v for v in vals if v is not None]
    if not vals:
        return ""
    if len(vals) == 1 or min(vals) == max(vals):
        return num(st.median(vals))
    return f"{num(st.median(vals))} ({num(min(vals))}–{num(max(vals))})"

def table(title, cols, rows):
    print(f"\n### {title}\n\n| " + " | ".join(cols) + " |\n|" + "---|" * len(cols))
    for r in rows:
        print("| " + " | ".join(str(x) for x in r) + " |")

def group(ds, *keys):
    out = {}
    for d in ds:
        out.setdefault(tuple(d[k] for k in keys), []).append(d)
    return out

def e1():
    ds = load("e1", "slow")
    names = []
    for d in ds:
        for e in d["data"]["events"]:
            if e["name"] not in names:
                names.append(e["name"])
    for profile, pds in sorted(group(ds, "profile").items(), reverse=True):
        rows = []
        for name in names:
            for (s,), sds in sorted(group(pds, "sys").items(), key=lambda x: rank(x[0][0])):
                es = [e for d in sds for e in d["data"]["events"] if e["name"] == name]
                if not es:
                    continue
                x = lambda k: cell([e["extra"].get(k) for e in es])
                rows.append([name, s, len(es)] + [cell([e["canary"][k] for e in es]) for k in ("p50", "p99", "max")] + [
                    cell([e["recover_ms"] for e in es]), sum(e["canary"]["over_1s"] for e in es), sum(e["canary"]["lost"] for e in es),
                    x("by_health_ms"), x("by_login_ms"), x("by_first_data_ms"),
                    cell([e["rss_peak_mb"] for e in es]), sum(e["drops"] for e in es) if name != "toolarge" else "-", sum(e["deaths"] for e in es),
                    "; ".join(sorted({e["error"] for e in es if e.get("error")}))[:80]])
        table(f"E1, {profile[0]}: the canary while it happens; ms", ["event", "server", "n", "p50", "p99", "max", "stall", ">1 s", "lost",
              "bystander: HTTP", "login", "new connection to data", "peak RSS MB", "dropped", "died", "errors"], rows)
        rows = []
        for name in names:
            keys = {}
            for (s,), sds in sorted(group(pds, "sys").items(), key=lambda x: rank(x[0][0])):
                for d in sds:
                    for e in d["data"]["events"]:
                        if e["name"] == name:
                            for k, v in e["extra"].items():
                                if not k.startswith("by_"):
                                    keys.setdefault(k, {}).setdefault(s, []).append(v)
            for k, by in keys.items():
                rows.append([name, k] + [cell(by.get(s, [])) if all(isinstance(v, (int, float)) for v in by.get(s, [])) else "; ".join(sorted(set(map(str, by.get(s, []))))) for s in sorted({d["sys"] for d in pds}, key=rank)])
        table(f"E1, {profile[0]}: details", ["event", ""] + sorted({d["sys"] for d in pds}, key=rank), rows)
        rows = []
        for (s,), sds in sorted(group(pds, "sys").items(), key=lambda x: rank(x[0][0])):
            rows.append([s] + [cell([d["data"]["quiet"][k] for d in sds]) for k in ("p50", "p99", "max")])
        table(f"E1, {profile[0]}: the canary before anything happens; ms", ["server", "p50", "p99", "max"], rows)

def e2():
    rows = []
    foot = [d for d in load("e2") if not re.search(r"-(subs|sparse)\d$", d["label"])] # those: percost
    for (s, p), ds in sorted(group(foot, "sys", "profile").items(), key=lambda x: rank(x[0][0])):
        by = {}
        for d in ds:
            for x in d["data"]["steps"]:
                by.setdefault(x["users"], []).append(x)
        rows.append([s, p, len(ds), cell([d["starts_ms"][0] for d in ds])] + [cell([x["rss_mb"] for x in by.get(n, [])]) for n in (0, 100, 1000, 5000)] +
                    [cell([d["data"][k]["rss_mb"] for d in ds if k in d["data"]]) for k in ("left_5s", "left_60s")] +
                    [cell([x["cgroup_mb"] for x in by.get(5000, []) if "cgroup_mb" in x]), cell([x["connect_s"] for x in by.get(5000, [])]), cell([x["cores"] for x in by.get(5000, [])])])
    table("E2: RSS in MB by connected idle users", ["server", "machine", "n", "start ms", "0", "100", "1,000", "5,000", "5 s after", "60 s after", "cgroup at 5,000", "connect 4,000 s", "cores idle at 5,000"], rows)

def e3():
    for exp, title in (("idle", "idle users that fit"), ("capacity", "active users (an action every 10 s each) with p95 under 100 ms"), ("rate", "steady writes per second with p95 under 50 ms, 500 users")):
        rows = []
        for (s, p, _, _), ds in sorted(group(load("e3", exp), "sys", "profile", "mem_mb", "cpus").items(), key=lambda x: (rank(x[0][0]), x[0][2] or 1e9, len(x[0][3]))):
            for d in ds:
                ok = [x for x in d["data"]["steps"] if x["ok"]]
                bad = [x for x in d["data"]["steps"] if not x["ok"]]
                k = "rate" if exp == "rate" else "users"
                last = ok[-1] if ok else {}
                b = bad[0] if bad else {}
                lim = d["data"].get("limit") or {}
                h, a = lim.get("held", {}), lim.get("halved", {})
                rows.append([s, p, d["rep"], last.get(k, 0), b.get(k, "not reached"), b.get("why", ""), num(last.get("rss_mb", 0)), num(last.get("cores", 0)),
                             num(last.get("deliver_ms", {}).get("p50", 0)) + " / " + num(last.get("deliver_ms", {}).get("p95", 0)), num(b.get("deliver_ms", {}).get("p95", 0)) if b else "",
                             len(d.get("deaths") or []), f'{h.get("open", "")} of {h.get("users", "")} open, p95 {num(h.get("deliver_ms", {}).get("p95", 0))}, drops {h.get("drops")}' if h else "",
                             ("yes" if a.get("ok") else "NO: " + a.get("why", "")) if a else ""])
        table("E3: " + title, ["server", "machine", "rep", "carries", "fails at", "why", "RSS MB", "cores", "p50 / p95 ms", "p95 at failure", "died", "same load afterwards", "well again with half"], rows)

def last_ok(d):
    ok = [x for x in d["data"]["steps"] if x["ok"]]
    return ok[-1] if ok else {}

def carried(d):
    """What a run carried, "+" if its last step was still fine."""
    s, x = d["data"]["steps"], last_ok(d)
    return x.get("rate" if d["exp"] == "rate" else "users", 0), s[-1]["ok"]

def grid():
    """One table per server: memory by CPUs; each round's number, and what went wrong at the next step."""
    ds = [d for d in load("e3") if d["exp"] in ("idle", "capacity", "rate")]
    for s in sorted({d["sys"] for d in ds}, key=rank):
        cpus = ["0", "0,1", ""]
        rows = []
        for mem in sorted({d["mem_mb"] for d in ds if d["sys"] == s}, key=lambda m: m or 1e9):
            for exp, title in (("idle", "idle users"), ("capacity", "active users"), ("rate", "writes/s")):
                r = [f"{mem} MB" if mem else "no limit", title]
                for c in cpus:
                    runs = sorted((d for d in ds if (d["sys"], d["mem_mb"], d["cpus"], d["exp"]) == (s, mem, c, exp)), key=lambda d: d["rep"])
                    if not runs:
                        r.append("")
                        continue
                    ns = " / ".join(f"{n:,}{'+' if more else ''}" for n, more in map(carried, runs))
                    x = [last_ok(d) for d in runs]
                    how = f'{cell([y.get("rss_mb") for y in x])} MB, {cell([y.get("cores") for y in x])} cores'
                    why = "; ".join(sorted({d["data"]["steps"][-1].get("why", "") for d in runs} - {""}))
                    r.append(f"**{ns}** ({how})" + (f"; then: {why}" if why else ""))
                if any(r[2:]):
                    rows.append(r)
        table(f"Grid: {s}", ["memory", "", "1 CPU", "2 CPUs", "4 CPUs, shared with the load"], rows)

def cpu():
    """Where the CPU time goes, by thread, at the last step that was fine."""
    rows = []
    for d in sorted(load("e3"), key=lambda d: (d["exp"], d["mem_mb"] or 1e9, d["cpus"], rank(d["sys"]), d["rep"])):
        x = last_ok(d)
        if d["exp"] == "idle" or not x.get("threads"):
            continue
        sec = {"capacity": 12, "rate": 8}[d["exp"]]
        rows.append([d["exp"], d["profile"], d["sys"], d["rep"], x.get("rate") or x["users"], num(x["cores"]), ", ".join(f'{t["name"]} {t["cpu_s"] / sec:.2f}' for t in x["threads"][:6]), num(x["loadgen_cores"])])
    table("Cores by thread at the last good step", ["", "machine", "server", "rep", "users or writes/s", "cores", "threads", "load generator"], rows)

def percost():
    """What a connection, a query and a workspace cost: runs of e2 with -subs and -sparse."""
    rows = []
    for d in load("e2", "idle"):
        m = re.search(r"-(subs|sparse)(\d)$", d["label"])
        if not m:
            continue
        st = d["data"]["steps"]
        base = d["series"][0]
        for a, b in zip([None] + st, st):
            if a:
                rows.append([d["sys"].split("-subs")[0], "one user per workspace" if m[1] == "sparse" else "ten users per workspace", m[2], d["rep"], f'{a["users"]:,} to {b["users"]:,}',
                             num((b["rss_mb"] - a["rss_mb"]) * 1024 / (b["users"] - a["users"])), num((b["anon_mb"] - a["anon_mb"]) * 1024 / (b["users"] - a["users"]))])
            else:
                rows.append([d["sys"], "one user per workspace" if m[1] == "sparse" else "ten users per workspace", m[2], d["rep"], f'0 to {b["users"]:,}',
                             num((b["rss_mb"] - base["rss"]) * 1024 / b["users"]), num((b["anon_mb"] - base["anon"]) * 1024 / b["users"])])
    table("Memory per user, KB", ["server", "", "queries open", "rep", "users", "RSS", "without file pages"], rows)

def noise():
    """Runs disturbed by others on the machine."""
    rows = []
    for part in ("e1", "e2", "e3", "e4", "e5", "e6"):
        for d in load(part):
            m = d.get("machine")
            if m and (m["other_cores"] > 0.15 or m["steal_cores"] > 0.05):
                rows.append([part, d["exp"], d["label"], d["rep"], m["other_cores"], m["other_cores_max"], m["steal_cores"]])
    table("Others used more than 0.15 cores on average", ["", "", "run", "rep", "mean", "max", "steal"], rows)

def e4():
    rows = []
    for (u, s), ds in sorted(group(load("e4"), "users", "sys").items(), key=lambda x: (x[0][0], rank(x[0][1]))):
        g = lambda k: cell([d["data"][k] for d in ds])
        led = lambda k: sum(d["ledger"][k] for d in ds)
        rows.append([u, s, len(ds), g("server_up_s"), g("back_s_p50"), g("back_s_max"), g("canary_calm_s"), g("mb_sent"), g("peak_cores"), g("cpu_s_until_calm"), g("peak_rss_mb"),
                     g("in_flight_at_kill"), led("writes"), led("acked_missing"), led("twice"), led("applied_before_kill_acked_after"), led("applied_after_kill_sent_before"), led("unacked_applied") + led("unacked_not_applied"), sum(len(d.get("deaths") or []) for d in ds)])
    table("E4: kill -9 and start again", ["users", "server", "n", "up s", "users back p50 s", "all back s", "calm s", "MB sent", "peak cores", "CPU s", "peak RSS MB", "calls in flight",
          "messages checked", "acked but lost", "twice", "in flight: applied before the kill", "applied after it, when sent again", "never answered", "died"], rows)

def day(part):
    rows = []
    for (s, u, p), ds in sorted(group(load(part, "day"), "sys", "users", "profile").items(), key=lambda x: rank(x[0][0])):
        for d in ds:
            m = d["data"]["minutes"]
            f, l = m[0], m[-1]
            L = d["latency_ms"]
            rows.append([s, u, p, d["rep"], num(d["seconds"] / 60), d["writes_acked"], f'{num(L["deliver"]["p50"])} / {num(L["deliver"]["p95"])} / {num(L["deliver"]["p99"])} / {num(L["deliver"]["max"])}',
                         f'{num(d["canary"]["p50"])} / {num(d["canary"]["p99"])} / {num(d["canary"]["max"])}', num(st.mean(x["cores"] for x in m)), f'{num(f["rss_mb"])} > {num(l["rss_mb"])} (peak {num(d["memory_mb"]["rss_peak"])})',
                         f'{num(max(x["db"]["data.db-wal_mb"] for x in m))}', f'{num(f["db"]["_changes"])} > {num(l["db"]["_changes"])}', f'{num(l["db"]["_calls"])}', f'{f["fds"]} > {l["fds"]}',
                         f'{num(f["deliver_ms"]["p95"])} > {num(l["deliver_ms"]["p95"])}'])
    table(part.upper(), ["server", "users", "machine", "rep", "minutes", "writes", "delivery p50 / p95 / p99 / max ms", "canary p50 / p99 / max", "cores", "RSS MB, first > last minute", "largest WAL MB", "_changes", "_calls", "open files", "p95, first > last minute"], rows)

def checks():
    rows = []
    for part in ("e1", "e2", "e3", "e4", "e5", "e6"):
        for (exp, s), ds in sorted(group(load(part), "exp", "sys").items()):
            t = lambda f: sum(f(d) for d in ds)
            rows.append([part, exp, s, len(ds), t(lambda d: d["deliveries"]["expected"]), t(lambda d: d["deliveries"]["missing"]), t(lambda d: d["deliveries"]["foreign"]), t(lambda d: d["deliveries"]["interrupted"]),
                         t(lambda d: sum(d["errors"].values())), t(lambda d: d["compared"]["subscriptions"]), t(lambda d: d["compared"]["different"]), t(lambda d: len(d.get("deaths") or [])),
                         t(lambda d: (d.get("ledger") or {}).get("acked_missing", 0)), t(lambda d: (d.get("ledger") or {}).get("twice", 0))])
    table("Correctness", ["", "", "server", "runs", "deliveries owed", "missing", "misdirected", "owed to a connection that ended", "failed calls", "subscriptions compared", "different", "server died", "acked but lost", "applied twice"], rows)

{"e1": e1, "e2": e2, "e3": e3, "e4": e4, "e5": lambda: day("e5"), "e6": lambda: day("e6"), "checks": checks, "grid": grid, "cpu": cpu, "percost": percost, "noise": noise}[sys.argv[1]]()
