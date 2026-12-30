# pbsync prototype: results

A realtime sync engine built on PocketBase v0.40.6 used as a Go framework: named queries
defined on the server, one store per query on the client, writes through methods, no
optimistic updates. Design and wire protocol are in `PLAN.md`.

All numbers are medians with [min..max] where given. Machine: 4 vCPU KVM (Xeon 2.1 GHz),
15 GB RAM; the load generator runs on the same machine, so absolute figures are lower than
a dedicated server would give. No delivery was missing or reached the wrong workspace in
any prototype run.

## What was built

- `server/` the engine (`server/sync`) and a demo app (inbox and conversation queries,
  `messages.send` and role methods). Change log by SQLite triggers; one sync loop; shared
  subscriptions; a routing index from log entries to subscriptions; exactly-once method
  calls whose ack arrives in the same frame as their effects; resume after reconnect.
- Presence (who is in a room, with a small per-member state) and a WebSocket heartbeat,
  added on 27 December. Presence is in memory only and was not benchmarked.
- `client/pbsync.js` a dependency-free client.
- `bench/` the load harness and the PocketBase and Meteor baselines' adapters.
- `writepath/` the write-path investigation (timers, standalone engine tests).
- `turso-eval/` the evaluation on the user's patched Turso build.

Tests: `go test ./...` in `server/` (differential test against a re-run oracle, `--verify`
mode, group commit test) and `node --test client/test/*.test.mjs`. Both pass with default
flags and with `--group-commit 16 --prepare`.

## Scenarios

- S1 steady writes with every client subscribed; delivery latency from commit request to
  the client's store.
- S2 all clients connect and load at once.
- S3 all clients reconnect after 100 writes they missed.
- S4 a burst of writes from closed-loop writers (throughput).

Layouts: **shared** (one workspace, 200 open conversations of 100 messages, every client
subscribed to the same inbox) and **one workspace per user** (20 conversations of 20
messages each; a write reaches one reader).

## Prototype against PocketBase and Meteor (shared layout)

Baselines were measured once, early, on the same machine; the prototype rows are from the
final build. PocketBase used its realtime API with `expand=author`; "simple rule" means
any logged-in user may read, "join rule" checks workspace membership through a relation.
Meteor 3.6.1 with oplog; "flat" publishes plain cursors, "composite" uses
publish-composite.

100 clients (20 writes/s in S1, 8 writers in S4):

| System | S1 p50 | S4 writes/s | S2 load | S3 reconnect | Bytes per client on reconnect | Idle memory |
|---|---|---|---|---|---|---|
| Prototype, incremental | 2.4 ms | 908 | 0.23 s | 0.06 s | 22 KB | 49–79 MB |
| Prototype, incremental, group commit | 2.4 ms | 1,392 | 0.22 s | 0.05 s | 22 KB | 49–69 MB |
| Prototype, re-run mode | 8.8 ms | 546 | 0.21 s | 0.05 s | 22 KB | 49–71 MB |
| PocketBase, simple rule | 15.6 ms | 88 | 1.31 s | 1.11 s | 97 KB | 57–148 MB |
| PocketBase, join rule | 28.3 ms | 56 | 1.38 s | 1.32 s | 97 KB | 57–179 MB |
| Meteor, flat | 10.5 ms | 180 | 2.50 s | 2.05 s | 125 KB | 532–605 MB |
| Meteor, composite | 1,766 ms (saturated) | 24 | 20.0 s | 19.0 s | 102 KB | 773–1,818 MB |

The "Meteor, composite" row was not reproduced by a teammate's re-run of the same setup
(12 ms median, 35 writes/s, 4.2 s load); treat it as unreliable. `TEAM-REPORT.md` section
5.12 has their other figures.

500 clients:

| System | S1 p50 | S4 writes/s | S2 load | S3 reconnect | Idle memory |
|---|---|---|---|---|---|
| Prototype, incremental | 4.5 ms | 462 | 0.74 s | 0.21 s | 69–180 MB |
| Prototype, incremental, group commit | 4.8 ms | 538 | 0.76 s | 0.27 s | 68–181 MB |
| Prototype, re-run mode | 10.8 ms | 312 | 0.81 s | 0.27 s | 69–179 MB |
| PocketBase, simple rule | 29.6 ms | 21 | 5.09 s | 4.87 s | 96–318 MB |
| PocketBase, join rule | 8,699 ms (saturated) | 13 | 5.62 s | 5.17 s | 95–357 MB |
| Meteor, flat | 18.3 ms | 48 | 10.6 s | 9.85 s | 776–1,069 MB |
| Meteor, composite | did not complete (one 14-minute run, up to 7 GB) | | | | |

Why the baselines are slower here: PocketBase runs an access check, an expand and a JSON
encode per subscribed client per event; the prototype evaluates a change once per shared
subscription and sends each client only row-level deltas. Meteor was dropped from later
tests for its memory use and run time.

## One workspace per user

| | 100 users | 500 users |
|---|---|---|
| Prototype S1 p50 (20 writes/s) | 1.68 ms | 1.74 ms |
| Prototype S4, 32 writers | 1,169 writes/s | 1,054 writes/s |
| Prototype S4, group commit and prepared statements | 2,040 writes/s | 1,933 writes/s |
| Prototype S2 load | 0.19 s | 1.08 s |
| Prototype S3 reconnect | 0.03 s, 376 B per client | 0.17 s, 196 B per client |
| PocketBase simple rule, S1 p50 | 13.5 ms | 19.1 ms |
| PocketBase simple rule, S4 (8 writers) | 111 writes/s | 31 writes/s |

## 10,000 users in 2,000 workspaces

| | Default | Group commit and prepared statements | Routing index off |
|---|---|---|---|
| S1 p50 / p95 at 200 writes/s | 1.38 / 2.08 ms | 1.49 / 2.28 ms | 4.04 / 10.9 ms |
| S1 p50 / p95 at 800 writes/s | 1.67 / 19.4 ms | 1.42 / 15.2 ms | 11.4 s / 17.6 s (cannot keep up) |
| S4, 32 writers | 954 writes/s | 1,858 writes/s | not run |
| S2, all connect at once | 4.81 s | 4.81 s | not run |
| S3, all reconnect | 2.78 s, 160 B per client | 2.69 s | not run |
| Memory, 10,000 connected | 516 MB (761 MB after a simultaneous connect) | 498 MB | not run |

Delivery latency does not depend on the number of users; the routing index is what makes
that true. Memory per connection was halved late in the work (a pre-allocated send queue
and write buffer per connection, and the HTTP handler's stack, were the cost): the same
test used 938–1,333 MB before.

## The write ceiling

About 1,000 method calls per second, with or without subscribers. One call holds the
single write connection for about 0.9 ms; about 40% of that is SQLite work. Approximate
split (from CPU profiles): the method's two reads 240 µs, commit CPU 140 µs, engine
bookkeeping 135 µs, PocketBase's record save 65 µs, and 300–350 µs waiting on disk writes,
locks and goroutine hand-offs. Statements are parsed on every call.

| Configuration (500 users, one workspace each, 32 writers) | Writes/s |
|---|---|
| Default | 968–1,029 |
| `--group-commit 32` | 1,611–1,731 |
| `--group-commit 32 --prepare` | 1,715–1,820 (2,060 in a separate run) |
| plus `--raw-send` (method inserts with SQL, skipping PocketBase's record layer) | 2,073–2,387 (2,652 in a separate run) |

Group commit runs every waiting call in one transaction and commits once; it never waits
for a batch to fill, and latency at 800 writes/s is unchanged. If a call in a batch fails,
the batch is rolled back and each call runs alone (until 30 December; see the section on
the thinner write path), so a method can run twice and must not
have effects outside its transaction. With 5% or 20% of calls failing it still gave
2,000–2,350 writes/s against 1,150–1,400 without it (no subscribers).

Measured and not adopted: `synchronous=OFF` and checkpoint settings (no gain in the
server), Go-rendered log rows instead of triggers (slower), one SQLite file per workspace
(1.7 times with four files, large complexity), SQLite's `BEGIN CONCURRENT` branch (no gain,
two conflicts per write), Pebble and RocksDB (no faster than SQLite once commits are
durable and the log is ordered). Details: `writepath/results/`.

## Turso (the user's patched v0.8.3 build and patched Go driver)

Built with the unmodified `experiments/build.sh` from
github.com/rb365/pocketbase-turso-benchmarks; every process was checked for the loaded
library's hash, the C bridge and the patch's optional symbols. Details: `turso-eval/results/`.

Whole prototype server on the fork, 500 users, 32 writers:

| Build | Default | `--group-commit 32` |
|---|---|---|
| Normal build, SQLite (modernc) | 980–1,136 | 1,698–1,964 |
| Fork, SQLite | 1,011–1,136 | 1,582–1,970 |
| Fork, patched Turso, WAL mode | 1,097–1,244 | 1,919–2,318 |
| Fork, patched Turso, MVCC mode (still one writer) | 230–262 | 268–275 |

- All Go and client tests pass on Turso in both modes.
- Turso in WAL mode is 10–20% faster and uses about 20% less CPU per write (cheaper reads;
  commit costs the same). S2 load 0.82–0.95 s against 1.03–1.16 s.
- Required change: Turso does not use an index when the lookup value comes from
  `json_each(?)`; the multi-parent read took 3.45 s per subscription until rewritten as one
  query per parent (0.38 ms).
- Not separated: how much of the gain comes from a native driver against the pure-Go
  SQLite driver.
- The user's own `writebench` on this machine: SQLite one writer 17.0–17.7k tx/s; Turso
  MVCC ten writers 13.8–15.4k (16.0k in a separate run); Turso MVCC one writer timed out
  (throughput falls as the run grows; CPU-bound in the MVCC cursor seek). This machine is
  about 2.7 times slower than the M3 Max the published numbers came from.
- Concurrent writers: the fork keeps PocketBase's single write connection. Running our
  method body in `BEGIN CONCURRENT` transactions lost log entries for the sync loop in
  every run, because commits land out of sequence order; best throughput was 1,570–1,728
  writes/s with 8 writers against 3,468–3,795 for SQLite on one connection. Using it would
  need a log sequenced at commit time (or read up to a low-water mark), no shared counter
  rows, and whole-method retries.
- Re-running: the concurrent-mode server needs a patched copy of the fork;
  `turso-eval/README.md` has the build steps.

## SQLite driver: pure Go against C

The same server built on `modernc.org/sqlite` (pure Go, PocketBase's default) and on
`github.com/mattn/go-sqlite3` (the C library; `./build.sh c`, needs cgo). 500
users, one workspace each, 3 runs, interleaved. The full Go test suite passes on both.

| | modernc (pure Go) | mattn (C) |
|---|---|---|
| S4, 32 writers | 1,049 [1,035..1,061] writes/s | 1,345 [1,327..1,348] |
| S4, group commit and prepared statements | 2,009 [1,787..2,049] | 2,808 [2,678..2,810] |
| Server CPU for the 20,000-write burst | 28.5 s | 21.0 s |
| S1 at 800 writes/s, p50 / p95 | 1.26 / 16.3 ms | 1.00 / 13.1 ms |
| S2, 500 clients load at once | 0.92 s | 0.76 s |
| Memory, 500 connected | 150 MB | 125 MB |

Relative to the pure-Go baseline measured alongside each: C SQLite +28% (default) and
+40% (group commit, prepared); patched Turso in WAL mode +10–20%. The Turso and C SQLite
runs were made in separate sessions, so compare the ratios, not the absolute figures.

## Check of the new builds (27 December)

The binaries behind the sections above (plain `go build`) against the ones
`server/build.sh` makes from today's code: static, C build with defensive mode and one
SQLite engine, with presence and the heartbeat. Alternating rounds, 51 runs, none failed,
no delivery missing.

**Different host.** The VM was replaced since 1 December; the same old binaries are
37–48% faster on today's host (Xeon 2.30 GHz) and vary more between runs. Only old against
new within this section is comparable.

| 500 users, one workspace each | Old build | New build |
|---|---|---|
| C driver, burst, default (3 rounds) | 1,842 [1,731..2,037] | 2,036 [1,922..2,059] |
| C driver, burst, group commit + prepared (3 rounds) | 4,163 [3,685..4,352] | 4,332 [4,123..4,545] |
| C driver, delivery p50 at 800 writes/s | 0.75 ms | 0.71 ms |
| Pure Go, burst, group commit + prepared (8 rounds) | 2,817 [2,424..3,320] | 2,749 [2,559..3,273] |

| 10,000 connections, 200 writes/s (2 rounds) | Old pure Go | New pure Go | New C |
|---|---|---|---|
| Delivery p50 | 1.42 ms | 1.40 ms | 1.23 ms |
| Memory with 10,000 connected | 521 MB | 521 MB | 519 MB |
| Connecting and loading the clients | 4.5–4.9 s | 4.9–5.2 s | 4.0–4.1 s |

No regression on either build; the differences are within the spread between runs. No
client joined a presence room in these runs, so presence under load is not measured.
Details in `TEAM-REPORT.md` section 5.11. Raw results: `results-build/`; script:
`bench/build_run_matrix.sh` (its header says how each binary was built).

## Cost of the review fixes (28 December)

Build before the fixes (`8a59a03`) against the build after them (`e77ab6a`), C driver,
3 alternating runs per cell, 46 runs, none failed, no missing or foreign deliveries.

| Measurement | Before | After |
|---|---|---|
| Isolated 500: S4, default flags | 1,317 writes/s | 1,319 writes/s |
| Isolated 500: S4, group commit and prepare | 2,761 writes/s | 2,934 writes/s |
| Isolated 500: S1 at 800/s, group commit, p50 / p95 | 1.13 / 7.21 ms | 1.11 / 6.81 ms |
| Shared 500: S1 p50 / p95 | 4.99 / 8.07 ms | 5.07 / 8.29 ms |
| Shared 500: S4 | 497 writes/s | 536 writes/s |
| 10,000 connections: S1 at 200/s, p50 / p95 | 1.34 / 1.88 ms | 1.33 / 1.85 ms |

No measurable cost; all differences are within the spread between runs. This host
matches the 1 December machine, not the 27 December one. Details in `TEAM-REPORT.md`
section 5.13. Raw results: `results-fixes/`; script: `bench/build_run_matrix.sh` with
`PART=fixes`.

## Cost of the typed API (29 December)

Build before (`e77ab6a`) against the build with typed queries and methods, C driver
unless noted, alternating, 62 runs, none failed, no missing or foreign deliveries.

| Measurement | Before | After |
|---|---|---|
| Isolated 500: S4, default flags | 1,898 writes/s | 1,873 writes/s |
| Isolated 500: S4, group commit and prepare (11 rounds) | 4,035 writes/s | 3,899 writes/s |
| Isolated 500: S4, group commit and prepare, pure Go | 2,886 writes/s | 2,699 writes/s |
| Isolated 500: S1 at 800/s, group commit, p50 / p95 | 0.80 / 4.43 ms | 0.85 / 4.63 ms |
| Shared 500: S1 p50 / p95 | 3.90 / 6.25 ms | 4.05 / 6.61 ms |
| Shared 500: S4 | 680 writes/s | 684 writes/s |
| 10,000 connections: S1 at 200/s, p50 / p95 | 1.09 / 1.48 ms | 1.06 / 1.46 ms |

No measurable cost: the new build was ahead in 9 of 11 rounds of the group-commit
burst, whose runs range over 3,531–4,554 before and 3,698–4,570 after. The host changed
again and is faster than the day before (2.30 GHz Xeon), so compare within this table
only. Details in `TEAM-REPORT.md` section 5.14. Raw results: `results-typed/`.

## A second server, in TypeScript on Bun (29 December)

`server-bun/` is a drop-in for the Go server: same command line, endpoints, tables and
protocol. It rewrites the parts of PocketBase we use (collections in code, password
login with tokens, SQLite with one writer) and ports the engine. An experiment; details
and caveats in section 5.15 of `TEAM-REPORT.md`.

It passes the 39 client protocol tests, the client package's tests on React 19 and 18,
both browser tests and 36 tests of its own, and every recorded run had no failed write,
no missing and no misdirected delivery.

Medians of the review's re-run (`results-bun/review`; 3 rounds for bursts, 2 otherwise),
the systems taking turns. Go is the C-driver build.

| Measurement | Go | Go, plain SQL | Bun, one thread | Bun + checkpoint thread |
|---|---|---|---|---|
| One workspace per user, burst, default flags: writes/s | 1,902 | 2,421 | 5,724 | 8,589 |
| … with group commit: writes/s | 4,553 | 6,527 | 8,780 | 11,124 |
| Shared workspace, 500 clients, burst: writes/s | 771 | 812 | 1,701 | 1,602 |
| One workspace per user, 800 writes/s: p50 / p95 ms | 0.80 / 3.89 | | 0.40 / 2.17 | 0.38 / 0.58 |
| 10,000 connections, 200 writes/s: p50 / p95 ms | 0.91 / 1.23 | | 0.54 / 0.81 | 0.55 / 0.78 |
| 10,000 connections: memory, idle | 532 MB | | 243 MB | 245 MB |
| Server CPU for the 20,000-write burst, default flags | 15.8 s | 12.4 s | 3.05 s | 2.84 s |

- **Why:** mostly a thinner layer around SQLite, not the language. "Go, plain SQL" is the
  Go server writing messages without PocketBase's record layer (`--raw-send --prepare`).
- **Several cores:** socket threads (`--workers 2`) did not help on this machine
  (5,694 and 8,549 writes/s in the bursts, 1,433 in the shared workspace). A thread for
  SQLite's checkpoints did, for write-heavy load.
- **What it lacks:** everything else PocketBase provides (dashboard, REST API, OAuth,
  email, files, schema changes), and Go's ability to keep sockets and logins going while
  a method or query is slow: here one thread runs everything.

```bash
cd server-bun && bun install && ./build.sh ../bench/bin/pbsync-server-bun && bun test
```

```bash
cd bench && WORK=/tmp/bun-work SYSTEMS="c bun bun-cp" ./bun_run_matrix.sh && python3 ../results-bun/table.py threads
```

## A thinner write path for the Go server (30 December)

Details and what is not decided: `TEAM-REPORT.md` section 5.16. Burst of 20,000 writes,
500 users each in their own workspace, C driver, medians of 3 rounds, writes/s:

| | No group commit | Group commit 32 |
|---|---|---|
| Before (commit `8675266`) | 1,326 | 2,692 |
| New defaults: statement cache and direct statements | 1,952 | 3,620 |
| + thin record API (`--thin`) | 3,202 | 5,949 |
| + `--checkpoint-thread` | 3,916 | 7,912 |
| Bun with its checkpoint thread | 6,996 | 8,573 |

Against Bun, in a separate matrix (3 rounds): Go with every option 9,579 writes/s under
group commit against 9,581 for Bun with its checkpoint thread; 3,238 against 5,593
without group commit; 674 against 1,574 in one shared workspace; 564 against 250 MB with
10,000 idle connections. A re-run by the reviewer on the final build gave the same ratios
(9,992 against 9,335; 4,236 against 7,076; 896 against 1,697 for Bun without its
checkpoint thread).

A failed call in a group-commit batch is now rolled back to its own savepoint, so a method
runs twice only when the transaction itself breaks. On one CPU with 512 MB, 50 users
opening one list of 20,000 rows now peak at 104 MB instead of 462 MB, and a login during
a method of one second takes 22 ms instead of 1,009 ms.

```bash
cd bench && WORK=/a/scratch/folder OUT=mine REPS="1 2 3" ./thin_run_matrix.sh && python3 ../results-thin/table.py mine
```

## Real-life scenarios on small machines (30 December)

Details, causes and limits: `TEAM-REPORT.md` section 5.17. The server is confined to the
CPUs and memory named; an active user does something about every 10 s; a count fits while
95% of deliveries arrive within 100 ms. Two rounds unless noted; "+" means no limit found
with the 19,000 users of the data set. Go is the C build before the thinner write path.

| Active users that fit | Go | Bun |
|---|---|---|
| 256 MB, 1 CPU | 4,000 | 8,000 |
| 512 MB, 1 CPU | 6,000–7,000 | 13,000 |
| 512 MB, 2 CPUs | 9,000 | 13,000–14,500 |
| 1 GB, 1 CPU | 7,000 | 19,000+ |
| 1 GB, 2 CPUs | 11,000 | 19,000+ |
| 2 GB, 2 CPUs | 11,000 | 19,000+ |

| | Go | Bun |
|---|---|---|
| Executable | 24.7 MB | 109.6 MB |
| Memory: no users / 1,000 / 5,000 idle users | 30 / 66 / 204 MB | 34 / 58 / 114 MB |
| Steady writes/s, 512 MB and 1 CPU, 95% within 50 ms | 1,000 | 3,000 |
| 100 logins at once: longest stall for others | 7.8 s | 0.3 s |
| `kill -9` with 3,000 users: all back and current | 5.9 s | 4.1 s |
| Acknowledged writes lost or doubled by the kill | 0 | 0 |

Past its memory limit either server can hang for minutes instead of dying. A re-run by the
reviewer gave the same user counts, also for the Go server with the thinner write path.

```bash
cd bench && WORK=/a/scratch/folder OUT=/a/folder CELLS=active PROFILES="256:0 512:0" SYSTEMS="c bun" ./real_run_matrix.sh && python3 ../results-real/table.py grid /a/folder
```

## Threads for the app's code, and actions, in the Bun server (30 December)

Details and limits: `TEAM-REPORT.md` section 5.18. All off by default. One CPU, 512 MB,
medians of 6 events, ms:

| While this runs | Measure | One thread | `--readers 1` | `--writer-thread` | Both |
|---|---|---|---|---|---|
| A method that computes for 1 s | Longest delay of another write | 989 | 956 | 961 | 983 |
| | Login | 1,000 | 1,001 | 12 | 12 |
| A query that computes for 200 ms | Longest delay of another write | 162 | 2.2 | 195 | 2.6 |
| 50 clients open a list of 20,000 rows | Longest delay of another write | 440 | 9.5 | 443 | 15 |
| An action that waits for 2 s | Longest delay of another write | 6.9 | 2.7 | 3.3 | 3.8 |

A reader costs about 5 MB and nothing measurable on writes. The writer thread costs 0.2 ms
per write and about 30% CPU. A slow method still holds up every other write.

```bash
cd bench && WORK=/a/scratch/folder OUT=/a/folder PARTS="stall memory cost" ./threads_run_matrix.sh && python3 ../results-threads/table.py stall --dir /a/folder
```

## Known limits

- Same-millisecond writes to one conversation tie on `created`; the random id breaks the
  tie, so "latest message" can be either.
- Calls from one connection run in order, so a slow method delays that connection's next
  message; a slow method also holds the single writer for everyone.
- The slow-connection limit counts queued frames only (default 1,024).
- Sign-up and profile changes have no method, and the REST record API they used is closed.
- A crash in the engine's loop no longer stops the server, but makes every client reload.
- Baselines were not re-run on the final build's day; the prototype rows were.
- One machine, load generator co-located, 2–5 repetitions per cell.

## Reproducing

    cd server && ./build.sh go ../bench/bin/pbsync-server && ./build.sh test
    cd server && ./build.sh c ../bench/bin/pbsync-server-mattn && ./build.sh test-c
    cd bench && go build -o bin/pbsyncbench . && ./final_run_matrix.sh
    ./bin/pbsyncbench summarize ../results-final/shared

Raw results: `results/` (baselines), `results-final/` (prototype, final build),
`results-sweep/`, `results-iso/`, `results-iso-sweep/`, `results-big/` (earlier passes).
