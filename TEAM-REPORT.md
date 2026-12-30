# pbsync: a realtime sync framework on PocketBase

Tests, results and conclusions from the prototype phase (30 November to 1 December 2026).

Updated on 27 December 2026 with the build fixes (section 5.10), a check of the new builds
(section 5.11), presence and a connection heartbeat (section 3), and a pointer to
`BACKLOG.md`. Updated on 28 December with a teammate's independent review, the fixes
that followed (section 5.12) and their cost in speed (section 5.13). Updated on
29 December with the typed API, the generated TypeScript types and the React hooks
(section 5.14), and with a second implementation of the server in TypeScript for Bun
(section 5.15). Updated on 30 December with a thinner write path for the Go server
(section 5.16), tests of both servers under real-life scenarios on small machines
(section 5.17), and threads for the app's code and actions in the Bun server
(section 5.18). The benchmark sections otherwise describe the code as it was on
1 December.

## 1. Summary

We set out to see whether one small Go executable could give us Meteor-style realtime
(live queries, methods, roles) with PocketBase's footprint. We built a working prototype,
benchmarked it against PocketBase and Meteor, found and removed its main bottlenecks, and
evaluated alternative storage engines.

Headline results, all on one 4-vCPU virtual machine with the load generator on the same
machine:

| Question | Answer |
|---|---|
| Does it work? | Yes. Every test run delivered every change to the right clients and no others. |
| Delivery latency (median) | 1.4 ms with 10,000 connected users; 2.4 ms when 100 clients share one large subscription. |
| Does latency depend on user count? | No, once the routing index was added. |
| Write throughput | About 1,000 writes/s at first; about 2,800 writes/s after three changes (group commit, prepared statements, C SQLite driver); about 9,600 with the thinner write path of 30 December and every option on (section 5.16). |
| Memory | About 516 MB with 10,000 clients connected (roughly 50 KB each). |
| Against PocketBase realtime | 5 to 11 times lower latency, 10 to 20 times higher write throughput in our test app. |
| Against Meteor (flat publications) | 3 to 4 times lower latency, 5 to 10 times higher throughput, a fifth of the memory or less. |
| Is SQLite the bottleneck? | No. Our own code holding the single writer was. |
| How small a machine will do? | One CPU and 512 MB carried about 7,000 active users on the Go server and 13,000 on the Bun server; 256 MB carried 4,000 and 8,000, and neither server is safe there once it is full (section 5.17). |
| What does slow app code do to other users? | A slow method holds up every other write on both servers, because SQLite has one writer. The Go server keeps logins and new connections going meanwhile; the Bun server needs its optional threads for that (sections 5.17 and 5.18). |
| Would the design work on Bun and TypeScript? | Yes, as an experiment (section 5.15). A thin Bun server passed the same client tests and did 2 to 3 times the writes on a third to a fifth of the CPU, without PocketBase's features and on one thread. |
| Should we move to Turso? | Not now. Its single-writer mode is 10–20% faster than pure-Go SQLite, but the C SQLite driver is 28–40% faster, and Turso's concurrent mode breaks our change log. |

The two comparison rows give the range over our runs and a teammate's independent re-run
on a faster machine (section 5.12), which found slightly smaller latency ratios than ours.

Decisions taken:

1. Keep SQLite, and build with the C driver (`mattn/go-sqlite3`). Keep the pure-Go build
   as a fallback.
2. Turn on group commit and prepared statements as the standard configuration.
3. Use PocketBase's accounts and login; do not write our own.
4. Stay single-node and single-writer for now.

Section 7 lists what is still missing before this is a framework other people can build on.

## 2. What we are building and why

The goal is a "next generation Meteor": realtime sync shipped as one executable.

| Design decision | Reason |
|---|---|
| PocketBase used as a Go framework; everything on the server is Go | One small binary; accounts, admin UI, files, migrations and REST come for free. |
| Reads are **named queries defined on the server** | The server decides what each user may see in ordinary code. No rule language, and clients cannot send arbitrary queries. |
| Queries return a declarative nested tree (for example conversations, their latest message, its author) | The server can keep such a tree up to date incrementally. |
| Writes are **methods** (Go functions in a transaction) | Same model as Meteor methods; role checks live next to the write. |
| **No optimistic updates** | Removes the hardest part of sync (rollback and conflict handling). Acks arrive within milliseconds. |
| **One store per query on the client** | Simpler than a merged client database: each query's data is self-contained and only the requested fields are sent. |
| Roles in a table (user, scope, role), checked in code | Same idea as Meteor's `alanning:roles`. |

## 3. Architecture

```
 Browser                               Server (one executable)
┌────────────────────┐   WebSocket    ┌──────────────────────────────────────────┐
│ pbsync.js          │◄──────────────►│ connections                              │
│  one store per     │  sub / call    │   │ sub             │ call               │
│  subscribed query  │  row deltas    │   ▼                 ▼                    │
│  (nested tree)     │  + acks        │ named queries     methods (Go, in a      │
└────────────────────┘                │ (Go, return a     transaction, role      │
                                      │  query tree,      checks in code)        │
                                      │  role checks)        │ group commit      │
                                      │   │                  ▼                   │
                                      │   │            SQLite, one writer        │
                                      │   │            triggers ─► change log    │
                                      │   ▼                  │                   │
                                      │ sync loop ◄──────────┘ reads log in order│
                                      │  routing index ─► shared subscriptions   │
                                      │  ─► row deltas, one frame per connection │
                                      └──────────────────────────────────────────┘
```

A query as the developer writes it:

```go
eng.Query("inbox", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Node, error) {
    ws := a.Str("workspace")
    if !c.HasRole(ws, "agent", "admin") {
        return nil, pbsync.Forbidden("not an agent of this workspace")
    }
    return pbsync.From("conversations").Where("workspace", ws).Where("status", "open").
        Fields("subject", "status", "customer", "updated").
        Many("messages", "conversation", pbsync.From("messages").
            Fields("text", "author", "internal", "created").OrderDesc("created").Limit(1).
            One("author", "author", author())).
        Node(), nil
})
```

How the pieces work:

- **Change log.** SQLite triggers append every insert, update and delete (old and new
  row) to a log table, in commit order with no gaps.
- **Sync loop.** One goroutine reads the log in order, finds the subscriptions each change
  can affect, updates them, and sends row-level deltas (add, change, delete).
- **Shared subscriptions.** Clients whose query resolves to the same tree share one
  subscription, so a change is evaluated once however many clients watch it.
- **Routing index.** Maps a changed row to the subscriptions that can care about it, so
  cost per write does not grow with the number of subscriptions.
- **Small server state.** Per subscription the server holds row ids, hashes and parent
  links, not row contents.
- **Exactly-once methods.** Each call carries an id; a retried call returns the stored
  result. The ack arrives in the same frame as the call's effects.
- **Reconnect.** A client resumes from its last sequence number and receives only what it
  missed.
- **Revocation.** A change to a user's roles re-resolves that user's subscriptions.
- **Two modes** exist for maintaining a subscription: *incremental* (apply each change to
  the stored state; the default) and *re-run* (run the whole query again and diff; the
  reference implementation, used to check the incremental one).

Added on 27 December:

- **Presence.** Who is in a room, plus a small state each member sets for itself, such as
  "typing". A presence function registered on the server checks access and names the
  room, in the same style as a query. Presence lives in memory only: it is never written
  to SQLite and is not part of the change log. Changes are batched per room every 50 ms,
  so a burst of updates from one member is sent once, with the latest value. A member is
  removed when its connection ends or when a change to the user's roles makes the
  presence function refuse it. Presence work does not run on the sync loop.
- **Heartbeat.** The server pings every connection every 20 seconds and drops one that
  has been silent for 45. Before this, a connection that died without closing stayed
  registered until a write to it failed.

## 4. How we tested

### Machine

4 vCPU KVM virtual machine (Xeon 2.1 GHz), 15 GB RAM (section 5.11 ran on a different,
faster host). The load generator runs on the same
machine, so absolute numbers are lower than a dedicated server would give. An open-file
limit of 20,000 capped tests at 10,000 clients.

### Test application

A support-desk app: workspaces, conversations, messages, users and roles. Each client
subscribes to an inbox (open conversations with their latest message and its author) and
to one conversation (its latest 50 messages).

### Two data layouts

- **Shared workspace.** One workspace with 200 open conversations of 100 messages each.
  Every client watches the same inbox, so each write fans out to every client. This is
  the worst case for fan-out.
- **One workspace per user.** Each user has their own workspace (20 conversations of 20
  messages). A write reaches one reader. This is the worst case for the number of
  distinct subscriptions.

### Four scenarios

| Scenario | What it does | What it measures |
|---|---|---|
| S1 steady | Writes at a fixed rate while all clients are subscribed | Delivery latency: from sending the write to the change appearing in a client's store |
| S2 initial load | All clients connect and subscribe at once | Time until every client has its data |
| S3 reconnect | All clients disconnect, 100 writes happen, all reconnect | Time until every client is current, and bytes sent per client |
| S4 burst | Closed-loop writers send as fast as acks return | Write throughput |

### Systems compared

- **Prototype**, incremental mode and re-run mode.
- **PocketBase v0.40.6 realtime** (server-sent events), with `expand=author`. "Simple
  rule" lets any logged-in user read; "join rule" checks workspace membership through a
  relation.
- **Meteor 3.6.1** with oplog tailing. "Flat" publishes plain cursors; "composite" uses
  publish-composite to get the same nested shape.

### Correctness checks

- A differential test compares the incremental engine against the re-run engine over
  random operations.
- A `--verify` mode re-runs every query after every change and compares.
- The harness counts missing deliveries and deliveries that reached a client in the wrong
  workspace. Both were zero in every prototype run.
- The Go test suite and the JavaScript client tests pass on every configuration reported
  here (default, group commit, C driver, Turso).

### Reading the numbers

Tables give the median across repetitions; ranges are min to max. "p50" is the median
latency within a run and "p95" the 95th percentile. Most cells have 3 repetitions;
baselines at 100 clients have 5; the 10,000-user runs have 2.

## 5. Results

### 5.1 Prototype against PocketBase and Meteor (shared workspace)

100 clients. S1 at 20 writes/s; S4 with 8 writers.

| System | S1 latency p50 | S4 writes/s | S2 load | S3 reconnect | Bytes per client on reconnect | Memory, all clients loaded |
|---|---|---|---|---|---|---|
| Prototype, incremental | 2.4 ms | 908 | 0.23 s | 0.06 s | 22 KB | 79 MB |
| Prototype, group commit + prepared | 2.4 ms | 1,392 | 0.22 s | 0.05 s | 22 KB | 69 MB |
| Prototype, re-run mode | 8.8 ms | 546 | 0.21 s | 0.05 s | 22 KB | 71 MB |
| PocketBase, simple rule | 15.6 ms | 88 | 1.31 s | 1.11 s | 97 KB | 148 MB |
| PocketBase, join rule | 28.3 ms | 56 | 1.38 s | 1.32 s | 97 KB | 179 MB |
| Meteor, flat | 10.5 ms | 180 | 2.50 s | 2.05 s | 125 KB | 605 MB |
| Meteor, composite | 1,766 ms (saturated) | 24 | 20.0 s | 19.0 s | 102 KB | 1,818 MB |

**The "Meteor, composite" row was not reproduced.** A teammate's re-run of the same setup
(section 5.12) measured a 12 ms median with a 703 ms p95, 35 writes/s and a 4.2 s load.
In our run the server was at 83% of its write capacity during the latency test, against
58% in theirs, which explains the latency but not a load five times slower. Treat this
row as unreliable. No conclusion in this report depends on it.

500 clients.

| System | S1 latency p50 | S4 writes/s | S2 load | S3 reconnect | Memory, all clients loaded |
|---|---|---|---|---|---|
| Prototype, incremental | 4.5 ms | 462 | 0.74 s | 0.21 s | 180 MB |
| Prototype, group commit + prepared | 4.8 ms | 538 | 0.76 s | 0.27 s | 181 MB |
| Prototype, re-run mode | 10.8 ms | 312 | 0.81 s | 0.27 s | 174 MB |
| PocketBase, simple rule | 29.6 ms | 21 | 5.09 s | 4.87 s | 318 MB |
| PocketBase, join rule | 8,699 ms (saturated) | 13 | 5.62 s | 5.17 s | 339 MB |
| Meteor, flat | 18.3 ms | 48 | 10.6 s | 9.85 s | 975 MB |
| Meteor, composite | did not complete: one 14-minute run, up to 7 GB | | | | |

What explains the gaps:

- **PocketBase** runs an access check, a relation expand and a JSON encode per subscribed
  client for every event. The prototype evaluates each change once per shared
  subscription and sends each client a small delta.
- **On reconnect** PocketBase and Meteor resend everything; the prototype sends only what
  changed.
- **Re-run mode** is 2 to 4 times slower than incremental because it runs the full query
  for every change. It exists as the reference for correctness.
- **Meteor** was dropped from later tests because of its memory use and run time.

To be fair to Meteor, clients were connected one at a time in S1 and S4: Meteor 3.6.1
does not share observers between identical subscriptions that arrive at the same moment,
which would have inflated its steady-state cost.

### 5.2 Latency as the write rate rises (shared workspace, 100 clients)

Measured on an earlier build of the prototype. 15-second runs.

| Writes/s | Incremental p50 / p95 | Server CPU per write | Re-run p50 / p95 | Server CPU per write |
|---|---|---|---|---|
| 5 | 2.8 / 4.4 ms | 4.7 ms | 8.7 / 14.1 ms | 12.7 ms |
| 50 | 2.2 / 3.4 ms | 3.5 ms | 8.0 / 11.5 ms | 11.0 ms |
| 100 | 2.0 / 3.1 ms | 3.1 ms | 7.8 / 11.6 ms | 9.9 ms |
| 200 | 1.9 / 3.6 ms | 3.0 ms | 10.4 / 17.1 ms | 7.4 ms |
| 400 | 1.9 / 8.3 ms | 2.8 ms | 12.0 / 21.3 ms | 4.3 ms |
| 800 | 3.7 / 23.3 ms | 2.0 ms | not run | |

PocketBase with the simple rule (one run per rate): 14.8 ms p50 at 5 writes/s, 18.1 ms at
50, and saturated at 100 (1,351 ms). It costs 45 to 49 ms of server CPU per write, against
2 to 5 ms for the prototype.

The prototype gets cheaper per write as the rate rises because several writes are
processed in one pass of the sync loop.

### 5.3 One workspace per user

Final build. S1 at 20 writes/s; S4 with 32 writers and 20,000 writes.

| | 100 users | 500 users |
|---|---|---|
| S1 latency p50 | 1.68 ms | 1.74 ms |
| S4 writes/s | 1,169 | 1,054 |
| S4 writes/s, group commit + prepared | 2,040 | 1,933 |
| S2 initial load | 0.19 s | 1.08 s |
| S3 reconnect | 0.03 s, 376 bytes per client | 0.17 s, 196 bytes per client |
| PocketBase simple rule, S1 p50 | 13.5 ms | 19.1 ms |
| PocketBase simple rule, S4 (8 writers) | 111 writes/s | 31 writes/s |

Rate sweep at 500 users (earlier build): 1.3 ms p50 at both 200 and 800 writes/s (p95
2.1 ms and 18.6 ms). Offered 1,600 and 3,200 writes/s, the server completed only about
1,000 per second while using 1.4 of its 4 cores. That pointed to a serialized section,
not CPU exhaustion, and led to the investigation in 5.6.

### 5.4 10,000 users in 2,000 workspaces

Final build, 5 users per workspace.

| | Default | Group commit + prepared | Routing index off |
|---|---|---|---|
| S1 p50 / p95 at 200 writes/s | 1.38 / 2.08 ms | 1.49 / 2.28 ms | 4.04 / 10.9 ms |
| S1 p50 / p95 at 800 writes/s | 1.67 / 19.4 ms | 1.42 / 15.2 ms | 11.4 s / 17.6 s (cannot keep up) |
| S4, 32 writers | 954 writes/s | 1,858 writes/s | not run |
| S2, all connect at once | 4.81 s | 4.81 s | not run |
| S3, all reconnect | 2.78 s, 160 bytes per client | 2.69 s | not run |

- Latency at 10,000 users is the same as at 100 and 500.
- The routing index is what makes that true. Without it the server uses more than twice
  the CPU at 200 writes/s and falls seconds behind at 800.
- A separate micro-test with 20,000 subscriptions: sync-loop time per write was 0.21 ms
  with the index and 15.0 ms without.

### 5.5 Memory per connection

With 10,000 clients connected, the first measurement was 938 MB (1,333 MB right after a
simultaneous connect). A heap profile showed three per-connection costs:

| Cost | Size | Fix |
|---|---|---|
| Send queue pre-allocated for 1,024 frames | about 18 KB | Queue that grows only with the backlog |
| WebSocket write buffer held permanently | about 11–16 KB | Buffer pool, used only while writing |
| HTTP handler's call stack held for the connection's life | tens of KB | Return from the handler after the upgrade; read on a fresh goroutine |

After the fixes: **516 MB** (761 MB after a simultaneous connect), with latency unchanged
and all tests passing. That is roughly 50 KB per connection including the base process.

### 5.6 The write ceiling: where the time goes

The ceiling was about 1,000 method calls per second, **with or without subscribers**
(1,068 to 1,161 writes/s with none). So the limit is the writer, not the fan-out.

One call holds the single write connection for about 0.9 ms. Only about 40% of that is
SQLite doing work:

| Part of one write | Time |
|---|---|
| The method's two reads (find the conversation, check the role) | about 240 µs |
| Commit, CPU | about 140 µs |
| Engine bookkeeping (duplicate check, ack marker, call record) | about 135 µs |
| PocketBase's record save (validation, relation checks, insert) | about 65 µs |
| Waiting on disk writes, locks and goroutine hand-offs | about 300–350 µs |

- Nothing was prepared: every SQL statement was parsed again on every call. SQLite's
  parser alone was about 20% of server CPU.
- Run outside the server, the same statements reach 2,300 to 4,600 writes/s on SQLite
  depending on settings, so the engine had 2.5 to 4.5 times headroom.
- The split is derived from CPU profiles divided by call counts; treat individual figures
  as approximate.

### 5.7 Fixes to the write path

500 users, one workspace each, 32 writers. All options are flags and the test suite
passes with each on and off.

| Configuration | Writes/s (3 runs) | Separate re-run |
|---|---|---|
| Default | 968–1,029 | 993 |
| Group commit | 1,611–1,731 | 1,751 |
| Group commit + prepared statements | 1,715–1,820 | 2,060 |
| Those + raw SQL insert in the method | 2,073–2,387 | 2,652 |

- **Group commit** runs every call that is waiting in one transaction and commits once.
  It never waits for a batch to fill, so latency at 800 writes/s is unchanged (p50 1.3 ms
  both ways). Server CPU for the burst roughly halves.
- **Its cost:** if one call in a batch fails, the batch rolls back and each call runs
  alone. A method can therefore run twice and must not have side effects outside its
  transaction.
- **With failing calls it still wins.** No subscribers, 32 writers:

| Share of calls failing | Without group commit | With group commit |
|---|---|---|
| 0% | 1,113–1,148 writes/s | 2,419–2,435 |
| 5% | 1,180–1,182 | 2,019–2,084 |
| 20% | 1,295–1,395 | 2,312–2,367 |

- **An attempted improvement was reverted.** Re-running a batch without the failed call
  was slower (1,633–1,686 writes/s at 5% failures) because it repeats every method's
  reads, which cost more than the commit.
- **Raw SQL insert** skips PocketBase's field validation and record hooks. It suits hot
  methods only, not the default.
- **In a shared workspace group commit helps less** (462 to 538 writes/s at 500 clients),
  because fan-out to 500 subscribers dominates there.

### 5.8 Alternatives measured and not adopted

| Alternative | Result | Verdict |
|---|---|---|
| `synchronous=OFF`, checkpoint settings, memory-mapped I/O | No real gain inside the server | Not adopted |
| Rendering log rows in Go instead of triggers | Slower: adds a statement to parse | Not adopted |
| One SQLite file per workspace | 1.7 times with 4 files (standalone) | Not adopted: needs a log and loop per file, and cross-workspace queries have nowhere to live |
| SQLite's `BEGIN CONCURRENT` branch | No gain; about 2 conflicts per write; log entries out of commit order | Not adopted |
| Pebble and RocksDB (key-value stores) | No faster than SQLite once commits are durable and the log is ordered; reads slower | Not adopted: would mean rewriting everything PocketBase provides |
| libSQL | Still single-writer | Nothing to gain |
| PGlite | Single connection, runs in a JavaScript runtime | Cannot be embedded in one Go binary |
| Postgres | Real multi-writer, but ends the single binary and has the same log-ordering problem | Not warranted |

### 5.9 Turso

Turso is a Rust rewrite of SQLite with an optional concurrent-writer (MVCC) mode. We
tested the team's patched build: Turso v0.8.3 plus our native patch and patched Go driver,
from `github.com/rb365/pocketbase-turso-benchmarks`, built with its unmodified
`experiments/build.sh`. Every process was checked for the loaded library's hash, the C
bridge, and all 9 optional symbols the patch adds.

A first evaluation used the upstream prebuilt library and stock driver. Those numbers are
void and are not reported here.

**Whole prototype server on the fork.** 500 users, 32 writers, 3 runs.

| Build | Default | Group commit |
|---|---|---|
| Normal build, SQLite (pure-Go driver) | 980–1,136 writes/s | 1,698–1,964 |
| Fork, SQLite | 1,011–1,136 | 1,582–1,970 |
| Fork, patched Turso, ordinary (WAL) mode | 1,097–1,244 | 1,919–2,318 |
| Fork, patched Turso, concurrent (MVCC) mode, still one writer | 230–262 | 268–275 |

- All Go and client tests pass on Turso in both modes.
- In ordinary mode Turso is 10–20% faster and uses about 20% less CPU per write. Reads
  are cheaper; commit costs the same. Initial load of 500 clients: 0.82–0.95 s against
  1.03–1.16 s.
- **One required change.** Turso does not use an index when the lookup value comes from
  `json_each(?)`. Our multi-parent read took 3.45 s per subscription and initial load
  never finished. Rewritten as one query per parent it takes 0.38 ms.

**The repo's own `writebench` on this machine.** 48,000 transactions, normal sync.

| Engine | 1 writer | 10 writers |
|---|---|---|
| SQLite | 17.0–17.7k tx/s | 17.4–18.3k |
| Turso, ordinary mode | 10.3–11.7k | 5.2–6.0k |
| Turso, concurrent mode | timed out, 3 of 3 | 13.8–15.4k |

- This machine is about 2.7 times slower than the M3 Max the published numbers came from
  (17.7k against 47.3k tx/s on SQLite).
- The published headline (ten concurrent writers beating single-writer SQLite) does not
  reproduce here. Under full sync the gap is larger: 1.2–1.3k against 4.2–5.3k.
- The single-writer "hang" in concurrent mode is a slowdown, not a deadlock: 9,669 tx/s
  at 2,400 transactions falling to 316 at 19,200, with the process busy in the MVCC
  cursor seek (`core/mvcc/cursor.rs`). Here it happens under normal sync too.

**Our write statements directly on the engine** (no server): SQLite 4,206–4,712 writes/s
against Turso 773–869 in ordinary mode. Two statement shapes are slow on Turso:
`id IN (?)` (about 180 µs against 7 µs for `id = ?`) and the role check through
`json_each` (about 400 µs). Why Turso loses here but wins inside the server is only
partly explained.

**Concurrent writers for our design.**

- The fork keeps PocketBase's single write connection, so it has no write concurrency.
- Running our method body in concurrent transactions lost log entries for the sync loop
  in every run (1 to 1,822 skipped per run), because commits land out of sequence order.
- Even ignoring that, it was slower: 1,570–1,728 writes/s with 8 writers against
  3,468–3,795 for SQLite on one connection.
- Two engine problems in concurrent mode: the sequence counter leaves gaps when
  transactions abort, and after switching an existing database to concurrent mode it
  handed out sequence 1 again.
- Using it would need a log sequenced at commit time, no shared counter rows, and
  whole-method retries on conflict.

**Re-running this.** The fork opens every connection in single-writer mode, so the
concurrent-mode server runs need a one-line patch to a copy of it.
`turso-eval/README.md` has the build steps.

### 5.10 SQLite driver: pure Go against C

The same server built on `modernc.org/sqlite` (pure Go, PocketBase's default) and on
`github.com/mattn/go-sqlite3` (the C library). 500 users, one workspace each, 3 runs,
alternating. The full test suite passes on both.

| | Pure Go (modernc) | C (mattn) |
|---|---|---|
| S4, 32 writers | 1,049 writes/s | 1,345 writes/s |
| S4, group commit + prepared | 2,009 writes/s | 2,808 writes/s |
| Server CPU for the 20,000-write burst | 28.5 s | 21.0 s |
| S1 at 800 writes/s, p50 / p95 | 1.26 / 16.3 ms | 1.00 / 13.1 ms |
| S2, 500 clients load at once | 0.92 s | 0.76 s |
| Memory, 500 connected | 150 MB | 125 MB |

- The C driver is 28% faster by default and 40% faster with group commit.
- Relative to the pure-Go baseline measured alongside each, C SQLite gains more than
  patched Turso did (+28–40% against +10–20%). Most of Turso's advantage was the native
  driver. The two were measured in separate sessions, so compare ratios, not absolutes.
- PocketBase defaults to the pure-Go driver for portability: it cross-compiles to every
  platform with no C toolchain. It dropped automatic loading of the C driver in v0.23 and
  supports swapping it back through its `DBConnect` hook, which is what we use.
- Cost for us: release builds need a C toolchain per target platform.
- **Independent confirmation.** The team compared five SQLite drivers on the Instant port
  (branch `cursor/cgo-sqlite-driver-5360`, 24 December) on a similar 4-CPU machine: the C
  driver gave +20% burst throughput and 17% lower median latency there.
- **Build fixes made after that review** (27 December; `server/build.sh`):
  - Both variants are now built as statically linked executables. The binaries measured
    above were linked against the system C library.
  - The C build leaves out PocketBase's pure-Go SQLite engine, so the process holds one
    copy of SQLite. A plain `go build -tags mattn` is refused.
  - The C build compiles SQLite with defensive mode on. PocketBase turns that on for the
    pure-Go driver; the C driver cannot switch it on at run time, so the earlier C build
    ran without it. A start-up check warns if a build lacks it, and a test fails.

### 5.11 Check of the new builds (27 December)

The figures in the sections above were measured with binaries made by a plain `go build`.
Since then both builds became static, the C build gained defensive mode and lost its
second SQLite engine, and presence and the heartbeat were added. This section checks
that none of that cost speed.

**Method.** The binaries built on 1 December against the ones `server/build.sh` makes
from today's code, in alternating rounds, in the scenario of section 5.10 (500 users, one
workspace each). No run failed and no delivery was missing.

**These figures cannot be compared with the other sections.** The virtual machine was
replaced between the two dates. Today's host reports a 2.30 GHz Xeon, and the same old
binaries run 37–48% faster on it than they did on 1 December (C driver: 1,842 against
1,345 writes/s by default, 4,163 against 2,808 with group commit). It is also noisier:
one unchanged binary ranged from 2,424 to 3,320 writes/s over eight runs. Only old
against new within this section means anything.

C driver, median [min..max] of 3 rounds:

| Measurement | Old build | New build |
|---|---|---|
| Burst, default flags, writes/s | 1,842 [1,731..2,037] | 2,036 [1,922..2,059] |
| Burst, group commit and prepared statements, writes/s | 4,163 [3,685..4,352] | 4,332 [4,123..4,545] |
| Server CPU for that burst | 7.15 s | 6.92 s |
| Delivery p50 at 800 writes/s | 0.75 ms | 0.71 ms |
| Delivery p99 at 800 writes/s | 8.79 ms | 8.84 ms |
| 500 clients load at once | 0.58 s | 0.52 s |
| Memory with 500 connected | 120 MB | 120 MB |

Pure-Go driver, burst with group commit and prepared statements, writes/s:

| Binary | Rounds 1–8 | Rounds 4–8 only |
|---|---|---|
| Old build | 2,817 [2,424..3,320] | 2,681 [2,424..2,914] |
| Today's code, built the old way (`go build`) | not run in rounds 1–3 | 2,540 [2,343..2,725] |
| New build | 2,749 [2,559..3,273] | 2,715 [2,559..2,764] |

- **C build: not slower.** With group commit the new build was ahead in all three rounds
  (by 4% to 12%), and by default it was equal or ahead in all three. The differences are
  about the size of the spread between runs, so read this as "no regression", not as a
  gain.
- **Pure-Go build: no measurable difference.** The first three rounds suggested the new
  build was 7% slower. Over eight rounds the medians differ by 2%, and the new build was
  ahead in four rounds and behind in four (from 10% behind to 13% ahead).
- **Today's code built the old way** had a median 5–6% below the other two over five
  rounds. That is inside the spread on this host, so it is not counted as a finding.
- **The driver decision stands.** In the same three rounds, with group commit, the C build
  was 30% ahead of the pure-Go build on the old binaries and 45% ahead on the new ones
  (40% on 1 December).
- **Presence was not exercised.** No client joined a room in these runs, so they show
  that presence and the heartbeat cost nothing measurable when presence is unused.
  Presence under load is not measured.
- **The headline figures stay as they are** (1,345 and 2,808 writes/s for the C driver),
  because every other section was measured on the earlier machine. On today's host the
  new C build reaches about 2,000 and 4,300.

With 10,000 connections (10,000 users in 2,000 workspaces, 200 writes/s for 15 s; median
of 2 rounds):

| Measurement | Old pure-Go build | New pure-Go build | New C build |
|---|---|---|---|
| Delivery p50 | 1.42 ms | 1.40 ms | 1.23 ms |
| Delivery p99 | 7.68 ms | 8.07 ms | 7.53 ms |
| Memory with 10,000 connected | 521 MB | 521 MB | 519 MB |
| Server CPU for the 15 s of writes | 6.04 s | 6.08 s | 5.43 s |
| Connecting and loading the 10,000 clients | 4.5–4.9 s | 4.9–5.2 s | 4.0–4.1 s |

- **The heartbeat and presence add no memory and no latency at 10,000 connections.**
- **Connecting took 5–9% longer on the new pure-Go build** in both rounds. Two rounds are
  too few to say whether that is the heartbeat's set-up per connection or noise.
- **First measurement of the C build at 10,000 connections:** about 12% lower median
  latency and 10% less server CPU than pure Go, with the same memory.

Raw results: `results-build/`; script: `bench/build_run_matrix.sh`.

### 5.12 Independent review (27–28 December)

A teammate re-ran the benchmarks and probed a running server from outside. They used
commit `8bbf41a`, which predates the build fixes, presence and the heartbeat, on another
4-vCPU virtual machine, with one run per cell.

**Benchmark claims.** Of 62 claims checked, 23 reproduced, 32 reproduced in part, 2
failed and 5 were not tested.

- **"In part" means the direction held and the absolute figure did not.** Almost all of
  those figures were better than ours, for the reason section 5.11 gives: a faster host.

  | Measurement | This report | Their re-run |
  |---|---|---|
  | 10,000 users, delivery p50 at 200 writes/s | 1.38 ms | 1.07 ms |
  | 10,000 users, writes/s, default flags | 954 | 1,335 |
  | 10,000 users, writes/s, group commit and prepared statements | 1,858 | 2,832 |
  | 10,000 users, memory when idle | 516 MB | 515 MB |
  | C driver against pure Go, default flags | +28% | +30% |
  | C driver against pure Go, group commit and prepared statements | +40% | +48% |
  | Patched Turso, single-writer mode, against pure-Go SQLite | +10–20% | +12% |

- **Ratios against the baselines were somewhat smaller than ours.** Latency against
  PocketBase: 5.3 to 8.7 times lower (we had 6 to 11). Latency against flat Meteor: 2.7
  to 3.8 times lower (we had 4). Throughput ratios were within our ranges or just under
  them (4.7 times against flat Meteor, where we said 5 to 10). The summary now gives
  ranges that cover both.
- **Failed: downloading the Go toolchain.** `server/go.mod` said `go 1.27`, which their
  Go could not resolve to a toolchain. It now says `go 1.27.0`. We could not reproduce
  the failure with Go 1.24.7, which resolved the old line.
- **Failed: the Meteor composite row at 100 clients** (see the note in section 5.1).
- **Not tested:** the earlier-build rate sweep, throughput with failing calls, the other
  storage engines, Meteor composite at 500 clients, and the Turso concurrent-mode server
  runs. The last could not be built from our documentation; `turso-eval/README.md` now
  has the steps.

**Security and correctness findings.** We confirmed all five in the code and reproduced
the first against a local server.

| Finding | Status on 28 December, after the fixes |
|---|---|
| PocketBase's REST API was a way around the methods. An agent created a message with another user as its author, anyone could sign up, and any logged-in user could list the users. | Fixed. The engine closes the REST record API to non-superusers when it starts (`server/sync/rest.go`). The same requests now return 403; login still works. |
| The login token is checked only when the socket opens. | Fixed. A socket is closed when its token expires, when the user's password or token key changes, and when the user is deleted. A client can send a renewed token on the open socket. |
| A crash in a user-written query stops the server. | Fixed. A crash in a query, presence function or method ends that one subscription, join or call. A crash in the engine's own loop resets the loop as a restart would, without ending the process: clients reconnect and reload. |
| Access decided from a row a query looked up is not re-checked when that row changes. | Fixed. A query reads such a value with a tracked lookup and is run again when the value changes. It was not reachable in the demo: nothing can move a conversation to another workspace. |
| Any website can open the sync socket. | Low risk: the token is sent in a message by the page's script, not in a cookie, so another site has no token to send. The server now honours PocketBase's `--origins` list for the socket as well. |

The cause of the first finding was ours: the demo server applied the PocketBase
baseline's API rules even with the sync engine on.

What the fixes cost in speed is in section 5.13. What they leave open:

- **Sign-up and profile changes** no longer work over REST and are not built as methods.
- **Changing an auth collection's token secret** invalidates every token but changes no
  user row, so open sockets stay until their tokens expire.
- **An engine bug that crashes the loop every time** a certain client subscribes would
  reset everyone repeatedly; there is a short pause but no quarantine.
- **The demo does not renew tokens,** so a user returns to the login form when the token
  expires (PocketBase's default is 5 days).
- **Error text from queries and methods** still reaches the client as written; only
  crash messages are hidden.

### 5.13 What the review fixes cost in speed (28 December)

The fixes add work to the hot path: every log entry is checked against the watched
lookup fields and the auth collections, every query runs inside a recover, and the test
app's conversation query now uses a tracked lookup on every subscription. We compared
the build before the fixes (commit `8a59a03`) with the build after them (`e77ab6a`),
alternating, 3 runs per cell (2 for 10,000 connections). All 46 runs completed with no
failed call and no missing or misdirected delivery.

| Measurement (C driver unless noted) | Before | After |
|---|---|---|
| One workspace per user, 500 users: burst, default flags | 1,317 writes/s | 1,319 writes/s |
| Same: burst, group commit and prepared statements | 2,761 writes/s | 2,934 writes/s |
| Same: delivery p50 / p95 at 800 writes/s, group commit | 1.13 / 7.21 ms | 1.11 / 6.81 ms |
| Same, pure Go: burst, group commit and prepared statements | 1,949 writes/s | 1,994 writes/s |
| Shared workspace, 500 clients: delivery p50 / p95 | 4.99 / 8.07 ms | 5.07 / 8.29 ms |
| Shared workspace, 500 clients: burst | 497 writes/s | 536 writes/s |
| Shared workspace, 500 clients: all load at once | 0.54 s | 0.48 s |
| 10,000 connections: delivery p50 / p95 at 200 writes/s | 1.34 / 1.88 ms | 1.33 / 1.85 ms |
| 10,000 connections: connect and load | 4.3 s | 4.2 s |
| 10,000 connections: memory | 548 MB | 538 MB |

- **No measurable cost.** Every difference is inside the spread between runs: the
  group-commit burst ranged over 2,738–3,012 before and 2,737–2,998 after, and the
  shared burst over 495–552 before and 452–607 after. The "after" figures being slightly
  higher is not a gain.
- **Memory is 2–4 MB higher at 500 idle clients** (118 to 120–122 MB with one workspace
  per user, 60 to 63 MB shared). Right after 500 clients load at once in the shared
  workspace the new build held 153 MB against 138 MB. At 10,000 connections it measured
  lower, so we read this as a small cost at most.
- **The machine changed again.** The session's VM was replaced before this run. This
  host reports a 2.10 GHz Xeon like the 1 December machine, and the unchanged "before"
  binary gives 1,317 and 2,761 writes/s here against 2,036 and 4,332 on the 27 December
  host. These figures therefore line up with the headline numbers (1,345 and 2,808),
  not with section 5.11.
- **Not measured:** the fixes in action. No run had a token expire, a password change,
  a crash, or a looked-up value change, so this is the standing cost only. Presence is
  still not load-tested.

Raw results: `results-fixes/`; script: `bench/build_run_matrix.sh` with `PART=fixes`.

### 5.14 Typed API, generated types and React hooks (29 December)

This closes the first item of the to-build list and the last item of the review's
"fix first" table.

**What was built**

- **Typed registration on the server.** A query, method or presence takes a Go struct.
  Its JSON form is checked strictly before the function runs: an unknown, missing, null
  or wrongly typed argument is refused with `bad_args` and names the field. A method
  call with bad arguments is refused on its connection and never reaches the single
  writer. The untyped registrations still work.
- **Generated TypeScript.** `pbsync-server types` writes one `Schema` interface with
  every query's arguments and rows, every method's arguments and result, and every
  presence's arguments, info and state. Row types come from the trees the queries
  return (found by running each query function over the possible role answers with
  placeholder arguments) and from the collections' field types.
- **Typed client.** The client is checked against `Schema`. Data is frozen, and a row
  object keeps its identity until it changes, so views can skip unchanged parts.
- **React hooks.** `useQuery`, `useMethod` (with pending and error state),
  `usePresence` and `useStatus`. Components using the same query share one
  subscription. Tested on React 19 and 18.
- **Login helper.** Logs in through PocketBase, keeps the token, renews it at half of
  its life and follows logins and logouts in other tabs.
- **A React example** (`examples/react-helpdesk`): the demo's screens in React and
  TypeScript against the generated types.

**How it was checked**

- Both Go suites (pure Go and C driver), the group-commit configuration and the race
  detector on the new tests pass.
- Client: 39 protocol and store tests, the type tests, and 24 hook tests on each of
  React 19 and React 18 pass. Both browser tests pass (the React example with two
  logged-in browsers, and the original demo page).
- Joining the server and client halves turned up two things, both fixed: a hook test
  that sent an argument the typed server now rightly refuses, and a crash-under-load
  test whose calls now finish before its first injected crash was due.
- Three deliberate breaks (unknown arguments accepted, validation skipped, client data
  identity lost) each made tests fail. The two subagents reported 90 such checks
  between them with one survivor, a guard that React 18 and later make unobservable.

**What it costs in speed: nothing measurable**

The build before (commit `e77ab6a`) against the build with the typed API, alternating,
3 runs per cell (2 for 10,000 connections, 11 for the group-commit burst). All 62 runs
completed with no failed call and no missing or misdirected delivery.

| Measurement (C driver unless noted) | Before | After |
|---|---|---|
| One workspace per user, 500 users: burst, default flags | 1,898 writes/s | 1,873 writes/s |
| Same: burst, group commit and prepared statements (11 rounds) | 4,035 writes/s | 3,899 writes/s |
| Same: delivery p50 / p95 at 800 writes/s, group commit | 0.80 / 4.43 ms | 0.85 / 4.63 ms |
| Same, pure Go: burst, group commit and prepared statements | 2,886 writes/s | 2,699 writes/s |
| Shared workspace, 500 clients: delivery p50 / p95 | 3.90 / 6.25 ms | 4.05 / 6.61 ms |
| Shared workspace, 500 clients: burst | 680 writes/s | 684 writes/s |
| Shared workspace, 500 clients: all load at once | 0.44 s | 0.37 s |
| 10,000 connections: delivery p50 / p95 at 200 writes/s | 1.09 / 1.48 ms | 1.06 / 1.46 ms |
| 10,000 connections: connect and load | 3.5 s | 3.4 s |
| 10,000 connections: memory | 550 MB | 528 MB |

- **The group-commit burst needed more rounds.** After 3 rounds the new build's median
  was 12% lower, but single runs of both builds fell into a fast mode (about 4,500
  writes/s) or a slow one (about 3,700). Over 11 alternating rounds the ranges were
  3,531–4,554 before and 3,698–4,570 after, and the new build was ahead in 9 rounds.
- **The pure-Go cell has only 3 rounds** (2,726–2,978 before, 2,587–3,109 after), so a
  cost of a few percent there is not excluded.
- **Memory is about 2 MB higher at 500 idle clients.**
- **The machine changed again.** This host reports a 2.30 GHz Xeon, and the unchanged
  "before" binary gives 1,898 and 4,035 writes/s here against 1,319 and 2,934 the day
  before. These figures line up with section 5.11, not with the headline numbers.
- **Not measured:** refused calls under load, the generator's run time on a large API,
  and the React hooks' rendering cost with large results.

What is left open is listed in `BACKLOG.md` item 13. Raw results: `results-typed/`;
script: `bench/build_run_matrix.sh` with `PART=fixes` and the variables named at its top.

### 5.15 The same server in TypeScript on Bun (29 December)

A second implementation of the server, written to answer two questions: how well would
this design do on Bun, and can Bun put several cores to work for it. It is an experiment.
The decisions in section 1 are unchanged.

**What was built** (`server-bun/`, about 3,600 lines of TypeScript, no run-time
dependencies)

- **A drop-in for the Go server.** The same command line, login endpoints, tables and
  `/sync` protocol, so the JavaScript client, the React hooks, their tests, both browser
  tests and the load harness run against it unchanged.
- **The PocketBase parts we use, written again.** Collections defined in code that create
  their tables. A users collection with bcrypt passwords and HS256 tokens, bound to a key
  per user, valid 5 days, with refresh. SQLite in WAL mode with PocketBase's connection
  settings, one write connection and one read connection.
- **The engine, ported from `server/sync`.** Shared subscriptions, row-level deltas from
  the trigger log, the routing index, nested trees, exactly-once methods, live role
  changes, resume, group commit, presence, heartbeat, session end, crash containment,
  tracked lookups, the origin check and `--verify`.
- **A TypeScript API in Meteor's spirit.** Validators are also the static types. A method
  is a plain synchronous function inside one transaction; an `async` method does not
  compile. The client imports the server's `Schema` type, so there is no generator.

Not included: the admin dashboard, the REST record API, OAuth, email flows, file storage,
backups, changes to existing tables, record hooks and `--mode=rerun`.

One thing it does better than the Go server: in a group-commit batch every call runs in
its own savepoint, so a failing call takes back only its own writes and no method runs
twice.

```ts
const send = method({ conversation: t.string(), text: t.string() }, (ctx, a) => {
  const conv = ctx.get(conversations, a.conversation);
  if (!conv) throw notFound("conversation");
  if (!ctx.hasRole(conv.workspace, "agent")) throw forbidden("not an agent of this workspace");
  return { id: ctx.insert(messages, { conversation: conv.id, author: ctx.user, text: a.text }) };
});
export type Schema = SchemaOf<typeof app>;   // the client: createHooks<Schema>()
```

**Checks, run against the Bun executable**

| Suite | Result |
|---|---|
| Client protocol tests, written for the Go server | 39 of 39 |
| Client package: type tests, hooks on React 19 and on React 18 | pass, 24 of 24, 24 of 24 |
| React example and demo page in a browser | both pass |
| The Bun server's own tests, with and without socket threads | 36 of 36 |
| Load harness | no failed write, no missing delivery and no delivery to a wrong client in any recorded run |

The Bun server's own tests include a differential test: random writes, role changes and
dropped connections, after which every client's data must equal a plain evaluation of its
query.

The author broke 14 things on purpose and strengthened the tests for the two that were
missed. The review broke six more (exactly-once, role changes, the customer filter,
token expiry, the token signature, rollback of a failed call in a batch). All but one
made a test fail. Accepting an expired token at login passed, because the connection was
still dropped at its first message; two assertions now cover it. One test failed in about one run of four for a reason of its own: it expected
the fifth message sent to be the newest, but two messages written in the same millisecond
sort by id. The test was corrected; `BACKLOG.md` item 14 records the ordering rule.

**Results**

Medians with ranges; the systems took turns within every round. Go is the C-driver build
of section 5.14. "Bun + checkpoints" is Bun with `--checkpoint-thread`. 6 rounds for the
bursts, 3 for the rest. `results-bun/threads`.

| Measurement | Go (C driver) | Bun, one thread | Bun, 2 socket threads | Bun + checkpoints |
|---|---|---|---|---|
| One workspace per user, burst, default flags: writes/s | 1,970 (1,871–2,064) | 5,716 (5,392–5,981) | 5,614 (5,101–5,699) | 8,043 (7,170–8,208) |
| … with group commit: writes/s | 4,239 (3,695–4,633) | 7,814 (7,509–8,107) | 7,501 (7,141–7,695) | 10,903 (10,257–11,506) |
| Shared workspace, 500 clients, burst: writes/s | 691 (632–752) | 1,631 (1,505–1,758) | 1,357 (1,170–1,450) | 1,704 (1,385–1,769) |
| One workspace per user, 800 writes/s: p50 ms | 0.82 | 0.42 | 0.49 | 0.42 |
| … p95 ms | 4.18 | 2.08 | 2.24 | 0.66 |
| Shared workspace, 20 writes/s: p50 / p95 ms | 3.78 / 6.04 | 2.18 / 4.06 | 2.65 / 4.20 | 2.17 / 3.91 |
| Shared workspace, 500 clients load at once: s | 0.39 | 0.26 | 0.26 | 0.25 |
| 10,000 connections, 200 writes/s: p50 / p95 ms | 0.99 / 1.40 | 0.56 / 0.83 | 0.61 / 0.87 | 0.53 / 0.75 |
| … connect and load: s | 3.05 | 1.67 | 1.69 | 1.52 |
| … memory, idle: MB | 535 | 235 | 263 | 241 |
| Server CPU for the 20,000-write burst, default flags: s | 15.2 | 2.95 | 3.33 | 3.04 |
| Memory, 500 idle clients, one workspace each: MB | 118 | 136 | 148 | 141 |

The numbers above are the author's. The review ran the main cells again with the final
source, 3 rounds for the bursts and 2 for the rest (`results-bun/review`), and found the
same picture:

| Measurement, re-run in review | Go (C driver) | Go, plain SQL | Bun, one thread | Bun, 2 socket threads | Bun + checkpoints |
|---|---|---|---|---|---|
| Burst, default flags: writes/s | 1,902 (1,709–2,018) | 2,421 (2,324–2,450) | 5,724 (5,321–6,367) | 5,694 (5,298–5,972) | 8,589 (8,127–8,589) |
| Burst, group commit: writes/s | 4,553 (4,001–4,717) | 6,527 (6,382–6,732) | 8,780 (8,668–8,871) | 8,549 (8,229–9,017) | 11,124 (10,932–11,716) |
| Shared workspace, burst: writes/s | 771 (680–778) | 812 (730–820) | 1,701 (1,558–1,784) | 1,433 (1,418–1,451) | 1,602 (1,508–1,608) |
| 800 writes/s: p50 / p95 ms | 0.80 / 3.89 | | 0.40 / 2.17 | | 0.38 / 0.58 |
| 10,000 connections: p50 / p95 ms | 0.91 / 1.23 | | 0.54 / 0.81 | | 0.55 / 0.78 |
| … connect and load: s | 2.89 | | 1.62 | | 1.67 |
| … memory, idle: MB | 532 | | 243 | | 245 |

All 238 recorded runs (181 by the author, 57 in review) finished with no failed write, no
missing delivery and no delivery to a wrong client. After one more burst with the
checkpoint thread the database was opened: the integrity check passed, and it held 20,000
call records, 20,000 call markers and 20,000 message inserts in the log for the 20,000
calls.

**Where the difference comes from**

- **Not from weaker guarantees.** Both servers use WAL with `synchronous=NORMAL`, both
  write the call record and the log entry in the method's transaction, and the Bun
  method does the same reads and checks. After bursts the database was opened and every
  row was there.
- **Partly from PocketBase's record layer.** With `--raw-send --prepare` the Go server
  writes messages with plain SQL:

  | Burst, one workspace per user (3 rounds, `results-bun/one-thread`) | Go | Go, plain SQL | Bun, one thread |
  |---|---|---|---|
  | Default flags: writes/s | 2,007 | 2,490 | 6,276 |
  | Group commit: writes/s | 4,360 | 6,151 | 7,226 |
  | Shared workspace: writes/s | 703 | 752 | 1,559 |

  The review's re-run above agrees: with group commit and plain SQL, Go reaches about three
  quarters of Bun's rate; with default flags and in the shared workspace it stays at
  less than half.

- **The rest is around SQLite, not in it.** Section 5.6 found that only about 40% of the
  time the Go server holds its writer is SQLite at work. The Bun server calls SQLite
  directly with cached prepared statements, keeps everything on one thread with no
  hand-offs between a connection, the writer and the loop, and builds frames by joining
  strings. The Go side was not profiled again for this comparison.

So this is mostly a thin data layer against a framework, not JavaScript against Go. A Go
server written as thinly would probably close much of the gap. We have not built one.

**Do several cores help?**

- **Socket threads (`--workers N`): not on this machine.** Bun runs JavaScript on one
  thread but has worker threads with separate memory, and several can share one port.
  HTTP, logins, WebSocket framing, heartbeats and the first JSON parse were moved to
  them; methods and the sync loop stay on one thread. Sending then costs the engine's
  thread less (about 300 µs per write down to 87–160 µs in the shared burst), but the
  result does not improve, and the shared burst gets about 17% slower. The load generator
  on the same machine already uses about 2.4 of the 4 cores. With the clients on another
  machine this might look different. Not tested.
- **A checkpoint thread (`--checkpoint-thread`): yes, for write-heavy load.** SQLite
  copies its log into the database inside the commit that fills the log's 1,000th page,
  and the only thread waits for the disk. A second connection on its own thread does that
  copying instead: about 40% more burst writes, and p95 at 800 writes/s falls from 2.1 to
  0.7 ms. The cost is a log that may grow to about 70 MB under load instead of 4 MB.

Where the time of one write goes on Bun's engine thread, in microseconds, with group
commit: commit 44–48 (12–13 with the checkpoint thread), the method 26–28, engine
bookkeeping 8, reading the log 5–6, updating subscriptions 14–15, client requests 10–11,
sending 13–14.

**Costs and risks of the Bun version**

- **One thread for everything.** A slow method or query function stops every write and
  every delivery for all users until it returns. In Go a slow method holds the writer and
  a slow query the sync loop, but sockets and logins go on. Not measured.
- **Everything PocketBase gives us beyond the parts listed above would have to be built
  or done without.** Section 7 lists what we rely on.
- **It is young.** Written and tested in one day; no long run, no power-loss test.
- **Size.** The executable is 104 MB because it contains Bun; the Go server is 24 MB.
  Memory is lower with many connections (235 against 535 MB at 10,000) and a little
  higher with few (136 against 118 MB at 500).

**What to take from it**

1. The design does not depend on Go or on PocketBase. The protocol, the client and the
   tests carried over unchanged, and a second server was a few thousand lines.
2. Most of the Go server's cost per write is in the layers around SQLite. That is headroom
   for the Go server too (`BACKLOG.md` item 14, "A thin write path").
3. TypeScript on both sides removes the generator and gives stricter types than the Go
   structs can express.
4. Both servers are far beyond the load we expect, so this is not a decision to make on
   speed. It is PocketBase's features and Go's use of several cores against one language
   end to end and a thinner stack.

### 5.16 A thinner write path for the Go server (30 December)

Section 5.15 found the Bun server 2 to 3 times faster at writes and put most of that down
to a thinner layer around SQLite. This section asks how close the Go server gets while
staying on PocketBase. Short answer: with every option on and group commit it is level
with Bun on bursts in separate workspaces; without group commit, in one shared workspace
and in memory per connection Bun is still ahead.

**What changed** (flags and their defaults are in `server/README.md`)

| Change | Flag | Default |
|---|---|---|
| The C driver keeps prepared statements, PocketBase's own included | `--db-stmts 100` | on |
| The engine's own statements go straight to the SQLite driver and stay prepared | `--direct` | on |
| A savepoint per call in a group-commit batch: a failed call takes back only its own writes | with `--group-commit` | on (`--no-savepoints` turns it off) |
| A thin record API for hot methods: `Get`, `First`, `All`, `Insert`, `Update`, `Delete` on the method's context | used by the demo with `--thin` | off |
| Checkpoints of SQLite's log on their own connection, off the writer | `--checkpoint-thread` | off |
| Frames share one copy of a large list instead of three copies per connection | none | always |
| The loop waits until most of the last frames are sent | `--send-wait D` | off |
| A login no longer writes (PocketBase's login alert is off for the demo's users in new databases) | none | new databases |

Two things found on the way: the `--db-*` flags had never taken effect, because PocketBase
opens the database before the flags are parsed (fixed), and `--queue-calls` (several
waiting calls per connection) gave no measurable gain.

**The savepoint removes the "may run twice" rule in normal operation.** Before, one
failing call rolled back its whole batch and every call in it ran again alone. Now the
failed call is rolled back to its savepoint and the rest commit. A method runs a second
time only if the transaction itself breaks. PocketBase attaches after-commit hooks to the
transaction and not to a savepoint (backlog item 6), so the engine takes the failed call's
hooks out of PocketBase's list. That list is not exported: the engine reaches it with
`reflect` and `unsafe`, checks at start that it has the expected shape, and falls back to
the old behaviour if it does not. This has to be looked at again with every PocketBase
upgrade.

**The thin record API is where most of the gain is, and it is not a replacement for
`app.Save`.** It checks each value by the collection's field settings (type, required,
limits, pattern, allowed values, existing relations), fills in ids and autodate fields,
and the change log's triggers see its writes. It runs no PocketBase hooks and no custom
validators, so nothing that relies on them runs, PocketBase's own realtime API included.
It refuses what it cannot do properly: file, password, email, URL, editor and hidden
fields, inserts into auth collections, and deletes that would cascade. It is for hot
methods; `c.App` and the thin API can be used in one method.

**Steps added up** (burst of 20,000 writes by 32 writers, 500 users each in their own
workspace, C driver, medians of 3 rounds, writes/s)

| | No group commit | Group commit 32 |
|---|---|---|
| Before (commit `8675266`) | 1,326 | 2,692 |
| New defaults: statement cache and direct statements | 1,952 | 3,620 |
| + thin record API | 3,202 | 5,949 |
| + checkpoint thread (and, under group commit, `--queue-calls 16`) | 3,916 | 7,912 |
| + `--loop-delay 1ms` | 6,588 | 7,714 |
| Bun with its checkpoint thread | 6,996 | 8,573 |

`--loop-delay` buys throughput without group commit by making fewer, fuller frames, and
costs a millisecond on every delivery (p50 1.74 ms against 0.67 ms). It stays off.

**Against Bun** (medians of 3 rounds; "every option" is direct statements, thin API and
checkpoint thread, and `--queue-calls 16` in the group-commit rows)

| | Go before | Go, every option | Bun | Bun + checkpoint thread |
|---|---|---|---|---|
| Burst, no group commit, writes/s | 1,199 | 3,238 | 3,688 | 5,593 |
| Burst, group commit 32, writes/s | 2,883 | 9,579 | 6,727 | 9,581 |
| Server CPU per write, group commit, µs | 534 | 174 | 142 | 131 |
| One shared workspace, 500 clients, burst, writes/s | 489 | 674 | 1,408 | 1,574 |
| 800 writes/s, group commit: delivery p50 / p95, ms | 1.17 / 6.59 | 0.64 / 0.93 | 0.57 / 3.87 | 0.56 / 0.83 |
| 10,000 connections: delivery p50, ms | 1.41 | 0.84 | 0.73 | 0.75 |
| 10,000 connections: memory idle, MB | 536 | 564 | 243 | 250 |

- **Shared workspace:** Bun stays about twice as fast. Per frame both cost 7 to 8 µs, but
  Bun's single thread puts more writes into each frame.
- **Memory per connection** is not a write-path matter: goroutine stacks and buffers.
- **The matrix was measured on the build of midday,** before frames shared large lists and
  before `--send-wait`. The re-run below used the final build.

**Re-run by the reviewer** (final build, same machine, later the same day; 2 rounds for the
bursts in separate workspaces, 1 for the rest)

| | Go before | Go, new defaults | Go, every option | Bun | Bun + checkpoint thread |
|---|---|---|---|---|---|
| Burst, no group commit, writes/s | 1,518 | 2,037 | 4,236 | 5,204 | 7,076 |
| Burst, group commit 32, writes/s | 3,355 | 4,862 | 9,992 | 7,174 | 9,335 |
| One shared workspace, burst, writes/s | 640 | | 896 | 1,697 | |
| 10,000 connections: p50 ms; idle MB | | | 0.68; 519 | 0.60; 244 | |

Everything ran faster than in the morning, the ratios held: about 3 times the writes with
every option, level with Bun and its checkpoint thread under group commit, behind it
without.

**On a small machine** (1 CPU, 512 MB; the cases come from the stall test of section
5.17)

| | Before | After | Re-run: before | Re-run: after |
|---|---|---|---|---|
| 50 users open one list of 20,000 rows (3.4 MB): peak memory, MB | 462 | 104 | 471 | 103 |
| Same: times the server was killed for lack of memory | 1 in 9 events | 0 | 0 in 3 events | 0 |
| Same: longest delay of another user's write, ms | 399 | 61 | 268 | 68 |
| A login during a method that takes 1 s, ms | 1,009 | 22 | 1,011 | 33 |

Author's figures: medians of 9 events in 3 runs. Re-run: 3 events in 1 run.

**Checks**

- **Tests:** the Go suite passes on the C driver with default flags (direct statements
  on), with group commit, with every option on, and on the old statement path with group
  commit; on the pure-Go driver with default flags and with every option on. The race
  detector passes on the write-path tests. The 43 client protocol tests pass with default
  flags and with every option on.
- **Deliberate breaks:** 16 by the author and 5 by the reviewer, each caught by a test.
- **Review:** two problems found and fixed. The hooks of a call that had failed were
  dropped when a later call broke the transaction. And `--direct` could fall back to the
  old path without a word, so the default path was not what the tests ran; the server now
  checks at start and says so, and the tests run with direct statements on.
- **No run** had a missing or misdirected delivery.

**Not decided.** The author recommends turning on `--group-commit 32`,
`--checkpoint-thread` and `--send-wait 4ms` by default. They are still off: with the
checkpoint thread SQLite's log can grow to about 70 MB, and group commit by default
deserves a longer run first. Open items are in `BACKLOG.md` item 16.

Scripts and data: `bench/thin_run_matrix.sh`, `results-thin/` (`python3
results-thin/table.py final`, `steps`, `pacing`, `review`; the small-machine runs are in
`small/` and `review-small/` and print with `python3 results-real/table.py e1 <folder>`).

### 5.17 Real-life scenarios on small machines (30 December)

How do the two servers behave under what real apps do, on the machines a small project
rents: one or two CPUs and 256 MB to 2 GB of memory? Short answer: in the same memory the
Bun server carries about twice as many active users as the Go server, neither is safe at
256 MB once it is full, and the Go server keeps answering HTTP and new connections during
a slow method where Bun on one thread does not (section 5.18 is what Bun can do about
that).

**Method** (`pbsyncbench real`, described in `bench/README.md`)

- **The machine in the machine.** The server is confined to one or two CPUs and to a
  memory limit (a version 1 memory cgroup, which also counts page cache). The load
  generator runs on the other CPUs.
- **The app.** The help desk plus an ordered list with edits, deletes and bulk adds
  (`serve --bench-app` on both servers). 19,000 users in 1,900 workspaces, ten to a
  workspace, each with two queries open.
- **An active user** waits about 10 s, then sends a message, changes, adds or removes an
  item, opens a conversation with typing, changes page, or loses its connection for up to
  2 s. A step fits while 95% of deliveries arrive within 100 ms and nothing fails.
- **A canary** sends a small message every 100 ms and measures to its arrival at another
  client. Its longest delay is the stall as people see it.
- **Go server:** the C build of commit `8675266`, before the thinner write path of section
  5.16, with default flags unless a row says otherwise. Bun: default flags, one thread.
- Two rounds unless noted. "19,000+" means the data set ended before a limit was found.
  MB is the server's resident memory.

**Active users that fit**

| Memory | CPUs | Go | Bun |
|---|---|---|---|
| 256 MB | 1 | 4,000 | 8,000 |
| 256 MB | 2 | 4,000 | 8,000 |
| 512 MB | 1 | 6,000–7,000 | 13,000 |
| 512 MB | 2 | 9,000 | 13,000–14,500 |
| 1 GB | 1 | 7,000 | 19,000+ |
| 1 GB | 2 | 11,000 | 19,000+ |
| 2 GB | 1 | 7,000 (1 round) | 19,000+ (1 round) |
| 2 GB | 2 | 11,000 | 19,000+ |
| No limit, 4 CPUs shared with the load | | 13,000 (1 round) | 19,000+ (1 round) |

**Connected users who do nothing** (1 CPU)

| Memory | Go | Bun |
|---|---|---|
| 256 MB | 6,000 | 12,000+ and 19,000+ |
| 512 MB | 13,000+ and 15,000 | 19,000+ (1 round) |
| 1 GB | 19,000+ (1 round) | 19,000+ (1 round) |

**Steady writes per second** (500 users, 95% of deliveries within 50 ms)

| Machine | Go | Go, group commit | Bun | Bun, group commit |
|---|---|---|---|---|
| 256 MB, 1 CPU | 600 and 1,300 | 1,000 (1 round) | 3,000 | 3,000 (1 round) |
| 512 MB, 1 CPU | 1,000 | 1,000 and 1,300 | 3,000 | 3,000 and 4,000 |
| 512 MB, 2 CPUs | 800 and 1,300 | 2,000 | 3,000 and 4,000 | 3,500 and 4,000 |
| 2 GB, 2 CPUs | 800 and 1,300 | 2,000 | 2,500 and 3,000 | 3,500 and 5,000+ |

**What runs out, and what happens then**

- **Go at 256 MB: memory.** With 5,000 active or 7,000 idle users the process is killed,
  starts again in 0.1 s, the clients are back in 3 s and fill it again. It did not recover
  while the users stayed. With half the users gone it recovered in 20 to 44 s in three of
  four runs.
- **Go at 512 MB and 1 CPU: the CPU.** Delivery time passes 100 ms at 7,000 to 9,000
  users. With 2 CPUs memory comes first, at 11,000.
- **Go from 1 GB: the CPU.** Latency grows, nobody is dropped, and it is fine at once when
  half leave. More memory than 1 GB bought nothing.
- **Bun at 256 MB: memory, and the failure is worse.** At 9,000 active users on 1 CPU it
  did not die but stopped answering: 0 writes/s and about 2,000 disk faults per second,
  also with half the users gone. The kernel killed it after about 4 minutes in one round
  and 11.5 minutes in the other. Both servers hang this way at the limit: the kernel
  throws out the program's own pages and the database's and reads them back for every
  step.
- **Bun at 512 MB:** 95% of deliveries pass 100 ms at 14,500 to 16,000 on 1 CPU, with
  memory at the limit. From 1 GB no limit was found.
- **The second CPU** takes the Go server from 7,000 to 11,000 active users where memory
  allows, and from about 1,150 to 2,000 writes/s with group commit. Bun gains little: its
  one thread uses 0.45 to 0.76 of a core and the second CPU mostly collects garbage.
- **`GOMEMLIMIT` at 80% of the limit** is the most useful Go setting near a limit: one
  kill in two active runs at 256 MB against three and four without it, and 7,000 idle
  users without a kill (1 round).

**Footprint** (512 MB, 1 CPU, 2 rounds; without a limit it is within a few MB)

| | Executable | Start to first request | No users | 100 | 1,000 | 5,000 idle users | 60 s after all left |
|---|---|---|---|---|---|---|---|
| Go | 24.7 MB | 125 ms | 30 MB | 36 MB | 66 MB | 204 MB | 204 MB |
| Bun | 109.6 MB | 127 ms | 34 MB | 43 MB | 58 MB | 114 MB | 105 MB |

Memory per further idle user (1 round, between 1,000 and 3,000 users): a connection alone
23 KB on Go and 2 KB on Bun; with two queries open in a workspace shared by ten users,
35 KB and 13 KB; with two queries in a workspace of one's own, 86 KB and 78 KB. Data that
is not shared costs both the same.

**Slow things** (512 MB, 1 CPU, 3 rounds; longest stall of the canary, median and range, ms)

| Event | Go | Bun |
|---|---|---|
| A method that takes 1 s | 1,027 (1,018–1,036) | 1,012 (1,009–1,020) |
| 50 slow queries at once | 1,056 (1,046–1,111) | 1,015 (1,009–1,019) |
| 100 logins at once | 7,815 (5,363–8,154) | 315 (282–457) |
| One user opens a list of 20,000 rows | 239 (179–358) | 140 (0–208) |
| 50 users open it at once | 1,721 (514–3,231), then killed | 511 (360–605), peak 355 MB |
| A bulk insert of 5,000 rows | 684 (508–1,244) | 162 (0–227) |

- **A slow method or query stalls everybody's writes for its full length on both
  servers.** Meanwhile Go answers plain HTTP in 21 ms and a new connection in 70 ms; Bun on
  one thread answers neither for about a second.
- **The Go server was killed in all 7 runs** in which 50 users opened the large list at
  512 MB, on about every second burst.

**Causes found in the Go server**

1. **Killed on 50 large lists:** three full copies of the list per connection, about
   340 MB live for 50 times 3.4 MB. Fixed in section 5.16.
2. **Login stall:** PocketBase checks the password on the request's goroutine, so 100
   logins put 60 to 250 runnable goroutines on one CPU. Proven with a private build that
   checked one password at a time: the canary's worst delay fell from 2.9 and 3.6 s to
   0.39 and 0.13 s. Not fixed; a few lines in a login hook.
3. **A login waits for a slow method:** PocketBase records the origin of each login,
   which needs the single writer. Fixed for new databases in section 5.16.
4. **No recovery at the memory limit:** described above, both servers. Proposed and not
   tested: refuse new connections above about 85% of the limit.
5. **Memory per idle user:** goroutine stacks 42 MB and a 4 KB read buffer per socket
   20 MB at 5,000 users; the rest is mostly room the collector keeps.
6. **Latency on one CPU grows from about 0.7 cores:** a collection every 3.3 s takes 180
   to 240 ms. That this is the cause is the author's inference.

**Restart** (`kill -9` with everybody connected, 512 MB, 1 CPU, 2 rounds)

| | Go | Bun |
|---|---|---|
| 1,000 users: all back and current | 3.2 s | 2.8 s |
| 3,000 users: all back and current | 5.9 s | 4.1 s |
| 3,000 users: peak memory | 252 MB | 141 MB |

About 400 calls were on their way each time. No acknowledged write was lost and none was
applied twice, with and without group commit.

**A normal day and a soak** (300 users, 512 MB, 1 CPU)

| | Go | Bun |
|---|---|---|
| 10 minutes (2 rounds): delivery p95 | 2.5–2.6 ms | 1.4–1.6 ms |
| 10 minutes: CPU used | 0.06 cores | 0.04 cores |
| 10 minutes: memory, first to last minute | 53 to 81 MB | 66 to 109 MB |
| 20 minutes (1 round): delivery p95, first to last minute | 2.2 to 2.7 ms | 1.6 to 1.6 ms |
| 20 minutes: memory, first to last minute | 53 to 103 MB | 66 to 135 MB |

**Memory was still rising on both servers when the soak ended.** The data grows too
(about 38,000 call records after 20 minutes), so a leak is neither shown nor ruled out.
This needs a run of some hours.

**Correctness**

- No run that reached its checks had a delivery to the wrong client, a difference in the
  final comparison with a fresh load, or a lost or doubled acknowledged write.
- **Two Bun runs at 256 MB never reached their checks:** they hung at the limit until the
  timeout. Their logs are kept (`results-real/e3/*-cut-short.log`). A third ended while
  the server hung, with 85,635 deliveries outstanding.
- **Bun's write-rate runs missed 150 of about 31 million deliveries,** all of them the
  known tie: two messages of one conversation in the same millisecond, and the inbox shows
  only the last (section 7). The harness now reports these as `missing_not_owed`.
- **Failed calls** happened only in runs pushed past the memory limit.

**Limits of these numbers**

- Second rounds of the active and idle cells watched the limit for a shorter time.
- Version 1 memory cgroups do not count TCP buffers. Under version 2, which most hosts
  use, the user counts could be somewhat lower.
- Not run: more than 19,000 users; idle users with 2 CPUs; group commit in the idle, day
  and soak runs.
- The harness printed success for every run until late in the day (fixed). The author
  searched the logs and found the one failure this had hidden, listed above.

**Re-run by the reviewer** (1 CPU, 1 round, with the shorter look at the limit; "new Go"
is the server with the thinner write path of section 5.16, default flags)

| | Go | New Go | Bun |
|---|---|---|---|
| 256 MB: active users that fit | 4,000 | 4,000 | 8,000+ (not taken further) |
| 256 MB: CPU with 4,000 users, cores | 0.44 | 0.34 | |
| 512 MB: active users that fit | 7,000 | 7,000 | 13,000+ (not taken further) |
| 512 MB: delivery p95 with 7,000 users, ms | 91 | 45 | |
| 512 MB: CPU with 7,000 users, cores | 0.72 | 0.56 | |
| Memory with 5,000 idle users, MB | 196 | 193 | 114 |
| Restart with 1,000 users: all back and current, s | 3.7 | | 2.8 |

- **The user counts agree with the author's.**
- **The thinner write path does not raise them.** The Go server runs out of memory first
  at 256 MB, and sits at the limit at 512 MB (410 MB resident with 7,000 users). It uses
  about a fifth less CPU and halves the 95th percentile near the limit. What limits users
  on a small machine is memory per connection (cause 5), not the write path.
- **The hang at the memory limit is not confined to 256 MB.** With 9,000 users at 512 MB,
  2,000 past the limit, both Go servers stopped answering without dying: thousands of disk
  faults per second and next to no writes. The older one stayed that way for about three
  minutes, until the run ended, with half the users gone; 43,295 deliveries were
  outstanding at the end and a fresh load timed out. The new one was killed once near the
  end and served again. Neither lost or doubled an acknowledged write.
- At 256 MB both Go servers were killed at 5,000 users and were fine 4 to 5 s after half
  the users had left.

Open items are in `BACKLOG.md` item 17.

Scripts and data: `bench/real_run_matrix.sh`, `results-real/` (`python3
results-real/table.py grid`, `e1` to `e6`, `percost`, `cpu`, `checks`, `noise`; the
reviewer's runs with the folder `results-real/review` as a second argument).

### 5.18 Threads for the app's code, and actions, in the Bun server (30 December)

On one thread a slow method or query stops everything in the Bun server: sockets, logins,
deliveries (section 5.17). Go has goroutines for this. This section is what Bun can do
instead. Short answer: one reader thread removes every stall that comes from slow queries
and large first loads, for about 5 MB; a writer thread keeps HTTP, logins and new
connections alive during a slow method; and work that only waits belongs in an action,
which stalls nothing even on one thread. All three are off by default.

**What was built** (`server-bun/README.md`, "Threads for the app's code" and "Actions")

- **`--readers N`:** query functions and the first load of a tree run on N threads with
  read-only connections. A reader returns the log position of the snapshot it read. The
  engine uses the result in an iteration whose own snapshot is never older, replays the
  log between the two onto the state, and runs the query function again if the user's
  roles or a value it looked up changed in between.
- **`--writer-thread`:** methods run on a thread that holds the only write connection.
  Acks still come from the change log, in the frame with the call's effects. A writer that
  ends is replaced and its unanswered calls are sent again, once each by their call ids.
- **Actions:** `async` server functions for work that waits on something outside (a
  payment, an e-mail, a language model). An action runs outside any transaction and writes
  by calling methods; each step is stored, so a repeated action does not repeat a step that
  had committed. Clients call it like a method.
- **Threads load the app themselves,** because functions cannot cross threads. Module
  variables are therefore not shared between methods and queries.

**What other users see during a slow event** (1 CPU, 512 MB, medians of 6 events in 3
rounds, ms)

| Event | Measure | One thread | 1 reader | Writer thread | Both |
|---|---|---|---|---|---|
| A method that computes for 1 s | Longest delay of another write | 989 | 956 | 961 | 983 |
| | Plain HTTP | 997 | 997 | 11 | 11 |
| | Login | 1,000 | 1,001 | 12 | 12 |
| | A new client's first data | 1,002 | 1,003 | 14 | 14 |
| A query that computes for 200 ms | Longest delay of another write | 162 | 2.2 | 195 | 2.6 |
| | Login | 198 | 12 | 197 | 13 |
| | A new client's first data | 199 | 191 | 199 | 191 |
| 50 clients open a list of 20,000 rows | Longest delay of another write | 440 | 9.5 | 443 | 15 |
| | Login | 513 | 11 | 569 | 12 |
| | A new client's first data | 671 | 146 | 626 | 148 |
| | Peak memory, MB | 320 | 240 | 340 | 240 |
| An action that waits for 2 s | Longest delay of another write | 6.9 | 2.7 | 3.3 | 3.8 |

- **A slow method still holds up every other write,** exactly as in Go: SQLite has one
  writer. The writer thread limits the damage to writes.
- **With two readers** a new client's first data during the slow query takes 16 ms, not
  191: a query known to be slow leaves one reader to the others.
- **At 256 MB** the server with both threads went through every event without dying.

**What it costs**

| | One thread | 1 reader | 2 readers | Writer thread | Both |
|---|---|---|---|---|---|
| Memory without clients, MB | 36 | 41 | 45 | 41 | 45 |
| Memory with 1,000 idle clients, MB | 59 | 67 | 75 | 63 | 71 |
| Burst, group commit, writes/s | 5,700 | 5,756 | | 6,236 | 6,389 |
| Burst in one shared workspace, writes/s | 1,555 | 1,418 | | 1,283 | 1,293 |
| 800 writes/s: delivery p50, ms | 0.57 | 0.58 | | 0.77 | 0.76 |
| 800 writes/s: server CPU, s | 5.56 | 5.65 | | 7.47 | 7.14 |

A reader costs writes nothing measurable. The writer thread adds 0.2 ms to each write and
about 30% CPU, and is 17% slower where every write goes to 500 clients. On 1 CPU with
512 MB all four configurations kept up with 3,000 writes/s.

**Re-run by the reviewer** (1 CPU, 512 MB, 2 events in 1 round; old build = commit
`8675266`)

| | One thread | 1 reader | Both |
|---|---|---|---|
| Method of 1 s: login, ms | 1,019 | 1,008 | 18 |
| Query of 200 ms: longest delay of another write, ms | 202 | 4.5 | 3.6 |
| 50 clients open the large list: longest delay of another write, ms | 566 | 12 | 41 |
| Action waiting 2 s: longest delay of another write, ms | 5.3 | 2.9 | 3.0 |

| 2 rounds | Old build | New, one thread | New, both threads |
|---|---|---|---|
| Burst, group commit, writes/s | 5,980 and 6,441 | 5,682 and 6,790 | 6,503 and 6,572 |
| 800 writes/s: delivery p50, ms | 0.61 and 0.54 | 0.53 and 0.51 | 0.71 and 0.64 |
| 800 writes/s: server CPU, s | 5.88 and 5.12 | 5.05 and 4.90 | 6.78 and 6.19 |

The server with the threads off is not slower than before the change.

**Checks**

- **Tests:** the Bun suite (72 pass, 1 skipped for want of the React example's
  dependencies) passes on one thread; with 2 readers and the writer; with a reader, the
  writer, the checkpoint thread and group commit; and with a reader, the writer and 2
  socket threads. The type check is clean. The 43 client protocol tests pass against the
  executable with no flags, with a reader and the writer, with 2 readers, the writer,
  group commit and the checkpoint thread, and with 2 socket threads, a reader and the
  writer. The last combination had not been run by the author.
- **Deliberate breaks:** 14 by the author, 13 caught; the one not caught (the log replayed
  from before the reader's position) is harmless by design, because a batch may repeat
  what the state already has. 4 by the reviewer, all caught: roles and looked-up values
  not checked again, no catch-up of a load, a dead writer's calls forgotten, a repeated
  action beginning twice.
- **A real bug found by the differential test while building, and fixed:** a client that
  resumed on a reader got its acks before the changes it had missed.
- **No run** had a missing or misdirected delivery, a lost or doubled acknowledged write,
  or a difference from a fresh load.

**Limits**

- **No time limit.** A method that never returns stops all writes for good; nothing limits
  how long a query or an action runs, or how many actions run at once.
- **A query that runs again after a change of roles or of a looked-up value stays on the
  engine's thread,** because the client must not go on receiving data it may no longer
  see. A slow one stalls there. So do presence functions.
- **An action is not exactly once.** If the server ends in the middle, the client's call
  is sent again and the action runs again from its start; steps that had committed are not
  repeated, but what it did outside may happen twice. It has an id to pass on as an
  idempotency key.
- **A new subscription's first data may come after an ack** whose effects it includes.
- **Actions and these threads exist in the Bun server only.**

Recommended by the author: `--readers 1` on a small machine, and `--writer-thread` too
where methods can be slow and cannot be made fast or into actions. Open items are in
`BACKLOG.md` item 18.

Scripts and data: `bench/threads_run_matrix.sh`, `results-threads/` (`python3
results-threads/table.py stall memory cost rate checks`; the reviewer's runs with `--dir
results-threads/review`).

## 6. Conclusions

1. **The design works and is fast.** Server-defined queries, incremental maintenance and
   shared subscriptions give millisecond delivery at 10,000 users on a small machine.
2. **Per-client work was the baselines' problem, not SQLite or Go.** PocketBase's
   realtime does access checks and encoding per subscriber per event; Meteor holds a copy
   of the data per observer.
3. **The routing index is essential** for many distinct subscriptions.
4. **The write ceiling was our own serialized section.** Three changes took it from about
   1,000 to about 2,800 writes/s without changing the storage engine: group commit,
   prepared statements, and the C driver.
5. **SQLite stays.** Multi-writer engines do not fit a design whose change log needs
   commit order with no gaps, and none we measured was faster on our workload.
6. **Turso is not adopted.** It runs the prototype correctly and is modestly faster in
   single-writer mode, but it depends on a patched engine, has a planner limitation we
   had to work around, and its concurrent mode loses data for our sync loop. It remains a
   possible optional backend.
7. **Memory per connection halved** with three small changes, to about 50 KB.
8. **The design is not tied to Go or PocketBase.** A second server in TypeScript on Bun
   passed the same client tests and was 2 to 3 times faster at writes (section 5.15).
   Most of that comes from a thinner layer around SQLite. The Go server got the same
   treatment on 30 December (section 5.16) and is now level with Bun on bursts under group
   commit, and still behind it without group commit, in one shared workspace and in memory
   per connection. Whether to move is a question of PocketBase's features and Go's use of
   several cores against one language end to end. No decision taken.

9. **On a small machine memory per connection decides, then one CPU.** In the same
   memory the Bun server carried about twice the active users of the Go server (section
   5.17). The Go server's thinner write path lowered its CPU use and did not change that
   count. A second CPU helps Go and hardly helps Bun.
10. **Both servers fail badly at the memory limit.** They hang for minutes instead of
    dying or shedding load. Refusing connections before the limit, and a health check
    that restarts the server, are needed before either runs on a 256 MB machine.
11. **Slow app code is a design matter.** With one writer, a slow method holds up every
    other write on any engine. The answers are short methods, actions for work that
    waits, and reads off the main thread: goroutines in Go, optional reader and writer
    threads in Bun (section 5.18). A time limit on methods is still missing in both.

### Recommended configuration

SQLite with the C driver, group commit of up to 32 calls, prepared statements. On the test
machine: about 2,800 writes/s, 1.0 ms median delivery at 800 writes/s. Since 30 December
prepared statements are the default, and hot methods can use the thin record API (section
5.16). On a machine with a memory limit, set `GOMEMLIMIT` to about 80% of it (section
5.17).

### Rule this imposes on application code

Methods must be short transactions with no side effects outside the transaction. A slow
method holds the single writer for everyone. Since 30 December a failed call in a
group-commit batch is rolled back to its own savepoint, so a method runs a second time
only when the transaction itself breaks (section 5.16); the rule stays, because that can
still happen.

## 7. Limits, caveats and what is missing

### Caveats on the measurements

- One machine, load generator co-located, 2 to 5 repetitions per cell.
- Baselines were measured once, early; only the prototype rows were re-run on the final
  build.
- One test application. Other query shapes may behave differently.
- The Turso server rows use different read SQL from the SQLite rows (the planner
  workaround).

### Known limits of the prototype

- Writes that land in the same millisecond can order ambiguously: the timestamp ties and
  a random id breaks the tie.
- A crash in user code or in the engine no longer stops the server (section 5.12), but a
  crash in the engine's loop makes every client reload.
- The sync loop is one goroutine. The server used 1.2 to 1.6 of 4 cores at saturation;
  the writer saturates first, and the loop will be the next limit.
- Query conditions are only `=` and `!=` joined by AND. No counts, pagination, search or
  OR.
- Sign-up and profile changes have no built-in method, and the REST API they used to go
  through is closed.
- Presence has tests but no benchmark, and one lock covers all rooms.
- Prepared statements are the default since 30 December. Group commit, the checkpoint
  thread and the C driver are built and tested but not yet the defaults.
- At its memory limit either server can hang for minutes instead of dying (section 5.17).
  Nothing refuses connections before that point.
- 100 logins at once stall the Go server on one CPU for several seconds: PocketBase hashes
  passwords on the request's goroutine. Cause proven, fix not built.
- No time limit on a method, a query or an action. A method that never returns stops all
  writes.
- Memory was still rising after a 20-minute soak on both servers. Not explained.
- Single node. No failover.

### What PocketBase already gives us

Accounts (password, OAuth, email verification, password reset, one-time codes,
multi-factor), admin dashboard, schema and migrations, file storage, email, scheduled
jobs, HTTP rate limiting, logs and backups.

### What we still need to build, in order

1. **Typed client and view bindings.** Done on 29 December (section 5.14): queries,
   methods and presence declare their arguments as Go structs, the server generates the
   TypeScript types, and React hooks give data, pending and error state. Still to do:
   bindings for other view libraries, and the items in `BACKLOG.md` item 13.
2. **Auth glue.** Done on 28 December (section 5.12): the REST API is closed by default,
   sockets end with their login, and crashes in user code are contained. Token renewal
   was added with the login helper on 29 December. Still to do: a built-in current-user
   query; sign-up and profile changes as methods.
3. **Developer CLI.** One command for the dev loop; one for a single executable with the
   front end embedded.
4. **Mutations, actions and background jobs.** Mutations are short transactions; actions
   run outside the writer and may call external services; add a time budget on mutations.
   Actions exist in the Bun server since 30 December (section 5.18), not in the Go
   server. Time budgets and background jobs are not built in either.
5. **Query features.** Pagination, counts, more operators.
6. **Ephemeral messages.** Presence (who is here, typing) was added on 27 December.
   One-off broadcasts that are not state, such as a stream of cursor positions, are not
   built.

Not planned: scaling across several servers, and a package ecosystem of our own.

## 8. Where everything is

| Path | Contents |
|---|---|
| `PLAN.md` | Design, wire protocol, schema, benchmark definitions |
| `server/` | The engine (`server/sync`) and the demo app |
| `client/pbsync.js` | Dependency-free client and its tests |
| `client/react.js`, `client/auth.js` | React hooks and the login helper, with type declarations |
| `examples/react-helpdesk/` | The demo's screens as a React and TypeScript app |
| `server/testdata/demo.gen.ts` | The demo's generated types |
| `bench/` | Load harness, adapters for PocketBase and Meteor, run scripts |
| `baselines/` | The Meteor app and seed script |
| `writepath/` | Write-path investigation: timers, standalone engine tests, results |
| `turso-eval/` | Turso evaluation: scripts, modified server copy, results |
| `results/` | Baseline runs (PocketBase, Meteor, first prototype pass) |
| `results-final/` | Prototype on the final build: shared, one-workspace-per-user, 10,000 users |
| `results-sweep/`, `results-iso/`, `results-iso-sweep/`, `results-big/` | Earlier passes and rate sweeps |
| `results-driver/` | Pure-Go against C driver |
| `results-build/` | Old builds against new builds (27 December, different machine) |
| `results-fixes/` | Before and after the review fixes (28 December) |
| `results-typed/` | Before and after the typed API (29 December) |
| `server-bun/` | The server in TypeScript for Bun: engine, demo app, tests, its own README |
| `bench/bun_run_matrix.sh`, `results-bun/` | Go against Bun (29 December); `results-bun/table.py` prints the tables |
| `bench/real*.go`, `bench/real_run_matrix.sh`, `results-real/` | Real-life scenarios on small machines, both servers (30 December); `results-real/table.py` prints the tables |
| `bench/thin_run_matrix.sh`, `results-thin/` | The Go server's thinner write path against the server before it and Bun (30 December); `results-thin/table.py` prints the tables |
| `bench/threads_run_matrix.sh`, `results-threads/` | The Bun server with reader and writer threads against one thread (30 December); `results-threads/table.py` prints the tables |
| `RESULTS.md` | Shorter results summary |
| `BACKLOG.md` | Ideas deferred for later review, and suspected bugs found in the port branches |

Reproducing:

```bash
cd server && ./build.sh go ../bench/bin/pbsync-server && ./build.sh test
```

```bash
cd server && ./build.sh c ../bench/bin/pbsync-server-mattn && ./build.sh test-c
```

```bash
cd bench && go build -o bin/pbsyncbench . && ./final_run_matrix.sh
```

```bash
cd bench && ./bin/pbsyncbench summarize ../results-final/shared
```
