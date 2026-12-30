# Backlog: items to review later

Recorded on 27 December 2026, after reviewing the team's SQLite driver branch
(`cursor/cgo-sqlite-driver-5360`) and the seven port branches (`instant`, `zero`, `ddp`,
`replicache`, `electric`, `yjs`, `jazz`).

These are ideas we decided **not** to build yet. Each entry says what it is, why it is
deferred, and what would make it worth revisiting. Gains are estimates unless a
measurement is quoted.

The reason most are deferred: with group commit, prepared statements and the C driver the
prototype does about 2,800 writes per second on 4 vCPUs. With 10,000 connected users that
is every user writing once every 3.6 seconds, nonstop. More write throughput is not what
the framework lacks. The gaps that matter more are in `TEAM-REPORT.md` section 7: crash
recovery for user-written queries, the developer API and typed client, and auth glue.

## Engine work, deferred

### 1. Calls sent on one connection never share a group commit

- **What:** the connection reader runs each call and waits for it before reading the next
  message (`server/sync/conn.go`, the `"call"` case). Calls from different connections
  batch into one commit; calls pipelined on one connection do not.
- **Evidence:** the Replicache port applies a 1,000-mutation push in one transaction, and
  a second client had all of them within 105 ms (`replicache`: `docs/RESULTS.md`).
- **Why deferred:** a bulk write from one client is better written as one method that
  takes a list, which is also atomic. Batching here needs a cap on calls in flight per
  connection and care with ordering.
- **Revisit if:** an app sends many independent calls over one socket, such as an
  importer or a bot.

### 2. A method's reads run inside the single writer

- **What:** PocketBase's own REST create validates on its read pool and only then takes
  the write connection. Our methods run their reads inside the write transaction, about
  240 µs of the roughly 0.9 ms a call holds the writer (`TEAM-REPORT.md` section 5.6).
- **Evidence:** the Electric port's setup step did 5,000 plain PocketBase creates in
  1.59 s with 32 parallel writers on a similar 4-vCPU machine, about 3,100 per second
  (`electric`: `bench/results.json`, `historySeedMs`). Our default method path does about
  1,000. The difference also includes our call bookkeeping and the log triggers.
- **Why deferred:** reading before the transaction risks acting on a stale check, such as
  a role revoked between the check and the write. Throughput is already ample.
- **Revisit if:** a real workload is limited by the writer. First measure a plain
  PocketBase create on our own benchmark machine, which has not been done. Then consider
  an optional pre-read phase that re-checks inside the transaction whatever must hold at
  commit.

### 3. Exactly-once by a per-client counter instead of a row per call

- **What:** each call writes a row to `_calls`, and rows are deleted after 24 hours
  (`server/sync/loop.go`). A call retried later than that would run again. The Zero and
  Replicache ports keep one counter per client: a call's number must be the last one plus
  one. That has no time window, constant storage, and one UPDATE in place of a SELECT and
  an indexed INSERT.
- **Why deferred:** our client keeps unacknowledged calls in memory only, so the window
  matters only if a browser tab holds one for more than a day.
- **Revisit if:** we add an offline queue or persist pending calls. It would also cut
  part of the roughly 135 µs of bookkeeping per call.

### 4. What a retried failed call means

- **What:** we record a call's result only when it succeeds. If a call failed and the
  client retries it (because it never received the error), the method runs again and may
  succeed. Zero and Replicache record the failure, so a retry gets the same answer.
- **Action:** decide and document. Either is defensible. If failures are recorded,
  transient database errors must be excluded.

### 5. Resume that survives a restart or a long disconnect

- **What:** resume state is in memory: 256 frames per subscription, kept for 30 seconds
  after the last subscriber leaves (`Options.Ring`, `Options.Grace` in
  `server/sync/engine.go`). After a server restart or a longer absence, a client reloads
  its subscriptions in full.
- **Measured cost today:** about 10 KB per client in the one-workspace-per-user layout;
  10,000 clients loading at once took 4.8 s.
- **Why deferred:** today's behaviour is correct and cheap at these sizes.
- **Revisit if:** an app has large subscriptions, or deploys often with many clients.
- **Options, cheapest first:**
  1. Raise `Grace`. Costs memory per idle subscription; not measured.
  2. The client sends the ids and row hashes it holds, and the server replies with the
     differences. The server already keeps a hash per row.
  3. Rebuild the missed range from `_changes`, which holds old and new rows for the last
     10,000 entries.
- **How the ports do it:** Zero replays its change log over full tables on every sync,
  which is expensive. Replicache stores a view record per client in SQLite.

### 6. A savepoint per call inside a group-commit batch

**Done on 30 December** (`TEAM-REPORT.md` section 5.16): the engine takes a failed call's
after-commit hooks out of PocketBase's list itself. What that costs is in item 16. The
original note:

- **What:** today one failing call rolls back the whole batch and every call in it runs
  again alone. That is why methods may run twice. A savepoint per call would undo only
  the failed one (the Zero port does this per mutation).
- **Why not done:** PocketBase's after-success hooks attach to the transaction, not the
  savepoint, so a rolled-back call would still fire them (`server/sync/writer.go`).
- **Revisit if:** we add a class of methods that use raw SQL only and never call
  `app.Save`. The objection does not apply to those.

### 7. Larger group-commit batches

- **What:** the cap was tested at 32 only. Try 128 and 512, and check the latency of
  calls that wait behind a large batch.

### 8. A low-level pure-Go SQLite API for the sync loop's reads

- **What:** in the team's driver comparison, `zombiezen.com/go/sqlite` (the pure-Go
  engine without Go's `database/sql` layer) matched the C driver on the Instant port:
  +23% burst against +20% for the C driver. PocketBase cannot run on that API, but our
  sync loop's own read connection could.
- **Why deferred:** we chose the C driver.
- **Revisit if:** the build without a C toolchain needs to be faster.

### 9. Presence follow-ups

Presence was added on 27 December with tests but no benchmark. Known gaps:

- **One lock covers all rooms**, and each flush holds it while encoding. Fine at small
  scale; unmeasured with many busy rooms.
- **Presence functions run one at a time** on one read connection. A reconnect storm in
  which thousands of clients re-join at once has not been measured.
- **The send queue limit counts frames, not bytes.** A client that keeps joining a large
  room without reading can make the server hold many large snapshots. Subscription
  resets have the same weakness.
- **Several joins of one connection in the same room** each get their own frame per
  flush.
- **State only, no broadcasts.** A stream of events that is not state, such as cursor
  positions, would need a separate message type.
- **Access is re-checked when the user's roles change or a value read with
  `QueryCtx.Field` changes** (since 28 December), not for data read any other way.
- **The client keeps showing the old member list while disconnected**, until the snapshot
  that follows the re-join replaces it.

### 10. Client-supplied ids and arguments have no length cap

Subscription, call and presence ids and their arguments are bounded only by the 1 MiB
message limit, and the server keeps them for the life of the subscription or join. A
logged-in client could use that to hold memory. Cap ids at a few dozen bytes and
arguments at a few kilobytes.

### 11. Accounts without the REST record API

The engine closes PocketBase's REST record API (28 December), so signing up and editing
one's own profile no longer work over REST unless the auth collection is listed in
`Options.OpenREST`. A framework needs these out of the box: built-in methods for sign-up
and profile changes, and a built-in current-user query. The demo has no sign-up at all.

### 12. Left open by the review fixes (28 December)

- **Token renewal:** done on 29 December for apps that use `pbsync/auth`, which renews at
  half of the token's life. The no-build demo page (`server/web`) still does not renew.
- **A call that is unanswered when the socket ends with an `auth` error:** fixed on
  29 December; it is rejected with code `auth` (or `closed`).
- **Changing an auth collection's token secret** invalidates every token without
  changing a user row, so open sockets stay until their tokens expire.
- **A repeatable engine crash loops.** If one subscription crashes engine code (not user
  code) every time, each attempt resets the loop for everyone. There is a 100 ms pause
  and no quarantine of the offending query.
- **Error text from queries and methods reaches the client as written.** Only panic text
  is hidden. Decide which errors are safe to show.
- **Possible hang at shutdown:** a call queued for the group writer just as it stops can
  wait forever. Not seen in tests.
- **Origins are matched exactly,** so PocketBase patterns such as `https://*.example.com`
  match nothing on the socket.
- **Tracked lookups remember up to 10,000 changed values for resume.** Past that, a
  reconnecting client that uses a lookup reloads instead of resuming.
- **Not tested directly:** a panic in the heartbeat timer, in pruning, at connection
  start, or in the group writer outside a transaction. They use the same guard as the
  tested paths.

### 13. Left open by the typed API and the React hooks (29 December)

Server:

- **Shapes the generator cannot see.** Row types are found by running each query function
  over the possible role answers with placeholder arguments. A tree that depends on the
  value of a string or number argument, or on data read with `Field` or `QueryRow`, is
  not explored, and if another branch does return a tree there may be no warning. Such a
  query needs `.Shape(...)`, and nothing checks a declared shape against the trees
  returned at run time.
- **Query arguments are decoded on the sync loop** at each resolve. A message can be up to
  1 MiB, so a client can make the loop decode that much (see item 10). Not measured.
- **No string unions in arguments.** Go types cannot express them, so `setStatus` takes
  `status: string` and checks the value in code.
- **`time.Time`, `[]byte` and recursive types** are refused in argument structs.

Client and React:

- **Data is frozen but typed as mutable.** `data.sort()` compiles and throws. Typing rows
  and arrays as `readonly` would catch it at compile time.
- **A query that ended with an error is asked again only on a new mount,** for example
  after access is restored. The same holds for a presence that ended with `changed`.
- **Each component that calls `usePresence` joins on its own.** Two components in the
  same room are two members from one connection (see item 9).
- **A laptop that sleeps past the token's expiry** logs the user out; renewal cannot run
  while it sleeps.
- **The token is in `localStorage` by default,** readable by any script on the page. The
  storage is pluggable; an HttpOnly cookie would need server support.
- **The package is linked with `file:`,** not published, so apps need `resolve.dedupe`
  in Vite and `preserveSymlinks` in `tsconfig.json`.
- **Each frame still walks all rows of the queries it touched** to rebuild the result,
  now reusing unchanged objects. Not measured with large results.
- **Not tested:** the "no state update after unmount" guard (React 18 and later ignore
  such updates silently), and renewal on real token lifetimes (fake clock only).

Developer workflow:

- **No watch mode.** `serve --types` writes the types at start; a CLI that rebuilds the
  server on change and runs the front-end dev server next to it is still to build.
- **Sign-up, profile changes and a current-user query** are still missing (item 11); the
  login helper returns the user record from login and renewal only.

### 14. Left open by the Bun server (29 December)

`server-bun/` is a second implementation of the server, in TypeScript for Bun (section 5.15
of `TEAM-REPORT.md`). It is an experiment; these are the things to settle before it could
be more than that.

Architecture:

- **One thread runs everything.** A slow method or query function stops every write and
  every delivery, for all users, until it returns. The Go server would lose its writer or
  its sync loop, but not its sockets and logins. Measured on 30 December
  (`TEAM-REPORT.md` section 5.17), and answered with reader threads, a writer thread and
  actions, all optional (section 5.18, item 18). A time budget per method is still
  missing. Setting a password hashes on the engine's thread (about 50 ms, an estimate).
- **Socket threads (`--workers`) brought nothing on the test machine,** where the load
  generator takes the spare cores. Measure with the clients on another machine before
  judging them. `--workers` together with `--checkpoint-thread` has a 2-round pilot only.
- **The checkpoint thread is off by default.** It raised burst writes by about 40%, and the
  log may grow to about 70 MB under load instead of 4 MB. It has run in benchmarks and
  one test, not for long.

What PocketBase gave us and this server does not have:

- **Schema changes.** Tables are created when missing and never altered.
- The admin dashboard, the REST record API and its rules, OAuth, one-time passwords,
  email (verification, password reset), files, backups, scheduled jobs, settings, logs,
  rate limits, TLS, record hooks, cascading deletes.
- The Go server's `--mode=rerun`, and a types generator for clients outside the repository.

Smaller things:

- **Record ids come from `Math.random`.** PocketBase uses a secure source. Ids are not
  secrets in our model, but this should change before real use.
- **Rows written in the same millisecond sort by id,** which is random. Two calls sent one
  after the other by one client landed in one millisecond in a test, and the second sorted
  first. The Go server has the same rule and is slow enough that it shows less. A fix for
  both: order by the change log's sequence, or keep `created` strictly increasing.
- **`inbox`'s `status` argument** is `"open" | "closed"` here and any string in the
  Go-generated types; at run time this server refuses `""`, which the Go server accepts.
- **A client that imports the server's `Schema` type** makes its compiler read the
  server's sources, so it needs `@types/bun`.
- **The executable is 104 MB,** because it contains Bun; the Go server is 24 MB.
- **Not measured:** memory over a long run, recovery after power loss, and anything with
  the clients on another machine.

Suggested by the comparison, for the Go server:

- **A thin write path.** Go with `--raw-send --prepare` and group commit came within about
  25% of Bun's burst rate, so much of the Go server's cost per write is PocketBase's
  record layer and what surrounds SQLite, not SQLite and not the language. Item 2 above
  (reads off the writer) and a raw insert for hot methods are the cheaper way to most of
  this gain, if we stay on Go.
- **Savepoints in group commit.** The Bun server gives every call in a batch its own
  savepoint, so a failing call takes back only its own writes and no method runs twice.
  The Go server reruns the batch, which is why its methods must tolerate running twice.

### 15. First findings of the stall tests (30 December)

**Run again in full on 30 December:** `TEAM-REPORT.md` section 5.17 has the results and
item 17 what they leave open. What follows is the first round, kept for the record.

The bench app (`--bench-app` on both servers) and the stall test (`pbsyncbench real`, see
`bench/README.md`) are in the repository. The numbers below come from **one round on one
CPU with 512 MB, taken by the test's author and not re-run.** The container was replaced
before rounds two and three, the footprint, capacity, restart and soak tests, and the grid
of machine sizes were pushed; they have to be run again.

**Fixed.** A message over 1 MiB closed the connection, and the client sent the same call
again after every reconnect, with no wait, for ever: about 40 reconnects in 10 seconds,
the call never settled, and a small call made after it was never answered either. Now
both servers name their limit in the hello (`max`), the client does not send what is
larger (the call rejects with `too_large`, a query or room ends with that error), and the
wait before a reconnect starts at 250 ms again only after a connection has lasted 5 s.

**Left open by the fix.**

- **A proxy with a smaller limit** than the server's closes the connection all the same.
  The client then retries every 10 s at most, but the call still never settles. A call
  could be given up after a few connections that died right after it was sent.
- **The server still closes** a connection that sends too much; it cannot answer with an
  error, because the WebSocket libraries give up the message. Only a client that ignores
  `max` meets this.

**To confirm when the tests are run again** (Go / Bun on one thread). Two of these are
fixed in the Go server since (item 16): the login that waits for a slow method, and the
kill when 50 users open one large list.

- **A slow method or a slow query stalls everybody's writes for its full length on both
  servers** (burn 1 s: 1,019 / 1,011 ms). Go keeps plain HTTP (22 / 996 ms) and new
  connections with their first data (70 / 1,002 ms) alive meanwhile; Bun does not.
- **A login waits for a slow method in Go too** (1,005 ms): PocketBase records the origin of
  each login, which needs the single writer.
- **Go was killed for lack of memory at 512 MB** when 50 users opened the same list of
  20,000 rows at once, in 3 runs of 3. It makes a copy of the frame (3.4 MB) for each
  connection. Bun peaked at 354 MB and stalled for 0.4 s.
- **100 logins at once** stalled Go's one CPU for 6 s, Bun for 0.3 s. The author's
  explanation (100 password hashes share the one CPU in time slices; Bun hashes on a
  thread pool) is not proven.
- **A bulk insert of 5,000 rows** with 50 subscribers stalled Go for 0.5 s, Bun not at all.
- **At 256 MB, one pilot run each:** Go carried 4,000 active users and was killed at 5,000;
  after the restart it stayed at the limit and answered almost nothing for over 3 minutes.
  Bun carried 7,000, was killed at 8,000 and served again within seconds.

**Lost with the container, to be done again:** the thin write path for the Go server
(item 14) and the reader and writer threads for the Bun server (item 14, "one thread runs
everything"). Neither had been pushed. The thin write path was done again and is in
(item 16).

### 16. Left open by the thinner write path of the Go server (30 December)

`TEAM-REPORT.md` section 5.16 has what was built and measured.

- **Which options become defaults.** The author recommends `--group-commit 32`,
  `--checkpoint-thread` and `--send-wait 4ms`. All three are off. With the checkpoint
  thread SQLite's log can grow to about 70 MB. Group commit by default should first run
  for some hours under a mixed load, with failing calls in it.
- **The engine reaches into PocketBase.** To drop a failed call's after-commit hooks it
  edits the unexported `afterFuncs` list of PocketBase's transaction info with `reflect`
  and `unsafe` (`server/sync/writer.go`, `hookListKnown`). It checks the shape at start
  and falls back to replaying the batch. Check it at every PocketBase upgrade, or ask
  upstream for a way to scope after-commit hooks to a savepoint.
- **`--queue-calls` showed no gain** in any cell. Candidate for removal.
- **The thin record API is deliberately narrow:** no hooks, no file, password, email, URL,
  editor or hidden fields, no inserts into auth collections, no cascading deletes, and
  `Update` checks the given fields only. Decide whether it grows or stays a tool for hot
  methods.
- **Login alerts are off** for the demo's users in new databases, so that a login does not
  need the writer. An existing database keeps its setting, and a login there still waits
  for a slow method. A framework default needs a decision: PocketBase's alert e-mail on a
  login from a new place, or logins that never wait.
- **One shared workspace:** Bun still does about twice the writes (1,408 against 674).
  Fewer, fuller frames are the way; `--loop-delay 1ms` shows the effect and costs a
  millisecond on every delivery.
- **Memory per connection:** 10,000 idle connections cost the Go server 520 to 560 MB
  and Bun 243 MB. Goroutine stacks and buffers, not the write path.
- **Of the `--db-*` flags the C driver takes only `--db-stmts`.**
- **The comparison matrix was measured on the build of midday,** before frames shared
  large lists and before `--send-wait`. The reviewer's shorter re-run used the final
  build.

### 17. Left open by the real-life scenarios (30 December)

`TEAM-REPORT.md` section 5.17 has the method and the numbers. In order of how much they
matter for running on a small machine:

- **Both servers hang at the memory limit.** The kernel throws out the program's own
  pages and the database's and reads them back for every step: thousands of disk faults
  per second, no writes, for minutes, and the process is not killed because file pages
  can still be reclaimed. Seen at 256 MB on both servers and at 512 MB on Go. Proposed,
  not built: refuse new connections (HTTP 503) above about 85% of the cgroup's limit, on
  both servers; set `GOMEMLIMIT` from the cgroup's limit at start (measured by hand: one
  kill in two runs instead of three and four); document a health check that restarts.
- **Memory per idle connection in the Go server** is what limits its user count: 23 KB
  for the connection alone against 2 KB in Bun. At 5,000 users goroutine stacks take
  42 MB (two goroutines per connection) and the socket's 4 KB read buffer 20 MB
  (`server/sync/conn.go`, `ReadBufferSize: 4096`). Proposed, not tested: a 512-byte read
  buffer, and dropping a subscription's cached first load after some seconds without a
  new subscriber. The thinner write path did not change the user count (reviewer's
  re-run: 4,000 at 256 MB and 7,000 at 512 MB before and after).
- **100 logins at once stall the Go server for about 8 s on one CPU.** PocketBase checks
  the password on the request's goroutine (`apis/record_auth_with_password.go`, bcrypt
  cost 10, 80 ms). With one check at a time in a private build the canary's worst delay
  fell from 2.9 and 3.6 s to 0.39 and 0.13 s. To build, in the server's setup:

  ```go
  sem := make(chan struct{}, max(1, runtime.GOMAXPROCS(0)-1))
  app.OnRecordAuthWithPasswordRequest().BindFunc(func(e *core.RecordAuthWithPasswordRequestEvent) error {
      sem <- struct{}{}; defer func() { <-sem }()
      return e.Next()
  })
  ```

- **Memory still rising after 20 minutes** with 300 users on both servers (Go 53 to
  103 MB, Bun 66 to 135 MB). The data grows too: call records are kept for 24 hours. Run
  for some hours and compare with the growth of the tables before calling it a leak.
- **On one CPU the Go server's latency grows from about 0.7 cores:** a collection every
  3.3 s takes 180 to 240 ms. The author's inference from a trace, not proven. `GOGC=50`
  saved 27 MB at 256 MB and did not prevent the kill (1 run).
- **A bulk insert of 5,000 rows** stalls the Go server for 0.5 to 1.2 s and Bun for up to
  0.2 s.
- **Not run:** more than 19,000 users; idle users with 2 CPUs; group commit in the idle,
  day and soak runs and in all but one active-user cell; the thin record API, group
  commit and the checkpoint thread of item 16 in any of these cells; version 2 memory
  cgroups, which also count TCP buffers and are what most hosts use.
- **Second rounds were shorter** (`-quick`), and two first-round Go runs saw other work on
  the machine; their second rounds gave the same counts.
- **The same-millisecond tie** (item 14, "Rows written in the same millisecond") showed
  as 150 deliveries nobody was owed in about 31 million on Bun. The harness now reports
  them apart (`missing_not_owed`).

### 18. Left open by the threads and actions of the Bun server (30 December)

`TEAM-REPORT.md` section 5.18 has what was built and measured. `--readers`,
`--writer-thread` and actions are in the Bun server only, and off by default.

- **No time limit anywhere.** A method that never returns stops all writes for good, with
  or without the writer thread. Nothing limits how long a query or an action runs, or how
  many actions run at once. A budget per method, with the thread replaced when it is
  overrun, is the natural next step: the writer thread already survives its own death.
- **A query that runs again** after a change of roles or of a looked-up value stays on
  the engine's thread, and so do presence functions. A slow one stalls everything there.
- **Actions are at-least-once towards the outside.** After a restart in the middle the
  client's call is sent again and the action starts again; committed steps are not
  repeated, but the n-th step returns its stored result even if its arguments differ now.
  Background jobs (work no client waits for) and timers are not built.
- **Module variables are per thread.** What a method keeps in one is not seen by queries.
  The app has to be loadable from a second entry point (`src/thread.ts`).
- **A new subscription's first data may come after an ack** whose effects it includes.
  A client that resumes is protected (its acks wait); a new one is not, on purpose.
- **Defaults.** The author recommends `--readers 1` on a small machine. Not turned on: it
  has run for a day in tests and benchmarks.
- **The writer thread costs** 0.2 ms per write and about 30% CPU, and 17% of the burst
  rate in one shared workspace. Worth it only where methods can be slow.
- **Not measured:** these threads together with the socket threads (`--workers`) under
  load (the tests pass), more than 2 readers, and any of it for longer than a benchmark.
- **The same for the Go server:** actions, and a time budget on methods. Go does not need
  the threads.

## Features to build with the client bindings

### Pending rows by client-chosen id

The Electric and DDP demos let the client choose the new row's id, show the row as
pending, and drop the pending copy when that id arrives through the subscription. This
gives most of the feel of optimistic updates with no rollback logic. It needs methods
that accept a client-supplied id and a helper in the client or the React hook.

## Benchmark hygiene

- **The burst figures in `main`'s README are not comparable** with each other or with
  ours:

  | Port | Published burst | What it measured |
  |---|---|---|
  | yjs | 11,900/s | One raw insert of an opaque blob per message, no acknowledgement, one sender |
  | electric | 1,351/s | 32 parallel writers; the others use one connection |
  | replicache | 573/s | Mostly the client queueing; the server applied all 1,000 in one transaction |
  | ddp, instant, zero | 414–437/s | One connection, with a subscriber re-running its query on every write |

  To rank engines, run them through one harness and report writers, connections, what is
  counted (commits, acknowledgements or deliveries) and the `synchronous` setting.
- **Add a plain PocketBase create baseline** with 32 writers to our harness (see item 2).
- **Driver comparisons mix driver and library version.** `modernc.org/sqlite` v1.60.1
  carries SQLite 3.53.4 (per the team's notes); `mattn/go-sqlite3` v1.14.53 carries
  3.54.1.

## Suspected bugs in the port branches

Found by reading the code during the review. **None was reproduced.** They are recorded
here for the owners of those branches.

| Branch | Suspected problem | Where |
|---|---|---|
| yjs | Edits that only delete may be neither stored nor relayed: the store-and-relay gate compares state vectors, which deletes do not advance. No test covers deletes. | `internal/hub/serve.go:327-334` |
| yjs | If the insert fails, the update is still relayed and Hocuspocus clients are told it was saved. | `internal/hub/serve.go:335-357` |
| yjs | Permissions are checked only at join; `/api/yjs/storage` has no auth check. | `internal/acl/acl.go`, `main.go:92-103` |
| electric | The row write and the shape-log append are separate commits (documented). Two updates to one row can be logged in the reverse of their commit order, leaving clients on the older value. | `internal/electric/service.go:490-502` |
| electric | Every shape request, including each long-poll, opens a transaction on the write connection. | `internal/electric/http.go:181`, `service.go:215` |
| electric | An anonymous GET creates a persistent shape that then costs every write to that table; no expiry found. | `internal/electric/service.go:180-252` |
| zero | Writes from the PocketBase dashboard or REST API can be missed by clients: outside a transaction the hook allocates a version but never wakes the sync loop. | `internal/store/store.go:98-124` |
| zero | Fan-out writes each client's query set back to SQLite, so it competes with user writes for the single writer. Change tables are never pruned. | `internal/store/syncplan.go:221-248` |
| ddp | Hooks fire after commit on different goroutines, so two concurrent edits can be dispatched in reverse order. | `internal/chat/app.go:36-47`, `internal/ddp/server.go:92-107` |
| ddp | A client with a full buffer blocks delivery to everyone, under a global lock, for up to the 20-second write timeout. | `internal/ddp/session.go:113-121` |
| instant | Mutations resent after a reconnect are not deduplicated. The per-session outgoing queue has no cap. | `internal/realtime/realtime.go:549-564` |
| replicache | Pulls run in a transaction on the write connection even when nothing changed. A push landing between the first poke and the subscribe can go unnoticed until the next poke. | `internal/repsync/pull.go:40`, `internal/httpapi/routes.go:70-75` |
| jazz | No signature or permission checks on the server (documented). Deduplication trusts the position and never compares content. | `internal/cojson/content.go:79-90` |

## What the ports confirmed about our design

- **Capturing changes with PocketBase hooks** (ddp, zero, electric) misses raw SQL and
  dashboard writes and does not guarantee commit order. Our triggers and single log do.
- **Re-running the query per client on every change** (instant, zero) scales with clients
  times table size. The team's own profile of the Instant port shows 63–69% of CPU there.
- **Writing to the database during fan-out** (zero, replicache pulls) competes with user
  writes for the one writer.
- **None of the ports enforces read permissions**; yjs checks only when a client joins.
