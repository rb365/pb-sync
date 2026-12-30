# WIP: real-life scenarios (notes for whoever continues; deleted at integration)

## Commands
Build as in bench/README.md. Then, from bench/:

    LOCK=<machine.lock> WORK=<scratch> CELLS=active PROFILES="256:0 512:0" SYSTEMS="c bun c-gc bun-gc" REPS="1 2" ./real_run_matrix.sh
    python3 results-real/table.py e3     # e1 e2 e4 e5 e6 checks

## Changes to the harness (this branch)
- Every sample has `other` and `steal`: cores used by neither the server nor the load
  generator; `machine` in the result has mean and maximum. A run with much of it does not count.
- `-subs 0|1|2`, `-sparse`: what a connection, a query and a workspace cost.
- After the limit: `held_back_s`, `halved_back_s` (until 97% of the users have data again; -1: never).
- `rate` ends with the first rate again (`after`): does it recover?
- waitLive looked at active users one after the other and so waited many seconds for users who
  were reconnecting on purpose; steps of `capacity` are shorter now.
- c-lim: GOMEMLIMIT is 80% of the cap (was 90%).

## Causes pinned down in the Go server (for whoever works on it)

**1. The copies when many users open one large list** (allocation profile of 2 single loads and
2 x 50 loads of a 3.37 MB list, 101 frames, 341 MB = one copy of all). Three full copies per connection:
- `server/sync/loop.go:627` `subReset`: string concatenation of the shared `s.reset` with the
  subscription's id, 341 MB. **Kept** in `frame.subs` of all connections until step 5 of
  `iterate` begins (line ~390), because step 3 answers all requests first.
- `server/sync/loop.go:615` `frame.encode`: `bytes.Join(f.subs)` copies it again (garbage at once)
  and `b.Write` copies it a third time into the Buffer (**kept** in the connection's `sendQueue`
  until its writer has sent it); 407 MB for the two.
So 50 x 3.37 MB x 2 = 340 MB are live at once, on top of the garbage. gctrace: 390 MB of heap before
and 211-227 MB after the last collection of the burst, goal 458-489 MB; the process peaks at 481-523 MB
without a limit. Hence the death at 512 MB. All of it runs on the loop: 0.35-0.5 s without deliveries.
*Proposed*: a frame as a list of slices (`[][]byte`: head, id, the shared `s.reset`, tail) that the
writer sends with `NextWriter`, or, when a frame holds one reset only, encode and send connection by
connection. Then the 50 users share one copy. (Bun also makes a copy for each connection when it sends,
and peaks at 336-361 MB; it sends one connection's frame before it makes the next. Not profiled.)

**2. 100 logins at once stall one CPU for seconds**: proven. PocketBase checks passwords on the
request's goroutine (`apis/record_auth_with_password.go:87` `ValidatePassword`, bcrypt cost 10, 80 ms
of CPU here). `GODEBUG=schedtrace=200` shows 60-250 runnable goroutines during the burst; each gets a
slice of 10 ms and a delivery needs several turns (reader, writer goroutine, loop, socket writer), each
at the end of the queue. With at most one check at a time (a private build, below) the canary's
worst delay fell from 2.9 and 3.6 s to 0.39 and 0.13 s; the last login came after the same 8.1-8.5 s, the
median login after 4.2-4.5 s, not 8.1-8.2 s. *Proposed fix*, in the server's `setup`, a few lines:

    sem := make(chan struct{}, max(1, runtime.GOMAXPROCS(0)-1))
    app.OnRecordAuthWithPasswordRequest().BindFunc(func(e *core.RecordAuthWithPasswordRequestEvent) error {
        sem <- struct{}{}; defer func() { <-sem }()   // or give up with 429 when the request has ended
        return e.Next()
    })

(e.Next also waits for the writer, cause 3: with that not fixed, a slow method holds up the semaphore.)

**3. A login waits for a slow method**: proven. `apis/record_helpers.go:122` calls `authAlert`
(line 589), which ends with `e.App.Save(currentOrigin)` (line 666): a write through PocketBase's single
write connection (`core/base.go:1273`), held by the method's transaction. With
`collection.AuthAlert.Enabled = false` a login during `burn:1000` took 35 and 16 ms, not 1,007 and
1,012 ms. *Proposed*: turn AuthAlert off in `ensureSchema` (the framework sends no such mail), which
also saves a write per login.

**4. Out of memory at 256 MB without recovery**: a livelock at the limit, not a slow restart. The
process starts again in 0.12 s; 5,000 clients are back in 3 s, and bring it to the limit again. From
then on RSS is 247 MB of which 245 MB are anonymous: the kernel has thrown out the program's own
code (24 MB executable) and every page of the database, and reads them again for every step: 6,000-9,000
major faults/s, CPU 0.4-0.5 (the rest is waiting for the disk), 0 writes/s, health check > 1 s. The
kernel does not kill the process because it can still reclaim file pages. It lasts until
an allocation finally fails (40-70 s), and then begins again. **Bun does the same at its own limit** (9,000 users
at 256 MB; 7,000 faults/s, no recovery with half the users either). *Proposed*: refuse new
connections (HTTP 503) above about 85% of the cgroup's limit, on both servers; GOMEMLIMIT for Go
(being measured).

**5. Where Go's memory goes per idle user** (5,000 users, 10,000 subscriptions on 1,000 shared
trees; profile after a collection, no limit, 1 run): 200 MB RSS. Goroutine stacks 42 MB (two
goroutines per connection, 8.4 KB per user); live heap 63 MB, 12.6 KB per user, of which the socket's
read buffer is 4 KB (`server/sync/conn.go:102` `ReadBufferSize: 4096`, 19.5 MB in all, 40% of the profile), and the cached
first load of each tree about 5 KB (`sub.reset`, `loop.go:30`, a Buffer with its spare capacity). The rest is heap
kept for the collector (GOGC=100: it lets the heap double), and about 30 MB that the empty process has. *Proposed*:
`ReadBufferSize: 512`, and drop `sub.reset` after some seconds without a new subscriber.

**6. Why Go's p95 grows from 0.7 cores on** (7,000 active users, 1 CPU, no limit): a collection every
3.3 s that takes 180-240 ms of wall time on the one CPU, a quarter to half of which goes to marking (gctrace). Deliveries
in those stretches wait. (Inference from the trace; the second CPU, which marks beside them, halves p95.) CPU profile: 28% the
loop, 23% method transactions (most of it PocketBase's record layer), 13% socket writes.

## Correctness findings
- `rate-bun-gc-512m-1cpu-rep1`: 20 of 1.9 million deliveries missing, 2 messages to 10 inboxes each. **Not a
  fault of the server**: an inbox shows a conversation's last message by (created, id); a message
  that gets the same millisecond as the one before it and a smaller id is never the last
  (BACKLOG item 14 has the ordering rule). The harness now looks in the database for such a twin and reports
  `missing_not_owed`. Three repeats at 3,000-3,500 writes/s (`results-real/ties/`): 30, 30 and 80 missing,
  all 140 explained this way.
- `capacity-bun-256m-1cpu-rep1`: 85,635 missing. The run ended while the server was at its memory limit
  and answered nothing (cause 4), with everything sent in the last minutes still on its way. The
  40 users compared were equal to a fresh load.

## Plan
Jobs are lines of a scratch file run by several workers, each line under one hold of the lock; `ls results-real/*`
shows what is done (SKIP=1 leaves those out). Order: grid round 1, foot, E1 rounds 2 and 3 (cell `all`), restart, day,
soak; then round 2 of the grid with QUICK=1.
