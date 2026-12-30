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
connection. Then the 50 users share one copy. (Bun peaks at 336-371 MB. Read, not profiled: `sendFrames`
(`server-bun/src/pbsync/engine.ts:543`) makes equal frames once; frames are equal only when the clients used the same subscription id
and no ack is in them, as in this harness.)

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

- **capacity-bun-256m-1cpu rep 2 has no result file and its final checks did not run** (log kept beside the others:
  `capacity-bun-256m-1cpu-rep2-cut-short.log`). 8,000 users were fine; with 9,000 p95 was 1.3 s; from 17:48:58 the
  server answered nothing (0 writes/s, 2,000 disk faults/s), also after half of the users had left, until the
  kernel killed it at 18:00:30, 11.5 minutes later. The 15-minute timeout then ended the run. Round 1 did the same for
  about 4 minutes. `--smol` does not prevent it: round 1 killed soon and recovered, round 2 answered nothing from
  about 19:05 until the kill at 19:11:11 and the run was cut short at 590 s, checks not run (`capacity-bun-smol-256m-1cpu-rep2-cut-short.log`).
  2 CPUs: round 1 killed soon and recovered, round 2 slow (p95 126-202 ms), not dead.
- Go at 256 MB with GOMEMLIMIT=204MiB: 7,000 idle users without a kill (1 round; default: died there in both rounds and, in
  round 2, still looped with half the users); 5,000 active: p95 127 ms then one kill (round 1), p95 73 ms and no kill (round 2); default: crash loop in both.
- Until 18:50 UTC `real_run_matrix.sh` printed `exit=0` for every run, whatever happened (`$(date)` reset `$?`).
  Fixed; the run above is the only finished job it hid (looked for logs without a last line).

<!-- tables -->
## Tables measured so far (22:34 UTC; round 1 unless a range is given; `python3 results-real/table.py <name>` prints each)

### Grid: c

| memory |  | 1 CPU | 2 CPUs | 4 CPUs, shared with the load |
|---|---|---|---|---|
| 256 MB | idle users | **6,000 / 6,000** (238 (237–239) MB, 0.04 (0.03–0.04) cores); then: the server died |  |  |
| 256 MB | active users | **4,000 / 4,000** (228 (228–229) MB, 0.49 (0.45–0.53) cores); then: the server died | **4,000 / 4,000** (231 (230–232) MB, 0.64 (0.6–0.68) cores); then: the server died |  |
| 256 MB | writes/s | **600 / 1,300** (114 (91.8–136) MB, 0.87 (0.82–0.92) cores); then: p95 over 50 ms |  |  |
| 512 MB | idle users | **13,000+ / 15,000** (470 (454–485) MB, 0.13 (0.12–0.14) cores); then: the server died |  |  |
| 512 MB | active users | **7,000 / 6,000** (364 (326–402) MB, 0.7 (0.7–0.7) cores); then: p95 over 100 ms | **9,000 / 9,000** (485 (480–489) MB, 1.18 (1.13–1.23) cores); then: the server died |  |
| 512 MB | writes/s | **1,000 / 1,000** (121 (109–132) MB, 0.88 (0.85–0.9) cores); then: p95 over 50 ms | **1,300 / 800** (116 (79.6–152) MB, 1.18 (1.07–1.3) cores); then: p95 over 50 ms |  |
| 1024 MB | idle users | **19,000+** (618 MB, 0.1 cores) |  |  |
| 1024 MB | active users | **7,000 / 7,000** (373 (372–374) MB, 0.74 (0.69–0.8) cores); then: p95 over 100 ms | **11,000 / 11,000** (583 (577–590) MB, 1.32 (1.26–1.37) cores); then: p95 over 100 ms |  |
| 2048 MB | active users | **7,000** (373 MB, 0.75 cores); then: p95 over 100 ms | **11,000 / 11,000** (590 (582–598) MB, 1.32 (1.3–1.35) cores); then: p95 over 100 ms |  |
| 2048 MB | writes/s |  | **1,300 / 800** (114 (78.3–150) MB, 1.19 (1.09–1.29) cores); then: p95 over 50 ms |  |
| no limit | active users |  |  | **13,000** (708 MB, 1.79 cores); then: p95 over 100 ms |

### Grid: c-gc

| memory |  | 1 CPU | 2 CPUs | 4 CPUs, shared with the load |
|---|---|---|---|---|
| 256 MB | writes/s | **1,000** (104 MB, 0.81 cores); then: p95 over 50 ms |  |  |
| 512 MB | active users | **7,000** (379 MB, 0.75 cores); then: p95 over 100 ms |  |  |
| 512 MB | writes/s | **1,000 / 1,300** (129 (123–134) MB, 0.88 (0.85–0.91) cores); then: p95 over 50 ms | **2,000 / 2,000** (157 (156–158) MB, 1.38 (1.35–1.4) cores); then: p95 over 50 ms |  |
| 2048 MB | writes/s |  | **2,000 / 2,000** (156 (155–156) MB, 1.37 (1.3–1.45) cores); then: p95 over 50 ms |  |

### Grid: c-lim

| memory |  | 1 CPU | 2 CPUs | 4 CPUs, shared with the load |
|---|---|---|---|---|
| 256 MB | idle users | **7,000+** (238 MB, 0.06 cores) |  |  |
| 256 MB | active users | **4,000 / 5,000+** (234 (229–238) MB, 0.55 (0.46–0.65) cores); then: p95 over 100 ms |  |  |

### Grid: bun

| memory |  | 1 CPU | 2 CPUs | 4 CPUs, shared with the load |
|---|---|---|---|---|
| 256 MB | idle users | **12,000+ / 19,000+** (207 (190–223) MB, 0.01 cores) |  |  |
| 256 MB | active users | **8,000** (235 MB, 0.61 cores); then: 797 of 1000 users have no data after 45s | **8,000 / 8,000** (219 (213–225) MB, 0.63 (0.6–0.66) cores); then: p95 over 100 ms |  |
| 256 MB | writes/s | **3,000 / 3,000** (177 (173–182) MB, 0.74 (0.74–0.75) cores); then: p95 over 50 ms |  |  |
| 512 MB | idle users | **19,000+** (253 MB, 0 cores) |  |  |
| 512 MB | active users | **13,000 / 13,000** (404 (399–409) MB, 0.63 (0.62–0.63) cores); then: p95 over 100 ms | **13,000+ / 14,500** (406 (403–409) MB, 0.74 (0.69–0.8) cores); then: p95 over 100 ms |  |
| 512 MB | writes/s | **3,000 / 3,000** (195 (189–202) MB, 0.77 (0.77–0.78) cores); then: p95 over 50 ms | **4,000 / 3,000** (188 (184–193) MB, 0.78 (0.77–0.79) cores); then: p95 over 50 ms |  |
| 1024 MB | idle users | **19,000+** (246 MB, 0.01 cores) |  |  |
| 1024 MB | active users | **19,000+ / 19,000+** (597 (567–627) MB, 0.77 (0.76–0.79) cores) | **19,000+ / 19,000+** (608 (581–635) MB, 0.72 (0.71–0.74) cores) |  |
| 2048 MB | active users | **19,000+** (650 MB, 0.79 cores) | **19,000+ / 19,000+** (622 (552–693) MB, 0.74 (0.72–0.77) cores) |  |
| 2048 MB | writes/s |  | **3,000 / 2,500** (181 (180–182) MB, 0.76 (0.75–0.77) cores); then: p95 over 50 ms |  |
| no limit | active users |  |  | **19,000+** (599 MB, 0.82 cores) |

### Grid: bun-gc

| memory |  | 1 CPU | 2 CPUs | 4 CPUs, shared with the load |
|---|---|---|---|---|
| 256 MB | writes/s | **3,000** (182 MB, 0.73 cores); then: p95 over 50 ms |  |  |
| 512 MB | writes/s | **3,000 / 4,000** (182 (175–189) MB, 0.76 (0.74–0.78) cores); then: p95 over 50 ms | **4,000 / 3,500** (189 (186–192) MB, 0.78 (0.77–0.79) cores); then: falls behind (407 not sent: everything was being changed); p95 over 50 ms |  |
| 2048 MB | writes/s |  | **5,000+ / 3,500** (189 (188–190) MB, 0.8 (0.79–0.81) cores); then: p95 over 50 ms |  |

### Grid: bun-cp

| memory |  | 1 CPU | 2 CPUs | 4 CPUs, shared with the load |
|---|---|---|---|---|
| 512 MB | writes/s | **3,000** (174 MB, 0.89 cores); then: p95 over 50 ms | **4,000** (192 MB, 0.98 cores); then: p95 over 50 ms |  |

### Grid: bun-smol

| memory |  | 1 CPU | 2 CPUs | 4 CPUs, shared with the load |
|---|---|---|---|---|
| 256 MB | active users | **8,000** (216 MB, 0.55 cores); then: p95 over 100 ms |  |  |

### Grid: c-gogc

| memory |  | 1 CPU | 2 CPUs | 4 CPUs, shared with the load |
|---|---|---|---|---|
| 256 MB | active users | **4,000** (201 MB, 0.55 cores); then: p95 over 100 ms |  |  |

### Memory per user, KB

| server |  | queries open | rep | users | RSS | without file pages |
|---|---|---|---|---|---|---|
| bun | one user per workspace | 0 | 1 | 0 to 1,000 | 9.11 | 6.24 |
| bun | one user per workspace | 0 | 1 | 1,000 to 1,900 | 5.08 | 4.87 |
| bun | one user per workspace | 2 | 1 | 0 to 1,000 | 120 | 113 |
| bun | one user per workspace | 2 | 1 | 1,000 to 1,900 | 78.4 | 78.4 |
| bun | ten users per workspace | 0 | 1 | 0 to 1,000 | 6.31 | 3.38 |
| bun | ten users per workspace | 0 | 1 | 1,000 to 3,000 | 1.78 | 1.67 |
| bun | ten users per workspace | 1 | 1 | 0 to 1,000 | 19.6 | 15.7 |
| bun | ten users per workspace | 1 | 1 | 1,000 to 3,000 | 9.86 | 8.62 |
| bun | ten users per workspace | 2 | 1 | 0 to 1,000 | 24.5 | 18.4 |
| bun | ten users per workspace | 2 | 1 | 1,000 to 3,000 | 12.9 | 12.7 |
| c | one user per workspace | 0 | 1 | 0 to 1,000 | 27.8 | 27.4 |
| c | one user per workspace | 0 | 1 | 1,000 to 1,900 | 24.1 | 24.0 |
| c | one user per workspace | 2 | 1 | 0 to 1,000 | 117 | 117 |
| c | one user per workspace | 2 | 1 | 1,000 to 1,900 | 86.4 | 86.3 |
| c | ten users per workspace | 0 | 1 | 0 to 1,000 | 24.1 | 23.4 |
| c | ten users per workspace | 0 | 1 | 1,000 to 3,000 | 22.7 | 22.6 |
| c | ten users per workspace | 1 | 1 | 0 to 1,000 | 34.9 | 34.2 |
| c | ten users per workspace | 1 | 1 | 1,000 to 3,000 | 28.7 | 28.7 |
| c | ten users per workspace | 2 | 1 | 0 to 1,000 | 38.8 | 38.1 |
| c | ten users per workspace | 2 | 1 | 1,000 to 3,000 | 34.9 | 34.9 |

### E2: RSS in MB by connected idle users

| server | machine | n | start ms | 0 | 100 | 1,000 | 5,000 | 5 s after | 60 s after | cgroup at 5,000 | connect 4,000 s | cores idle at 5,000 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| c | 512 MB, 1 CPU | 2 | 125 (117–134) | 30.3 (30.2–30.4) | 35.5 (35.4–35.7) | 65.6 (65.4–65.8) | 204 (202–206) | 204 (202–206) | 204 (202–206) | 252 (250–255) | 8.02 (8.02–8.02) | 0.01 (0.01–0.01) |
| c | no limit, 4 CPUs | 2 | 105 (102–108) | 30.8 (30.8–30.8) | 37.6 (37.4–37.7) | 68.0 (67.2–68.9) | 198 (195–200) | 199 (198–200) | 199 (198–200) |  | 8 (8–8) | 0.01 (0.01–0.01) |
| bun | 512 MB, 1 CPU | 2 | 127 (112–143) | 34.2 (33.2–35.2) | 43.2 (43.2–43.2) | 58.2 (58.1–58.3) | 114 (114–115) | 108 (107–110) | 105 (104–105) | 152 (151–153) | 8 (8–8.01) | 0 (0–0.01) |
| bun | no limit, 4 CPUs | 2 | 115 (113–116) | 35.7 (35.6–35.8) | 43.8 (43.7–43.8) | 59.1 (59.0–59.2) | 115 (114–115) | 111 (111–111) | 105 (105–105) |  | 8 | 0 (0–0.01) |

### E4: kill -9 and start again

| users | server | n | up s | users back p50 s | all back s | calm s | MB sent | peak cores | CPU s | peak RSS MB | calls in flight | messages checked | acked but lost | twice | in flight: applied before the kill | applied after it, when sent again | never answered | died |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | c | 2 | 0.09 (0.09–0.1) | 1.16 (1.03–1.28) | 3.17 (2.97–3.37) | 3.19 (2.99–3.38) | 16.2 (15.8–16.5) | 0.7 (0.49–0.9) | 0.82 (0.63–1.02) | 115 (115–116) | 401 (399–403) | 3411 | 0 | 0 | 29 | 769 | 0 | 0 |
| 1000 | c-gc | 1 | 0.1 | 1.32 | 3.84 | 3.84 | 16.9 | 0.55 | 0.88 | 113 | 401 | 1735 | 0 | 0 | 17 | 381 | 0 | 0 |
| 1000 | bun | 2 | 0.05 (0.05–0.05) | 0.5 (0.5–0.51) | 2.76 (2.65–2.88) | 2.77 (2.65–2.89) | 16.6 (16.4–16.7) | 0.29 (0.14–0.43) | 0.36 (0.22–0.51) | 87.9 (84.7–91.2) | 390 (383–396) | 3345 | 0 | 0 | 151 | 626 | 0 | 0 |
| 1000 | bun-gc | 1 | 0.07 | 0.7 | 3.32 | 3.32 | 16.9 | 0.13 | 0.23 | 86.7 | 340 | 1713 | 0 | 0 | 0 | 338 | 0 | 0 |
| 3000 | c | 2 | 0.13 (0.13–0.14) | 3.2 (3.15–3.25) | 5.93 (5.91–5.96) | 5.94 (5.91–5.96) | 48.4 (48.1–48.8) | 1 (0.99–1) | 3.43 (3.33–3.53) | 252 (234–270) | 414 (407–422) | 7579 | 0 | 0 | 8 | 806 | 0 | 0 |
| 3000 | c-gc | 1 | 0.12 | 3.08 | 5.89 | 5.89 | 48.1 | 0.99 | 3.49 | 267 | 405 | 3777 | 0 | 0 | 0 | 400 | 0 | 0 |
| 3000 | bun | 2 | 0.12 (0.07–0.17) | 0.96 (0.77–1.14) | 4.07 (4.04–4.09) | 4.08 (4.06–4.11) | 48.0 (47.9–48.2) | 0.73 (0.66–0.8) | 1.37 (1.26–1.47) | 141 (132–150) | 396 (389–403) | 7331 | 0 | 0 | 113 | 668 | 0 | 0 |
| 3000 | bun-gc | 1 | 0.09 | 0.96 | 2.98 | 2.99 | 47.6 | 0.72 | 0.96 | 138 | 357 | 3509 | 0 | 0 | 32 | 324 | 0 | 0 |

### E5

| server | users | machine | rep | minutes | writes | delivery p50 / p95 / p99 / max ms | canary p50 / p99 / max | cores | RSS MB, first > last minute | largest WAL MB | _changes | _calls | open files | p95, first > last minute |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| c | 300 | 512 MB, 1 CPU | 1 | 10.1 | 13015 | 1.68 / 2.62 / 7.37 / 21.0 | 2.23 / 5.88 / 13.5 | 0.06 | 53.1 > 80.2 (peak 82.7) | 3.98 | 3,908 > 10,144 | 19,015 | 324 > 323 | 2.75 > 2.54 |
| c | 300 | 512 MB, 1 CPU | 2 | 10.0 | 13062 | 1.7 / 2.52 / 7.02 / 108 | 2.25 / 8.77 / 35.6 | 0.06 | 53.9 > 81.3 (peak 81.3) | 3.98 | 3,808 > 10,078 | 19,062 | 324 > 324 | 2.64 > 2.69 |
| bun | 300 | 512 MB, 1 CPU | 1 | 10.1 | 12923 | 1.03 / 1.58 / 7.66 / 16.5 | 1.66 / 6.52 / 16.3 | 0.04 | 66.4 > 112 (peak 115) | 3.97 | 3,872 > 10,226 | 18,923 | 314 > 310 | 1.72 > 1.49 |
| bun | 300 | 512 MB, 1 CPU | 2 | 10.0 | 13024 | 0.95 / 1.43 / 4.52 / 14.9 | 1.5 / 8.41 / 15.0 | 0.04 | 64.7 > 105 (peak 116) | 4.01 | 3,718 > 10,108 | 19,024 | 311 > 313 | 1.54 > 1.42 |

### E6

| server | users | machine | rep | minutes | writes | delivery p50 / p95 / p99 / max ms | canary p50 / p99 / max | cores | RSS MB, first > last minute | largest WAL MB | _changes | _calls | open files | p95, first > last minute |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| c | 300 | 512 MB, 1 CPU | 1 | 20.1 | 25738 | 1.64 / 2.52 / 8.08 / 59.8 | 2.23 / 7.14 / 49.1 | 0.06 | 53.1 > 103 (peak 106) | 4.25 | 3,808 > 10,102 | 37,738 | 324 > 323 | 2.2 > 2.72 |
| bun | 300 | 512 MB, 1 CPU | 1 | 20.0 | 25857 | 0.94 / 1.42 / 7.43 / 26.9 | 1.5 / 6.88 / 22.5 | 0.04 | 65.7 > 135 (peak 145) | 3.98 | 3,784 > 10,122 | 37,857 | 311 > 314 | 1.6 > 1.58 |

### Others used more than 0.15 cores on average

|  |  | run | rep | mean | max | steal |
|---|---|---|---|---|---|---|
| e3 | capacity | c-256m-1cpu | 1 | 0.39 | 3.454 | 0.002 |
| e3 | capacity | c-512m-2cpu | 1 | 0.168 | 20.006 | 0.019 |

E1: `table.py e1` (long). Correctness of every run: `table.py checks`.

## Jobs still to run, in order (`m` = `./real_run_matrix.sh` with SKIP=1 under the lock)

```

```

<!-- /tables -->

## Soak (20 minutes, 300 users, 512 MB, 1 CPU, 1 round each)

Latency does not drift (p95 of the first and last minute: Go 2.2 and 2.7 ms, Bun 1.6 and 1.6). Memory still grows at the end. RSS in MB, median
of each 2 minutes: Go 53 61 66 72 78 82 87 92 95 101 (103 at the end); Bun 66 78 89 97 105 109 119 127 134 137 (138). Neither levels off
clearly, and the cause was not looked for: the lists and inboxes grow with the 26,000 writes, but a leak is not excluded. A run of some hours is needed.

## State

All of the brief is measured; the final report has gone to the coordinator. Not run: idle users at 2 GB and with 2 CPUs, more than 19,000
users (the data set ends there), group commit in the idle, day and soak runs, group commit in most active cells, round 2 of 2 GB/1 CPU and of 4 cores.
