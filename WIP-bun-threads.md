# WIP: threads in the Bun server (branch wip-bun-threads)

Notes for whoever continues this. The main agent deletes this file on integration.

## State

- [x] code: A readers (`--readers N`), B writer thread (`--writer-thread`), C actions; README written
- [x] whole `bun test` passes (72 + 1 skipped) with: readers 2 + writer; readers 2; writer; readers 1 + writer + checkpoint + group commit 32 (last small change, `SMALL` in engine.ts, not yet run in all)
- [x] whole suite with 1 reader + writer + 2 socket threads: 71 of 72; the one failure was a threshold in a test (100 writes, got 100), lowered since
- [x] client protocol tests against the executable: 43 of 43 with no flags and with `--readers 1`; others queued
- [ ] deliberate breaks (list below)
- [ ] measurements: stall, normal cost, memory (`results-threads/`)
- [ ] `server-bun/README.md`

## Design

- Entry for app-running threads: `src/thread.ts` calls `runThread({name: app})` (`src/pbsync/thread.ts`);
  `startServer({appModule: {url, app: name}})`. Functions cannot cross threads, so each thread loads the app.
- `calls.ts`: `Caller`, the write side (transactions, savepoints, `_calls`, `_call` marker, prune), used by the
  engine's thread or by the writer thread. `writer.ts`: engine's side of the writer thread. Messages: `Batch` strings;
  engine -> writer: calls as the client's raw text; writer -> engine: a report after each commit {done: n, answers not in
  the log}. Success acks still come only from the `_call` marker in the log, so in the frame with the effects.
  Writer dies: unreported calls are sent again in order, one at a time (`_calls` makes that exactly-once); a call
  that kills the thread twice is answered with `internal`.
- `readers.ts`: pool. Two jobs: `resolve` (query function) and `load` (runFull), each one read transaction that also reads
  its log position S. Results are used inside an iteration of the loop, after it has read the log up to P; P >= S always,
  because the iteration's snapshot is taken after the reply came. (S, P] is replayed onto a load as one batch
  (`Subscription.caughtUp`); a `resolve` counts only if roles and looked-up values are the same at P, else it is asked again
  (3 times, then on the engine's thread). Queries run again after a role/lookup change: on the engine's thread.
  Resets go out in portions of 2 MB per iteration (`FIRST_DATA`); `keepReset` extends a cached reset meanwhile.
  Slow queries (moving average > 5 ms) go alone to a reader and leave one reader free if there are several.
- `actions.ts`: actions run on the engine's thread, async; steps are calls with ids `<action id>/<n>/<method>`; the result
  is stored by a call of its own; its marker brings the ack.
- Tests' apps are in `test/apps.ts` (threads must be able to load them); modes by `PBSYNC_READERS`, `PBSYNC_WRITER`,
  `PBSYNC_WORKERS`, `PBSYNC_CHECKPOINT`, `PBSYNC_GROUP_COMMIT`.

## Facts found by experiments (Bun 1.4.5)

- A worker that ends inside a write transaction (terminate, process.exit, throw) releases the SQLite lock.
  `terminate()` on a worker in `Bun.sleepSync` takes effect only when the sleep ends.
- postMessage: a 4 MB string in an object of strings and numbers takes 2 ms; with a typed array beside it 4 to 8 ms.

## Tables

All of them: `python3 results-threads/table.py` (stall, memory, cost, rate, checks); 3 rounds are planned, the column n or
runs says how many there are. The order of what is left: rounds 1 to 3 of stall 1 CPU (with both2), cost, stall 2 CPUs, memory, stall 4 cores and 256 MB
(`CONFIGS="one both"`), rate (1 CPU). The code is frozen since commit 092b608; the binary was built from it.

After round 1: with readers, slow queries and large loads stall nothing (canary 2 to 25 ms, was 60 to 1,000); with the writer, slow
methods leave HTTP, logins and first data under 30 ms (was the method's length), and the canary waits as before.
RSS with 1,000 users: one thread 60 MB, a reader +6, the second +8, the writer +3, both +11.
Workers with `smol: true` were tried (2 rounds): no less memory, left out. A reader's page cache is 8 MB instead of 32.

Final runs: `cd bench && WORK=... LOCK=... PARTS="stall memory cost" ./threads_run_matrix.sh`, printed by `results-threads/table.py`.
The lock is shared with two other agents: about one run per 5 to 10 minutes.

## Deliberate breaks (test/threads.test.ts and test/sync.test.ts, with 1 reader and the writer thread)

| broken | tests that fail |
|---|---|
| 1 no catch-up of a load from S to P | 3: "subscriptions that begin in a stream of writes" (readers, both), "a snapshot older than the loop's position" |
| 2 success acks sent at once, not with the log | 6: "the ack comes with the effects", "no ack comes before its effects", ... |
| 3 a resent action begins again | 4: "an action sent again while it runs does not begin twice" |
| 4 roles and looked-up values not checked again at P | 3: "access that ends, or a value that changes, while a reader is at work", ... |
| 5 S read outside the snapshot's transaction | 3 (stream of writes) |
| 6 a kept reset is not extended | none at first; the test was made stricter; now 1 ("large first data goes out in portions") |
| 7 the calls of a dead writer forgotten | 2 ("a writer that ends is replaced") |
| 8 the jobs of a dead reader forgotten | 1 |
| 9 answers for replaced subscriptions used | 1 ("... answered once") |
| 10 a call id is not looked up | 8 |
| 11 an action forgotten before its result is stored | none at first; test added (resent at every moment); now 5 |
| 12 the log replayed from before S | none: harmless by design, entries of a batch may repeat what the state has |
| 13 the loop's reset forgets the steps of actions | 1 |
| 14 a slow query may take every reader | 1 |

Found by the tests while building: a client that resumes on a reader got its acks before what it had missed
(diff.test.ts); its acks now wait (`sendAcks`).

## The machine lock

At most 2 processes per agent may be on the lock, from one sequential script, each hold under 10 minutes. A turn takes
about 10 minutes to come, so a hold should do a whole round: call threads_run_matrix.sh without LOCK, inside one flock.
