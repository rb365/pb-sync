# WIP: threads in the Bun server (branch wip-bun-threads)

Notes for whoever continues this. The main agent deletes this file on integration.

## State

- [x] code: A readers (`--readers N`), B writer thread (`--writer-thread`), C actions; README written
- [x] whole `bun test` passes (72 + 1 skipped) with: readers 2 + writer; readers 2; writer; readers 1 + writer + checkpoint + group commit 32 (last small change, `SMALL` in engine.ts, not yet run in all)
- [ ] socket threads combination, client protocol tests against the executable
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

First look, 1 round, 1 CPU 512 MB, one / readers / writer / both (canary max | HTTP | login | first data):
burn 1000: 990|994|1000|1001, 953|994|998|1002, 957|13|14|14, 960|10|10|14; slowlists 50: 962|423|1001|1006, 2.5|8|8|68, 943|319|999|1004, 6.5|10|10|41;
bigloads: 340|207|272|503, 7|10|10|317, 471|199|620|620, 11|11|11|368; sleepAction 2000: under 8 everywhere.
Idle RSS of the executable, tiny database: 46 MB one thread, about 4.5 MB more per thread.

Final runs: `cd bench && WORK=... LOCK=... PARTS="stall memory cost" ./threads_run_matrix.sh`, printed by `results-threads/table.py`.
The lock is shared with two other agents: about one run per 5 to 10 minutes.

## Deliberate breaks (tests/threads.test.ts and sync.test.ts, readers 1 + writer) so far

1 no catch-up S..P: 3 tests fail. 2 ack at once: 6. 3 resent action begins again: 4. 4 roles/lookups not checked again: 3.
