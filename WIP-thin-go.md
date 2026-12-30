# WIP: a thinner write path for the Go server (branch wip-thin-go)

Notes for whoever continues. Machine of 30 December (4 vCPU Xeon 2.10 GHz); compare only within it.

## State

- Written: savepoints per call (`sync/writer.go`), direct statements (`sync/direct.go`, `--direct`),
  thin record API (`sync/thin.go`, `--thin`), queued calls (`--queue-calls N`), checkpoints off the
  writer (`sync/checkpoint.go`, `--checkpoint-thread`), the C driver's own statement cache
  (`--db-stmts`, default 100), cheaper JSON and SQL text in the loop. Tests in `thin_test.go`.
- Tests (92 + package sync) pass on the C driver with default flags and with every option on.
- Next: the other test paths, time budget, benchmarks (`bench/thin_run_matrix.sh`), deliberate breaks,
  then the two small-machine items.

## Surprises

- The `--db-*` flags never did anything: PocketBase opens the database before cobra parses the flags.
  Fixed in `main.go` by parsing them first.
- mattn/go-sqlite3 v1.14.53 has a statement cache (`_stmt_cache_size` in the DSN), off by default. It
  also prepares PocketBase's own statements.
- `sql.Rows.Scan` cannot store NULL in a `*driver.Value`.

## First profile (1 run each, 20,000-write burst, 500 workspaces, C driver, unchanged server)

| µs per call | default | group commit 32 + prepare |
|---|---|---|
| in the transaction (checks, method, bookkeeping) | 424 | 213 |
| commit | 144 | 52 |
| after-commit hooks | 6 | 4 |
| loop, whole | 137 | 48 |
| writes/s | 1,511 | 3,489 |

First run of all steps together (1 run each, same cell): 4,094 writes/s and 8.1 s CPU without group
commit (`--direct --thin --checkpoint-thread`), 9,033 writes/s and 3.7 s CPU with
`--group-commit 32 --queue-calls 16` added.

Small machine items (written, not yet measured): frames refer to one copy of a large list's rows
(`frame.encode`, `message` in `sync/conn.go`); `AuthAlert` off for new databases (`schema.go`), so a
login writes nothing. Causes: see origin/wip-scenarios:WIP-scenarios.md, 1 and 3.

The benchmark matrix measures the build of commit 05bbabd plus `--direct` on by default.
Resume it with: `WORK=<scratch> LOCK=<machine.lock> REPS=... CELLS=... SYSTEMS=... bench/thin_run_matrix.sh`.

## Time per write, burst of 20,000 (1 run each with --timing, C driver, µs per call)

| | Go before | Go before, gc 32 + prepare | Go all steps | Go all steps, gc 32 | Bun | Bun gc 32 | Bun gc 32 + checkpoint thread |
|---|---|---|---|---|---|---|---|
| method | in "bookkeeping" | | 67 | 38 | 50 | 38 | 35 |
| call bookkeeping | 424 (with method) | 213 (with method) | 36 | 19 | 12 | 11 | 11 |
| commit | 144 | 52 | 68 | 24 | 131 | 64 | 18 |
| log read | 69 | 12 | 38 | 10 | 7 | 6 | 6 |
| apply | 63 | 34 | 28 | 19 | 23 | 19 | 17 |
| requests | <1 | <1 | <1 | <1 | 20 | 18 | 19 |
| send | 4 | 2 | 5 | 4 | 21 | 18 | 16 |
| writes/s | 1,511 | 3,489 | 4,094 | 9,033 | 3,878 | 6,162 | 8,430 |

(Go's loop runs beside its writer; everything in Bun is one thread. Go writes to sockets on a goroutine
per connection, which "send" does not contain.)

## Working on the shared machine

One sequential driver, at most two of our processes on the lock; a hold is one block (one cell, one
round, all systems) and stays under 10 minutes.

## Tests so far

All pass (95 tests on the C driver, 93 on the Go driver, plus package sync), on: default flags; group commit 16 +
prepare; and everything on. On the C driver also each of direct, thin, checkpoint thread and queued calls.
Breaks caught so far: no rollback to the savepoint, hooks left in PocketBase's list, broken
transaction not run again, slot not given back, log never written from the start again.

## Steps added up (burst without group commit, 3 rounds, median)

`python3 results-thin/table.py steps`: before 1,326 writes/s and 23.1 s CPU; prepared and direct 1,952
and 14.6; + thin 3,202 and 8.5; + checkpoint thread 3,916 and 8.4; + `--loop-delay 1ms` 6,588 and 5.4;
Bun with checkpoint thread 6,996 and 3.5.

## Loop pacing (all steps on, 2 rounds, median)

| | shared-s4 writes/s, CPU s | iso-s4 | iso-s4-gc | iso-s1-gc p50, p95 ms |
|---|---|---|---|---|
| none | 761, 4.5 | 3,434, 9.7 | 7,919, 4.1 | 0.67, 1.07 |
| --loop-delay 1ms | 820, 4.2 | 5,915, 6.0 | 7,696, 4.2 | 1.73, 2.38 |
| --send-wait 4ms | 894, 3.8 | 3,880, 8.9 | 8,564, 4.0 | 0.69, 1.08 |

A shared list is where Bun stays ahead (1,574): per frame both cost 7-8 µs, but Bun's single thread
puts more writes in each frame (152,834 frames for 2,000 writes; Go about 600,000, estimated from its iterations per second).

## Small machine, one CPU (round 1 of 3; the event 3 times a round)

50 users open the same 3.4 MB list at once: peak memory 482 -> 113 MB without a limit, 510 -> 120 MB at
512 MB; longest canary delay 504 -> 68 ms. A login during a 1 s method: 1,010 -> 12 ms.
`pbsyncbench real -kind go -exp slow -users 50 -cpus 0 -mem 512 -times 3 -events bigloads` (or `burn:1000`).
