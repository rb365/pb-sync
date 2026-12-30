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
