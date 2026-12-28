# Turso evaluation

The evaluation behind the Turso sections of `../RESULTS.md` and `../TEAM-REPORT.md`:
the prototype server built on the patched Turso fork of PocketBase
(https://github.com/rb365/pocketbase-turso-benchmarks, commit `5ca326f`), against the
same server on SQLite.

## What is here and what is not

| In this folder | Contents |
|---|---|
| `server/` | A copy of `../server` as it was on 30 November. Its `go.mod` replaces PocketBase with `../repo`, and `go.mvcc.mod` with `../repo-mvcc`. |
| `repo-mvcc-tursodb.patch` | The one change made to a copy of the fork: a switch for concurrent (MVCC) mode. |
| `*.sh`, `*.py` | The run scripts. They contain absolute paths from the machine they ran on (`/home/user/pbsync`); adjust them. |
| `results/` | Raw results and summaries. |

Not in the repository: the clone of the fork (`repo/`), the patched copy (`repo-mvcc/`),
the Turso engine checkout, the built libraries and the binaries.

## Rebuilding the servers

1. Clone the fork into `turso-eval/repo` and build its patched Turso library with the
   fork's own `experiments/build.sh` (see the fork's `TURSO.md`).

2. Single-writer (WAL) server:

   ```bash
   cd turso-eval/server && go build -tags turso -o ../bin/pbsrv-fork-turso .
   ```

3. Concurrent-mode (MVCC) server. The fork opens every connection in WAL mode, so the
   server tests and benchmarks in concurrent mode need a patched copy of it. The patch
   adds an environment variable and changes nothing else:

   ```bash
   cp -r turso-eval/repo turso-eval/repo-mvcc
   ```

   ```bash
   cd turso-eval/repo-mvcc && patch -p2 < ../repo-mvcc-tursodb.patch
   ```

   ```bash
   cd turso-eval/server && go build -modfile=go.mvcc.mod -tags turso -o ../bin/pbsrv-fork-turso-mvcc .
   ```

4. Run either server with the patched library, as the fork's `experiments/with-turso.sh`
   does. `PB_TURSO_JOURNAL=mvcc` selects concurrent mode on the patched build; the driver
   refuses to open the database if the engine did not switch.

   ```bash
   TURSO_GO_LIBRARY_DIR=/path/to/dir/with/libturso_sync_sdk_kit.so TURSO_GO_USE_SYSTEM_LIBRARY=1 PB_TURSO_JOURNAL=mvcc bin/pbsrv-fork-turso-mvcc serve --dir ./pb_data --http 127.0.0.1:8090
   ```

Steps 2 to 4 were re-run on 28 December 2026 against commit `5ca326f`: the patch applies,
both servers build, seed, serve and accept a login. The benchmarks were not re-run then.

The Go tests on Turso run the same way from `turso-eval/server`, with the same environment
variables: `go test -tags turso ./...`, adding `-modfile=go.mvcc.mod` and
`PB_TURSO_JOURNAL=mvcc` for concurrent mode. Two of the tests were re-run in both modes
on 28 December to check these commands; the full runs of 30 November are in
`results/gotest-turso*.txt`.
