# pbsync

A realtime sync engine built on PocketBase (Go + SQLite), in one executable.

Unlike the other branches of this repository, this is not a port of an existing sync
engine. It is a new design:

- **Reads** are named queries defined on the server in Go. A query returns a nested tree
  (for example conversations, their latest message, its author) and checks roles in code.
- **Writes** are methods: Go functions that run in a transaction.
- **The client** keeps one store per subscribed query and receives row-level deltas.
- **No optimistic updates.** Acks arrive in the same frame as the write's effects.

## Where to read

| File | Contents |
|---|---|
| [`TEAM-REPORT.md`](TEAM-REPORT.md) | Design, architecture, every test with its results, conclusions, open work |
| [`RESULTS.md`](RESULTS.md) | Shorter results summary |
| [`PLAN.md`](PLAN.md) | Design, wire protocol, schema, benchmark definitions |
| [`BACKLOG.md`](BACKLOG.md) | Ideas deferred for later review, and suspected bugs found in the port branches |

## Headline numbers

One 4-vCPU virtual machine, load generator on the same machine.

| | |
|---|---|
| Delivery latency, 10,000 connected users | 1.4 ms median |
| Write throughput | about 1,000 writes/s by default; about 2,800 with group commit, prepared statements and the C SQLite driver |
| Memory, 10,000 connected users | about 516 MB |

## Run the demo

Needs Go 1.27 (an older Go downloads it automatically when `GOTOOLCHAIN=auto`, the default).

```bash
cd server && ./build.sh go
```

```bash
./pbsync-server seed --dir ./pb_data --agents 10 --conversations 20 --messages 20
```

```bash
./pbsync-server serve --dir ./pb_data --http 127.0.0.1:8090
```

Open http://127.0.0.1:8090/ in two browser windows and log in as
`agent0001@bench.test` and `agent0002@bench.test`, password `benchpass123`. The
credentials are seed data for local use only.

Faster configuration, on the C SQLite driver (needs gcc and a static C library, which
`libc6-dev` provides on Debian and Ubuntu):

```bash
cd server && ./build.sh c && ./pbsync-server serve --dir ./pb_data --http 127.0.0.1:8090 --group-commit 32 --prepare
```

Both builds produce one statically linked executable. `build.sh` explains what the C
build sets and why; a plain `go build -tags mattn` is refused on purpose.

With `--group-commit`, a method can run twice, so methods must have no side effects
outside their transaction.

## Tests

```bash
cd server && ./build.sh test
```

```bash
cd server && ./build.sh test-c
```

```bash
node --test client/test/
```

The client tests build and start a real server. `demo.e2e.mjs` also needs Playwright.

## Benchmarks

```bash
cd bench && go build -o bin/pbsyncbench . && ./final_run_matrix.sh
```

```bash
cd bench && ./bin/pbsyncbench summarize ../results-final/shared
```

The run scripts expect the server at `bench/bin/pbsync-server`
(`cd server && ./build.sh go ../bench/bin/pbsync-server`).

## Layout

| Path | Contents |
|---|---|
| `server/` | The engine (`server/sync`) and the demo app |
| `client/` | Dependency-free JavaScript client and its tests |
| `bench/` | Load harness, adapters for PocketBase and Meteor, run scripts |
| `baselines/` | The Meteor app and seed script used for comparison |
| `writepath/` | Write-path investigation and standalone engine tests |
| `turso-eval/` | Evaluation on a patched Turso build |
| `results*/` | Raw benchmark output |

Binaries, third-party checkouts and run-time data are not in the repository.
