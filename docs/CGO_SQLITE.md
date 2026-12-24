# CGO SQLite driver vs pure-Go `modernc.org/sqlite`

Measured on this VM after adding an optional CGO build. The default binary is unchanged: `CGO_ENABLED=0` and `modernc.org/sqlite`. The CGO binary is `github.com/mattn/go-sqlite3` v1.14.55 behind `-tags cgo_sqlite,no_default_driver`.

Reproduce with `./bench/compare_sqlite_drivers.sh`. Raw trial JSON is in `bench/cgo-compare/`.

SQLite stays at `synchronous=NORMAL` on both builds. Sync was not turned off.

## What was compared

| | Pure-Go (default) | CGO |
| --- | --- | --- |
| Driver | `modernc.org/sqlite` v1.60.1 | `github.com/mattn/go-sqlite3` v1.14.55 |
| SQLite library | 3.53.4 | 3.55.0 |
| PocketBase | v0.40.6 | v0.40.6 |
| `instant.db` pragmas | WAL, synchronous=NORMAL, busy_timeout=5000, foreign_keys=ON | same |
| PocketBase `data.db` / `auxiliary.db` pragmas | busy_timeout=10000, WAL, journal_size_limit=200000000, synchronous=NORMAL, foreign_keys=ON, temp_store=MEMORY, cache_size=-32000 | same |
| Linkage | static, `CGO_ENABLED=0` | dynamic (`libc`), needs a C compiler |

PocketBase's default connector also sets modernc `_defensive=1`. `mattn/go-sqlite3` has no matching DSN flag, so the CGO connector applies every PRAGMA above and leaves defensive mode at the SQLite default.

`go test ./internal/...`, the CGO PocketBase pragma test, and `npm run e2e` passed on both builds.

## Hardware

| | |
| --- | --- |
| uname | Linux cursor 6.12.120+ #1 SMP PREEMPT_DYNAMIC Wed Dec 23 00:59:52 UTC 2026 x86_64 |
| CPU | Intel(R) Xeon(R) Processor |
| CPUs | 4 |
| MemTotal | 16387336 kB |
| Go | go1.27.3 |

## Build, size, cold start

Clean build uses a fresh `GOCACHE`. Incremental rebuild touches `cmd/instant-pb/main.go` and rebuilds with that cache warm. Both binaries use `-ldflags "-s -w"`.

Dedicated cold start is process spawn until `GET /_instant/health` returns 200, five trials, median. The bench harness records the same event with its own timer; those medians are in the runtime table.

| Measurement | Pure-Go | CGO |
| --- | --- | --- |
| Clean build | 23.6 s | 42.3 s |
| Incremental rebuild | 106 ms | 105 ms |
| Binary size | 25.9 MiB (27,181,216 bytes) | 23.6 MiB (24,753,368 bytes) |
| Cold start, 5 dedicated trials, median | 54.8 ms | 54.4 ms |
| Cold start, bench harness, median of 3 | 48.3 ms | 38.0 ms |

The dedicated cold-start loop polls with `curl`, so both builds land near 55 ms. The bench harness is the tighter timer: CGO reached health about 10 ms sooner.

## Runtime, median of 3 bench trials

Each trial is the existing `bench/main.go` suite against one `instant-pb` process: 200 sequential write-to-second-client samples, a 1,000-message burst, newest 120 of 5,000, and catch-up after 500 missed messages.

| Measurement | Pure-Go trials | Pure-Go median | CGO trials | CGO median |
| --- | --- | --- | --- | --- |
| Idle RSS | 27.4, 27.3, 27.6 MiB | 27.4 MiB | 26.8, 26.6, 26.7 MiB | 26.7 MiB |
| Write to second client, p50 | 1.470, 1.386, 1.386 ms | 1.386 ms | 1.161, 1.131, 1.156 ms | 1.156 ms |
| Write to second client, p95 | 2.156, 2.012, 2.019 ms | 2.019 ms | 1.702, 1.636, 1.767 ms | 1.702 ms |
| Burst ack throughput | 372.9, 374.1, 378.1 msg/s | 374.1 msg/s | 453.4, 450.7, 442.6 msg/s | 450.7 msg/s |
| Burst visible throughput | 372.3, 373.5, 377.5 msg/s | 373.5 msg/s | 452.7, 450.0, 441.9 msg/s | 450.0 msg/s |
| Initial load query, 120 of 5,000 | 25.186, 24.909, 25.304 ms | 25.186 ms | 21.448, 21.346, 21.255 ms | 21.346 ms |
| Reconnect catch-up query, 500 | 10.800, 10.494, 10.641 ms | 10.641 ms | 10.058, 9.414, 10.371 ms | 10.058 ms |

Trial-to-trial spread stayed small: burst ack ranged 373–378 msg/s on pure-Go and 443–453 msg/s on CGO.

A stock baseline on this VM, before the CGO integration, measured p50 1.383 ms, p95 1.952 ms, and burst ack 368.6 msg/s. The default driver after the integration is in the same band.

## Takeaway

On this Instant/PocketBase workload the CGO driver is consistently ahead of the default pure-Go driver: about 17% lower write-to-second-client p50, about 20% higher burst throughput, and about 15% faster initial-load queries. The CGO binary is also about 2.4 MiB smaller and uses slightly less idle RSS.

The cost is the build: a clean CGO compile took 42 s versus 24 s, the binary needs `libc`, and the CGO build requires a C compiler plus `-tags cgo_sqlite,no_default_driver`. Incremental rebuilds were the same (~105 ms). Dedicated cold start was a wash; the bench harness gave CGO a ~10 ms edge.

Keep `CGO_ENABLED=0` as the default. Use the CGO tags when the extra SQLite throughput is worth the C toolchain and the dynamically linked binary.

The two drivers do not ship the same SQLite version (3.53.4 vs 3.55.0), so the gap is the C driver and that library version together.
