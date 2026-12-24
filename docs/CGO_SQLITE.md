# SQLite driver comparison

Measured on this VM after adding optional driver builds. The default binary is unchanged: `CGO_ENABLED=0` and `modernc.org/sqlite`. The other four builds are opt-in.

Reproduce the runtime suite with `./bench/compare_sqlite_drivers.sh`. Reproduce the profiles with `./bench/profile_sqlite_drivers.sh`. Raw trial JSON is in `bench/cgo-compare/`. Profile tops and `.prof` files are in `bench/cgo-compare/profiles/`.

SQLite stays at `synchronous=NORMAL` on every build. Sync was not turned off.

## What was compared

| | modernc | mattn | ncruces | tailscale | zombiezen |
| --- | --- | --- | --- | --- | --- |
| Module | `modernc.org/sqlite` v1.60.1 | `github.com/mattn/go-sqlite3` v1.14.55 | `github.com/ncruces/go-sqlite3` v0.39.0 | `github.com/tailscale/sqlite` | `zombiezen.com/go/sqlite` v1.4.2 |
| Engine | pure-Go SQLite | C SQLite via CGO | SQLite Wasm translated to Go | C SQLite via CGO | low-level API on modernc |
| SQLite library | 3.53.4 | 3.55.0 | 3.55.0 | 3.53.4 | 3.53.4 |
| `database/sql` | yes, driver `sqlite` | yes, driver `sqlite3` | yes, driver `sqlite3` | yes, driver `sqlite3` | no |
| PocketBase DBs | modernc | mattn | ncruces | tailscale | modernc |
| `instant.db` | modernc | mattn | ncruces | tailscale | zombiezen |
| Build | default, `CGO_ENABLED=0` | `-tags cgo_sqlite,no_default_driver`, CGO on | `-tags ncruces_sqlite,no_default_driver`, CGO off | `-tags tailscale_sqlite,no_default_driver`, CGO on | `-tags zombiezen_sqlite`, CGO off |
| Linkage | static | dynamic (`libc`) | static | dynamic (`libc`) | static |

`instant.db` pragmas on every build: WAL, `synchronous=NORMAL`, `busy_timeout=5000`, `foreign_keys=ON`.

PocketBase `data.db` / `auxiliary.db` pragmas: `busy_timeout=10000`, WAL, `journal_size_limit=200000000`, `synchronous=NORMAL`, `foreign_keys=ON`, `temp_store=MEMORY`, `cache_size=-32000`.

PocketBase's default connector also sets modernc `_defensive=1`. ncruces sets `SQLITE_DBCONFIG_DEFENSIVE` on each new connection. mattn and tailscale have no public defensive wrapper, so those connectors apply every PRAGMA above and leave defensive mode at the SQLite default.

ncruces v0.39.0 no longer uses wazero. It translates a Wasm build of SQLite to Go with wasm2go. The driver still defaults transactions to `_txlock=immediate`; the other `database/sql` drivers keep Go's deferred default.

zombiezen is not a drop-in `database/sql` driver. The tagged build opens `instant.db` with `sqlite.OpenConn` and runs the existing store SQL through a small Conn/Stmt adapter (`PrepareTransient`, bind, step, scan). PocketBase keeps `modernc.org/sqlite` for its own files. That split is why the zombiezen row is a store-path comparison, not a full-process driver swap.

tailscale/sqlite prepares one statement at a time and rejects trailing SQL. PocketBase migrations send multi-statement scripts, so the tailscale connector splits those scripts before Exec. The store does the same for `schemaSQL`. Without that split, PocketBase failed on `1640988000_aux_init.go` with `SQLITE_MISUSE: query has trailing text`.

`go test ./internal/...`, the replacement-driver PocketBase pragma test, and `npm run e2e` passed on every build.

## Hardware

| | |
| --- | --- |
| uname | Linux cursor 6.12.120+ #1 SMP PREEMPT_DYNAMIC Wed Dec 23 00:59:52 UTC 2026 x86_64 |
| CPU | Intel(R) Xeon(R) Processor |
| CPUs | 4 |
| MemTotal | 16387336 kB |
| Go | go1.27.3 |

## Build, size, cold start

Clean build uses a fresh `GOCACHE`. Incremental rebuild touches `cmd/instant-pb/main.go` and rebuilds with that cache warm. Runtime binaries use `-ldflags "-s -w"`. Profile binaries keep symbols.

Dedicated cold start is process spawn until `GET /_instant/health` returns 200, five trials, median. The bench harness records the same event with its own timer.

| Measurement | modernc | mattn | ncruces | tailscale | zombiezen |
| --- | --- | --- | --- | --- | --- |
| Clean build | 23.9 s | 41.7 s | 20.8 s | 47.6 s | 22.8 s |
| Incremental rebuild | 121 ms | 112 ms | 98 ms | 110 ms | 115 ms |
| Binary size | 26.3 MiB (27,607,200 bytes) | 24.0 MiB (25,173,208 bytes) | 28.2 MiB (29,597,856 bytes) | 24.0 MiB (25,193,808 bytes) | 26.7 MiB (28,004,512 bytes) |
| Cold start, 5 dedicated trials, median | 53.2 ms | 52.4 ms | 53.1 ms | 53.1 ms | 53.0 ms |
| Cold start, bench harness, median of 3 | 42.8 ms | 37.6 ms | 42.7 ms | 42.8 ms | 42.8 ms |

The dedicated cold-start loop polls with `curl`, so every build lands near 53 ms. The bench harness is the tighter timer: mattn reached health about 5 ms sooner than the others.

## Runtime, median of 3 bench trials

Each trial is the existing `bench/main.go` suite against one `instant-pb` process: 200 sequential write-to-second-client samples, a 1,000-message burst, newest 120 of 5,000, and catch-up after 500 missed messages. Trials were interleaved: trial 1 of every driver, then trial 2, then trial 3. modernc and mattn were re-run in this same session.

| Measurement | modernc | mattn | ncruces | tailscale | zombiezen |
| --- | --- | --- | --- | --- | --- |
| Idle RSS | 28.1 MiB | 27.5 MiB | 28.6 MiB | 27.6 MiB | 28.7 MiB |
| Write to second client, p50 | 1.457 ms | 1.206 ms | 1.332 ms | 1.236 ms | 1.216 ms |
| Write to second client, p95 | 2.038 ms | 1.742 ms | 1.895 ms | 1.803 ms | 1.795 ms |
| Burst ack throughput | 365.5 msg/s | 440.4 msg/s | 397.1 msg/s | 422.6 msg/s | 447.9 msg/s |
| Burst visible throughput | 364.9 msg/s | 439.7 msg/s | 396.3 msg/s | 422.0 msg/s | 447.3 msg/s |
| Initial load query, 120 of 5,000 | 25.534 ms | 21.866 ms | 23.420 ms | 21.687 ms | 21.606 ms |
| Reconnect catch-up query, 500 | 11.251 ms | 9.966 ms | 9.707 ms | 9.889 ms | 9.832 ms |

Trial values:

| Measurement | modernc | mattn | ncruces | tailscale | zombiezen |
| --- | --- | --- | --- | --- | --- |
| p50 ms | 1.424, 1.457, 1.534 | 1.221, 1.200, 1.206 | 1.332, 1.332, 1.348 | 1.214, 1.236, 1.275 | 1.211, 1.216, 1.294 |
| Burst ack msg/s | 366.6, 365.5, 363.5 | 433.8, 442.7, 440.4 | 397.1, 393.9, 397.5 | 422.6, 431.5, 409.0 | 447.9, 448.5, 434.1 |
| Initial load ms | 24.932, 25.606, 25.534 | 21.627, 21.866, 22.057 | 23.581, 23.203, 23.420 | 22.337, 21.687, 21.524 | 22.008, 21.606, 21.011 |

Against modernc on this session: mattn p50 is about 17% lower and burst ack about 20% higher; ncruces p50 is about 9% lower and burst ack about 9% higher; tailscale p50 is about 15% lower and burst ack about 16% higher; zombiezen p50 is about 17% lower and burst ack about 23% higher.

The earlier two-driver session on this VM measured modernc p50 1.386 ms / burst 374.1 msg/s and mattn p50 1.156 ms / burst 450.7 msg/s. This session is in the same band. Absolute numbers moved a little; the ranking did not.

## Profiling

Each driver was profiled with Go `pprof` during two isolated workloads:

- Burst: six 1,000-message bursts, CPU profile 18 s, then heap and allocs.
- Query: seed 5,000 messages, then 400 newest-120 queries on one socket, CPU profile 12 s after seeding, then heap and allocs.

Heap in-use stayed around 4–6 MiB and was dominated by the profiler itself. Allocs are the useful memory view. Burst alloc totals were about 4.3–4.6 GB across drivers because the live subscriber re-queries on every write.

### Where the time goes

On every driver, `Store.Query` is most of the CPU. Burst profiles spend about 63–69% of samples under `Store.Query` because each write fans out a refresh query. Query profiles spend about 83–86% there. Inside that, `sortLimit` is about 40–43% of burst CPU and about 53–56% of query CPU: the server loads entities, then sorts in Go.

SQLite execution is the next block. modernc and zombiezen show `_sqlite3VdbeExec` at about 24–26% of burst CPU and about 28–33% of query CPU. ncruces shows the Wasm Vdbe at about 29% burst / 34% query, plus Wasm memory helpers such as `load32`. mattn and tailscale hide the C Vdbe inside `runtime.cgocall` at about 32–36% burst / 28–31% query.

`database/sql.(*Rows).Next` is about 26–31% of burst CPU on the four `database/sql` drivers. zombiezen has no `database/sql` on `instant.db`; its `zzRows.Next` is about 22% of burst CPU and 34% of query CPU, and that path is mostly SQLite step plus scan.

modernc also pays translated-libc mutex cost: `modernc.org/libc.Xpthread_mutex_lock` is 4.6% flat on the burst profile. zombiezen uses the same modernc SQLite library and does not show that mutex in the top of the burst profile.

JSON decode of stored values is about 14–17% of burst CPU (`DecodeStored` / `decodeNormalized`) on every driver. That cost does not move with the SQLite driver.

### Top CPU hotspots

Flat top of the burst CPU profile:

| Driver | Hottest frames |
| --- | --- |
| modernc | `_sqlite3VdbeExec` 5.3%, `Xpthread_mutex_lock` 4.6%, mutex unlock 3.6%, `Syscall6` 3.2%, `_sqlite3BtreeTableMoveto` 1.9% |
| mattn | `runtime.cgocall` 30.3%, `mallocgc` 2.4%, map hash 2.0%, `sortLimit` compare 0.9% |
| ncruces | Wasm `load32` 5.6%, Wasm `_sqlite3VdbeExec` 5.0%, `Syscall6` 3.2%, Wasm `_sqlite3BtreeTableMoveto` 3.1% |
| tailscale | `runtime.cgocall` 28.6%, atomic CAS 4.3%, `mallocgc` 1.9%, `sortLimit` compare 1.0% |
| zombiezen | `_sqlite3VdbeExec` 5.5%, GC span scan 3.5%, `Syscall6` 3.0%, `_sqlite3BtreeTableMoveto` 2.4% |

Flat top of the query CPU profile:

| Driver | Hottest frames |
| --- | --- |
| modernc | `_sqlite3VdbeExec` 5.6%, `_sqlite3BtreeTableMoveto` 4.2%, `Syscall6` 4.1%, `Xpthread_mutex_lock` 3.9% |
| mattn | `runtime.cgocall` 25.9%, map hash 4.4%, `sortLimit` compare 1.3% cum 18.1% |
| ncruces | `Syscall6` 5.7%, Wasm `_sqlite3VdbeExec` 5.2%, Wasm `load32` 4.8%, Wasm btree moveto 3.8% |
| tailscale | `runtime.cgocall` 25.3%, `sortLimit` compare 1.8% cum 15.3% |
| zombiezen | `_sqlite3VdbeExec` 6.1%, `_sqlite3BtreeTableMoveto` 4.3%, `Syscall6` 3.9%, `sortLimit` compare 1.2% cum 17.5% |

### Allocations

Burst allocs, all drivers, same shape:

- `encoding/json` decoder setup is about 25% of allocated bytes.
- `(*exec).valueIndex` is about 62–64% cumulative: every ordered query loads the sort attribute for the etype.
- Row scan (`scanEntities` plus the driver's string copy) is the next store cost. modernc `columnText` 323 MB, mattn `GoStringN` 328 MB, ncruces `ScanColumn` 334 MB, tailscale `convertAssignRows` 353 MB plus `rows.Next` 285 MB, zombiezen `goStringN` 342 MB.
- `Hub.fanout` is about 95% cumulative because the burst subscriber re-runs the query after writes.

Query allocs follow the same pattern at a smaller total (modernc query allocs 2.84 GB). Driver choice changes the SQLite scan frames. It does not change the JSON or `valueIndex` majority.

## Takeaway

On this Instant/PocketBase workload the default pure-Go driver is the slowest of the five. The two CGO drivers and the zombiezen store path land close together at the front. ncruces sits in between: faster than modernc, behind the C drivers and zombiezen, still `CGO_ENABLED=0`.

zombiezen matching mattn is the useful surprise. It still runs modernc SQLite 3.53.4, the same library as the default driver. The gain comes from opening `instant.db` with the low-level Conn/Stmt API and skipping `database/sql` conversion on the triple hot path. PocketBase's own files stay on modernc, so the process is still a mixed stack.

The profiles say the remaining ceiling is not only the driver. Query refresh, Go-side sort, JSON decode of stored values, and fan-out dominate every build. A faster SQLite driver moves the Instant numbers by about 10–23% on this VM. It does not remove the store and protocol work around SQLite.

Keep `CGO_ENABLED=0` as the default. Use mattn or tailscale when a C toolchain is acceptable and the extra SQLite throughput is worth it. Use ncruces when the binary must stay CGO-free and a smaller gain is enough. Use zombiezen only if a store-only port is acceptable: PocketBase cannot run on that API.

The drivers do not all ship the same SQLite version (3.53.4 vs 3.55.0), so each gap is the driver path and that library version together.
