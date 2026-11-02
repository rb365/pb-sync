# Results

Measured 2026-11-02 by `node bench/run.mjs`. Raw samples are in `bench/results.json`. Timings use the default `go build` binary (unstripped) and `@electric-sql/client` 1.5.28. The long-poll path is the one the chat uses. No SSE in these numbers.

The byte sizes in the table are a `go build` of this tree, including the embedded UI. The timing run's binary was 4,008 bytes larger (36,419,678 unstripped, 25,833,735 stripped) because the embedded script changed afterward. The Go server in that run is the one measured.

## Hardware

| | |
|---|---|
| OS | Linux 6.12.94+ x86_64 |
| CPU | `Intel(R) Xeon(R) Processor` as reported by `/proc/cpuinfo` (no SKU), 4 vCPU |
| RAM | MemTotal 16,387,280 KiB (~15.6 GiB) |
| Balloon | 10,485,760 KiB (10 GiB) inflated in `/proc/vmstat` (`balloon_inflate - balloon_deflate`, 4 KiB pages). `MemAvailable` was 4,872,456 KiB at measurement time and under-reports what the guest can use. |
| Go | go1.27.3 linux/amd64 |
| Node | v22.23.4 |

This is a small cloud VM, not a laptop and not a dedicated database host. SQLite writes are single-threaded inside the process. Treat the rows/s figure as a comparison point for the sibling protocols on the same class of machine, not as a capacity plan.

## Table

| Metric | Result |
|---|---|
| Binary size, `go build` | 36,415,670 bytes (34.7 MiB) |
| Binary size, `go build -ldflags '-s -w'` | 25,829,639 bytes (24.6 MiB) |
| Idle RSS | median 29,556 KiB (28.9 MiB) over 5 fresh processes, sampled 1s after the first healthy response. Samples: 29724, 29436, 29736, 29280, 29556 KiB. |
| RSS after the data bench | 58,856 KiB (57.5 MiB), 1s after the catch-up, with shapes and ~6,700 messages still in the process |
| Cold start to first `GET /api/health` 200 | median 61.5 ms over 5 process starts. Samples: 47.7, 63.7, 42.9, 62.9, 61.5 ms. Includes PocketBase bootstrap, migrations, and the 3-message seed. |
| Write → second client, 200 sequential sends | p50 2.39 ms, p95 3.44 ms (min 1.63, max 8.39). Nearest-rank on all 200. Each sample includes the POST and the time until the second `Shape` contains that id. |
| 1,000-message burst | 1,351 rows/s. 740 ms from the first POST until the subscriber shape held all 1,000 ids. Concurrency 32. The POSTs themselves finished in 740 ms, so the subscriber was not behind the writes. |
| Initial load, newest 120 of 5,000 | 12.4 ms. `log=changes_only`, then `requestSnapshot({ orderBy: 'created DESC', limit: 120 })`. The page was `2026-01-01 00:00:04.999Z` down to `2026-01-01 00:00:04.880Z`, which is the newest 120. The 5,000 rows were inserted before that shape existed (1.59 s at concurrency 32), so this is a table read, not a 5,000-row log replay. |
| Reconnect catch-up, 500 missed | 7.4 ms. Resume a new `ShapeStream` at the saved handle and offset `0_0` until it holds all 500 ids. One response, because the chunk size is 5,000. Writing the 500 took 368 ms and is not included. |

## How to read the two load numbers

A `log=full` shape materializes every matching row into the append-only log on first request. That would make "newest 120 of 5,000" pay for all 5,000. The number above is the path you actually want for a chat tail: open a `changes_only` shape, then ask for an ordered subset. Catch-up is the other path: the subscriber already had a handle, missed 500 commits, and applied one chunk.

## What was not tuned

No cache in front of `/v1/shape`. No `live_sse`. Default chunk size 5,000. Default long-poll 20s, which these tests never waited out because data was already available or arrived immediately. The latency channel was empty at the start, so those 200 samples are not fighting a large log.
