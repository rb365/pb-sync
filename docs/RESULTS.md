# Results

One run of `node bench/bench.mjs` against `CGO_ENABLED=0 go build -o sable .`.
The script writes `bench/last.json`. Numbers below are that run
(2026-11-02T13:56:48Z).

## Hardware

| | |
|---|---|
| OS | Linux 6.12.94+ x86_64 |
| CPU | Intel Xeon, 4 cores (`/proc/cpuinfo` model name is generic) |
| Node | v22.23.4 |
| Go | go1.27.3 linux/amd64 |
| MemTotal | 16,003 MiB |
| Balloon | about 10 GiB still inflated (`balloon_inflate - balloon_deflate`, 4 KiB pages) |

MemTotal and free memory on this VM include a hypervisor balloon, so they
are a poor read of pressure. RSS below is the process `VmRSS`.

Clients are stock `y-websocket` 3.1.0 and `yjs` 13.6.33. The server is one
`sable` process on `127.0.0.1:8743` with a fresh data directory.

## Summary

| Measurement | Result |
|---|---|
| Binary size | 35.8 MiB (37,495,845 bytes), of which the embedded UI is 658 KiB |
| Idle RSS | 25.3 MiB (`VmRSS` 25,920 KiB), 9 threads, no clients |
| Cold start, fresh data dir | 42.9 ms to `GET /api/health` |
| Cold start, restart (5), median | 13.6 ms (min 13.2, max 14.6) |
| Write → other client, p50 | 0.40 ms |
| Write → other client, p95 | 1.06 ms |
| 1,000-message burst | 83.8 ms end to end, 11,900 messages/s |
| Initial sync, 5,000-message doc | 23.4 ms (372,738 bytes, 1 stored update) |
| Initial sync, newest chunk of 120 | 1.24 ms (8,497 bytes) |
| Reconnect catch-up, 500 missed | 2.33 ms |

Latency sample is 200 sequential pushes after 40 warmup pushes. Percentile
is nearest-rank: index `ceil(p * n) - 1` on the sorted sample. Min 0.26 ms,
mean 0.50 ms, max 3.58 ms. The clock starts at the local `Y.Array.push` and
stops when the other client's array observe sees that id.

The burst is 1,000 separate transactions in one loop. Encoding them took
22.6 ms. The 83.8 ms figure waits until the second client's array length
catches up. Throughput is `1000 / 0.0838s`.

## Whole document versus newest 120

Yjs has no request for "the newest 120 items of this array." An empty
client sends its state vector (empty) and receives every struct it is
missing, which is the whole document. Sable's demo still uses one document
per channel and only *paints* the latest 200 messages. The bytes for the
older ones have already arrived.

The bench stores the same shape of message two ways:

- One document, 5,000 messages. A fresh client synced in 23.4 ms. After
  compaction the log is a single snapshot, 372,738 bytes.
- 42 documents of 120 messages (5,040). Opening only the latest document
  synced in 1.24 ms, 8,497 bytes, one snapshot. All 42 chunks together were
  359,461 bytes and 197 stored rows a few seconds later. Compaction folds
  every 32 appends; a handful of rows that land after a snapshot's row
  count is taken wait for the next batch, or for process shutdown, which
  flushes every document.

Splitting is an application choice. The server syncs whatever document name
you open. It does not window a `Y.Array`.

## Catch-up

Two clients sync. One disconnects. The other commits 500 messages. A probe
client confirms the server has all 501 (the baseline plus the 500) before
the offline client reconnects, so the timer is not mixed with in-flight
writes. The room stays in memory; idle eviction is two minutes and this run
is much shorter. Reconnect to local length: 2.33 ms. The stored log was one
snapshot, 38,310 bytes.

## How to read the cold start

Fresh includes PocketBase creating its own tables. Restart is the same
directory, five times, process spawn to the first HTTP 200 from
`/api/health`. The health route does not touch a Y.Doc. The UI is in the
binary either way; nothing decompresses it until a browser asks for
`/`.
