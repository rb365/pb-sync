# Results

Measured by `bench/main.go` against one `instant-pb` process. The client is a Go speaker of the Instant session protocol, so these numbers describe the server. `npm run e2e` is the run that drives the vendored `@instantdb/core` SDK.

SQLite stays at `synchronous=NORMAL`. Sync was not turned off.

## Hardware

| | |
| --- | --- |
| uname | Linux cursor 6.12.94+ #1 SMP PREEMPT_DYNAMIC Tue Oct 27 12:38:43 UTC 2026 x86_64 x86_64 x86_64 GNU/Linux |
| CPU | Intel(R) Xeon(R) Processor |
| CPUs | 4 |
| MemTotal | 16387280 kB |
| Go | go1.27.3 |

## Summary

| Measurement | Result |
| --- | --- |
| Binary size (`-ldflags "-s -w"`, CGO disabled) | 25.9 MiB (27127968 bytes) |
| Idle RSS | 27.6 MiB (28954624 bytes) |
| Cold start to first `GET /_instant/health` | 43.681ms |
| Write to second client, p50 (n=200) | 1.181ms |
| Write to second client, p95 (n=200) | 1.733ms |
| 1,000-message burst, ack throughput | 428.6 msg/s (2.333244s until 1,000 `transact-ok`) |
| 1,000-message burst, visible throughput | 427.9 msg/s (2.336763s until the subscriber's refresh contains the last id) |
| Initial load, newest 120 of 5,000 | 21.755ms dial-to-result, 20.951ms query-only, 120 rows, 39841 payload bytes |
| Reconnect catch-up after 500 missed | 9.782ms dial-to-result, 9.169ms query-only, 500 rows |

Idle RSS is `VmRSS` one second after the first healthy response, before the latency, burst, load, and reconnect phases. Cold start includes PocketBase opening its data directory and applying migrations, then `instant.db` answering `SELECT 1`.

## How each number is taken

- **Latency.** Two sockets. The writer commits one message (three triples: id, body, numeric `createdAt`) and the timer stops when the subscriber's `refresh-ok` contains that entity id. The subscriber's query is `order createdAt desc limit 20`. n=200, nearest rank: p50 is sample 100, p95 is sample 190.
- **Burst.** The writer pipelines 1,000 transactions without waiting for each ack. Ack throughput is 1,000 divided by the time until the 1,000th `transact-ok`. Visible throughput waits until the subscriber sees the last id. Each commit still invalidates and re-runs the live query.
- **Initial load.** 5,000 messages are committed in batches of 100, then a new socket runs `order createdAt desc limit 120`. The result must contain 120 id triples and the newest entity id. Dial time includes the websocket handshake and `init`. Query time starts at `add-query`.
- **Reconnect catch-up.** A socket subscribes and is closed. 500 messages are then committed. A new socket subscribes with `limit 500`. There is no oplog; catch-up is that fresh query. The result must contain all 500 id triples, including the last id.

Raw JSON from this run is `bench/last-run.json`.
