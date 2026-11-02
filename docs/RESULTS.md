# Results

Same machine, same client (`jazz-tools` 0.20.19), two sync peers: this binary (`jazzpb`) and stock `jazz-run sync` (Node). Numbers are from `node bench/run.mjs`, which writes `bench/out/results.json`.

`jazz-run` verifies signatures in Rust before storing. `jazzpb` does not. Both clients still verify what they receive. The latency below therefore includes client verification either way, and only the Node server adds a second check.

## Hardware

| | |
| --- | --- |
| Kernel | Linux 6.12.94+ |
| CPU | Intel Xeon (KVM guest), 4 vCPU, BogoMIPS 4800 |
| Memory | 15.6 GiB (`MemTotal` 16780574720) |
| Node | v22.23.4 |
| Go | 1.27.3 (PocketBase 0.40.6) |

## Size and startup

| | jazzpb | `jazz-run sync` |
| --- | ---: | ---: |
| What you ship | one static binary, 35.7 MiB (37450614 bytes), UI embedded | `node` 119.1 MiB plus `cojson` 175.5 MiB, `cojson-core-wasm` 1.1 MiB, `jazz-run` 163 KiB, `cojson-storage-sqlite` 92 KiB, `cojson-transport-ws` 257 KiB |
| Idle RSS | 27.9 MiB (29261824) | 165.9 MiB (173932544) |
| Cold start to `GET /health`, median of 5 | 44.3 ms | 502 ms |

Cold-start samples, milliseconds. jazzpb: 48.5, 44.3, 43.9, 44.5, 43.9. jazz-run: 502, 500, 502, 505, 501.

## Sync

| | jazzpb | `jazz-run sync` |
| --- | ---: | ---: |
| Write → other client, p50 / p95, 200 sequential sends | 2.76 ms / 3.44 ms | 2.87 ms / 3.58 ms |
| 1,000-message burst, until the other client has every body | 850 msg/s (1177 ms) | 730 msg/s (1369 ms) |
| Initial load of the newest 120 of 5,000 | 163 ms | 137 ms |
| Reconnect catch-up of 500 messages already on the server | 260 ms | 419 ms |

Latency is one subscription on the receiver. Each sample starts at the local `push` and stops when that body is loaded on the other account. Min/max were 2.30/8.33 ms on jazzpb and 2.42/10.3 ms on jazz-run.

The burst is 1,000 local pushes on a fresh channel, then the wait until the subscriber's resolved messages are all `$isLoaded`. Throughput is `1000 / seconds`.

### Newest 120 of 5,000

Jazz has no partial CoValue read. A channel is a CoList of Message CoValues, and the list transaction log does not expose child ids to the server (the changes are encrypted). The bench therefore:

1. Syncs the channel CoList in full, which is required to learn the tail ids. `listLength` was 5000 on both servers.
2. Checks whether `resolve: { messages: true }` had already loaded bodies. `headAlreadyLoaded` was false on both, so the list sync does not pull message CoValues.
3. `Message.load`s only the last 120 refs.

The clock starts at `Channel.load` and stops when those 120 values are `$isLoaded`. It is not "120 rows from SQLite". It is one full list log plus 120 message CoValues, and not the other 4,880 bodies.

### Catch-up

A second account subscribes to an empty channel, then its socket is killed (`WebSocket.terminate`). The writer stores 500 messages and waits until the server has them. The timer starts at reconnect and stops when the subscriber has 500 loaded bodies. `serverHadMessagesBeforeReconnect` is true: the 260 ms / 419 ms is transfer after the socket returns, not the time to accept the writes.

## How to read the gap

On this box the Go process is the smaller one by a wide margin (binary, idle RSS, cold start) and the sync numbers sit next to stock `jazz-run`. The load of a 5,000-message list was a bit slower here (163 ms vs 137 ms). Burst and catch-up were faster. That is one run, one guest, and it does not include server-side signature checks.
