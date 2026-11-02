# Meteor DDP on PocketBase — results

Measured on this machine with `node bench/run.mjs` after `CGO_ENABLED=0 go build -o pocket-ddp .`.
The bench process is the only client of a fresh data directory. `DDP_SEED=1` enables the `seedMessages` method used to insert fixtures. Nothing else was running the workload.

| | |
| --- | --- |
| Machine | Intel(R) Xeon(R) Processor |
| Cores | 4 |
| Memory | 16003.2 MiB |
| OS | Linux 6.12.94+ x64 |
| Go | go version go1.27.3 linux/amd64 |
| Node | v22.23.4 |

| Measurement | Result |
| --- | --- |
| Binary size (`pocket-ddp`, `-s`/`-w` not used) | 37145770 bytes (35.42 MiB) |
| Idle RSS, 1s after first healthy response, no sockets | 26152 kB (25.54 MiB) |
| Cold start to first `/api/health` 200, median of 5 | 85.65 ms |
| Write → second client, 200 sequential sends, p50 | 2.23 ms |
| Write → second client, 200 sequential sends, p95 | 2.6 ms |
| 1,000-message burst, both clients subscribed, until the second client has all 1,000 | 2287.95 ms (437.07 msg/s) |
| Initial load, newest 120 of 5,000, median of 5 | 4 ms |
| Reconnect catch-up of 500 missed messages, median of 3 | 23.46 ms |

Cold start samples (ms): 102.74, 85.65, 103.86, 83.46, 82.9.

Initial load samples (ms): 4.73, 4, 3.71, 4.02, 3.86.

Catch-up samples (ms): 24.69, 22.6, 23.46.

Latency samples are nearest-rank percentiles over 200 round trips. Each sample starts just before `sendMessage` and stops when the other client's collection emits the new document. The call is awaited before the next send, so the numbers are one-in-flight, not a pipelined queue. The burst does the opposite: 1,000 `sendMessage` calls are issued together and the clock stops when the second client has observed all 1,000 `added` messages and every method result has returned.

Initial load subscribes with limit 120 and checks that `fixture 4999` is present and `fixture 0` is not. Catch-up subscribes with limit 500, disconnects, inserts 500 rows, reconnects, and stops when that subscription is ready and all 500 documents are in the local collection. Idle RSS is `VmRSS` from `/proc/<pid>/status`.
