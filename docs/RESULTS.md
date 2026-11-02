# Results

Measured on this machine with `node bench/bench.mjs` against the `pbchat` binary. The binary had already been executed earlier in the session, so these cold starts are process start plus a fresh SQLite directory, not a cold page cache. Each cold start uses its own data directory. The sync numbers are end to end through the same client the UI uses: local mutate, HTTP push, server poke over SSE, HTTP pull, rebase.

## Hardware

| | |
| --- | --- |
| OS | Linux 6.12.94+ x64 |
| CPU | Intel(R) Xeon(R) Processor × 4 |
| MemTotal | 15.6 GiB |
| Go | go version go1.24.0 linux/amd64 |
| Node | v22.23.4 |

Guest is KVM. `MemTotal` is what the guest reports; a hypervisor balloon can make `free` look tighter than the process RSS.

## Summary

| Measurement | Result |
| --- | --- |
| Binary size (`CGO_ENABLED=0`, `-ldflags="-s -w"`) | 24.49 MiB (25682104 bytes) |
| Idle RSS | 34.0 MiB |
| Cold start to first `/api/health` 200, median of 5 | 84.3 ms |
| Write → second client, p50 / p95, n=200 | 3.7 ms / 5.8 ms |
| 1,000-message burst, second client caught up | 573 msg/s end to end (1746 ms). 105 ms of that is after the local queue was released |
| Initial load, newest 120 of 5,000 | 9.1 ms, 120 rows, 24506 bytes on the first pull |
| Reconnect catch-up after 500 missed messages | 24.9 ms |

## How each number was taken

**Binary size.** `ls` of the embedded binary. PocketBase compiles in its admin UI, which dominates the size. The chat UI is embedded too and is small next to that.

**Idle RSS.** `VmRSS` from `/proc/<pid>/status` three seconds after the first health check, before seed or chat traffic. After the workload RSS was 33.5 MiB. Peak during the run (`VmHWM` at idle sample) was 34.0 MiB.

**Cold start.** Five processes, fresh directories. Samples: 107.2 ms, 84.6 ms, 83.5 ms, 84.3 ms, 82.6 ms. Median 84.3 ms, min 82.6 ms, max 107.2 ms. The timer starts at `spawn` and stops at the first HTTP 200 from `/api/health`. That includes PocketBase bootstrap, schema migrate, and the demo superuser.

**Latency.** Two clients with the per-profile message window set to 0 (full history) so samples are not mixed with window eviction. Twenty warm-up messages, then 200. Each sample is the time from `mutate.createMessage` on client A until client B's subscription observes that id. p50 3.68 ms, p95 5.80 ms, min 2.01 ms, max 10.17 ms.

**Burst.** Client A queued 1,000 mutations locally with sync held, then released. They go out as one push. Throughput is 1,000 divided by the wall time from the first local mutate until client B's view contains every id. Queue time on A was 1641 ms of that 1746 ms.

**Initial load.** A separate profile with the default window of 120 pulled a channel of 5,000 seeded messages. The timed interval is client open through the first successful pull. The view contained 120 of those messages, including `s004999`, and not `s000000`. First pull body: 24506 bytes. This is the row-version client view doing its job: the other 4,880 rows stay in SQLite and are not shipped.

**Catch-up.** Client B dropped its connection. Client A committed 500 messages (one batched push) while B was offline. The timer starts when B reconnects and stops when all 500 ids are in B's view. Window was unlimited, so this is a real 500-row patch, not a 120-row window replacement.

## Strategy note

Row versioning is why the initial load can be 120 rows out of 5,000. A global version cookie would have shipped the whole channel. The catch-up number above deliberately turns the window off so "500 missed messages" means 500 messages arrived.
