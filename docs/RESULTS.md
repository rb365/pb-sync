# Results

Hardware: `Linux 6.12.94+ x86_64`, 4 cores, Intel(R) Xeon(R) Processor, 15.6 GiB RAM.
Client: `@rocicorp/zero@1.11.3` (sync protocol 53). Server: one `relay` process, SQLite, no Postgres and no zero-cache.

| Metric | Result |
| --- | --- |
| Binary size | 34.82 MiB (36512629 bytes) |
| Idle RSS | 28.1 MiB (28752 KiB), 1s after first /healthz |
| Cold start to first /healthz | 66.0 ms |
| Write to second client, 200 sends | p50 7.1 ms, p95 9.2 ms |
| 1,000-message burst | 413.9 msg/s until the second client saw the newest note (2416 ms, local mutators 136 ms) |
| Initial load, newest 120 of 5,000 | 44.5 ms, 120 rows, max poke rows 121 (seed 1124 ms) |
| Reconnect catch-up after 500 missed | 393.1 ms from reconnect window to a complete newest-120, max poke rows 240 (seed while sockets were dropped 831 ms) |

The channel query is `orderBy createdAt desc limit 120`. A burst of 1,000 and a catch-up of 500 therefore converge on a new window of 120, not on every missed row. `max poke rows` is the largest `rowsPatch` the server wrote during that phase. It should stay near 120 on the initial load (messages plus the author and channel rows the other queries ask for) and near 240 on catch-up (deletes for rows that fell out of the window, plus the new rows). A full-table poke would be thousands of rows.

Seed of the 5,000 messages was one replica version (`separate: false`). The 500 missed messages were one version each (`separate: true`).
