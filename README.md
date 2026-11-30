# pb-sync

Seven sync engines ported onto PocketBase (Go + SQLite), each with the same chat demo and benchmark. One branch per port:

| Branch | Port | p50 / p95 send→echo | Burst |
|---|---|---|---|
| [`instant`](../../tree/instant) | InstantDB client on a PocketBase triple store | 1.18 / 1.73 ms | 429 msg/s |
| [`ddp`](../../tree/ddp) | Meteor DDP server in Go | 2.23 / 2.6 ms | 437 msg/s |
| [`electric`](../../tree/electric) | ElectricSQL shapes API | 2.39 / 3.44 ms | 1,351 msg/s |
| [`replicache`](../../tree/replicache) | Replicache-style push/pull/poke | 3.7 / 5.8 ms | 573 msg/s |
| [`zero`](../../tree/zero) | Rocicorp Zero client | 7.1 / 9.2 ms | 414 msg/s |
| [`yjs`](../../tree/yjs) | Yjs sync endpoint (y-websocket / Hocuspocus) | 0.40 / 1.06 ms | 11,900 msg/s |
| [`jazz`](../../tree/jazz) | Jazz (cojson) sync server | 2.76 / 3.44 ms | 850 msg/s |

Each branch's README has run instructions; demo credentials in the code are local-only.
