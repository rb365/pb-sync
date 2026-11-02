# Pocket DDP

A Meteor DDP 1.0 server inside [PocketBase](https://pocketbase.io/). One Go binary, SQLite, and the stock MIT client [simpleddp](https://github.com/Gregivy/simpleddp). The same process serves **The City Desk**, a small newsroom chat: channels, notes, bylines, live updates, and notes filed while the socket is down.

DDP is the websocket protocol at `/websocket` (connect, ping/pong, sub/unsub, added/changed/removed, addedBefore when a publication asks for order, methods with `result` then `updated`). Record writes go through PocketBase hooks into a per-connection mergebox. The chat client is simpleddp, not a hand-rolled socket.

## Run

Requires Go 1.27. The built chat UI is already in `internal/ui/dist`, so the start path is:

```bash
go build -o pocket-ddp .
./pocket-ddp
```

Open [http://127.0.0.1:8731](http://127.0.0.1:8731). Data is created in `./pb_data` on first start, including three desks and a local PocketBase superuser (`desk@example.com` / `citydesk-local`) so the admin UI at `/_/` does not sit on the installer. DDP does not use that account. The socket is open on purpose; see [docs/GAPS.md](docs/GAPS.md).

`./pocket-ddp` is `serve --http 127.0.0.1:8731`. Pass `--http` or `--dir` to move it. `CGO_ENABLED=0` is enough; SQLite is the pure-Go driver PocketBase ships.

Rebuild the UI after changing `web/`:

```bash
npm install --prefix web
npm run build --prefix web
go build -o pocket-ddp .
```

## Chat

Put your byline in the header. Notes show up in the open tab immediately, then the server copy replaces that row when `added` arrives (simpleddp has no Meteor stub, so the pending row is the latency compensation). **Cut the wire** closes the socket. simpleddp queues the method and resubscribes on its own; the note stays on the spike until the link returns. A second tab, pointed at the same desk, sees the filed note.

## Tests

```bash
go test ./...
npm install
npm run test:e2e
```

`go test` covers EJSON, the mergebox, DDP framing, and a PocketBase chat with two sockets (live `added`, `changed`, `removed`, reconnect). `npm run test:e2e` drives two simpleddp clients: subscribe, client-chosen ids, live propagation, drop one socket and file from both sides, kill the process, restart, and converge.

## Bench

```bash
npm run bench
```

Writes [docs/RESULTS.md](docs/RESULTS.md) and `bench/last-run.json`. The numbers there are from the machine that produced this tree. Run it again to replace them.

## Layout

| Path | What |
| --- | --- |
| `internal/ddp` | Protocol, sessions, mergebox |
| `internal/ejson` | `$date`, `$binary`, `$escape` |
| `internal/chat` | Desks, notes, publications, methods |
| `internal/ui/dist` | Built City Desk, embedded in the binary |
| `web/` | React, Vite, simpleddp |
| `e2e/` | Two-client node test |
| `bench/` | The comparison measurements |
| `docs/` | Results, gaps, and what it felt like to build |

## License

Code in this repository is MIT. See [LICENSE](LICENSE).

Upstream licenses stay with their projects: PocketBase (MIT), simpleddp and simpleddp-core (MIT), React (MIT), and [coder/websocket](https://github.com/coder/websocket) under the license in that module. The browser bundle includes those client libraries; we do not relicense them.
