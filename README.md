# Sable

Yjs sync inside one PocketBase binary. Stock `y-websocket` and
`@hocuspocus/provider` clients talk to a Go server; documents live in
SQLite. The demo is a small chat plus a collaborative page, both served
by that same binary.

The CRDT is [`github.com/Deln0r/ygo`](https://github.com/Deln0r/ygo) (MIT,
pure Go, no CGO). Each client update is appended to `yjs.db`. Every 32
updates the log for that document is merged into one snapshot. A second
client that connects later receives the snapshot as a normal sync step 2,
and Yjs 13.6 treats it as a normal document. That was checked with a fresh
`y-websocket` client after compaction, not only with the Go tests.

`y-websocket` 3.x and Hocuspocus provider 4.x are not the same framing.
Sable serves both, on different paths. See `docs/GAPS.md`.

## Run

```sh
CGO_ENABLED=0 go build -o sable .
./sable serve --http 127.0.0.1:8741
```

Open http://127.0.0.1:8741. The demo is already embedded from `pb_public`.
PocketBase keeps its own data in `pb_data/`; Yjs updates go in
`pb_data/yjs.db`.

Flags worth knowing:

```text
--http 127.0.0.1:8741
--dir pb_data
--yjs-flush-every 32    # 0 keeps the raw update log
```

To change the UI and embed it again:

```sh
cd ui && npm install && npm run build && cd ..
CGO_ENABLED=0 go build -o sable .
```

`ui` dev server (proxies the API and both sockets to port 8741):

```sh
cd ui && npm run dev
```

## Tests

```sh
go test ./...
npm install
npm test                 # node --test e2e/sync.test.mjs
node bench/bench.mjs     # writes bench/last.json
```

The node test starts `./sable` itself. Build first.

## What the demo is

A directory document lists rooms. Each chat is `chat/<id>`, a `Y.Array`
named `messages`. Each page is `wiki/<id>`, `Y.Text` fields `title` and
`body`. The browser persists with `y-indexeddb` and connects with
`WebsocketProvider` (`disableBc: true`, so two tabs meet through the
server). Drop the socket, keep typing, reconnect: the offline edits were
already in the local document and merge on the way back.

Public rooms need no account. A private room is a row in the PocketBase
`documents` collection; the socket checks the auth token before any
document bytes are sent.
