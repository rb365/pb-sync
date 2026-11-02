# Ease

## Size

| | Lines |
|---|---|
| Go, not counting tests | 1,806 |
| Go tests | 640 |
| `main.go` | 123 |
| `internal/wire` | 306 |
| `internal/hub` (server, not tests) | 1,228 |
| `internal/acl` | 149 |

`wc -l` on the current tree. The React demo is separate (`ui/src`) and is
not in that count. The CRDT implementation is not in that count either: it
is the ygo module.

## Processes

One. `sable` is a PocketBase process with two extra routes and a second
SQLite file.

- `pb_data/data.db` — PocketBase (users, the `documents` collection).
- `pb_data/yjs.db` — append-only Yjs update log.

Compaction takes `BEGIN IMMEDIATE` on `yjs.db`. Keeping that file off
PocketBase's connection pool means a long merge does not block the admin
API, and PocketBase's pool does not block the merge. Two files, one
process, no Redis.

There is no CGO. `CGO_ENABLED=0` is the build that was measured.

## Setup

1. Go 1.27 (the version in `go.mod`).
2. `CGO_ENABLED=0 go build -o sable .`
3. `./sable serve --http 127.0.0.1:8741`

The UI is already compiled into `pb_public` and embedded. Node is only
needed to rebuild the UI, run `e2e/sync.test.mjs`, or run `bench/bench.mjs`.

`npm test` expects `./sable` on disk. The e2e test spawns it on port 8742
and the bench uses 8743, so they can run next to a demo on 8741.

## Where it hurt

**Two protocols, not one.** The first reading of "y-websocket / y-protocols,
and ideally Hocuspocus" sounds like one handler. Hocuspocus 4.8 prefixes
every frame with the document name and uses a different auth enum than
y-protocols. A shared decoder with an optional prefix was smaller than two
servers, but it had to be written against the published 4.8 bytes, not
against ygo's server package (that package still documents the old auth
numbers, and it does not prefix).

**PocketBase will hang up a quiet socket.** `http.Server` read and write
deadlines are five minutes. Hijack does not clear them. `ResponseController.SetReadDeadline` / `SetWriteDeadline` of the zero time, before and after accept, is the difference between a wiki that stays open and one that dies at five minutes. The success activity logger also has to be skipped on these routes: it records the URL, which is where `?token=` sits, and the response wrapper is a bad place to hijack from.

**Compaction can starve the reader.** The flush counter used to only ever
move upward. After a snapshot it was still "thousands pending," so the
compactor ran forever, held SQLite's write lock, and the websocket read
loop blocked behind the next insert. The fix is to set the counter to the
number of rows actually left. A row that commits after that count is taken
can wait for the next batch of 32. Shutdown flushes every resident
document, so a clean exit still compacts.

**Disconnect has to be rude.** `coder/websocket`'s `Close` waits for the
handshake and for the read goroutine. Calling it from the read goroutine,
or from the write goroutine while `Read` holds the read lock, sits until
the library's own timeouts. Shutdown now writes the close code in the
background and calls `CloseNow` if that has not finished within a second.
Auth tests still observe 4401 and 4403.

**Awareness is a keepalive.** y-websocket reconnects when it has heard
nothing for 30 seconds, including its own echoes. The server broadcasts
awareness to every connection on the document, sender included, and sends
an empty awareness update every 15 seconds. Hocuspocus gets a one-byte
ping instead. Sending sync-status to a y-websocket client makes it log
"unable to compute message," so that frame is Hocuspocus-only.

**ygo, not a from-scratch CRDT.** A Go port of the update format was the
right call: pure Go, no CGO, and an API for state vectors, diffs, and
`ApplyUpdateWithOrigin`. The risk is compatibility. Compaction re-encodes.
The check that mattered was a Node client writing 40 messages, the log
collapsing, and a *new* Node client loading the snapshot, including the
last line. That passes. It is not a proof against every Yjs struct kind
(XML, marks, relative positions under heavy GC). Chat messages and plain
`Y.Text` are what the demo and the tests use.

**`bufferedAmount` is not "the server has it."** Node's WebSocket can
report a full buffer, or no socket, while a second client has already
applied every message. The bench treats a probe client as the signal.

## Client API

Pleasant, for a CRDT.

```js
const doc = new Y.Doc()
const idb = new IndexeddbPersistence('sable:chat/general', doc)
const provider = new WebsocketProvider(`${location.origin}/yjs`, 'chat/general', doc, {
  disableBc: true,
  params: token ? { token } : {},
})
const messages = doc.getArray('messages')
messages.push([{ id, author, text, ts: Date.now() }])
```

The push is local first. The socket is how other tabs hear it. Drop the
provider and the push still updates this document and IndexedDB; connect
again and y-websocket's sync step 1 carries the missing state both ways.
That is the whole offline story. There is no outbox to write.

`Y.Text` for the page is the same shape: read `toString()`, apply a
prefix/suffix edit inside `transact`, let the remote update land in the
textarea. Awareness (`user`, `cursor`) is a side channel, which is what
the provider already gives you.

The unpleasant parts are Yjs, and they show up immediately:

- You cannot ask the server for the newest 120 messages.
- Two tabs on one machine will cheat through `BroadcastChannel` unless you
  pass `disableBc: true`. The demo does.
- Hocuspocus is a different constructor and a different URL, for the same
  document.
- Seeding has to be idempotent. Two browsers that both see an empty
  `Y.Text` will both insert the welcome paragraph. The directory seed uses
  fixed map keys so last-write-wins agrees. The welcome page uses a
  `meta.seeded` flag plus a length check, which is safe once either side
  has synced and racy if both seed first.
