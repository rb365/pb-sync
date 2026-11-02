# Gaps

The brief asked for one endpoint that speaks stock `y-websocket` and, ideally,
Hocuspocus. Upstream does not work that way, so Sable doesn't either.

`y-websocket` 3.1.0 (the current release on npm, peer `yjs` ^13.5) sends
unprefixed y-protocols frames on `serverUrl + '/' + room`. GitHub `main` of
that repo is a v14 release candidate (`@y/websocket` / `@y/y`) and is a
different client. This server targets 3.1.0.

`@hocuspocus/provider` 4.8 connects to the URL you give it, not to
`url/room`. Since provider v2 every data frame is
`varString(documentName) + message`. Auth subtypes in 4.8 are token `0`,
permission denied `1`, authenticated `2`. Older notes (including the ygo
server package) still describe the previous numbering. Sable follows 4.8.

One process, two routes:

- `GET /yjs/{doc...}` — y-websocket. The token is `?token=` or `Authorization: Bearer`. Checked before any document byte.
- `GET /hocuspocus` — provider 4.8. The token arrives as an auth frame. On a private document, other frames wait (a short queue) until that frame is valid.

ygo's own `server` package was not used. It speaks one framing and the older
auth numbers, so it cannot host both clients.

## Against the y-websocket server

The Node server in `y-websocket` is a small room map plus an optional
persistence callback (often LevelDB). Sable has the room map, sync step 1,
step 2, update, awareness, and query-awareness. Differences:

- Persistence is SQLite in `yjs.db`, next to PocketBase's `data.db`, with a
  merge every 32 updates. There is no LevelDB adapter and no HTTP callback
  when a document changes.
- Garbage collection is whatever ygo does while merging. There is no Node
  process running Yjs's GC.
- Auth is not part of the stock server. Sable adds it, and uses websocket
  close codes 4401 and 4403 so this client stops reconnecting. The
  y-protocols "permission denied" message is only a string the server sends;
  it is not a token handshake. The token is the query string.
- No cluster, no Redis fanout. A document lives in one process.
- Awareness is memory-only and dies with the process, which is also true of
  the Node server.

## Against Hocuspocus

What works with provider 4.8: sync step 1 and 2, updates, sync-status (so
`unsyncedChanges` can settle), awareness, query-awareness, stateless relay,
ping/pong, auth with `read-write` or `readonly`, and more than one document
on a socket (the frame carries the name). A trailing `\0sessionId` on the
document address is stripped for the room key and echoed on the reply.

Not built, because they are the Hocuspocus *server* product rather than the
sync protocol:

- The hook surface: `onAuthenticate`, `onLoadDocument`, `onStoreDocument`,
  `onChange`, `onConnect`, `onDisconnect`, `onAwarenessUpdate`, `onRequest`,
  `beforeHandleMessage`, and extensions.
- Debounced store by time. Sable flushes by update count (and on shutdown).
- Redis, webhooks, throttle extension, logger extension, direct (in-process)
  connections.
- A history UI or named versions. ygo's SQLite file has a versions table;
  Sable does not expose it.
- Stateless messages are forwarded and then forgotten.

Read-only is real: a PocketBase `readers` relation, or `?access=read`,
drops sync step 2 and updates without applying them. The Hocuspocus client
still gets sync-status so its pending-change counter settles.

## Against "newest 120 messages"

Not a server bug. A `Y.Array` syncs in full. The demo hides older messages
in the UI. The bench times both the full document and a hand-split latest
chunk. See `docs/RESULTS.md`.

## Auth model

No `documents` row means the room is public. That is what the bench and the
ad-hoc rooms use. A row makes the room members-only: owner and writers
read-write, readers read-only, everyone else is closed with 4403 before
bytes. Invalid or missing tokens on a private room get 4401. A bad token on
a public room is treated as anonymous, so a stale token does not lock the
room.

The collection's list/view rules mirror that for the REST API. The socket
does not trust the filter; `acl.Decide` reads the row itself.

## Effort that turned out not to be optional

- Clearing PocketBase's HTTP read and write deadlines around the websocket
  accept. The server's defaults are five minutes, and a hijacked connection
  inherits them.
- Skipping the success activity log on the socket routes so a token in the
  query string is not written on every connection, and so the response
  wrapper does not get in the way of hijack.
- Echoing awareness back to the sender, and sending an empty awareness
  frame (y-websocket) or a one-byte ping (Hocuspocus) every 15 seconds.
  Otherwise the client reconnects after 30 seconds of silence.
- Not letting a failed or too-successful compaction loop hold SQLite's
  write lock. See `docs/EASE.md`.
