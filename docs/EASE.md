# Ease of the port

## Size

| | Lines |
| --- | ---: |
| Go, not counting tests (`main.go` + `internal/cojson`) | 1987 |
| Go tests | 469 |
| Demo, e2e, and bench (TypeScript and JS) | 1277 |

One process. PocketBase opens `pb_data/data.db` (SQLite, WAL already on). CoValue headers and session logs are tables in that same file (`cojson_covalues`, `cojson_sessions`, `cojson_transactions`, `cojson_signature_after`). There is no second database and no sidecar.

## Setup

1. Go 1.27 or newer. PocketBase 0.40.6 does not build on the system Go 1.22.
2. Node 22 if you want to rebuild the UI, run the e2e test, or run the bench. The checked-in `web/dist` is enough for `go build`.
3. `cd web && npm ci && npm run build` when the UI changes.
4. `go build -o jazzpb .`
5. `./jazzpb`

That last command is the whole runtime: HTTP and the sync websocket on `127.0.0.1:43117`, UI embedded from `web/dist`.

## Pain

- The sync rules are easy to almost get right. `load` replaces known state, `known` merges it, and the optimistic overlay has to move when we send or the peer is flooded with duplicates. Content gaps are corrections, not appends. Delete sessions (the id ends in `$`) change what `known` is allowed to advertise. All of that is in `internal/cojson/engine.go`, ported from `cojson/dist/sync.js`, not invented.
- Signature verification is the expensive thing we did not do. The happy path does not need it, because each client checks the bytes it receives. A dishonest peer can still fill SQLite with junk. Saying that clearly mattered more than pretending the Rust verifier came along for free.
- `shortHash` is a similar trap. Reconciliation is off by default, so a wrong hash would only show up if someone turned it on. The handler still answers, by treating every hash as a miss.
- PocketBase's HTTP server sets a 5 minute read/write timeout. Left alone, that deadline sits on the hijacked websocket and the client's 10 second ping expectation fails. The serve hook zeroes both timeouts.
- A synchronous fanout write will stall the sender's read loop if another peer's TCP window is closed. Each connection has its own writer. A full queue or a write error drops that peer. `WebSocket.close()` can then sit in the handshake; the bench and the e2e test use `terminate()` to kill the socket.
- Two browser tabs share one origin. Jazz's web lock is per session id, not a global tab lock, so two accounts can sync, but they need different `authSecretStorageKey` values (`?as=ada` and `?as=basil`). IndexedDB is shared; the accounts are not.
- `toggleNetwork` exists inside the browser context and is not returned. Holding a tab offline means closing the socket again every time `WebSocketPeerWithReconnection` comes back. The backoff is `500ms * attempts`, so a long hold gets slower. The demo says so on the channel header.
- "Newest 120 of 5,000" is not a query. A CoList has to sync its whole log before anyone knows the tail ids, and message bodies are separate CoValues hidden inside encrypted changes. The bench loads the list, then only the last 120 `Message` values. See `docs/RESULTS.md`.

## Client API

Pleasant for this chat. The whole schema is three `co.map`s and two `co.list`s, with `onInlineCreate: "sameAsContainer"` so a channel message is owned by the same group as the workspace. `Group.create().makePublic("writer")` lets the second account read and append with only the workspace id. `useAccount`, `useCoState`, and `useSyncConnectionStatus` cover the screen. `$jazz.push` of a plain object is the send path, and the sender's list updates before the server answers.

The sharp edges are around the edges of the happy path: no public "go offline" switch, account storage keyed by hand, and the mental model that the server never sees a message id inside a private list transaction. Once the group is public and the schema shares it, two tabs behave like a normal chat.
