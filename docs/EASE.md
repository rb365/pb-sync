# Ease

How much code this port is, how it starts, and how the client feels to use.

## Size

| | Lines |
|---|---|
| Go, production (`main.go`, `internal/electric` except tests, `internal/chat`) | 2,987 |
| Go tests | 724 |
| Processes in production | 1 |

The 2,987 lines break down roughly as the HTTP API and headers (~690), the shape log and snapshot (~790), the WHERE/ORDER BY compiler (~670), value and schema encoding (~450), hooks and the chat schema (~210), and `main` (~40). `wc -l` on 2026-11-02, after `gofmt`.

Nothing is vendored from Electric. The protocol is reimplemented. PocketBase is a Go module (`github.com/pocketbase/pocketbase` v0.40.6). The UI depends on the published `@electric-sql/client` and `@electric-sql/react` packages.

The `go build` binary is 34.7 MiB unstripped and 24.6 MiB with `-ldflags '-s -w'`. Idle RSS is about 29 MiB. Cold start to the first health check is about 60 ms. Numbers and the machine are in [RESULTS.md](RESULTS.md).

## Setup

1. Install Go 1.27 or newer.
2. `go build -o pocket-electric .`
3. `./pocket-electric serve --http=0.0.0.0:8097`

That is the whole run. One process, one port, SQLite under `./pb_data`, UI embedded from `web/dist`. No Postgres, no Electric service, no env secret. The first-run superuser installer is turned off because the chat is public.

Node is only for the UI build, the e2e test, and the bench. A clone that does not change the UI can skip Node for the demo itself, because `web/dist` is in the repo. `go:embed` fails if `web/dist` is empty.

Dev loop when the UI changes:

1. Start the binary on port 8097.
2. `cd web && npm install && npm run dev` (Vite proxies `/v1` and `/api`).
3. `npm run build` in `web/`, then `go build` again, so the embedded UI matches.

Tests:

```sh
go test ./...
npm install
node --test --test-force-exit e2e/sync.test.mjs
node bench/run.mjs
```

## Pain

- The published shape docs and the current client disagree about 204. Implementing from the docs would have produced a client that throws. The fix was to read `fetch.ts` in 1.5.28.
- `lsn` has to be a decimal string. A Postgres-shaped LSN looks more faithful and crashes `BigInt` in the client.
- PocketBase routes `SELECT` through a concurrent connection pool and writes through a single connection. A `SELECT next_tx` followed by `UPDATE next_tx` assigned the same offset to two concurrent saves and the log primary key failed. The offset is now one `UPDATE ... RETURNING`. That only showed up once a shape existed and inserts overlapped. The 5,000-row seed, done before any message shape, did not hit it.
- The record insert and the log append are still two commits. The hook runs after PocketBase has autocommitted the row. A failure in between is a row the shape does not know about, and the HTTP client sees 400.
- PocketBase's default id rejects UUIDs. The chat widens the pattern. That is a papercut every client-supplied `crypto.randomUUID()` hits.
- Dates on the wire are PocketBase's layout, `2006-01-02 15:04:05.000Z`, because the column is `timestamptz` and the parser leaves those strings alone. The UI parses them by replacing the space with `T`.
- `@electric-sql/react` 1.0.57 peers React `>=18.3.1 <20`. `useOptimistic` is not in React 18.3.1. Pinning React 19 to use that API would mean dropping the stock React package or ignoring its peer dependency. The pending-row holder is the stand-in.
- The UI has to be rebuilt into `web/dist` before `go build`, or the binary serves the previous embed.
- Shape responses cannot go through the gzip middleware, or the live body sits in the compressor until the handler returns.

## Client API

Reading is the pleasant part. A shape is a URL, a table, and an optional `where`:

```ts
useShape({
  url: `${location.origin}/v1/shape`,
  params: { table: 'messages', where: 'channel = $1', params: { '1': channelId } },
})
```

`useShape` returns `data`, `isLoading`, and `isError`. Two tabs stay in sync because both hold a long-poll. Switching channels changes `params` and the hook subscribes to the other shape. That is the DX this bake-off is trying to keep, and it survived the move onto PocketBase without a wrapper client.

Writes are a second API, which is how Electric is documented and still the awkward half. The send handler builds the row, puts it in React state, and POSTs it to `/api/collections/messages/records`. The pending row is removed when `useShape` data contains that id. A failed POST removes it and puts the text back in the input. A successful POST is not rolled back if the shape is quiet: the stock client pauses the stream while the tab is hidden, and an 8 second "did the shape echo this?" timer was reporting those pauses as send failures. When the POST is fast, the message is on screen before the network returns. The boilerplate is about thirty lines, not a sync engine.

What it does not feel like:

- There is no offline queue. Killing the server fails the POST. The pending row is removed and the text goes back into the input. Coming back, both tabs converge because the shape resumes, not because a queue flushes.
- The stock client does not remember rows across a new `ShapeStream`. Resume at a saved offset delivers the **delta**. A caller who still holds the old rows merges them. A fresh `offset=-1` shape sees the whole log. The e2e test does that merge on purpose.
- `useShape` does not rerender when the socket drops, so the status pill also checks `lastSyncedAt` on a one-second tick.
- Joins are client-side. Authors, channels, and messages are three shapes. That stays pleasant at chat size and would get tedious for a graph of relations.

Overall: the read API is the reason to do this. The write path is plain and honest, a bit manual, and not magic. I would use it for a read-heavy UI with a simple POST beside it. I would not pretend it is a local-first database.
