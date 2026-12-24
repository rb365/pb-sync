# Ease of building

`instant-pb` is one PocketBase process that speaks the Instant session protocol and stores triples in SQLite. The chat UI is the stock `@instantdb/react` SDK, vendored and unmodified, pointed at that process.

## Lines of Go

Counted with `wc -l` on `*.go`, excluding `third_party/`.

| Area | Lines |
| --- | --- |
| Server (`cmd/` + `internal/`, no tests) | 3,782 |
| Go tests | 702 |
| Benchmark harness (`bench/main.go`) | 905 |
| Total | 5,389 |

The largest files are the InstaQL subset (`internal/store/query.go`, 1,070) and transactions (`internal/store/transact.go`, 873). The websocket session loop is `internal/realtime/realtime.go` (690). PocketBase itself is a dependency, not counted here.

## Processes

One. `./instant-pb` is the API, the websocket, SQLite, and the PocketBase admin shell. There is no Postgres, no Clojure service, and no sidecar. `pb_data/instant.db` is a second SQLite file inside PocketBase's data directory, opened by the same process.

The example chat is a separate Vite dev server (`npm run dev`, port 47331). It is only the browser UI. Production can serve the built static files from anywhere; they are not part of the backend process.

## Setup

1. Install Go 1.27 or newer. PocketBase v0.40 requires it. CGO is not required (`modernc.org/sqlite`).
2. `CGO_ENABLED=0 go build -ldflags "-s -w" -o instant-pb ./cmd/instant-pb`
   Optional CGO driver: `CGO_ENABLED=1 go build -tags 'cgo_sqlite,no_default_driver' -ldflags "-s -w" -o instant-pb ./cmd/instant-pb`
3. `./instant-pb`  
   Listens on `0.0.0.0:8457` and writes `./pb_data`. `./instant-pb serve --http 127.0.0.1:8457 --dir ./pb_data` is the same thing with explicit flags.
4. `npm install` then `npm run dev` for the chat. Open `http://127.0.0.1:47331`. The page uses app id `aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa`, which the server seeds with channels, profiles, messages, and `#general`.
5. `npm run e2e` drives two vendored `@instantdb/core` clients against a throwaway server on port 18641.
6. `go run ./bench -bin ./instant-pb` writes `bench/last-run.json` and `docs/RESULTS.md`.

Health check: `GET /_instant/health`.

## Pain points

- The wire format is join-rows of triples. The client re-runs InstaQL locally. A server that returned `{ messages: [...] }` would not light up `useQuery`. That only became obvious from `Reactor.js` and `instaqlResult.js`.
- The client will not derive `websocketURI` from `apiURI`. Forgetting the socket URL sends the browser at Instant's hosted socket.
- If the first frame never arrives, the client falls off the websocket onto `/runtime/sse`. That route does not exist. Anything that closes a fresh socket in silence strands reconnects.
- Attr ids are part of the protocol. Two browsers that invent the same etype and label at once can collide. Seeding the chat schema at startup avoids it.
- String order is not `Intl.Collator`. Numeric fields are safe. The chat orders `createdAt`.
- A directory named `vendor/` at the repo root forces Go into `-mod=vendor` and refuses module downloads. The snapshot lives in `third_party/instant` for that reason.
- The Node SDK thinks it is running in a browser only when `window` exists, reads `localStorage` at import, and imports `./file.js` paths that are TypeScript sources. The end-to-end test needs a preload (`fake-indexeddb`, `window`, `navigator`) and `tsx` path aliases. Two reactors in one process share the IndexedDB name `instant_<appId>_6`.
- PocketBase makes the binary about 26 MiB and the idle RSS about 28 MiB. Most of that is the admin shell (templates, mail, image handling), not the triples store. The trade is one familiar process and a large binary.
- Guest users are not `$users`. The example models authors as `profiles` so it does not pretend auth exists.
- `offset` / cursors error instead of returning a page. That is louder than the client's silent `[]`, and it is still a hole.

## Client API

Pleasant, because it is the real Instant client.

```ts
const db = init({
  appId,
  schema,
  apiURI: `http://${location.hostname}:8457`,
  websocketURI: `ws://${location.hostname}:8457/runtime/session`,
})

db.useQuery({
  messages: {
    $: { where: { channel: channelId }, order: { createdAt: 'desc' }, limit: 50 },
    author: {},
  },
})

db.transact([
  tx.messages[id()].update({ body, createdAt: Date.now() }),
  tx.messages[id()].link({ author: profileId, channel: channelId }),
])
```

`schema` is what makes `author` a single object (`has: 'one'`) instead of an array. `useQuery` returns `isLoading`, `data`, and `error`. `transact` resolves on `transact-ok`. The optimistic row is on screen before that, and a reload paints the IndexedDB cache before the socket catches up. `db.useConnectionStatus()` is the pill in the chat.

The rough edges are at the boundary, not in the query language: both URIs, a UUID app id, no magic-code login, no file upload, no presence, and no cursor pagination. Inside the supported subset the calls are the ones Instant apps already write.
