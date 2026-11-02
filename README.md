# Kindling

A small chat on a Replicache-style sync protocol. The server is PocketBase (Go, SQLite, one binary). The browser client is original: optimistic mutators, a pending log, push, pull, and poke.

The npm `replicache` package is not permissively licensed, so it is not installed here. See [docs/GAPS.md](docs/GAPS.md) for the license check and what this backend leaves out.

## Run

```sh
./pbchat serve --http=127.0.0.1:47321
```

Open http://127.0.0.1:47321. A second tab is a second client. Messages show up locally before the server answers, and the other tab follows over the poke stream.

Data lives in `pb_data` next to the binary, or wherever `--dir` points. The chat does not log in. A request with no `Authorization` header is the user `public`. The PocketBase admin UI is at `/_/`, signed in as `kindling@example.com` / `kindling-demo-pass`, only so a headless start does not open the installer. `localhost` is rejected by PocketBase's email check.

## Build

Go 1.24 or newer, and Node for the UI. The binary embeds `web/dist`, which is already in the tree.

```sh
cd web && npm ci && npm run build && cd ..
CGO_ENABLED=0 go build -ldflags="-s -w" -o pbchat .
./pbchat serve --http=127.0.0.1:47321
```

While changing the UI, run the binary as above and `npm run dev` inside `web`. Vite listens on port 47322 and proxies push, pull, poke, and `/api` to 47321.

## Protocol

Row versioning, as described in the Replicache backend docs. Each domain row has a monotonic version. A pull stores the key-to-version map that client was shown and the next pull diffs it. The view is every channel plus the newest N messages in each channel (default 120, `0` means all). A single global version cannot express that window without shipping the rest of the channel, and SQLite already serializes writers, so the global-version lock would not add concurrency.

| | |
| --- | --- |
| `POST /replicache-push` | Mutations with `clientID` / `id`. The server re-runs the mutator. `lastMutationID` and the effects commit in one SQLite transaction. |
| `POST /replicache-pull` | Cookie `{order, cvrID}` and a patch of `put`, `del`, and `clear`. |
| `GET /replicache-poke` | Server-sent events. `event: poke` with `data: {}`. No row contents. |
| `GET /api/health` | PocketBase health. |
| `GET /api/kindling` | Name, strategy, schema version. |

Mutators, named the same on both sides: `createChannel`, `createMessage`, `deleteMessage`, `setWindow`. Deletes are hard deletes. The diff emits `del`.

`POST /api/bench/seed` and `POST /api/bench/window` exist for the benchmark. They are not authenticated.

## Tests and bench

```sh
go test ./internal/repsync/
node --test e2e/two-clients.test.mjs
node bench/bench.mjs
```

The bench writes [bench/latest.json](bench/latest.json) and [docs/RESULTS.md](docs/RESULTS.md).

## Layout

| Path | What |
| --- | --- |
| `main.go` | PocketBase process, migrate, embedded UI |
| `internal/repsync` | Push, pull, poke hub, mutators, SQLite schema |
| `internal/httpapi` | HTTP routes |
| `client/` | `ReplicacheLite` (memory or IndexedDB) |
| `web/` | React chat |
| `e2e/` | Two Node clients against the binary |
| `docs/` | Results, gaps, and what it took to stand up |

Our code is MIT. PocketBase is MIT and attributed in [NOTICE](NOTICE).
