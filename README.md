# Relay

A standup chat on [Rocicorp Zero](https://github.com/rocicorp/mono) `@rocicorp/zero@1.11.3` (sync protocol 53), with the zero-cache / Postgres pair replaced by one PocketBase process and SQLite.

Upstream zero-cache does not run your mutators. It forwards custom mutations to your push URL and asks your query URL to turn a named query into an AST. This process inlines both, because the bake-off is one binary and the replica is SQLite. The wire protocol (pokes, row patches, desired queries, LMID, rebase) follows the 1.11.3 client. What is not ported is listed in [docs/GAPS.md](docs/GAPS.md).

Our code is MIT. The protocol is Apache-2.0. See [NOTICE](NOTICE).

## Run

```bash
go build -o bin/relay ./cmd/relay
./bin/relay serve --http 127.0.0.1:47221
```

Open http://127.0.0.1:47221 in two tabs. The name is stored for this browser, so the second tab skips the gate. Notes in General show up in the other tab, and the sender sees them before the server answers. **Cut socket** holds the sync endpoint for about eight seconds so a note can be queued offline. Zero retries on its own and the tabs converge.

Each tab uses its own `storageKey`. A normal Zero app shares one IndexedDB across tabs and only the leader holds the socket. The per-tab key is what makes the second tab a second client.

The UI build in `ui/dist` is embedded in the binary. Rebuild it only if you change `web/`:

```bash
cd web && npm ci && npm run build
```

`npm run dev` in `web/` serves the UI on port 47231 and proxies the socket to `:47221`.

Data is `pb_data/` in the working directory (`--dir` overrides it).

## Tests

```bash
go test ./...
node e2e/two-clients.mjs
```

The Node test starts its own server, opens two `@rocicorp/zero` clients with an in-memory store, checks a live note, pauses the socket, sends while the sender is offline, then waits for both clients to converge.

## Bench

```bash
node bench/run.mjs
```

Writes [docs/RESULTS.md](docs/RESULTS.md). The script builds nothing; it expects `bin/relay`.

## Layout

- `cmd/relay` — PocketBase process, sync route, embedded UI
- `internal/syncer` — protocol 53 websocket
- `internal/store` — SQLite replica, change log, epochs, mutator push
- `internal/zql` — the ZQL subset the chat needs
- `internal/chat` — `channel.list`, `message.byChannel`, `author.all`, and the three mutators
- `web/` — React / Vite chat on the stock client
