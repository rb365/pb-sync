# instant-pb

A PocketBase process that speaks the [InstantDB](https://github.com/instantdb/instant) session protocol and stores triples in SQLite. The unmodified `@instantdb/react` client (vendored in this repo) runs against it: InstaQL queries, `db.transact`, optimistic updates, the IndexedDB cache, and live queries.

One binary. No Postgres. No Instant hosted service.

The client does not receive a result tree. It receives join-rows of triples and runs InstaQL locally. `docs/PROTOCOL.md` is the message list. `docs/GAPS.md` is what is missing.

New code is MIT (`LICENSE`). The vendored client stays Apache-2.0 (`third_party/instant/LICENSE.md`, commit `b97a1164fdc51f13498df68c3188801576c7b27d`, v1.0.67). See `VENDORED.md`.

## Run the server

Go 1.27 or newer. CGO is not required. The default driver is pure-Go `modernc.org/sqlite`.

```bash
CGO_ENABLED=0 go build -ldflags "-s -w" -o instant-pb ./cmd/instant-pb
./instant-pb
```

Optional driver builds:

```bash
# C SQLite via mattn/go-sqlite3
CGO_ENABLED=1 go build -tags 'cgo_sqlite,no_default_driver' -ldflags "-s -w" -o instant-pb ./cmd/instant-pb

# SQLite Wasm translated to Go, still CGO-free
CGO_ENABLED=0 go build -tags 'ncruces_sqlite,no_default_driver' -ldflags "-s -w" -o instant-pb ./cmd/instant-pb

# Tailscale's CGO driver
CGO_ENABLED=1 go build -tags 'tailscale_sqlite,no_default_driver' -ldflags "-s -w" -o instant-pb ./cmd/instant-pb

# zombiezen on instant.db only; PocketBase stays on modernc
CGO_ENABLED=0 go build -tags zombiezen_sqlite -ldflags "-s -w" -o instant-pb ./cmd/instant-pb
```

`no_default_driver` keeps PocketBase from also linking `modernc.org/sqlite` on the replacement `database/sql` builds. The CGO builds need a C compiler.

That listens on `0.0.0.0:8457` and stores data in `./pb_data` (`instant.db` plus PocketBase's own files). Explicit flags win:

```bash
./instant-pb serve --http 127.0.0.1:8457 --dir ./pb_data
```

`GET /_instant/health` answers after SQLite does.

The chat app id `aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa` is seeded on startup with `channels`, `profiles`, `messages`, and a `#general` channel. Any other UUID is created empty on the first `init`.

## Run the chat

```bash
npm install
npm run dev
```

Vite serves the example at [http://127.0.0.1:47331](http://127.0.0.1:47331). Give yourself a name, send a message, and open a second tab with a different name. Both tabs show the same room. A send shows up locally before the ack, and a reload paints the IndexedDB cache before the socket syncs.

The page sets both `apiURI` and `websocketURI`. The client will not invent the socket URL from the HTTP URL.

## Tests

```bash
go test ./internal/...
npm run e2e
```

`go test` covers the query compiler and the triples store (where, order, limit, links, unique rollback, lookups, deep-merge). `npm run e2e` starts a throwaway server and drives the vendored `@instantdb/core` client through a query, a transaction, a live update between two clients, and a reconnect after the socket is dropped.

The same Go tests under the other drivers:

```bash
CGO_ENABLED=1 go test -tags 'cgo_sqlite,no_default_driver' ./internal/... ./cmd/instant-pb
CGO_ENABLED=0 go test -tags 'ncruces_sqlite,no_default_driver' ./internal/... ./cmd/instant-pb
CGO_ENABLED=1 go test -tags 'tailscale_sqlite,no_default_driver' ./internal/... ./cmd/instant-pb
CGO_ENABLED=0 go test -tags zombiezen_sqlite ./internal/...
```

## Benchmark

```bash
go run ./bench -bin ./instant-pb
```

Writes `bench/last-run.json` and `docs/RESULTS.md`: binary size, idle RSS, cold start, write-to-second-client latency, a 1,000-message burst, the newest 120 of 5,000 messages, and catch-up after 500 missed messages. `docs/EASE.md` is the notes on size, process count, and the client API.

SQLite stays at `synchronous=NORMAL`.

`bench/compare_sqlite_drivers.sh` builds all five drivers, runs the suites, and writes a side-by-side report. `bench/profile_sqlite_drivers.sh` records CPU, heap, and allocs profiles. See `docs/CGO_SQLITE.md`.

## Layout

| Path | What |
| --- | --- |
| `cmd/instant-pb` | PocketBase process |
| `internal/store` | Triples, InstaQL subset, transactions |
| `internal/realtime` | Websocket session and guest HTTP |
| `internal/perm` | Allow-all checker, the later CEL seam |
| `internal/demo` | Seeded chat schema |
| `examples/chat` | React room |
| `e2e` | Node client test |
| `bench` | Bake-off measurements and the five-driver SQLite comparison |
| `third_party/instant` | Vendored Instant client |
