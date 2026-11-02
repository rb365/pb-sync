# Wharf

A PocketBase process that speaks the Jazz cojson sync protocol, plus a small chat that uses the stock client.

Jazz 2.0 on GitHub `main` is a different alpha (Rust core, SSE). This binary follows **cojson 0.20.19** (`jazz-run sync`: `load`, `known`, `content`, `done`), which is the protocol named in the bake-off. `jazz-react` was folded into `jazz-tools/react` at that version. The server stores opaque headers and per-session transaction logs in SQLite. It does not decrypt them, and it does not verify signatures; receiving clients still do. Details are in [docs/GAPS.md](docs/GAPS.md).

## Run

```sh
./jazzpb
```

The binary listens on `http://127.0.0.1:43117`. Open that URL, then `?as=ada` in one tab and `?as=basil` in another. The first tab starts the harbor. Both tabs share it through the sync server. **Hold offline** closes the socket while you post; **Resume** lets the next reconnect land and the other tab catch up.

Build it with Go 1.27+ (PocketBase 0.40 requires it):

```sh
go build -o jazzpb .
```

`web/dist` is embedded, so the UI is already in the binary. Rebuild the UI only when `web/src` changes:

```sh
cd web && npm ci && npm run build && cd ..
go build -o jazzpb .
```

Data is written to `pb_data/` in the working directory. `GET /health` returns `ok`. The sync socket is `/sync` (and `/` if the request is a websocket upgrade). `GET /cojson/stats` returns stored CoValue, session, and transaction counts.

Any extra arguments are passed through to PocketBase, so `./jazzpb serve --http 0.0.0.0:43117` works.

## Tests

```sh
go test ./...
cd web && npm ci && node e2e/two-clients.mjs
```

The Go tests cover known-state diffing, content gaps and corrections, dependency order, 100KB chunking, delete sessions, reconcile, and a websocket ping plus `load`. The Node test starts `./jazzpb` and runs two `jazz-tools` 0.20.19 accounts: load, live delivery, a dropped socket, and reconnect.

## Bench

```sh
node bench/run.mjs
```

Writes `bench/out/results.json` and prints the same JSON. It measures this binary and stock `jazz-run sync` on the same machine. The table in [docs/RESULTS.md](docs/RESULTS.md) is from that run.

## Docs

- [docs/RESULTS.md](docs/RESULTS.md) — size, memory, latency, throughput, catch-up
- [docs/GAPS.md](docs/GAPS.md) — missing versus cojson 0.20.19
- [docs/EASE.md](docs/EASE.md) — lines of Go, setup, what hurt

## License

Our code is MIT (`LICENSE`). Jazz itself is MIT; see `NOTICE`. Nothing from garden-co/jazz is vendored.
