# Filament

One PocketBase process that speaks the [ElectricSQL](https://github.com/electric-sql/electric) HTTP shape API, plus a small chat on the stock client.

Electric stays the read path. Sends are ordinary PocketBase record creates. The composer draws the message immediately and drops that pending row when the shape echoes it. There is no offline queue: a send while the server is down fails and stays on screen as an error.

Pinned clients, recorded 2026-11-02:

- `@electric-sql/client` 1.5.28
- `@electric-sql/react` 1.0.57
- React 18.3.1, because `@electric-sql/react` peers `>=18.3.1 <20`

## Run

Go 1.27 or newer (PocketBase 0.40). From this directory:

```sh
go build -o pocket-electric .
./pocket-electric serve --http=0.0.0.0:8097
```

Open http://127.0.0.1:8097. The UI is embedded from `web/dist`. Data lives in `./pb_data`. The first boot creates `authors`, `channels`, and `messages`, all public, and seeds two rooms.

`GET /v1/shape` is the shape log. `POST /api/collections/messages/records` is a write. `GET /api/health` is the health check.

## Develop the UI

```sh
cd web && npm install && npm run dev
```

Vite proxies `/v1` and `/api` to port 8097. Rebuild `web/dist` (`npm run build` in `web/`) before `go build` when the UI changes. `web/dist` is committed so a clone can build the binary without Node.

## Tests

```sh
go test ./...
npm install
node --test --test-force-exit e2e/sync.test.mjs
```

`--test-force-exit` is only so Node can quit after the Electric client leaves a long-poll open. The test itself is the two-client script: subscribe, write, live delivery, drop, resume, converge.

## Bench

```sh
npm install
node bench/run.mjs
```

That rebuilds the binary, writes `bench/results.json`, and prints the same JSON. The write-up is [docs/RESULTS.md](docs/RESULTS.md). Gaps against upstream Electric are in [docs/GAPS.md](docs/GAPS.md). Size and setup notes are in [docs/EASE.md](docs/EASE.md).

## What the shape endpoint does

`GET /v1/shape` takes `table`, `where`, `columns`, `params`, `replica`, and `log`. `offset=-1` is the first snapshot for `log=full` (the default). A later request sends the `electric-handle` and `electric-offset` from the previous response. `live=true` long-polls for about 20 seconds. A caught-up response is HTTP 200 with an `up-to-date` control message, not 204. A stale handle is 409 with a `must-refetch` control message. `live_sse=true` is Server-Sent Events. `subset__*` or `POST /v1/shape` reads a page of the live table without appending to the log. `DELETE /v1/shape` rotates the handle (202).

The change log is append-only, one row per shape, written from PocketBase record hooks.
