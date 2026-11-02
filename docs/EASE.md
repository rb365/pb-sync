# Ease

What it took to put a Replicache-style sync loop on PocketBase, counted in this tree on 2026-11-02 with `wc -l`.

## Lines

| | Lines |
| --- | --- |
| Go, protocol and HTTP, excluding tests | 1,547 |
| Go tests (`internal/repsync/engine_test.go`) | 473 |
| Go total | 2,020 |
| Client (`client/*.js`) | 587 |
| Client types | 54 |
| React chat (`web/src`) | 564 |

The Go split is `main.go` 79, `internal/httpapi/routes.go` 168, and `internal/repsync` 1,300 without the test file (schema 233, pull 412, mutators 201, engine 138, types 156, push 104, hub 56). Pull is the long part: client-view query, CVR diff, and chunked value fetch. Push is short because the mutators and the transaction wrapper sit beside it.

## Processes

Production is one process.

```sh
./pbchat serve --http=127.0.0.1:47321
```

That process migrates SQLite, serves push, pull, and the poke SSE stream, and serves the chat from the embedded `web/dist`. PocketBase's admin UI is on the same port at `/_/`.

Development of the UI is two processes: that binary, and `npm run dev` in `web/` (Vite on 47322, proxying the API). Tests spawn the binary themselves and stop it.

There is no Redis, no separate poke service, and no database process. SQLite is a file in `--dir` (default `pb_data`), via `modernc.org/sqlite` with `CGO_ENABLED=0`.

## Setup

1. Go 1.24 or newer. The module line is `go 1.24.0`. This environment's default `go` was 1.22 and the toolchain downloaded 1.24 to compile PocketBase.
2. Node 22 for the UI, the e2e test, and the bench. The server binary does not need Node at runtime if `web/dist` is already built.
3. `cd web && npm ci && npm run build`.
4. `CGO_ENABLED=0 go build -ldflags="-s -w" -o pbchat .`
5. `./pbchat serve --http=127.0.0.1:47321`

`go build` fails if `web/dist` is missing, because `main.go` embeds it. The dist output is committed so a Go-only checkout still builds.

Tests:

```sh
go test ./internal/repsync/
node --test e2e/two-clients.test.mjs
```

## Pain

- **The license stop.** The first design was "keep the Replicache client." The published npm license is a terms URL, and the GitHub repo has no license, so the client had to be written. That is the largest DX miss versus the brief. Details in [GAPS.md](GAPS.md).
- **SSE versus PocketBase's write timeout.** The default `WriteTimeout` is five minutes and closes the poke stream. `main.go` sets it to 0. Easy to miss, and it disables that timeout for every handler.
- **Mutators twice.** JavaScript for the optimistic local store, Go for the server. Four functions, easy to drift. The e2e test is what catches a create or delete that only one side implements.
- **`go:embed` wants a built UI.** Changing a button means `npm run build` before the binary the browser hits will show it. The Vite proxy exists so that loop is not required while editing.
- **Installer.** A fresh PocketBase wants to open a browser and create a superuser. The serve hook creates `kindling@localhost` and clears `InstallerFunc` so bench and e2e stay headless.
- **One SQLite writer.** `RunInTransaction` uses PocketBase's nonconcurrent connection (`MaxOpenConns` 1). That makes `lastMutationID` updates safe and caps throughput. The 1,000-message burst is one transaction; the measured end-to-end rate is in [RESULTS.md](RESULTS.md). Most of that wall time was the client awaiting 1,000 local mutates before releasing the push.
- **CVR rows grow with the view.** A full-history profile (window 0) stores a key-to-version entry per message. The default window of 120 keeps that map small. The bench turns the window off only for the latency, burst, and catch-up numbers, and uses a fresh database for the 120-of-5,000 load.
- **Admin UI weight.** The 24.5 MiB binary is mostly PocketBase, not the chat.

## Client API

Pleasant for the chat, and thinner than Replicache.

```js
const rep = await ReplicacheLite.open({
  pushURL: "/replicache-push",
  pullURL: "/replicache-pull",
  pokeURL: "/replicache-poke",
  schemaVersion: "chat-v1",
  mutators,
  storage, // idbStorage(name) or memoryStorage()
});

await rep.mutate.createMessage({ id, channelID, author, body, createdAt });
rep.subscribe(async (tx) => tx.scan("message/"), (rows) => { /* ... */ });
rep.setConnected(false); // keep mutating; flush on true
```

`mutate.*` returns when the local store has applied the change, not when the server has. The React screen reads `pendingMessageIDs()` to show "sending". `subscribe` replays pending on top of the last pulled base, which is the rebase rule (do not paint a patch on top of unconfirmed mutations). `ready` resolves after the first successful pull.

What is awkward compared with the real client: no indexes, so the chat scans prefixes and sorts in the subscriber; tabs do not share a client group; `holdSync` exists for the bench and is not part of the documented Replicache surface; auth is an optional `getAuth()` header rather than a login flow. For four mutators and a prefix scan, the call sites in `web/src/App.tsx` stay small.
