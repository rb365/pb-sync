# Ease

One process. `go build -o bin/relay ./cmd/relay` produces the server and the chat UI. `./bin/relay serve --http 127.0.0.1:47221` is the only start command. SQLite lives under `pb_data/` (override with `--dir`). There is no Postgres, no zero-cache, and no second Node service at runtime.

Go, excluding tests, is 3,846 lines:

| Package | Lines | Job |
| --- | ---: | --- |
| `internal/syncer` | 728 | Websocket, poke framing, fanout |
| `internal/zql` | 660 | AST, memory eval, SQL fast path |
| `internal/store` | 1,764 | Replica, change log, epochs, push, diff |
| `internal/chat` | 261 | Named queries and mutators for the chat |
| `internal/wire` | 211 | Downstream messages and poke chunks |
| `internal/lexi` | 80 | Cookie encoding |
| `cmd/relay` + `ui` | 142 | PocketBase bootstrap and embedded UI |

Tests add about 700 lines. The React app is the stock client plus a small chat screen.

## Setup

1. `go build -o bin/relay ./cmd/relay`
2. `./bin/relay serve --http 127.0.0.1:47221`
3. Open the same URL in two tabs.

Rebuilding the UI is separate and only needed when `web/` changes: `cd web && npm ci && npm run build`. The Vite output is embedded from `ui/dist` and is committed so the Go build does not need Node. The client package is `@rocicorp/zero@1.11.3`.

`cd web && npm run dev` serves the UI on port 47231 and proxies `/sync`, `/api`, and `/healthz` to `127.0.0.1:47221`.

## Pain

- The protocol is particular. Poke bodies are binary chunks, not JSON, from protocol 52. A same-cookie poke cannot carry a row patch. The poke that advances a client's LMID has to carry that mutation's rows or the optimistic row disappears on rebase. Application errors still consume the LMID. Getting those three rules wrong looks like "sync is flaky" rather than a protocol error.
- Named queries in 1.11 do not send an AST. The server has to know `message.byChannel` means `where channelID = ? order by createdAt desc, id asc limit 120` plus the author relationship. The pleasant client API (`defineQueries`, `defineMutators`, `useQuery`) has a shadow registry in Go. Drift between the two shows up as an empty list or a transform error.
- `zero-cache` is not on GitHub anymore. The port had to be read out of the published npm tarball. The next protocol bump will be the same kind of archaeology. See the pinning note in `docs/GAPS.md`.
- PocketBase record ids are lowercase alphanumeric. Zero's usual `nanoid` and hyphenated UUIDs are rejected. The chat slices a UUID to 15 hex characters.
- The client has no API that means "stay offline." A clean socket close reconnects immediately. `POST /api/pause-sockets` sends `ServerOverloaded` with `maxBackoffMs: 500` and refuses new handshakes, which is the supported way to hold the offline window. The origin on that error has to be `zeroCache` or the client treats it as fatal and stops retrying.
- Two browser tabs share one IndexedDB and one leader socket unless `storageKey` differs. The demo keys storage by tab so each tab is a real client. That is a demo choice, not how a normal Zero app is set up.
- Historical diffs replay the change log in memory. The live window uses SQL. A client that is far behind on a large table pays for a full scan even though the poke only contains the new window.

## Client API

The client side is the nice part. `defineQuery` / `defineMutators` / `useQuery` describe the chat in one file (`web/src/zero.ts`). `zero.mutate(...).client` resolves when the optimistic row is local. `.server` resolves when this process has run the mutator. `useConnectionState` is a small state machine (`connecting`, `connected`, `disconnected`, `error`) and the UI can branch on it without reading the socket.

The cost is that the server does not execute that file. Someone has to keep `internal/chat` aligned with it, and a protocol mismatch fails the socket instead of degrading.
