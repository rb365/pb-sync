# Gaps against upstream Zero

Pinned client: `@rocicorp/zero@1.11.3` (published 2026-10-23, git tag `zero/v1.11.3`, commit `e91e55f05b7a2c631f77238e1dd6fadf1029a538`). `PROTOCOL_VERSION` is 53. This server speaks 53 only.

Upstream zero-cache (Node) sits in front of Postgres. It does not run the application's TypeScript. It forwards custom mutations to the app's push URL and asks the app's query URL to turn a named query into an AST, then hydrates that AST from the replica. The TypeScript for zero-cache was removed from GitHub on 2026-09-30. This port follows the compiled 1.11.3 sources that still ship inside the npm tarball. Nothing from that tree is vendored here.

The bake-off asked for one PocketBase process and SQLite as the replica, with no Postgres. That changes the shape of the server on purpose.

## What works

- Sync websocket at `/sync/v53/connect`, including the `Sec-WebSocket-Protocol` header (URL-encoded base64 JSON).
- `connected`, binary poke chunks (message type byte `0`, then a JSON array of poke-part bodies), `pokeStart` / `pokeEnd`.
- Lexicographic CVR cookies (`00`, `01`, `0a`, `110`, …). A null cookie is an empty replica.
- Named query registration (`changeDesiredQueries` puts with `name` + `args`, no AST). The hash is echoed, not recomputed.
- Row patches: full-row `put`, primary-key `del`. Related authors are separate `author` rows.
- Custom mutator push, LMID per client, client groups, `pushResponse`, and the poke that advances LMID together with the row change so the client can rebase.
- Already-processed mutations do not reapply. An LMID gap returns `oooMutation`. An application error rolls the row writes back and still consumes the LMID, so the optimistic row rebases away.
- CRUD `_zero_crud` ops (insert, upsert, update, delete) in addition to the named mutators the demo uses.
- Pull for mutation recovery of another client group: cookie and LMID changes, empty patch.
- Change log written from PocketBase record hooks inside the same transaction as the write.
- SQL fast path for equality / AND / order / limit / one relationship hop, so a 5,000-row channel does not put every row on the wire.

## What is missing

| Area | Upstream | This server | What it would take |
| --- | --- | --- | --- |
| Replica | Postgres, logical replication into zero-cache | SQLite is the source of truth. PocketBase collections are the replica. | A Postgres source plus a replication slot, or accepting SQLite as the database. |
| View maintenance | Incremental view maintenance in zero-cache | Recompute the desired queries and diff against the last epoch shipped to that client. | Porting the IVM pipeline. That is the bulk of zero-cache. |
| Query planning | App returns an AST over HTTP; zero-cache plans it | In-process Go registry (`internal/chat`) for `channel.list`, `author.all`, `message.byChannel` | Either keep the registry or HTTP-forward to a TS query endpoint. |
| Custom mutators | Forwarded to the app push URL, which runs the user's TS | Same Go registry re-runs `author.ensure`, `channel.create`, `message.send` | HTTP forward, plus a place for the TS to run. That is a second process. |
| ZQL | Full operator set, junctions, exists, unions, expressions, permissions-aware rows | Subset. Memory evaluator: comparisons, AND/OR, case-sensitive LIKE, one-hop EXISTS, one-hop related, order, limit, start. SQL path: equality, AND, order, limit, one related hop with no child filter. | More operators as queries need them. Junctions and expression trees are the expensive part. |
| Permissions | Row-level rules compiled into the pipeline | None. Any connected client can read and write the chat tables. | A policy evaluator in front of `SyncFor` and `Push`. |
| Auth | Token on the socket, refreshed with `updateAuth` | `updateAuth` is ignored. `userID` is whatever the client sends. | Verify a token and thread the user into the registry. |
| Protocol range | Servers advertise a supported range. Clients from protocol 30 up can still negotiate; poke parts were JSON through 51 and became binary chunks at 52. | Only 53. Anything else gets `VersionNotSupported` and the client reloads. | A JSON poke-part encoder if an older client has to connect. |
| TTL | Queries expire out of the CVR | TTL is stored and echoed. Nothing expires. | A sweeper. The demo uses the default 5 minute TTL and never drops a query while the view is mounted. |
| Inspector, metrics, litestream, sharding, CVR database, zero-deploy | Present in zero-cache | Absent | Not required for the chat. |
| Mutation result cleanup | `_zero_cleanupResults` is forwarded to the app | Accepted as a no-op. Results stay in `zero_mutation`. | Delete rows up to the acked id. |
| Schema changes | zero-deploy migrations, schema version in the poke | Client schema is checked on first connect (tables, primary key `id`, `message.createdAt` number). No migration tool. | A checked schema hash and a migration story. |
| Leader tab | One tab owns the socket; followers forward queries | The demo sets a per-tab `storageKey`, so each tab is its own client group and the server fans out. Default Zero leader election is unchanged if you omit that. | Nothing, unless a shared IDB is required. |

## Protocol-version pinning

`1.11.3` is pinned exactly in `web/package.json`, not with a caret. The server constant is `wire.ProtocolVersion = 53`. A later `@rocicorp/zero` that bumps `PROTOCOL_VERSION` will connect to `/sync/v<new>/connect` and this server will reject it. The cookie format, poke chunk framing, and LMID-in-the-same-poke rule are coupled to that release. Moving the pin means re-reading the compiled client, not just bumping the number.

`MIN_SERVER_SUPPORTED_SYNC_PROTOCOL` on this client is 30, but the server does not implement the older JSON poke-part framing, so an older client would fail closed as well.
