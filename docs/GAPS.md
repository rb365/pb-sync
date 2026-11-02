# Gaps

What this is, measured against Replicache's documented backend and the npm client, as of 2026-11-02. Effort below is scope (which pieces would have to change), not a schedule.

## License, and why the client is ours

Checked against the published package, not a blog post.

- `npm view replicache@15.3.0 license` is `https://roci.dev/terms.html`. That is not MIT, Apache-2.0, or BSD.
- The file shipped as `LICENSE` inside the npm tarball says: "Source code in this repository is licensed according to the Replicache Terms of Service. All source code is Copyright (c) Rocicorp LLC unless otherwise noted at the beginning of the file."
- `https://github.com/rocicorp/replicache` is archived, last pushed 2022-05-07, and the GitHub API reports `license: null`. `raw/.../main/LICENSE` returns 404. The README there is a pointer at the docs, not the client source.
- Rocicorp's terms (effective 16 November 2026, last updated 16 October 2026) say Zero and Replicache are open source under "their open-source licenses," and that the terms do not change those licenses. The artifact that actually ships still points at the terms and does not include an OSI license grant.

So the package is not permissively licensed in a way this bake-off can vendor or `npm install`. Nothing from it is in the tree. `client/replicache-lite.js` is an original client with the same shape: local mutators, a pending log, push, pull, rebase, and a contentless poke that triggers pull. It was not wire-tested against `replicache@15.3.0`. A mismatch that only the official client would hit is possible.

To use the official client later: confirm a permissive LICENSE file actually landed in the npm tarball (the terms page alone is not that), then point `pushURL` / `pullURL` / `pokeURL` at the routes already mounted. The server speaks the documented JSON. The client swap is the remaining work, plus a diff of cookie and error handling against that version.

## Strategy

Row versioning, not global version. Justified in `internal/repsync/types.go` and in [RESULTS.md](RESULTS.md): the initial-load benchmark is the newest 120 of 5,000, which is a partial client view. Global version would ship the whole channel, and the docs' global lock does not help when SQLite already has one writer.

What row versioning here does not include from a full backend:

- **No per-user read filter.** Every client of a profile sees the same window. Auth is "Bearer token equals a valid id and owns the client group," and a missing header is the user `public`. PocketBase users are not wired to `Authorization`. Closing that means a real auth record on the group, and a `WHERE` in the client view. The diff machinery stays.
- **One window, not a cursor.** `setWindow` changes N. Rows that fall out of the newest-N query are `del`'d from that client's view and stay in SQLite. There is no `loadMore` key. Adding one is another query input stored next to `messageLimit`, and a second CVR key range.
- **Queries are rerun, not differentially subscribed.** Each pull rebuilds the client view (channels, plus a window function over messages) and diffs it against the stored CVR. Replicache's server samples do the same for small schemas. Subscription-aware diffing would be a new planner in front of `pull.go`.
- **CVRs live in SQLite**, last 8 versions per group. The docs often put them in Redis and treat loss as a reset. Loss here (deleted rows, or a cookie this process does not know) already resets: `clear` plus full puts, and `order` moves forward. Moving CVRs to another store is a storage swap behind `pull.go`, not a protocol change.
- **Poke is a process-local broadcast.** Every connected SSE client is told to pull. There is no per-user channel and no poke across processes. A second `pbchat` would not see the other's writes except through SQLite, and would not poke. Fan-out needs a shared bus and a filter on who is affected.
- **No schema fork.** Unknown `schemaVersion` returns `{error:"VersionNotSupported", versionType:"schema"}` with HTTP 200. The docs' "fork the backend on schema version" is not implemented. That is a second copy of the mutators and the client view, selected by the request field.

## Protocol differences to know about

- **Future mutation ids.** The checklist sometimes says to ignore an id greater than `lastMutationID + 1`. The row-version steps say to error. This server returns HTTP 409 and rolls the whole batch back, so a gap is not skipped and later ids in the same push are not applied. The client retries the batch. Treating the gap as a skip would be a few lines in `processMutation` and would be the wrong call for a log that must stay contiguous.
- **`VersionNotSupported` is HTTP 200 with the documented body.** Some older notes say to ignore an unexpected `pushVersion`. The current protocol tells the client to reset when the body says `VersionNotSupported`. Our client treats that as permanent and does not retry. An official client that ignores the body and retries forever would loop. That is one of the reasons the official client was not declared compatible.
- **Permanent mutator errors advance `lastMutationID` and drop the effects.** Temporary errors abort the transaction and advance nothing. That matches the docs. The set of permanent cases is small: unknown mutator name, bad ids, a message whose channel does not exist, a window limit below zero.
- **Push response body is empty on success.** The client does not drop pending on push 200. It drops them from `lastMutationIDChanges` on pull. That is the documented rebase.
- **Clock.** `createdAt` is client millis, clamped to `(0, now+24h]`. It is not a total order. The window breaks ties with id.

## Client gaps versus npm Replicache

- No shared client group across tabs, no leader election, no shared IndexedDB. Each tab is its own `clientID` and `clientGroupID` (`sessionStorage` plus `kindling-<tab>`). Two tabs sync through the server, which is what the demo wants, and they do not coalesce pushes the way one Replicache profile with several tabs does. Leader election is a storage and lock protocol in the client; the server already accepts many clients in one group.
- No index API, no `experimentalWatch`, no puller/pusher hooks, no auth token refresh hook beyond `getAuth`.
- Mutators are duplicated. `client/mutators.js` writes the local map. `internal/repsync/mutators.go` writes SQLite. They are not generated from one source. The server result wins on pull. Sharing them would be a codegen step or a shared description both sides interpret. The four mutators are short; the risk is drift, which the e2e test covers for create and delete.
- Poke is parsed from a `fetch` stream of SSE, not `EventSource` and not a WebSocket. The docs allow any contentless hint. WebSocket would be a second route next to `handlePoke`.
- No git-style history, no undo stack beyond the pending log, no conflict handlers other than "server mutator wins, then pending is replayed."

## App and binary

- The chat is channels, messages, and an author name. No threads, reactions, typing, or read receipts.
- `POST /api/bench/seed` and `POST /api/bench/window` are open. They should not be mounted in a deployment that is not a benchmark. Removing them is the `Register` call in `internal/httpapi/routes.go`.
- The binary is about 24.5 MiB because PocketBase's admin UI is compiled in. The chat bundle is small next to that. A build tag that omits `/_/` would be a PocketBase configuration change, not a sync change.
- Rate limits are PocketBase defaults (left alone). Body size is PocketBase's default limit.
- `WriteTimeout` is set to 0 so the poke stream is not cut off at five minutes. That also means a stuck handler is not killed by that timeout.

## What already matches

Push with `clientID` and mutation id. Server-authoritative re-run. `lastMutationID` stored with the effects. Ids at or below `lastMutationID` ignored. Cookie with `order`. Patches `put` / `del` / `clear`. Empty patch when the CVR is unchanged. Order does not go backwards. Hard delete. Poke with an empty payload. Optimistic local apply, rebase on pull (patch onto the base, drop confirmed pending, replay the rest).
