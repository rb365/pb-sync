# Gaps

Everything below is unimplemented or only sketched. Sizes are engineering size (how much design and code), not calendar time. The permissions seam is `internal/perm.Checker`. The default is `AllowAll`.

## Permissions (medium)

`CheckQuery` and `CheckTransact` run before SQLite. A later checker can compile rules with `cel-go`. Bindings that match PocketBase record rules:

- `auth.id`, `auth.email` — the app user authenticated by the init refresh token
- `data` — the row being read
- `newData` — the row being written

Instant's rule language is per namespace and can see linked rows. PocketBase rules are per collection. The checker interface is the seam; the CEL programs, the rule table, and the "which triples is this query allowed to return" decision are the work. Whole-query allow/deny is the smaller half. Row filters that have to drop triples are the larger half of this item.

`__admin-token` is parsed and ignored. When a real checker exists, a valid admin token should skip it. That part is small.

## Auth (large) and the PocketBase bridge (medium)

Implemented today: anonymous `init`, `POST /runtime/auth/sign_in_guest`, `POST /runtime/auth/verify_refresh_token`, and `POST /runtime/signout`. Guest users are `app_users` rows. They are not `$users` triples, and the chat example does not use them. Authors are `profiles` entities.

Not implemented: magic-code email, OAuth redirect and code exchange, refresh-token rotation, `$users` / `$files` system namespaces, and session upgrade when a token appears after `init`.

PocketBase auth would map like this, and does not yet:

- PocketBase auth record id → `$users` entity id
- PocketBase auth token → the `refresh-token` field on `init`
- PocketBase record rules → the CEL checker above

Wiring that bridge, without building Instant's full auth stack, is medium. Building magic codes and OAuth is large because it needs mail, redirect URLs, and the `$users` triple model the client already understands.

## Files (large)

`db.storage.uploadFile` posts to `/storage/upload` and the client has signed upload and download URLs. None of those routes exist. PocketBase has its own file storage; pointing Instant's `$files` namespace at it is a separate design (path layout, content types, auth).

## Presence, rooms, topics, cursors, streams (large)

The reactor sends `set-presence`, `join-room`, `leave-room`, `publish-topic`, and stream ops. This server answers `not-supported`. A faithful port is a second protocol surface (ephemeral state, peer ids, room fanout) and is larger than the query/transaction core.

## Aggregates (medium)

The client can ask for counts and other aggregates on a query. The server does not compute an `aggregate` block. `instaql` skips those keys when the server omits them, so the UI shows no aggregate rather than a wrong one. Computing them means another pass over the filtered entity set and a wire field the client already understands.

## Pagination cursors (medium)

`offset`, `before`, and `after` return `validation-failed` on purpose. The client shows `[]` unless `page-info['start-cursor']` is set, so a silent empty page would look like success. Cursors need an encoding that survives the id-then-value order, `has-next-page?` / `has-previous-page?`, and the infinite-query client (`subscribeInfiniteQuery`). `limit` / `first` / `last` already work.

## Nested where and dotted paths (medium)

`{ author: { name: "Ada" } }` and `"author.name"` are `validation-failed`. The client treats a nested object as a path. Supporting it means compiling those paths into ref joins. One-level link queries (`messages: { author: {} }` plus `where: { channel: id }`) already work, which is what the chat uses.

## SSE fallback (small)

`GET /runtime/sse` is not implemented. The client switches to SSE only when a reconnect closes before any frame. The debug gate writes `{"op":"gated"}` before closing so the Node test stays on the websocket. A production proxy that drops the first frame would strand the client. An SSE implementation is a long-poll of the same session messages.

## Query planner (medium)

EA, AV, and VAE indexes exist. Where-clauses still load an attribute's values and filter in process. That is comfortable at a few thousand entities (the benchmark reads the newest 120 of 5,000 in about 21 ms) and is not a plan for selective predicates on large apps. Pushing `$gt` / equality into SQL is the next step.

## Sort parity (small)

String `ORDER` uses the English Unicode collator. String `$gt` uses byte order. The client's display order uses `Intl.Collator` when `checked-data-type` is `string`, and JavaScript `>` otherwise. Non-ASCII text can disagree. Numeric order matches. The chat sorts `createdAt` as a number.

## Attr-id races (small)

If two clients transact `add-attr` for the same etype and label before either has seen the other's id, one transaction fails with `record-not-unique`. The client rewrites attr ids only from attrs it already holds. The demo seeds stable ids before anyone connects. A single-flight schema upsert would close the race.

## Admin SDK (medium)

`third_party/instant/client/packages/admin` is in the tree and is not wired. It imports `@instantdb/webhooks` and `@instantdb/eventsource`, which are not in the snapshot. Admin queries are the same session protocol plus `__admin-token`. Vendoring those two packages and honoring the token is the remaining work.

## Delete cascade and deep merge (small)

Both are implemented as a simplified port: cascade walks ref attrs up to depth 8, and deep-merge merges JSON objects. A parity pass against more of the Clojure transaction suite would catch edge cases (checked data types, indexed flag changes, required attrs). `restore-attr` is an explicit no-op.

## Multi-app product surface (large)

There is no schema CLI, no per-app dashboard, and no hosted auth config. Any UUID app id is created on `init`. The one seeded app is the chat (`aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa`).

## What already works

For one app with entities and one level of links: websocket init, InstaQL where (equality and the operators above), order, limit, nested links, atomic transact (create, update, delete, link, unlink, lookup, unique rollback), live refresh on the etypes a query touches, optimistic reconciliation via `transact-ok` then `refresh-ok`, guest HTTP, and reconnect by re-running the query. The Node test drives the unmodified vendored client through those.
