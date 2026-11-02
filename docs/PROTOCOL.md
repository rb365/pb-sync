# Session protocol

This is the subset of the Instant session protocol that `instant-pb` implements, as read from the vendored client at `@instantdb/core` v1.0.67 (`Reactor.js`, `instaql.ts`, `instaml.ts`, `authAPI.ts`). The Clojure server was the reference for names and invalidation. Where the brief assumed a result tree, the client disagrees, and the server follows the client.

## Transport

JSON text frames on a WebSocket. The client does not derive the socket URL from `apiURI`. Both have to be set:

```
GET ${websocketURI}?app_id=${appId}
```

Default upstream values are `https://api.instantdb.com` and `wss://api.instantdb.com/runtime/session`. The example passes `http://<host>:8457` and `ws://<host>:8457/runtime/session`.

Frames are capped at 8 MiB. Compression is off. The browser origin check is skipped so the Vite dev server on another port can connect.

Unknown `op` values get:

```json
{ "op": "error", "status": 400, "type": "not-supported", "message": "op <name> is not implemented", "hint": { "op": "<name>" }, "client-event-id": "...", "original-event": { } }
```

`original-event` is the decoded message, so a failed `add-query` still carries `op` and `q`.

## The result is triples, not a tree

`add-query-ok` and each `refresh-ok` computation carry an `instaql-result` in the shape `extractTriples` walks:

```json
[
  {
    "data": { "datalog-result": { "join-rows": [ [ [entityId, attrId, value, createdAtMs] ] ] } },
    "child-nodes": []
  }
]
```

The client stores those triples and runs InstaQL again locally (`Reactor.dataForQuery` → `instaql`). The server's job is to return a sufficient subgraph:

- one id triple `[entityId, idAttrId, entityId, createdAt]` for every entity in the result
- blob triples for the attributes of those entities
- ref triples for links the query walks

Missing triples drop fields. Extra triples are filtered again by the client. Top-level `limit` is applied here. Child limits are applied here too, and forward ref triples that point at a dropped child are removed so the client does not invent empty shells. Nesting stops at depth 4. `fields` is ignored; kept entities contribute every triple.

`offset > 0`, `before`, and `after` return `validation-failed`. The client renders `[]` for those unless `page-info['start-cursor']` is set, and cursors are not implemented.

## Client → server

### `init`

```json
{
  "op": "init",
  "app-id": "<uuid>",
  "refresh-token": "<optional>",
  "client-event-id": "<uuid>",
  "versions": { "@instantdb/core": "v1.0.67" },
  "__admin-token": "<optional, ignored>"
}
```

Any well-formed UUID is provisioned on first use. There is no dashboard.

### `init-ok`

```json
{
  "op": "init-ok",
  "session-id": "<uuid>",
  "client-event-id": "<same>",
  "auth": { "app": { "id": "<app>" }, "user": null },
  "attrs": [],
  "app-status": { "status": "active" }
}
```

`attrs` is always a JSON array. The client does `attrs.reduce`. A guest or missing token yields `"user": null`. A known refresh token yields the user object from `app_users` (`id`, `email`, `type`, `isGuest`, `refresh_token`). An unknown refresh token is:

```json
{ "op": "error", "status": 400, "type": "record-not-found", "hint": { "record-type": "app-user" } }
```

The client then calls `changeCurrentUser(null)`. Other init errors mark the reactor errored.

`__admin-token` is accepted and ignored. The checker is allow-all, so the token does not grant anything extra. See `docs/GAPS.md`.

### `add-query`

```json
{ "op": "add-query", "q": { "messages": { "$": { "where": { "channel": "<id>" }, "order": { "createdAt": "desc" }, "limit": 50 }, "author": {} } }, "client-event-id": "<uuid>" }
```

The server echoes the original `q` bytes. The subscription key is the canonical JSON (object keys sorted, numbers normalized). A second subscribe of the same canonical query returns `add-query-ok`'s sibling:

```json
{ "op": "add-query-exists", "q": {}, "client-event-id": "..." }
```

Success:

```json
{ "op": "add-query-ok", "q": {}, "result": [], "processed-tx-id": 1, "client-event-id": "..." }
```

`add-query` holds the same lock as commit and fanout. The snapshot and the subscription become visible together, so a transaction cannot land in the gap and disappear.

### `remove-query`

```json
{ "op": "remove-query", "q": {}, "client-event-id": "..." }
```

The server drops the subscription and replies `remove-query-ok`. The client has no handler for that op and ignores it.

### `transact`

```json
{
  "op": "transact",
  "client-event-id": "<uuid>",
  "tx-steps": [
    ["add-attr", { "id": "...", "value-type": "blob", "cardinality": "one", "forward-identity": ["<ident>", "messages", "body"], "unique?": false, "index?": false, "catalog": "user" }],
    ["add-triple", "<entity>", "<attr>", "hello"],
    ["add-triple", "<entity>", "<ref-attr>", "<other-entity>"],
    ["retract-triple", "<entity>", "<attr>", "hello"],
    ["deep-merge-triple", "<entity>", "<attr>", { "a": 1 }],
    ["delete-entity", "<entity>"],
    ["update-attr", { "id": "...", "index?": true }],
    ["delete-attr", "<attr-id>"]
  ]
}
```

Steps run in order inside one SQLite transaction. Lookups see earlier writes in the same transaction. Empty `tx-steps` acks the current max id and does not append a row.

Ack, sent before the originator's refresh:

```json
{ "op": "transact-ok", "tx-id": 41, "client-event-id": "<same>" }
```

`tx-id` is the global `tx_log` autoincrement, a JSON number. The client drops a pending mutation once every subscribed query's `processed-tx-id` is at least that id, and it keeps applying the optimistic steps while the mutation has no tx id or a greater one.

### Transaction rules that match the client

- Lookup refs are 2-arrays `[attrId, value]` whose first element is a UUID. A JSON array stored as a blob value is not a lookup.
- Ref values may themselves be lookups and are resolved to entity ids.
- No `mode` means upsert. `mode: "create"` fails if the entity existed before this transaction. `mode: "update"` fails if it did not. Existence is a snapshot from the start of the transaction, so a later id triple in the same transaction does not trip `create`.
- Cardinality one replaces the `(entity, attr)` pair. Cardinality many inserts and ignores duplicates.
- A unique attribute conflicts with `record-not-unique` and the whole transaction rolls back.
- `deep-merge-triple` merges objects into the current value, or inserts when none exists, then applies cardinality-one replacement.
- `delete-entity` removes triples of that entity and ref triples whose value is that entity. `on-delete` / `on-delete-reverse` of `cascade` walks up to depth 8. A blob that merely equals the id string is left alone.
- `add-attr` with an id that already exists is a no-op. The same `(app, etype, label)` with a different id is `record-not-unique`.
- `restore-attr` is a no-op. `rule-params` is ignored.

Attr objects use `forward-identity: [identId, etype, label]`, optional `reverse-identity`, `value-type` of `blob` or `ref`, `cardinality` of `one` or `many`, and the boolean flags `unique?`, `index?`, `required?`. `checked-data-type` of `string` or `number` is set on seeded attrs so the client can pick a comparator. `inferred-types` is null. `catalog` is `user`.

The client drops `add-attr` and rewrites triple attr ids when `init-ok` already advertised the same etype and label. Seeding the schema before browsers connect is the robust path. Two concurrent first transactions can still race; see `docs/GAPS.md`.

## Where, order, limit

`where` is an implicit AND. `or` and `and` are arrays of clause objects (not `$or`). Supported operators: equality, `$not` / `$ne` (also match a missing attribute), `$isNull`, `$gt` / `$gte` / `$lt` / `$lte`, `$in` and `in`, `$like` / `$ilike`. Like patterns are the client's regex: escape, then `%` → `.*` and `_` → `.`.

Equality on a forward ref means the triple value is that id. Equality on a reverse label means this entity is the value of a forward triple from the given id. A nested where object (`{ author: { name: "a" } }`) and a dotted path are `validation-failed`. An unknown label yields an empty result, including an unknown `order` field, which is how the client treats `AttrNotFoundError`. `$entityIdStartsWith` is ignored.

The client uses only the first key of `order`. The server preserves that key's position by decoding object keys in order. Default order, and order by `id`, sorts by the id triple's `created_at` then by UUID bytes. Other fields sort nulls first, then the value, then the UUID. `desc` reverses the whole comparison. String order uses the English Unicode collator. String `$gt` uses byte order, which is closer to JavaScript `>` and can disagree with `Intl.Collator` on non-ASCII text. Numeric order is what the tests and the benchmark use.

`limit`, `first`, and `last`: the first positive value wins. Zero is not a limit.

## `refresh-ok`

After a commit, every subscribed query whose etypes intersect the write is re-run. Link attrs pull in the etype on the other side, so a `channels` subscription refreshes when `messages.channel` is written.

```json
{
  "op": "refresh-ok",
  "processed-tx-id": 41,
  "computations": [
    { "instaql-query": {}, "instaql-result": [] }
  ],
  "attrs": []
}
```

`attrs` is present only when the transaction changed the schema, and then it is the full list. The client replaces its attr map when the field is present. `processed-tx-id` is the commit id, which is at least the acked `tx-id`.

Commit and fanout share one mutex, so refreshes stay in transaction order. Each session has its own queue; the socket write happens outside that mutex.

## HTTP beside the socket

| Method | Path | Body | Response |
| --- | --- | --- | --- |
| GET | `/_instant` | | plain text banner |
| GET | `/_instant/health` | | `{ "ok": true }` after `SELECT 1` on `instant.db` |
| POST | `/runtime/auth/sign_in_guest` | `{ "app-id", "email"? }` | `{ "user": { "id", "email", "type": "guest", "isGuest": true, "refresh_token" } }` |
| POST | `/runtime/auth/verify_refresh_token` | `{ "app-id", "refresh-token" }` | `{ "user": ... }` or `record-not-found` |
| POST | `/runtime/signout` | `{ "app_id", "refresh_token" }` | `{ "ok": true }` |

Guest rows live in `app_users`. They are not `$users` triples. CORS is `*` on these routes, and `OPTIONS` is registered. Sign-out accepts kebab-case keys as well as the client's snake_case.

When `INSTANT_PB_DEBUG=1`:

- `POST /_instant/debug/close` with `{ "session-id" }` and/or `{ "app-id" }` closes those sockets.
- `POST /_instant/debug/gate` with `{ "app-id", "accept": false }` makes new sockets receive `{"op":"gated"}` and then close. Existing sockets stay up. `"accept": true` clears the gate.

The gated frame matters. On close, if the reactor has never seen a websocket message (`_wsOk`), the next attempt switches to `GET /runtime/sse`, which this server does not implement. Any first frame keeps the client on the websocket. The Node end-to-end test uses the gate for that reason.

## Storage

`pb_data/instant.db` is a separate SQLite file from PocketBase's own data. Tables: `apps`, `app_users`, `attrs` (unique on app, etype, label), `triples` with primary key `(app_id, entity_id, attr_id, value_json)`, and `tx_log`. Indexes: `(app, attr, entity)`, `(app, attr, value)`, `(app, value, attr, entity)` for the EA / AV / VAE lookup pattern. Pragmas: `journal_mode=WAL`, `synchronous=NORMAL`, `busy_timeout=5000`, `foreign_keys=ON`. One connection and a process mutex. `synchronous` is not turned off.

Values are canonical JSON: object keys sorted, whole floats stored as integers, so unique indexes match.
