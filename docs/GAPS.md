# Gaps against ElectricSQL

Source of truth for this port is `@electric-sql/client` 1.5.28 (and the shape OpenAPI), not older blog posts. Where those disagree, the client wins. The important case: a live long-poll that has no new rows returns **200 with an `up-to-date` control message**. The client treats 204 as a failure. Docs that still say "live timeout returns 204" were not followed.

Electric is read-path only upstream as well. Writes through PocketBase match that, rather than inventing a write protocol.

## Implemented

- `GET /v1/shape` with `table`, `where`, `params`, `columns`, `replica` (`default` and `full`), `log` (`full` and `changes_only`).
- `offset=-1` initial snapshot for `log=full`. `offset=now` is an immediate up-to-date at the end cursor.
- Resume with `handle` + offset. Offsets are `{tx}_0`. One operation per transaction, so the op index is always 0. That keeps Server-Sent Events legal: the client does `` `${lsn}_0` `` and `BigInt(lsn)`, so `lsn` is a decimal transaction id, never a Postgres LSN like `0/16B3F70`.
- `live=true` long-poll (default hold 20s). If rows are already waiting, the response returns immediately.
- `up-to-date`, including `global_last_seen_lsn` on the SSE path.
- 409 `must-refetch` when the handle does not match. Body is `[{"headers":{"control":"must-refetch"}}]` plus the replacement `electric-handle`. The client resets to offset `-1` from the status alone.
- Response headers: `electric-offset`, `electric-handle`, `electric-schema`, `electric-cursor` on live responses, `electric-up-to-date` when caught up, `electric-snapshot` on subset responses, `ETag`, `Cache-Control`. Historical chunks use a long max-age. Caught-up and live responses use `max-age=5`.
- Chunking at 5,000 rows. A partial chunk omits `up-to-date` so the client fetches the next one.
- `GET` with `subset__*` and `POST /v1/shape` return `{data, metadata}`.
- `DELETE /v1/shape` returns 202 and rotates the handle. It does not create a shape that was never requested (404).
- `live_sse` / `experimental_live_sse` as `text/event-stream`, with a keep-alive comment every 21s.
- Append-only `_electric_shape_log`, one log per shape definition. PocketBase `OnRecordCreate/Update/DeleteExecute` hooks append. `OnRecordAfter*Success` wakes long-polls after commit.
- Where-clause membership: update, move-in (insert), move-out (delete), or skip.
- `replica=full` sends the full row and `old_value` of changed columns. Deletes in `replica=default` are the primary key only.
- Schema JSON uses `type` and optional `not_null`, which is what the parser reads.

## Different on purpose

| Choice | Why |
|---|---|
| 200 + `up-to-date` instead of 204 | Current client. 204 makes `response.ok` false. |
| No 304 | `response.ok` is false for 304 and the client throws. `If-None-Match` is ignored. `ETag` is still set for a cache that understands it. |
| Decimal transaction ids, not Postgres LSNs | `BigInt(changeLsn)` and `BigInt(global_last_seen_lsn)` throw on `0/16B3F70`. Subset `database_lsn`, `xmin`, and `xmax` are decimal strings for the same reason. |
| Op index always 0 | SSE advances the offset with `` `${lsn}_0` ``. |
| Subset rows omit `lsn` and `txids` | The client's snapshot tracker drops live rows it thinks the snapshot already covers. Without real Postgres xids that test is wrong. Omitting `txids` makes `shouldRejectMessage` false, and the shape dedupes last-write-wins on the primary key. Overlapping subset and live updates can both be applied. For a chat that is the right failure mode (a duplicate apply of the same id). It is not Electric's exact visibility rule. |
| `WHERE` is a restricted language | It is a security boundary on SQLite, not a Postgres parser. Allowed: `AND` / `OR` / `NOT`, comparisons, `IS NULL`, `IN`, `LIKE`, `$n` parameters, quoted identifiers, `TRUE` / `FALSE` / `NULL`, numbers, strings with `''` escapes. Rejected: comments, semicolons, function calls. Caps: 8,000 characters, 500 tokens, 64 parameters. `TRUE`/`FALSE` render as `1`/`0`. |
| Structured `subset__where_expr` / `order_by_expr` are not parsed | Client 1.5.28 compiles expressions to SQL and sends `where` / `orderBy`. That is the path `requestSnapshot` uses. |
| Request `cursor`, `expired_handle`, `cache-buster`, `secret`, `api_secret`, and `source_id` are ignored | They are cache and routing hints for Electric's HTTP edge. This server mints a new `electric-cursor` on each live response and does not look at the request cursor. |
| No `ELECTRIC_SECRET` | Same exposure as running Electric with `ELECTRIC_INSECURE`. Shape URLs are public. The chat collections are public too. |
| `DELETE /v1/shape` is always allowed | Electric can refuse this unless `allow_shape_deletion` is set. |
| No log compaction | `min_tx` stays 0. A handle is valid for the whole log. 409 from "offset below the compaction floor" is implemented and unexercised. |
| Gzip is not applied to `/v1/shape` | A compressing middleware buffers the long-poll and the SSE stream. |
| Multi-value `relation` and `select` are `jsonb`, not Postgres arrays | The chat uses single relations, which are `text`. |
| PocketBase ids accept `^[a-z0-9-]{15,36}$` | The default is 15 characters of `[a-z0-9]`, which rejects `crypto.randomUUID()`. Widening the pattern is a local schema choice. |
| Shape responses are not sent through PocketBase's `e.JSON` | That helper strips fields when `?fields=` is present. The body is written directly. CORS `Access-Control-Expose-Headers` is set on the handler because PocketBase's CORS middleware only exposes headers when its own list is non-empty. |

## Missing, and what it would take

These are the pieces a person would still have to build to claim parity with Electric against Postgres. Effort is relative to this codebase, not a calendar estimate.

| Gap | What it would take |
|---|---|
| Postgres as the source of truth, logical replication, slot management | A different storage engine. This port is SQLite on purpose. Not a patch on the shape handler. |
| Transactionally exact subset/live dedupe (`xmin`, `xip_list`, real LSNs) | Needs a transaction id that snapshots and later commits share. SQLite hook transactions do not. Doing it properly means one transaction around the record write and the log append, plus txids on every log row, plus the client's snapshot tracker rules. Medium, and easy to get subtly wrong. |
| Record write and log append are not one transaction | `Save` autocommits the row, then the hook appends the log in its own transaction. A crash, or a hook error, between the two leaves a row the shape will not see until the handle rotates and a `log=full` shape snapshots again. The client still got a 400 if the hook returned the error. Closing this means a PocketBase transaction around create/update/delete plus the log, or a periodic reconcile. Small to medium. |
| Log compaction and 409 when the client is behind the floor | A retention job, `min_tx`, and tests that an old offset must-refetch. Small. |
| Full Postgres `WHERE` and column types (arrays, enums, `numeric`, `bytea`, intervals, casts, `ILIKE`, `ANY`, JSON operators) | Either a real SQL parser with an allowlist, or a hard refusal. A parser that accepts more is a security project, not a feature. Large if the goal is "paste any Electric example". |
| Subqueries in the shape `WHERE`, and the move-in/move-out tags those require | The single-table membership check is done. A subquery that joins another table needs dependency tracking when the other table changes. Large. |
| Auth on the shape URL, per-shape secrets, row-level filters that follow the logged-in user | PocketBase already has record rules on the write API. The shape endpoint does not consult them. Wiring the same rule into the snapshot and the hook is medium, and it has to be right on move-out as well as insert. |
| Schema migration that is not "hash changed, rotate, resnapshot" | Electric follows DDL on the publication. Here a collection field change rotates the handle on the next request. Good enough for the demo. A running client's 409 path works. Finer DDL (rename vs drop) is medium. |
| Durable client cache and offline writes | The stock client keeps rows in memory. Resume applies the log **after** the saved offset onto rows the caller still holds. This demo does not persist the shape and does not queue writes. A queue would be a client change (IndexedDB or similar) plus replay against the PocketBase API. Medium, and it is not Electric's server. |
| CDN / 304 / `expired_handle` cache partitioning | Only matters with a cache in front. We would still not return 304 to this client. Small if a proxy is introduced. |
| SSE longer than PocketBase's write timeout | The server's write timeout is 5 minutes. A quiet SSE dies and the client reconnects. Raising the timeout or flushing past it is small. The React demo does not enable `liveSse`. Three sub-second SSE connections make this client fall back to long-poll. |
| Views, generated columns, file fields as anything but text | Views are rejected. File and editor fields are text. Leave it. |
| Server-side joins | Shapes are single-table. The chat joins authors, channels, and messages in the client. That is the Electric model. |

## Brief vs upstream

The brief asked for the HTTP shape API, a hook-fed append-only log, and optimistic writes through a normal API. That matches upstream. Two corrections after reading the client:

1. Live timeouts are 200 + `up-to-date`, not 204.
2. `useOptimistic` is a React 19 API. `@electric-sql/react` 1.0.57 does not allow React 19. The demo keeps a pending row until `shape` contains the id, which is the same "hold optimistic state until the stream matches" pattern Electric documents. See [EASE.md](EASE.md).
