# Gaps versus Meteor's DDP server

The wire format follows [DDP.md](https://github.com/meteor/meteor/blob/devel/packages/ddp/DDP.md) for version `1`. Where Meteor's server does more than the document requires, this server does less. A Meteor app does not drop onto this binary. Publications and methods are rewritten against PocketBase collections.

## What a stock client can do here

- Connect on `/websocket`, negotiate version `1`, and answer ping/pong. A proposed version other than `1` gets `failed` with `"1"` when the client lists `1` in `support`.
- `sub` / `unsub`, `ready`, and `nosub`. Unknown names and publication errors use a `Meteor.Error` object (`error`, `reason`, `message`, `errorType`).
- `added`, `changed` (with `cleared` when a field disappears), `removed`.
- `addedBefore` / `movedBefore` when a publication sets an ordered id list. The chat publication does not. Notes are an unordered set and the client sorts by `created`. The ordered path is covered by `TestOrderedPublication`.
- A per-connection mergebox. Two subscriptions that contain the same document send one `added` and then `changed` for the union. Unsubscribing one clears only the fields the other does not still publish.
- `method` / `result` / `updated`. Record hooks run on the method's goroutine, and the session enqueues `added` / `changed` / `removed` before `result` and `updated`. That is the order Meteor's latency compensation waits for. simpleddp itself resolves `call()` on `result` and has no stub registry, so the City Desk draws a pending note until the server document arrives. Client-chosen ids (PocketBase's 15-character `[a-z0-9]` alphabet) make that the same row.
- Reconnect. The server accepts a `session` id and then ignores it, issuing a new one. simpleddp resubscribes. That is also what Meteor does when the server has forgotten the session. There is no resumed mergebox.
- Offline send, for this client. simpleddp-core keeps the method queue across a dropped socket (`cleanQueue` defaults off) and flushes it after the next `connected`. The demo does not implement a Meteor offline package.

## What is missing

| Meteor server piece | Here | Effort to close |
| --- | --- | --- |
| SockJS and the `/sockjs` endpoint | Not implemented. simpleddp, `ddp-client`, and `@meteorrn/core` can be pointed at a raw websocket. Meteor's classic browser bundle often tries SockJS first. | A SockJS session that speaks the same DDP state machine. The mergebox does not care about the transport. A few days if the framing is the only goal, longer to match Meteor's heartbeat and load-balancer behavior. |
| Accounts, resume tokens, `this.userId` | No DDP login. A local superuser exists only so PocketBase does not open the installer. | Porting `accounts-base` / `accounts-password` is a large slice of Meteor: login methods, hashed tokens, resume on reconnect, and `userId` on every method and publication. Weeks, not a patch. |
| `allow` / `deny`, publication filtering by user | Any socket can read and write every desk and note. PocketBase API rules are not consulted. | Each publication and method already takes the app handle. Rules would be a check inside those functions, plus a user on the session. The mechanism is small. Deciding the rules for a real app is the work. |
| Arbitrary livequery | Publications are `Open` plus `Apply`. The chat keeps an in-memory window and folds hook events into it. There is no Mongo selector, no oplog tail, and no automatic invalidation of an arbitrary query. | This is the large gap. A general matcher is most of Meteor's observe. Hand-written `Apply` functions are enough for the collections you name, which is what this bake-off needed. |
| Low-level `this.added` / `this.changed` / `this.ready` from publication code | Not exposed. A publication returns a whole view, and the session diffs it. | A thin adapter that records `added` calls into the same `View` type. Small, once someone wants to port a publication line by line. |
| Method stubs and `this.unblock` | Stubs run only in the client. One connection runs methods one at a time, on one actor, so a slow method holds the next. | Unblock means a second queue. Stubs stay a client concern. simpleddp would need a plugin. |
| Session resume without a full resend | Always a fresh session and a full publication window. | Remembering mergebox state across sockets, keyed by the DDP session id, with a generation so a missed write still replays. Doable for this server's views. Meteor's version is tied to observe drivers. |
| EJSON custom types, full binary, and dates as `$date` | `$date`, `$binary`, and `$escape` round-trip. `$type` / `$value` is preserved as a plain object, not a registered type. Note and desk timestamps are ISO strings, not `$date`, so they sort as text and simpleddp does not have to surface `Date`. A Meteor helper that expects a `Date` must parse the string. | Switching `created` to `time.Time` would emit `$date` with the encoder that is already there. The UI and the chat sorts would need to accept both. |
| Rate limits, `audit-argument-checks`, oplog, Redis oplog | None. | Not started. |
| HTTP long polling fallback | None. | Same family of work as SockJS. |

## Offline, specifically

Meteor does not ship a complete offline mode in the core server either. What people mean by it is usually a client cache plus method queue (GroundDB, meteor-offline, or an app-specific outbox). This demo uses the queue simpleddp already has, and client-generated ids so a retry is the same document. There is no local replica of the publication that survives a reload while the server is down, except the notes still sitting in React state and the method queue in that page. Reloading the tab drops both.

Killing the server, filing a note, and bringing the server back does converge, as long as the tab stayed open. The end-to-end test does that.

## What I would not claim

This is not a Meteor hosting target. `Meteor.subscribe` and `Meteor.call` from a client that can speak raw websockets can talk to the publications and methods registered here (`channels`, `messages`, `sendMessage`, `createChannel`, `editMessage`, `removeMessage`). Everything else an app imported from `meteor/*` is absent. The honest port is: keep the client, rewrite the publications as `Open`/`Apply`, and rewrite the methods as PocketBase writes.
