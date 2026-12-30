# pbsync prototype: plan and spec

A Meteor-style sync framework on PocketBase, all Go on the server. This file is the
shared spec for everyone working on the prototype. If you change anything in the
"Wire protocol" or "Schema and seed" sections, edit this file in the same change,
because the benchmark harness is written against it.

## Goal

1. A working prototype of the sync engine described below, with a demo chat desk.
2. A benchmark that compares it with stock PocketBase realtime and with Meteor on
   the same workload, repeated runs, same machine.

## Layout

```
/home/user/pbsync/
  PLAN.md
  server/            Go module "pbsync". One binary: PocketBase + sync engine + demo UI.
    main.go          app setup, `seed` and `types` commands
    demo.go          demo queries, methods and presence
    schema.go        demo schema bootstrap and seed
    testdata/        demo.gen.ts, the demo's generated types (checked by a test)
    sync/            the engine (package sync)
    web/             demo UI, embedded with go:embed, no build step
  client/            pbsync.js: browser + Node client, ES module, zero dependencies
  bench/             Go module "pbsyncbench": load generator with one adapter per system
  baselines/meteor/  Meteor app used as a baseline
  results/           raw benchmark output (JSON)
```

## Design (decided; do not redesign)

- **Server:** PocketBase used as a Go framework (latest release). SQLite, single writer.
- **Reads:** *named queries* registered in Go. A query is a function `(ctx, args) -> (*Node, error)`
  that checks roles and returns a declarative nested query tree. Nothing is readable
  without a named query (default deny). There is no rule language.
- **Writes:** *methods* registered in Go. Clients cannot write any other way through the
  sync protocol. A method runs inside one database transaction.
- **Roles:** one collection `roles(user, role, scope)`; `scope` is a workspace id or a
  conversation id. `ctx.HasRole(scope, roles...)`.
- **Change log:** every insert/update/delete on a synced collection appends a row to
  `_changes` in the same transaction, via SQLite triggers (old and new row as JSON).
- **Sync loop:** one goroutine owns all subscription state. Each iteration opens one read
  snapshot, reads all log entries after its position, updates subscriptions, handles
  pending subscribe/unsubscribe requests in the same snapshot, then sends one frame
  per connection. A frame is applied atomically by the client.
- **Client store:** one store per query (not a shared store). The server sends row-level
  changes addressed to a query; the client rebuilds the nested result locally.
- **Shared subscriptions:** connections whose resolved query trees are identical share one
  server-side subscription; its change list is serialized once and fanned out.
- **No optimistic updates.** A method's acknowledgement arrives in the same frame as its effects.
- **Exactly once:** each call has a client-generated id; a retried id returns the stored result.
- **Resume:** each subscription keeps a bounded ring of recent frames. A reconnecting client
  sends its last seq; it gets the missed frames, or a `reset` with fresh data swapped in one step.
- **Revocation:** a change to `roles` re-resolves the affected user's subscriptions; data the
  user may no longer see is removed from the client (or the query ends with `forbidden`).
- **Tracked lookups:** a query function that decides from a field of some row reads it with
  `ctx.Field(table, id, field)` (or `FieldStr`); when that value changes, the subscriptions that
  read it are re-resolved in the same way. See "Tracked lookups".

### Query tree

```go
type Node struct {
    Name     string   // key in the parent's result ("messages", "author"); root: collection name
    Table    string   // collection
    Fields   []string // fields sent to the client (id is always sent)
    Where    []Cond   // AND of own-field conditions: field (=|!=) constant
    Kind     Kind     // Root, Many (child row holds parent id), One (parent row holds child id)
    Via      string   // Many: field on this table; One: field on the parent table
    Order    string   // optional sort field (ties broken by id)
    Desc     bool
    Limit    int      // 0 = no limit. On Many it is a window per parent; on Root one window.
    Children []*Node
}
```

A fluent builder is expected, e.g.

```go
sync.From("conversations").Where("workspace", ws).Where("status", "open").
    Fields("subject", "status", "customer", "updated").
    Many("messages", "conversation", sync.From("messages").
        Fields("text", "author", "internal", "created").OrderDesc("created").Limit(1).
        One("author", "author", sync.From("users").Fields("name")))
```

The engine adds fields the client needs to rebuild the tree (a One link's `via` field on
the parent, the order field on a windowed level).

### Tracked lookups

`QueryCtx.Field(table, id, field) (value, found)` reads one field in the function's snapshot and
records (table, id, field, value or missing) as a dependency of the client subscription.

- When a batch leaves the field with another value than the one read (a deleted row, or a missing
  one that appears, counts), the function runs again and the client gets what it would get after a
  roles change: an error such as `forbidden` or `not_found`, a `reset` to the new tree, or nothing
  if the tree is the same. A subscription that has ended with an error stays ended.
- Other writes to the row run nothing. The loop compares the old and new value of the fields that
  any function has ever looked up on the entry's table, whatever the number of subscriptions.
- The table must be synced and the field not hidden. Anything else is a programming error: it
  panics, so the subscription ends with `internal` and the log says why.
- `QueryRow` is not tracked.
- Resume: if a value the query reads has changed after the client's `since`, it gets a `reset`,
  because its data may come from another tree.
- Presence functions have the same context. The loop passes changed values to presence, which
  runs the functions again of the joins that have read another value.

### Typed registration

The package functions `Query`, `Method` and `Presence` register like the `Engine` methods of the
same names (which stay, with `Args`, a `map[string]any`), but take a Go struct for the arguments:

```go
type SendArgs struct {
    Conversation string `json:"conversation"`
    Text         string `json:"text"`
    Internal     bool   `json:"internal,omitempty"`
}
pbsync.Query(eng, "conversation", func(c *pbsync.QueryCtx, a ConversationArgs) (*pbsync.Node, error) { ... })
pbsync.Method(eng, "messages.send", func(c *pbsync.MethodCtx, a SendArgs) (IDResult, error) { ... })
pbsync.Presence[TypingState](eng, "conversation", func(c *pbsync.QueryCtx, a ConversationArgs) (key string, info MemberInfo, err error) { ... })
```

- Keys come from the `json` tags and are case-sensitive. A field is optional if it is a pointer or
  has `omitempty` (or `omitzero`); null counts as missing there. Missing `args` count as `{}`.
- Refused with code `bad_args` and a message that names the field (`argument "items[2].name" is
  required`): unknown keys, missing or null required fields, wrong types, integers that are
  fractional or out of range. Then `Validate() error` runs if the struct has it (only the argument
  struct's own, not those of nested types); its message is sent with `bad_args`.
  `bad_request` remains what a function itself answers. Arguments that are not a JSON object are
  `bad_args` for untyped registrations as well.
- Field types: string, bool, integers, floats, slices, `map[string]T`, structs (embedded ones are
  flattened), pointers to these, `json.RawMessage` and `any`. Anything else, including types that
  decode themselves such as `time.Time`, and types that contain themselves, panics at registration.
- **Methods** check arguments on the connection's goroutine, before the call is queued: a refused
  call never takes the single writer. Nothing is stored for it, so the same id is checked again on
  a retry and can still be used. Before refusing, the engine looks the id up in `_calls` (a read):
  a call that committed under an older server build and is resent because its acknowledgement was
  lost gets its stored result, also if today's rules would refuse it.
- **Queries and presence functions** decode the stored arguments at every run, so each run has a
  copy of its own.
- **Presence state** that does not fit `S` is refused with `bad_state`, on `pjoin` and on `pset`
  (which ends the join, like `too_large`). An accepted state is passed on as it was sent; a missing
  or null state is `{}` if `S` is a struct without required fields. `.UncheckedState()` on the
  registration turns the check off and keeps the generated type; the demo uses it because
  existing tests join its presence with other states.

### Two maintenance modes (both must exist, selected by flag `--mode`)

Both keep, per subscription and per level, `map[rowID]*held` where
`held{hash uint64, parent string, refs int, out []string, sort key}` plus, per Many/Root
level, the ordered child ids per parent. Row *contents* are never stored, only a hash.

1. **`rerun`** (reference path): a log entry affects a subscription if, at some level on
   that table, the row is or would be a member (root: `where` matches old or new;
   Many: old or new `via` value is a held parent; One: id is held). Affected
   subscriptions run their full query again (level by level, parent ids passed with
   `json_each(?)`, windows with `row_number() OVER (PARTITION BY via ...)`), the result
   is compared with the held state, and only the difference is sent.
2. **`incremental`** (fast path): the log entry is applied directly.
   - Many/Root level, row `r` with id, old, new: `qual = new != nil && where(new) && parent held`.
     Enter, leave, re-parent or update accordingly. Windowed levels insert in order and
     evict the last; when a held row leaves a full window, or its sort key changes in a
     full window, re-query that one parent's window and reconcile.
   - One level: if the id is held, emit a change (or a delete).
   - `enter(row)`: emit add; for Many children query that row's children; for One
     children acquire the target (refs++ or fetch and enter).
   - `leave(row)`: emit delete; Many children leave; One targets are released
     (refs--, leave at zero).
   - A change to a link field on a held row releases the old target and acquires the new.
   Shapes the fast path cannot handle fall back to `rerun` for that subscription.

`--verify` (tests and debugging): after every batch in incremental mode, run the full
query and compare ids, parents, refs and hashes with the held state; fail loudly on any
difference.

### Methods

```go
eng.Method("messages.send", func(c *sync.MethodCtx, a sync.Args) (any, error) { ... })
```

Run inside `app.RunInTransaction`. In the same transaction the engine inserts
`_calls(id, user, result)` and a marker row in `_changes` (`tbl = '_call'`). The sync loop
attaches the ack to the frame that carries the transaction's effects for the calling
connection. Errors (no commit) are answered directly.

## Wire protocol (WebSocket at `/sync`, JSON text frames, no compression)

Client to server:

```
{"t":"auth","token":"<PocketBase auth token>"}      first message; again to renew the login
{"t":"sub","id":"<client sub id>","q":"inbox","args":{...},"since":<seq, optional>}
{"t":"unsub","id":"<client sub id>"}
{"t":"call","id":"<uuid>","m":"messages.send","args":{...}}
{"t":"pjoin","id":"<client join id>","p":"<presence name>","args":{...},"state":{...}}
{"t":"pset","id":"<client join id>","state":{...}}
{"t":"pleave","id":"<client join id>"}
```

Server to client:

```
{"t":"hello","user":"<user id>","build":"<build id>","max":<bytes a message of the client may have>}
{"t":"sync","seq":123,
 "subs":[{"id":"<client sub id>","reset":true,"shape":[...],"ch":[...]}],
 "acks":[{"id":"<call id>","result":...} | {"id":"<call id>","error":{"code":"...","message":"..."}}]}
{"t":"err","code":"auth"|"proto","message":"..."}
{"t":"presence","id":"<client join id>","self":"<member id>","full":[[member,user,info,state],...]}
{"t":"presence","id":"<client join id>","ch":[["j",member,user,info,state],["s",member,state],["l",member]]}
{"t":"presence","id":"<client join id>","err":{"code":"...","message":"..."}}
```

- `seq` is the log position the frame brings the client to.
- `ch` is a list of changes, applied in order:
  `["a", level, id, parentId, {row}]` add, `["c", level, id, {row}]` change (full row of
  selected fields), `["d", level, id]` delete.
- `reset: true` means: replace this query's store with exactly these changes.
  `shape` is sent with every reset: `[{"name","kind":"root|many|one","parent":idx,"via","order","desc","limit"}]`.
- A subscription that is refused or revoked: `{"id":"...","error":{"code":"forbidden","message":"..."}}`;
  the client clears that query's data. A subscription or call whose arguments do not fit is refused with
  `bad_args` (see "Typed registration").
- `build` changes on every server build; a client that sees a different build after a
  reconnect should report it (the demo UI reloads).

### Presence

Presence (who is here, typing) is ephemeral: in memory only, never in `_changes`, not part
of `sync` frames or `seq`, and without resume. After a reconnect the client joins again and
gets a fresh snapshot.

- A *presence function* registered with `eng.Presence(name, fn)` checks roles and returns
  `Room{Key, Info}`. Joins of the same presence name with the same key see each other. It runs
  in a read transaction of its own, outside the sync loop.
- `pjoin` is answered with a snapshot (`full`, which includes the joiner; `self` is its member
  id) or an `err`. The join id is chosen by the client and unique among the connection's joins.
  A member is one (connection, join); member ids are never reused within a server process.
  `user` and `info` come from the server; a client can only change its own `state` (`pset`
  replaces it; an absent state is `null`).
- `ch` lists what changed since the member was last told: `j` joined, `s` state changed, `l`
  left, at most one entry per member. Changes are collected per room and sent at most once per
  `Options.PresenceFlush` (50 ms), with only the latest state; a member that joins and leaves
  in between is not reported. A member's own state changes are not echoed to it.
- After an `err` the join with that id no longer exists. Codes: whatever error the presence
  function returned at join (`forbidden`, `not_found`, ...), `unknown` (presence name),
  `too_large` (state over 2048 bytes, on `pjoin` or `pset`), `too_many` (over 32 joins on the
  connection), `room_full` (1000 members), `duplicate` (join id in use; this ends the existing
  join as well), `bad_args` and `bad_state` (see "Typed registration"). `pset` and `pleave`
  for a join that does not exist are ignored.
- A change to a user's `roles` runs the presence function of each of the user's joins again, and
  a change of a value read with `Field` that of the joins that read it:
  an error ends the join with `forbidden`, a different key with `changed`.

### Heartbeat

The server sends a WebSocket ping on every connection each `Options.Ping` (20 s; negative
turns it off). A connection that has sent nothing, neither a frame nor a pong, for
2 x Ping + 5 s is dropped. WebSocket clients answer pings by themselves as long as they read.

### Login

The first message must be `auth`. A socket does not outlive the login it was opened with:

- The token must belong to an auth collection the engine tracks (so not `_superusers`).
- When the token expires, the server sends `{"t":"err","code":"auth"}` and closes the socket.
  Expired tokens are looked for every `Options.AuthSweep` (15 s); a message that arrives after
  the expiry is refused at once.
- When the user is deleted, or the user's `tokenKey` changes (PocketBase changes it with the
  password or the email address, and to log a user out everywhere), the loop does the same with
  all sockets of the user. `tokenKey` is not in the change log, but the triggers log every update
  of the row, so the loop reads the key when a row of an auth collection changes.
- A later `auth` message with a valid token of the same user replaces the login; there is no
  answer and nothing else changes. Any other token is an `auth` error and closes the socket.
- After an `auth` error the client does not reconnect. `client.setToken(token)` sends a renewed
  token on the open socket and keeps it for reconnects.
- `Options.Origins` lists the other browser origins that may connect (exact match, so no
  patterns); empty means any. A page served by the server itself and requests without an
  `Origin` header are always allowed. The demo server takes the list from PocketBase's
  `serve --origins`.

### Panics

A panic never ends the server process. It is logged with its stack and counted
(`Stats.Panics`); clients only ever see code `internal`, message `internal error`.

- In a query function, or in the validation of the tree it returned: that subscription ends
  with `internal`, at subscribe and when it is run again.
- In a presence function: `internal` at join. When a roles or lookup change runs it again, the join ends
  with `forbidden`, like after any other error.
- In a method: the transaction is rolled back and the call answered with `internal`. In a
  PocketBase after-commit hook: the call has committed, so it is acknowledged as usual.
- In the `Validate` of arguments or of a presence state: `internal` for that subscription, call or join.
- On a connection's own goroutines: that connection is closed.
- In the sync loop: the loop resets to what it would be after a restart of the process. All
  connections are closed, all subscriptions forgotten, and the position moves to the end of the
  log. A `since` at or before the reset position is answered with a `reset`. A call that had
  committed but was not acknowledged is resent by the client and answered from `_calls`.
- `Options.Verify` reports a difference by panicking in the loop, so by default it is logged
  and the loop resets. `Options.OnVerifyFail` can do something else: the demo server's
  `--verify` stops the process, because that flag exists to catch engine bugs.

## Generated types

`Engine.TypeScript()` returns the client's TypeScript types and a list of warnings. The app must be
bootstrapped; the engine need not be started. The demo server has `types [--out file]` (standard
output by default) and `serve --types <file>`; both leave a file alone that is up to date.
`server/testdata/demo.gen.ts` is the demo's output. A test compares it; refresh it from `server/` with
`go test -run TestDemoTypes -update .`

```ts
export interface Schema {
  queries: { "inbox": { args: { workspace: string }; row: { id: string; ...; messages: Array<{ ... }> } } };
  methods: { "messages.send": { args: { ... }; result: { id: string } } };
  presence: { "conversation": { args: { ... }; info: { name: string }; state: { typing: boolean } } };
}
```

- Names are quoted and sorted. Untyped registrations get `Record<string, unknown>` for `args` and
  `unknown` for `result`, `info` and `state`; an argument struct without fields is `Record<string, never>`.
- **Rows** are what `build` in `client/pbsync.js` makes: `id`, the selected fields in declared order,
  the fields the engine adds (order field, link fields of One children), then the children: Many is
  `Array<Row>`, One is `Row | null`. A child replaces a field of the same name.
- **Collection fields:** text, editor, email, url, date and autodate are `string` (`""` when unset);
  number `number`; bool `boolean`; a single select is the union of its options, plus `""` unless the field
  is required; relation and file are `string` (`""` when unset); multiple select, relation and file are arrays;
  geoPoint is `{ lon: number; lat: number }`; json is `unknown`.
- **Results and info** follow `encoding/json`: a slice, map or pointer that can be nil is `| null`,
  or optional with `omitempty`; `time.Time` is `string`; a type with its own `MarshalJSON` is `unknown`.
- **State** is also what other members receive, so its optional fields are `?: T | null`.

### Describe mode

A query's row type comes from the trees its function returns. The generator runs the function
without a user:

- Arguments are placeholders: a 15-character string, 1, false, one element per slice and map;
  `Validate` is not called. If there are booleans or optional fields, two more rounds run with the booleans
  true and with the optional fields missing.
- `HasRole` is answered both ways, one run per sequence of answers (depth first, at most 256 runs
  per round). Within one run the same question gets the same answer.
- `Field` and `FieldStr` find every row and return a placeholder; nothing is tracked.
  `QueryRow` reads the real database.
- A run that fails or panics yields no tree. The trees of the others are merged: what is not in all of
  them is optional. The same child name over two tables, or as Many and One, is an error.
- A run that failed other than with an `Error` (forbidden, not_found, ...) gives a warning, because the
  type may miss a tree. If no run of a typed query yields a tree, generation fails; declare the
  tree or trees then: `pbsync.Query(...).Shape(tree, ...)`. An untyped query gets
  `Record<string, unknown>` and a warning.
- What it cannot see: a tree that depends on the value of a string or number, or on data read
  with `Field` or `QueryRow`. Use `Shape` there as well.

## Schema and seed

Collections (PocketBase ids are 15 chars, `[a-z0-9]`; the seed uses fixed ids):

| Collection | Fields |
|---|---|
| `users` (auth) | `name` |
| `workspaces` | `name` |
| `conversations` | `workspace` (relation), `subject`, `status` (`open`/`closed`), `customer` (relation users), `created`, `updated` (autodate) |
| `messages` | `conversation` (relation), `author` (relation users), `text`, `internal` (bool), `created` (autodate) |
| `roles` | `user` (relation users), `role` (text), `scope` (text) |
| `inbox_last` (view) | last message per conversation: `id` = conversation id, `conversation`, `workspace`, `text`, `author`, `created` |

Indexes: `messages(conversation, created)`, `conversations(workspace, status)`, `roles(user, scope)`.

`server seed --agents A --conversations C --messages M` produces, deterministically:

- workspace `ws0000000000001`
- agents `agent%04d@bench.test` (ids `u%014d`), password `benchpass123`, name `Agent N`, each with role `agent` on the workspace
  (role ids `r%014d`); agent 1 additionally has role `admin` on the workspace (so `roles.grant`/`roles.revoke` can be demoed)
- one customer per conversation is not needed; `customer` is agent 1
- conversations `c%014d`, the first C open, plus C/4 closed; subject `Conversation N`
- M messages per conversation, ids `m%014d`, authors rotating over agents, `created` spaced 1 s apart ending near now
  (written round robin over conversations: message k goes to conversation ((k-1) mod (C + C/4)) + 1, author agent ((k-1) mod A) + 1,
  so ids and `created` increase together and every conversation has recent messages; `internal` is false for all seeded messages)
- seed replaces all rows of these collections and empties `_changes`/`_calls`; it drops the change-log triggers,
  which `serve --sync=on` reinstalls

PocketBase API rules (used only by the stock-PocketBase baseline; the sync engine does
not use them). Two rule sets, chosen by `server serve --rules=join|simple`:

- `join`: list/view/create on `messages` and `conversations` require a `roles` row for
  the caller on the workspace (a rule that joins through `roles`).
- `simple`: `@request.auth.id != ""`.

Implemented as: `join` = `@request.auth.id != "" && @request.auth.roles_via_user.scope ?= workspace` on `conversations`
and `inbox_last`, `... ?= conversation.workspace` on `messages` (list, view and create). In both modes `users` list/view is
`@request.auth.id != ""` (needed for `expand=author`) and `roles` list/view is `user = @request.auth.id`.

`server serve --sync=off` runs the same binary as plain PocketBase: no triggers, no engine.

Demo queries and methods (in `demo.go`):

- query `inbox {workspace, status?}`: the workspace's conversations with that status (`open` by default, or `closed`), each with its latest message and that message's author. Requires role `agent` or `admin` on the workspace.
- query `conversation {conversation}`: the conversation, its latest 50 messages, each with author. Agents of its workspace see everything; a user with role `customer` on the conversation sees only `internal = false`.
- presence `conversation {conversation}`: who has the conversation open; same access rule as the query, `info` is `{name}`, the demo UI sets the state `{typing}`
- method `messages.send {conversation, text, internal}` (`internal` is optional)
- method `conversations.setStatus {conversation, status}`
- method `roles.grant {user, role, scope}` and `roles.revoke {user, role, scope}` (role `admin` on the workspace)

## Benchmark

All systems run on this one machine (4 cores, shared with the load generator); say so in
the results. Each scenario is run at least 5 times; report median, min and max. Payload
bytes are application bytes read from the socket (WebSocket message bytes, SSE body,
HTTP response bodies), with compression off everywhere.

Message text is `bench:<send time in unix nanos>:<n>` so every adapter measures delivery
latency the same way: receive time minus the embedded send time, on the first frame in
which a client receives that message.

Client behaviour, identical in intent across systems: each client logs in as its own
agent, loads the inbox (open conversations with latest message and author) and one
conversation view (latest 50 messages with authors), and keeps both live.

| Scenario | What happens | Measured |
|---|---|---|
| S1 steady fan-out | N clients live; writers send R messages/s for T s to random open conversations | delivery latency p50/p95/p99; payload bytes per client per write; server CPU seconds; server RSS |
| S2 initial load | N clients connect and load | time until all are ready; payload bytes per client |
| S3 reconnect | all clients drop, W writes happen, all reconnect | time and payload bytes until every client is current |
| S4 burst | K writers send X writes as fast as possible | writes/s accepted; time until all deliveries complete |

Systems: `pbsync-incremental`, `pbsync-rerun`, `pocketbase-join`, `pocketbase-simple`, `meteor`.
Default sizes: A = 500 agents, C = 200 open conversations, M = 100 messages each; N in {100, 500}; R = 20/s; T = 30 s; W = 100; X = 2000, K = 8.

Baseline details:

- **PocketBase:** REST for the initial load (`conversations` list, `inbox_last`, `messages`
  with `expand=author`), SSE realtime subscriptions on `messages` and `conversations`
  (with `expand=author`), REST create for writes. Reconnect means a full reload.
- **Meteor:** Meteor 3, accounts-password, the `roles` package, publications built with
  `reywood:publish-composite` that mirror the two queries, a method for sending. Run as a
  production bundle against a replica-set Mongo with oplog tailing if possible. The
  adapter speaks DDP over a raw WebSocket.
