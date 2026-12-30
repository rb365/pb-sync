# pbsync server for Bun

The sync server of this repository written in TypeScript for [Bun](https://bun.sh). It takes
the place of the Go server in `../server`: the same command line, HTTP endpoints, tables and
`/sync` protocol, so `../client`, the React hooks and the load harness work with either.
A prototype, to compare the two.

## Build, run, test

```sh
bun install                 # types and the compiler for the checks; the server has no dependencies
./build.sh                  # one executable, ./pbsync-server-bun (about 110 MB: it contains Bun)
./pbsync-server-bun seed  --dir pb_data --agents 20 --conversations 50 --messages 20
./pbsync-server-bun serve --dir pb_data --http 127.0.0.1:8090
```

Without building: `bun src/main.ts serve ...`. The demo page is at `/`; log in as
`agent0001@bench.test` with the password `benchpass123`.

| Flag of `serve` | |
|---|---|
| `--dir`, `--http` | data directory, address |
| `--group-commit N` | run up to N waiting method calls in one transaction, each in its own savepoint |
| `--workers N` | HTTP, WebSockets and logins on N threads; 0 (default): everything on one |
| `--readers N` | query functions and first loads on N threads; 0 (default): on the engine's |
| `--writer-thread` | methods on a thread of their own |
| `--checkpoint-thread` | SQLite's WAL checkpoints on a thread of their own |
| `--origins a,b` | other browser origins that may connect (default: any) |
| `--idle-timeout S` | drop a silent connection after S seconds (default 45; it is pinged before) |
| `--verify` | after every batch compare each subscription with a full run of its query; exit on a difference |
| `--timing` | print where the time went when the server stops |

The Go server's other flags are accepted and ignored (the start line lists the ones given):
`--dev`, `--sync`, `--mode` (always incremental), `--rules`, `--index`, `--prepare` (statements
are always prepared), `--raw-send`, `--db-*`.

Bun reads `BUN_OPTIONS` from the environment, in an executable too. `--smol` there makes the
server slower; the start line prints the variable.

```sh
npm run typecheck && bun test       # own tests, on one thread
PBSYNC_READERS=2 PBSYNC_WRITER=1 bun test   # with threads; also PBSYNC_WORKERS=2, PBSYNC_CHECKPOINT=1, PBSYNC_GROUP_COMMIT=32
PBSYNC_BIN=$PWD/pbsync-server-bun node --test ../client/test/*.test.mjs   # PBSYNC_ARGS="--readers 1 --writer-thread": more flags
```

A test that adds queries or methods to the app does so in `test/apps.ts`, which the threads load too.

`test/diff.test.ts` is the differential test: random writes, lost connections and role changes,
after which each client's data must equal a plain evaluation of its query
(`DIFF_BATCHES=2000 DIFF_SEEDS=5,6,7` for a longer run). `bench/` has two micro-benchmarks that
the threads are based on; `../bench/bun_run_matrix.sh` runs the comparison with Go.

## The API

The demo app is `src/demo/app.ts`. In short:

```ts
export const messages = collection("messages", {
  conversation: f.relation(conversations),
  author: f.relation(users),
  text: f.text(),
  created: f.autodate({ onCreate: true }),
}, { indexes: { idx_messages_conversation_created: ["conversation", "created", "id"] } });

const inbox = query({ workspace: t.string(), status: t.optional(t.enum("open", "closed")) }, (ctx, a) => {
  if (!ctx.hasRole(a.workspace, "agent", "admin")) throw forbidden("not an agent of this workspace");
  return from(conversations).where("workspace", a.workspace).where("status", a.status ?? "open")
    .fields("subject", "status")
    .many("messages", "conversation", from(messages).fields("text").orderDesc("created").limit(1)
      .one("author", "author", from(users).fields("name")));
});

const send = method({ conversation: t.string(), text: t.string() }, (ctx, a) => {
  const conv = ctx.get(conversations, a.conversation);
  if (!conv) throw notFound("conversation");
  if (!ctx.hasRole(conv.workspace, "agent")) throw forbidden("not an agent of this workspace");
  return { id: ctx.insert(messages, { conversation: conv.id, author: ctx.user, text: a.text }) };
});

export const app = defineApp({ collections: [users, conversations, messages, roles], roles,
  queries: { inbox }, methods: { "messages.send": send } });
export type Schema = SchemaOf<typeof app>;
```

and in the client, with no generated file in between:

```ts
import type { Schema } from "../server/app";
export const { useQuery, useMethod } = createHooks<Schema>();
```

- **A method is a synchronous function inside one transaction.** `bun:sqlite` is synchronous
  and so is everything on `ctx`, so a method cannot wait for a network request while it holds
  the database: the language does not let it. An `async` method does not compile, and is
  refused at run time. The price: a slow method holds up everybody's writes, and on one thread
  everything else too (see "Threads"). Hashing a new password (`ctx.setPassword`) takes about 50 ms.
- **Work that waits for something outside is an action** (below).
- What a method throws rolls it back. Clients see the code and message of an `AppError`
  (`forbidden`, `badRequest`, `notFound`, or your own code); of anything else only
  "internal error", and the log has the rest.
- **Validators are the static types**, as in Meteor's `check`: `t.string()`, `t.number()`,
  `t.integer()`, `t.boolean()`, `t.enum()`, `t.array()`, `t.object()`, `t.record()`,
  `t.any()`, `t.optional()`. Unknown arguments are refused.
- A query says who may see what and returns a tree. `ctx.hasRole` and `ctx.field` are tracked:
  when the user's roles or that field change, the query runs again. `ctx.queryRow` is not.
- `ctx.insert` and `ctx.update` check types, lengths, select values and that related records
  exist, as PocketBase's `Save` does. `ctx.sql` runs anything; the change log sees it too.

### Actions

A payment, an email, a call to a language model: work that waits for somebody else has no place in
a method. An action may be `async`, runs outside any transaction and writes by calling methods:

```ts
const charge = action({ order: t.string() }, async (ctx, a) => {
  const { amount } = await ctx.call("orders.beginPayment", { order: a.order });
  const { id } = await payments.charge(amount, { idempotencyKey: ctx.callId });
  return ctx.call("orders.paid", { order: a.order, payment: id });
});
export const app = defineApp({ ..., actions: { "orders.charge": charge } });
```

Clients call it like a method (`useMethod("orders.charge")`), and its ack comes after the effects
of what it called.

- **Not a transaction.** What it wrote before it failed stays. Methods run as the action's user
  and check roles themselves; an action goes on when the client's connection ends.
- **Not exactly once.** The same call sent again while the action runs waits for it, and after it has
  succeeded gets the stored result. But **if the server ends in the middle, the client's call
  is sent again and the action runs again from its start**, so what it does outside may happen twice:
  pass `ctx.callId` on as the idempotency key, as above. The same goes for a call that is
  sent again after the action has failed.
- When it runs again, `ctx.call` does not repeat a step that had committed: the n-th call returns the
  result it had, if it is of the same method, **even if its arguments are different now**.
- It runs on the engine's thread, so it may wait as long as it likes but must not compute for long.
  There is no limit on how many run at once, and no time limit.

**Inferred:** arguments, results (as they look after JSON), presence info and state, and the
rows of queries through every level of `many`/`one`, including select values as unions.
`test/schema.ts` compares the demo's inferred `Schema` with the one the Go server generates:
everything is equal but the argument `status` of `inbox`, which is `"open" | "closed"` here and
any string there. `test/types.test.ts` compiles the React example with the inferred types.

**Not inferred or not checked:** the SQL given to `ctx.sql` and `ctx.queryRow` (you state the
row type); that the target of a relation is the collection you join in `many`/`one`; that a
relation is non-null in `one` (the row is always `| null`). A client that imports `Schema` makes
its compiler read the server's sources, so it needs `@types/bun`.

## How it works

One thread runs the engine: methods in the write connection, then the loop, which reads the
change log that triggers fill, updates the shared subscriptions it is routed to and sends each
connection one frame. It is a port of `../server/sync`, whose comments and `../PLAN.md` give
the reasons. The differences come from having one thread: nothing is locked, a method or an
iteration is never interleaved with anything, and a group-commit batch gives every call a
savepoint instead of running the batch again when one call fails.

| File in `src/pbsync` | |
|---|---|
| `args`, `collections`, `query`, `app`, `context` | the API |
| `plan` | validates a query tree, makes its SQL |
| `subscription` | row-level deltas for one shared subscription; the routing index |
| `engine` | methods, loop, resume, tracked lookups, sessions, recovery, pruning |
| `presence`, `auth`, `db` | rooms; passwords and tokens; connections and tables |
| `gateway` | HTTP and WebSockets |
| `calls` | transactions, exactly-once |
| `actions` | actions |
| `workers`, `worker`, `channel`, `checkpoint` | the threads for sockets and checkpoints |
| `readers`, `writer`, `appthread`, `thread` | the threads that run the app's code |

With `--workers` the gateway runs on N threads that share the port (`SO_REUSEPORT`), and the
engine gets batches of messages as strings. A thread that ends is replaced; its clients
reconnect. With `--checkpoint-thread` the log may grow to some 70 MB under load, where SQLite
alone keeps it at 4 MB.

### Threads for the app's code

On one thread a slow method or query stops everything: sockets, logins, deliveries. Two flags move them away.

- **`--readers N`**: query functions, and the first load of a tree, run on N threads with
  read-only connections. A slow query or a large load then holds up only what waits for the same reader.
  With two or more, queries known to be slow leave one reader to the others.
- **`--writer-thread`**: methods run on a thread that has the write connection. While one computes or
  sleeps, HTTP, logins, new connections and their first data go on. **Other writes do not**: SQLite
  has one writer, so every write, and its delivery, waits for the method to end. Work that only waits belongs in an action.

The threads load the app themselves, because functions cannot cross threads. A module of
its own calls `runThread` (`src/thread.ts` here), and `startServer` gets its place:

```ts
// thread.ts
runThread({ helpdesk: app });
// main.ts; for an executable, thread.ts is a second entry point of bun build (build.sh)
await startServer(app, { ..., readers: 1, writerThread: true, appModule: { url: new URL("./thread.ts", import.meta.url).href, app: "helpdesk" } });
```

So **module variables are not shared**: what a method keeps in one is not seen by queries.

How a client's data stays right (`engine.ts`, "queries on readers"): a reader returns the log position of
the snapshot it read. The engine uses the result in an iteration, whose own snapshot is never older. It replays
the log between the two onto the state, and lets a query function run again if the
user's roles or a value it looked up have changed in between.

What stays on the engine's thread: a query that runs **again** after a change of roles or of a looked-up value,
because the client must not go on getting data it may no longer see; presence functions; actions.
A new subscription that a reader is at work for does not hold up acks: a call made right after subscribing
may be answered before the first data, which then includes the call's effects. A client that resumes
after a lost connection still has old data, so its acks wait until its subscriptions are answered.

A thread that ends is replaced. What it was at is done again, methods with their call ids and so once. What
ends its thread twice is answered with `internal`. There is no time limit: a method that never returns stops all writes for ever.

What it brings and costs (`results-threads/`, made by `bench/threads_run_matrix.sh`; medians of 3 rounds, 1 CPU and 512 MB, ms).
Each cell: how late a write arrives at worst | plain HTTP | login | a new client's first data.

| while this runs | one thread | `--readers 1` | `--writer-thread` | both |
|---|---|---|---|---|
| a method that computes for 1 s | 989, 997, 1,000, 1,002 | 956, 997, 1,001, 1,003 | 961, 11, 12, 14 | 983, 11, 12, 14 |
| an action that waits for 2 s | 6.9, 3.5, 7.2, 8.3 | 2.7, 6.4, 6.7, 8.0 | 3.3, 6.1, 7.0, 7.8 | 3.8, 3.3, 6.7, 7.8 |
| a query that computes for 200 ms | 162, 196, 198, 199 | 2.2, 9.6, 12, 191 | 195, 196, 197, 199 | 2.6, 12, 13, 191 |
| 50 clients load 20,000 items each | 440, 180, 513, 671 | 9.5, 10, 11, 146 | 443, 156, 569, 626 | 15, 11, 12, 148 |

With `--readers 2` the first data during the slow query takes 16 ms, not 191. Memory (RSS without clients): 36 MB, a reader adds 5, the writer 5
(with 1,000 clients: 59 MB, +8 and +4). Large loads peak lower with a reader (240 MB, not 320). With both, the server works in 256 MB.
A reader costs writes nothing measurable. The writer thread adds 0.2 ms to each write (unpinned) and CPU: up to 10 % on
1 CPU, about 30 % on four; bursts of writes got 10 % faster there, but 17 % slower where every write goes to 500 clients.

Recommended: `--readers 1` on a small machine; `--writer-thread` too if methods can be slow and cannot be made fast or into actions.

## What a real port would still need

Taken from PocketBase here: collections in code that create their tables, a users collection
with passwords (bcrypt) and tokens (HS256, bound to a key per user, 5 days, refresh), the
connection settings.

Missing:

- **Schema changes.** Tables are created when they are missing and never altered.
- The admin dashboard, the REST record API and its rules, OAuth, one-time passwords, email
  (verification, password reset), files, backups, scheduled jobs, settings, logs, rate limits,
  TLS (put a proxy in front).
- PocketBase's own system tables. A data directory made by the Go server is not meant to be
  opened with this one: tokens are signed with another secret (`token_secret` in the data
  directory), and Go's settings stay unused.
- Hooks around records (`OnRecordCreate` and friends), cascading deletes of related records.
- The Go server's `--mode=rerun`, and the generator of types for clients that do not share the
  repository.
- Limits on what one user may ask for: how long a query or method may take, how many actions run.
