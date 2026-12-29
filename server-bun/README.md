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
npm run typecheck && bun test       # own tests; PBSYNC_WORKERS=2 bun test: with socket threads
PBSYNC_BIN=$PWD/pbsync-server-bun node --test ../client/test/*.test.mjs
```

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
  refused at run time. The price: a slow method holds up everybody. Hashing a new password
  (`ctx.setPassword`) takes about 50 ms.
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
| `workers`, `worker`, `channel`, `checkpoint` | the threads |

With `--workers` the gateway runs on N threads that share the port (`SO_REUSEPORT`), and the
engine gets batches of messages as strings. A thread that ends is replaced; its clients
reconnect. With `--checkpoint-thread` the log may grow to some 70 MB under load, where SQLite
alone keeps it at 4 MB.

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
- Limits on what one user may ask for: a slow query or method stops the thread for everybody.
  Go would use another core for it.
