# pbsync

A realtime sync engine built on PocketBase (Go + SQLite), in one executable.

Unlike the other branches of this repository, this is not a port of an existing sync
engine. It is a new design:

- **Reads** are named queries defined on the server in Go. A query returns a nested tree
  (for example conversations, their latest message, its author) and checks roles in code.
- **Writes** are methods: Go functions that run in a transaction.
- **The client** keeps one store per subscribed query and receives row-level deltas.
- **No optimistic updates.** Acks arrive in the same frame as the write's effects.
- **Presence.** Who is in a room, plus a small state each member sets for itself such as
  "typing". It is kept in memory only, and a server-side function decides who may join.
- **Typed end to end.** Queries and methods declare their arguments as Go structs, the
  server writes a TypeScript file describing the whole API, and the client and the React
  hooks are checked against it.

## Where to read

| File | Contents |
|---|---|
| [`TEAM-REPORT.md`](TEAM-REPORT.md) | Design, architecture, every test with its results, conclusions, open work |
| [`RESULTS.md`](RESULTS.md) | Shorter results summary |
| [`PLAN.md`](PLAN.md) | Design, wire protocol, schema, benchmark definitions |
| [`BACKLOG.md`](BACKLOG.md) | Ideas deferred for later review, and suspected bugs found in the port branches |
| [`client/README.md`](client/README.md) | The client, the React hooks and the login helper |
| [`examples/react-helpdesk/`](examples/react-helpdesk/) | The demo's screens as a React app |
| [`server-bun/README.md`](server-bun/README.md) | An experiment: the same server in TypeScript for Bun |

## Headline numbers

One 4-vCPU virtual machine, load generator on the same machine.

| | |
|---|---|
| Delivery latency, 10,000 connected users | 1.4 ms median |
| Write throughput | about 1,000 writes/s at first; about 2,800 with group commit, prepared statements and the C SQLite driver; about 9,600 with the thinner write path of 30 December and every option on |
| Memory, 10,000 connected users | about 516 MB |

A second server, written in TypeScript for Bun, is in `server-bun/`. It is an experiment
to see how the design does there: it speaks the same protocol, passes the same client
tests and did 2 to 3 times the writes of the Go server on the same machine, without
PocketBase's dashboard, REST API, OAuth, files and schema changes, and with everything on
one thread. See section 5.15 of [`TEAM-REPORT.md`](TEAM-REPORT.md). The numbers above and
the rest of this file are about the Go server.

## Run the demo

Needs Go 1.27 (an older Go downloads it automatically when `GOTOOLCHAIN=auto`, the default).

```bash
cd server && ./build.sh go
```

```bash
./pbsync-server seed --dir ./pb_data --agents 10 --conversations 20 --messages 20
```

```bash
./pbsync-server serve --dir ./pb_data --http 127.0.0.1:8090
```

Open http://127.0.0.1:8090/ in two browser windows and log in as
`agent0001@bench.test` and `agent0002@bench.test`, password `benchpass123`. The
credentials are seed data for local use only.

Faster configuration, on the C SQLite driver (needs gcc and a static C library, which
`libc6-dev` provides on Debian and Ubuntu):

```bash
cd server && ./build.sh c && ./pbsync-server serve --dir ./pb_data --http 127.0.0.1:8090 --group-commit 32
```

Both builds produce one statically linked executable. `build.sh` explains what the C
build sets and why; a plain `go build -tags mattn` is refused on purpose.

With `--group-commit`, a call that fails is rolled back to its own savepoint. A method
runs a second time only when the whole transaction breaks, so methods must still have no
side effects outside their transaction. `server/README.md` lists the server's flags and
describes the thin record API for hot methods.

## Writing an app

On the server, a query or method takes a struct. Arguments that do not fit it are refused
with `bad_args` before the function runs, and a method call with bad arguments never
reaches the database's single writer.

```go
type InboxArgs struct {
    Workspace string `json:"workspace"`
    Status    string `json:"status,omitempty"` // optional
}

pbsync.Query(eng, "inbox", func(c *pbsync.QueryCtx, a InboxArgs) (*pbsync.Node, error) {
    if !c.HasRole(a.Workspace, "agent", "admin") {
        return nil, pbsync.Forbidden("not an agent of this workspace")
    }
    return pbsync.From("conversations").Where("workspace", a.Workspace).
        Fields("subject", "status", "updated").Node(), nil
})

pbsync.Method(eng, "messages.send", func(c *pbsync.MethodCtx, a SendArgs) (IDResult, error) { ... })
```

The server then describes its API as TypeScript. Row types come from the trees the
queries return and the collections' field types:

```bash
cd server && ./pbsync-server types --dir ./pb_data --out ../examples/react-helpdesk/src/pbsync.gen.ts
```

`serve --types <file>` rewrites the file at each start instead. In React:

```tsx
import { createHooks } from "pbsync/react";
import type { Schema } from "./pbsync.gen";
export const { useQuery, useMethod, usePresence, useStatus } = createHooks<Schema>();

function Inbox({ workspace }: { workspace: string }) {
  const { data, ready, error } = useQuery("inbox", { workspace });
  const send = useMethod("messages.send");
  if (error) return <p>{error.message}</p>;
  if (!ready) return <p>Loading…</p>;
  return data.map((c) => (
    <li key={c.id}>
      {c.subject}
      <button disabled={send.pending} onClick={() => send({ conversation: c.id, text: "On it" })}>Reply</button>
    </li>
  ));
}
```

A misspelled query, a missing argument or an unknown field is a compile error. Components
that use the same query share one subscription, and a row object keeps its identity until
it changes, so `React.memo` works. `pbsync/auth` logs in through PocketBase and renews the
token before it expires. Details are in [`client/README.md`](client/README.md).

## Access control

- **Reads** are checked in the query function and **writes** in the method. Both see the
  user's roles (`c.HasRole(scope, roles...)`).
- **PocketBase's REST record API is closed** to everyone but superusers while the engine
  runs. Otherwise a collection's API rules would be a second way in, past the methods.
  Logging in, token refresh, password reset and email verification still work over REST.
  Signing up and editing one's own record over REST do not: write a method, or list the
  collection in `Options.OpenREST`, whose rules are then yours to get right.
- **The dashboard** keeps full access, and what is changed there reaches subscribers
  like any other write.
- **A value that decides about access** is read with `c.Field(collection, id, field)` or
  `c.FieldStr(...)`. The query or presence function runs again when that value changes,
  as it does when the user's roles change. `c.QueryRow` is not tracked.
- **A socket ends with its login:** when the token expires, when the user's password or
  token key changes, and when the user is deleted. The client gets an `auth` error and
  stops. To stay connected, refresh the token over REST before it expires and pass it to
  `client.setToken(token)`.
- **Browser origins:** `Options.Origins` lists the other sites whose pages may open the
  socket (exact match). The server's own pages always may. The demo server takes the
  list from PocketBase's `serve --origins`.
- **Only users of ordinary auth collections can connect.** Superuser tokens are refused.

## Crashes

A panic never ends the server process. It is logged with its stack and counted in
`Stats.Panics`; clients see only `internal error`.

- **In a query, a presence function or a method:** that subscription, join or call ends
  with an error. A method's transaction is rolled back.
- **In the engine's own loop:** the loop resets as it would after a restart. Every client
  is disconnected, reconnects and loads its subscriptions again.
- **`serve --verify`** in the demo server still stops the process, because that flag
  exists to catch engine bugs.

## Presence

On the server, a presence function checks access and names the room:

```go
eng.Presence("conversation", func(c *pbsync.QueryCtx, a pbsync.Args) (*pbsync.Room, error) {
    conv := a.Str("conversation")
    if !c.HasRole(conv, "customer") { // the demo also admits the workspace's agents
        return nil, pbsync.Forbidden("no access to this conversation")
    }
    return &pbsync.Room{Key: conv, Info: map[string]any{"name": "..."}}, nil
})
```

On the client:

```js
const room = client.presence("conversation", { conversation: id }, { typing: false },
  (members) => { /* Map: member id -> {user, info, state, self} */ });
room.set({ typing: true });
room.leave();
```

`user` and `info` come from the server; a client can only change its own `state`.
Changes are batched per room every 50 ms. A member disappears when its connection ends,
and the server pings every connection so that dead ones are noticed within 45 seconds.
`PLAN.md` has the wire protocol and the limits.

## Tests

```bash
cd server && ./build.sh test
```

```bash
cd server && ./build.sh test-c
```

```bash
node --test client/test/*.test.mjs
```

The client tests build and start a real server. The browser test of the demo,
`node client/test/demo.e2e.mjs`, also needs Playwright.

The type tests and the React hooks (on React 19 and 18) need packages from npm:

```bash
cd client && npm install && npm test
```

```bash
cd examples/react-helpdesk && npm install && npm run build
```

After changing a demo query or method, refresh the generated types and their copies:

```bash
cd server && go test -run TestDemoTypes -update . && go generate .
```

## Benchmarks

```bash
cd bench && go build -o bin/pbsyncbench . && ./final_run_matrix.sh
```

```bash
cd bench && ./bin/pbsyncbench summarize ../results-final/shared
```

The run scripts expect the server at `bench/bin/pbsync-server`
(`cd server && ./build.sh go ../bench/bin/pbsync-server`).

## Layout

| Path | Contents |
|---|---|
| `server/` | The engine (`server/sync`) and the demo app |
| `client/` | Dependency-free JavaScript client, React hooks, login helper and their tests |
| `examples/react-helpdesk/` | The demo's screens as a React and TypeScript app |
| `server-bun/` | An experiment: the same server in TypeScript for Bun, a drop-in for `server/` |
| `bench/` | Load harness, adapters for PocketBase and Meteor, run scripts |
| `baselines/` | The Meteor app and seed script used for comparison |
| `writepath/` | Write-path investigation and standalone engine tests |
| `turso-eval/` | Evaluation on a patched Turso build |
| `results*/` | Raw benchmark output |

Binaries, third-party checkouts and run-time data are not in the repository.
