# pbsync client

| Module | Contents |
|---|---|
| `pbsync` (`pbsync.js`) | The client: queries, methods, presence. No dependencies; browsers and Node 22+ |
| `pbsync/react` (`react.js`) | Hooks and providers for React 18 and 19 |
| `pbsync/auth` (`auth.js`) | Login through PocketBase, with token renewal. No dependencies |

All three are plain ES modules with type declarations next to them. There is no build step.
A complete app is in [`examples/react-helpdesk`](../examples/react-helpdesk).

## What you can rely on

- **No optimistic updates.** The data is always what the server has committed.
- **A call resolves after its effects have arrived.** When `await client.call(...)` returns,
  every subscribed query already contains what the method changed. In React, no component
  renders a state in which the call has resolved and its effects are missing.
- **Each call runs at most once.** A call that is unanswered when the connection drops is sent
  again after the reconnect, and the server recognizes it.
- **Every call settles.** If the client stops first, the call rejects with code `closed` (after
  `close()`) or `auth` (the login ended). Whether the method ran is then unknown.
- **One message has a limit,** 1 MiB unless the server names another. A call that is larger is
  not sent and rejects with code `too_large`; a query or a presence room with such arguments
  ends with that error. Send large content in parts, or as a file.
- **Unchanged data keeps its identity.** A row is the same object until it or something
  beneath it changes. An array is the same until its elements or their order change. This
  also holds across reconnects, so `===`, `React.memo` and `useMemo` work on rows.
- **Data is frozen.** Sort a copy: `[...data].sort(...)`.
- **One subscription per query and arguments.** Components share it (React hooks only; each
  `client.subscribe` is a subscription of its own).

## The client

```js
import { connect } from "./pbsync.js";

const client = connect({ url: "wss://example.com/sync", token, onStatus: (status, info) => {} });

const unsubscribe = client.subscribe("inbox", { workspace }, ({ data, ready, error }) => {
  if (error) return showError(error.message); // the query has ended
  if (!ready) return;
  render(data); // an array of rows
});

const { id } = await client.call("messages.send", { conversation, text: "Hello" });

const room = client.presence("conversation", { conversation }, { typing: false }, (members, error) => {
  // members: Map of member id -> { user, info, state, self }
});
room.set({ typing: true });
room.leave();

client.setToken(renewedToken); // before the old one expires
client.close();
```

- **Status:** `connecting`, `open`, `reconnecting`, `error` (the login was refused or has
  ended; the client has stopped) or `closed`. Reconnecting happens by itself, after 250 ms at
  first and up to 10 s when it fails repeatedly. A connection counts as good once it has
  lasted 5 s.
  `client.status` has the current one. `client.watchStatus(fn)` adds a listener and returns
  the function that removes it.
- **Errors** have a `code` and a `message`. `call` rejects with an `Error` that has a `code`
  as well.
- **A query that ends with an error stays ended.** Subscribe again to retry.

## Types

The server's generator writes a `Schema` interface. Pass it to `connect`:

```ts
import { connect, type QueryRow } from "pbsync";
import type { Schema } from "./pbsync.gen";

const client = connect<Schema>({ url, token });
client.subscribe("inbox", { workspace }, ({ data, ready, error }) => {
  if (error) return;
  if (!ready) return;
  data[0]?.subject; // data is an array of the query's rows
});
await client.call("messages.snd", {}); // does not compile

type InboxRow = QueryRow<Schema, "inbox">;
```

Names, arguments, rows, results, and presence info and state are checked. Without `<Schema>`
everything works, loosely typed.

The file is written by the server from its typed queries, methods and presence:

```bash
./pbsync-server types --dir ./pb_data --out src/pbsync.gen.ts
```

`serve --types <file>` rewrites it at each start. The types describe what the server promised
when the file was generated. At run time the server checks what it receives (arguments that do
not fit are refused with `bad_args`, a presence state with `bad_state`); the client does not
check the rows it receives.

## React

Create the hooks once and import them from there:

```ts
// pbsync.ts
import { createHooks } from "pbsync/react";
import type { Schema } from "./pbsync.gen";

export const { useQuery, useMethod, usePresence, useStatus, useClient } = createHooks<Schema>();
```

The hooks need a provider above them: `AuthProvider` (see [Login](#login)), or `PbsyncProvider`
with a client that you create and close yourself:

```tsx
<PbsyncProvider client={client}>
  <App />
</PbsyncProvider>
```

### useQuery

```tsx
function Inbox({ workspace }: { workspace: string | null }) {
  const { data, ready, error } = useQuery("inbox", workspace ? { workspace } : null);
  if (error) return <p>{error.message}</p>;
  if (!ready) return <p>Loading…</p>;
  return data.map((c) => <Row key={c.id} conversation={c} />);
}
```

- `null` instead of arguments: no subscription, and the result stays "not ready".
- Arguments are compared by value, so an object literal is fine.
- When the arguments change, the result is "not ready" until the new data is there. It never
  shows the old data under the new arguments.
- The subscription ends one second after the last component that uses it has unmounted. Coming
  back within that time shows the data at once. `createHooks({ grace: 5000 })` changes the time.
- After an error, such as `forbidden`, the query is asked again when a component mounts anew
  (for example with another `key`).

### useMethod

```tsx
const send = useMethod("messages.send");

async function submit() {
  try {
    await send({ conversation, text });
    setText(""); // the message is in the list already
  } catch {} // shown below; the text stays
}

return <>
  <button disabled={send.pending} onClick={submit}>Send</button>
  {send.error?.message}
</>;
```

- `send.pending`: at least one call of this hook has no answer yet.
- `send.error`: the last failure, until the next call or `send.reset()`. Because it is there,
  you may ignore the promise; a failure is then not an "unhandled rejection".
- `send` is a new function whenever `pending` or `error` change. In an effect, use `send.run`,
  the same call with a stable identity. An effect that depends on `send` would run again
  because of its own call.
- A call goes on when its component unmounts.

### usePresence

```tsx
const { members, ready, error, set } = usePresence("conversation", { conversation }, { typing: false });
const typing = members.filter((m) => !m.self && m.state.typing).map((m) => m.info.name);
<input onChange={() => set({ typing: true })} />
```

- Joins on mount and leaves on unmount. `null` instead of arguments: no room.
- `members` is an array of `{ id, user, info, state, self }` and includes yourself (`self`).
  Each hook is a member of its own, so a user with two tabs is there twice. Group by `user`
  to show people.
- `set` replaces your own state. An equal state is not sent again. The third argument is the
  state on joining.

### useStatus and useClient

`useStatus()` returns `{ status, user, error, buildChanged }`. `user` is the user's id.
`buildChanged` becomes true when the server was rebuilt while the page was open, which is a
reason to reload. `useClient()` returns the client itself, or `null` when nobody is logged in.

## Login

```js
import { createAuth } from "./auth.js";

const auth = createAuth({ url: "https://example.com" }); // default: the page's own origin
const user = await auth.login("agent@example.com", password); // PocketBase's user record
auth.state;            // { user, token, error, pending, session, renewAt }
auth.subscribe(() => {}); // after every change; returns the function that ends it
auth.logout();
```

| Option | Default |
|---|---|
| `url` | `""`, the page's own origin |
| `collection` | `"users"`. The server refuses superusers on the socket |
| `storage` | `localStorage` in browsers, otherwise none. Anything with synchronous `getItem`, `setItem` and `removeItem`, or `null` |
| `storageKey` | `"pbsync.auth"` |

- **Renewal:** at half of the token's life. The time is stored with the token, so someone who
  comes back regularly stays logged in. If the server cannot be reached, it is tried again.
- **Logged out by the server:** when a renewal is refused, or the socket reports an `auth`
  error, for example after a password change. `state.error` then says why.
- **Failed logins** reject with code `refused` (wrong name or password), `unavailable` (no
  usable answer) or `cancelled` (another login or a logout came in between).
- **Other tabs** follow a login, a renewal and a logout when the storage is `localStorage`.
- **Security:** a script that runs in your page can read `localStorage`. Use `sessionStorage`
  or `null` to keep the token for a shorter time.
- **Signing up** over REST is closed by the engine; see "Access control" in the root README.

Without React, tie a client to the login with `attach`. It passes renewed tokens on and logs out
on the client's `auth` error:

```js
const client = connect({ url: "wss://example.com/sync", token: auth.state.token });
const detach = auth.attach(client);
```

With React, `AuthProvider` does this. It connects when somebody logs in, and closes the client
on logout:

```tsx
const auth = createAuth();

root.render(<AuthProvider auth={auth}><App /></AuthProvider>);

function App() {
  const { user, error, pending, login, logout } = useAuth();
  if (!user) return <LoginForm onSubmit={login} busy={pending} problem={error?.message} />;
  return <Desk onLogout={logout} />;
}
```

`user` and the client always change together, so a component below `user` can use the hooks from
its first render. The socket's address is `/sync` on the server of `auth`; `url` overrides it,
and `options` takes other options of `connect`.

## Using it in an app

The package is not published. Depend on it by path, `"pbsync": "file:../client"`. npm links
such a folder, so tell the tools to use the app's copy of React: `resolve.dedupe: ["react",
"react-dom"]` in Vite and `"preserveSymlinks": true` in `tsconfig.json`, as the example does.

## Tests

```bash
node --test client/test/*.test.mjs
```

needs no packages. Everything, including the types and the hooks with React 19 and 18:

```bash
cd client && npm install && npm test
```

The tests build and start a real server, so they need Go. `PBSYNC_BIN` names a server binary to
use instead. `server/web/pbsync.js` is a copy of `pbsync.js`: after a change, run
`cd server && go generate ./...`.
