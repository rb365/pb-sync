# React helpdesk

The same screens as the built-in demo (`server/web`), written with the React hooks:
login, inbox, conversation with send and close/reopen, and who else is here or typing.

`src/pbsync.gen.ts` describes the server's API. `src/pbsync.ts` makes the typed hooks from it.
The hooks are explained in [`client/README.md`](../../client/README.md).

## Run

Start a server with demo data, from the root of the repository (needs Go):

```bash
cd server && ./build.sh go
./pbsync-server seed --dir ./pb_data --agents 10 --conversations 20 --messages 20
./pbsync-server serve --dir ./pb_data --http 127.0.0.1:8090
```

Then the app, in another terminal:

```bash
cd examples/react-helpdesk && npm install && npm run dev
```

Open the address it prints in two browsers (or one and a private window) and log in as
`agent0001@bench.test` and `agent0002@bench.test`, password `benchpass123`. These are
seed data for local use only.

Vite passes `/api` and `/sync` on to `http://127.0.0.1:8090`. For another server:
`PBSYNC_SERVER=http://127.0.0.1:9000 npm run dev`.

## Check

```bash
npm run typecheck
npm run build
npm test
```

`npm test` starts its own server and drives two browsers. It needs Go and Playwright with
Chromium, which are not among the dependencies. With a global Playwright:
`NODE_PATH=$(npm root -g) npm test`.

In development the browser may report "WebSocket is closed before the connection is
established" once after a reload: React's `StrictMode` mounts everything twice.
