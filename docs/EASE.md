# What it took

One process. The binary embeds PocketBase, SQLite (pure Go), the DDP server, and the built chat. `./pocket-ddp` is the whole system. The node process used for `e2e/` and `bench/` is a test harness, not part of the running app.

## Lines

Counted with `wc -l` on `*.go`, excluding `*_test.go` from the first number.

| | Lines |
| --- | --- |
| DDP session, mergebox, framing, server | 1,133 |
| EJSON | 144 |
| Chat schema, publications, methods, routes | 821 |
| Embedded UI hook and `main` | 54 |
| **Implementation** | **2,152** |
| Go tests | 986 |

The React client is `web/src/App.tsx` and `web/src/wire.ts`, plus shadcn's button, input, textarea, badge, and scroll area. simpleddp is the dependency, not code we wrote.

## Setup

1. Install Go 1.27.
2. `go build -o pocket-ddp .`
3. `./pocket-ddp`
4. Open http://127.0.0.1:8731

The chat assets are already compiled into `internal/ui/dist`. Node is only required to rebuild that UI or to run the end-to-end test and the bench. No database server, no Redis, no second port.

PocketBase creates `pb_data/` in the working directory and a superuser (`desk@example.com` / `citydesk-local`). That account is unused by DDP. It exists so the first request does not redirect into the installer.

## Where it hurt

**Hijacked websockets inherit the HTTP timeouts.** PocketBase's server sets read and write deadlines of several minutes. After `Hijack`, those deadlines stay on the TCP connection (Go issue 32314) and an idle chat dies. The DDP handler wraps the response writer, hijacks through PocketBase's `Unwrap`, and clears the deadline. Without that, the demo looks fine for a few minutes and then every tab drops.

**Publications are not free.** Meteor's livequery lets a publication return a cursor. Here a publication is an `Open` that reads SQLite and an `Apply` that folds one hook event into that view. The messages publication keeps the newest N in memory and reloads from the database when a delete opens a hole in the window. That is a few dozen lines and it is also the model you repeat for every new query. A general selector engine would have dwarfed the protocol work, and it is not what the chat needs.

**`result` before the document is a bug even when the tests are green.** Latency compensation only works if the `added` is queued before `result`. PocketBase runs `OnRecordAfter*Success` on the saver's goroutine after commit, so a method that `Save`s can emit the document before it returns. Anything that writes on another goroutine, or that commits after the method has already replied, breaks the order. The session actor is single-threaded per connection on purpose, so a method cannot interleave with its own events. The cost is that a slow socket backpressures the writer: the outbound buffer is bounded, and a stuck client stalls the `Save` that is trying to notify it.

**simpleddp is a good client and an incomplete Meteor.** `subscribe`, `await sub.ready()`, `collection().onChange`, and `call()` are pleasant. Two things it does not do, which Meteor's client does, showed up immediately. It has no method stubs, so optimistic UI is a pending row in React plus a client-chosen id. And on reconnect it clears collections and resubscribes (`clearDataOnReconnection` defaults to true). The desk keeps the previous notes on screen until the new `ready`, or the page flashes empty. The method queue, on the other hand, is already right: a `call()` made while the socket is down is sent after the next `connected`, with no extra outbox.

**Ids are an alphabet, not a UUID.** PocketBase primary keys are 15 characters from `[a-z0-9]`. The optimistic note has to use that shape or the server rejects it and the pending row never matches `added`. That is a one-line generator, and it is easy to get wrong if you reach for `crypto.randomUUID()`.

**SockJS is a real fork in the road.** The brief allows it as optional. Meteor's own browser client historically speaks SockJS and only upgrades to a websocket inside that session. simpleddp speaks a raw websocket, which is what `/websocket` is. A client configured with `SocketConstructor: WebSocket` works. The default Meteor bundle, pointed at this host with no extra code, may not.

## Client API, day to day

The call that files a note is the whole method API:

```js
await server.call('sendMessage', { id, channelId, author, body, created })
```

The subscription is the whole read API:

```js
const sub = server.subscribe('messages', channelId, 120)
await sub.ready()
server.collection('messages').onChange(() => { /* fetch() and render */ })
```

That is a better fit for this chat than hand-rolling DDP, and it is less magical than Minimongo. You see the collection as an array. You do not get `observeChanges` callbacks with the Meteor names, and you do not get a stub that runs the method locally. For a newsroom wire that is enough: the pending row is ten lines, the queue is the library's, and a second tab is just another `subscribe`.

The unpleasant edges are reconnect (the collection blinks unless you hold the last frame) and errors (they arrive as Meteor.Error objects, which is correct, and easy to forget to read `.reason` instead of `.message`). Neither is a reason to leave the library.
