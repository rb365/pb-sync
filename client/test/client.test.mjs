// node --test client/test/*.test.mjs   (builds and starts a real server)
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { connect } from "../pbsync.js";
import { startServer } from "./server.mjs";

const WS = "ws0000000000001";
let srv;

before(async () => {
  srv = await startServer();
});
after(async () => {
  await srv?.stop();
});

// A WebSocket that records what goes over the wire.
function recordingWS(log) {
  return class extends WebSocket {
    constructor(url) {
      super(url);
      log.sockets.push(this);
      this.addEventListener("message", (ev) => log.received.push(JSON.parse(ev.data)));
    }
    send(data) {
      log.sent.push(JSON.parse(data));
      super.send(data);
    }
  };
}

// live subscription helper: latest value plus a way to wait for a condition
function live(client, name, args) {
  const state = { value: null, waiters: [] };
  state.stop = client.subscribe(name, args, (v) => {
    state.value = v;
    state.waiters = state.waiters.filter((w) => !(w.cond(v) && (w.resolve(v), true)));
  });
  state.until = (cond, ms = 5000) =>
    state.value && cond(state.value)
      ? Promise.resolve(state.value)
      : new Promise((resolve, reject) => {
          const t = setTimeout(() => reject(new Error("timeout waiting for " + name)), ms);
          state.waiters.push({ cond, resolve: (v) => (clearTimeout(t), resolve(v)) });
        });
  return state;
}

function waitStatus(statuses, want) {
  return new Promise((resolve) => {
    const check = () => (statuses.at(-1) === want ? resolve() : setTimeout(check, 10));
    check();
  });
}

test("subscribe returns the nested result", async () => {
  const client = connect({ url: srv.ws, token: await srv.login(1) });
  const inbox = live(client, "inbox", { workspace: WS });
  const { data, ready, error } = await inbox.until((v) => v.ready);
  assert.equal(error, null);
  assert.equal(ready, true);
  assert.equal(data.length, 4); // open conversations
  assert.deepEqual(data.map((c) => c.id), [...data.map((c) => c.id)].sort());
  for (const c of data) {
    assert.equal(c.status, "open");
    assert.ok(Array.isArray(c.messages));
    assert.equal(c.messages.length, 1); // latest message only
    const m = c.messages[0];
    assert.equal(typeof m.author, "object");
    assert.match(m.author.name, /^Agent \d+$/);
  }
  const conv = live(client, "conversation", { conversation: "c00000000000001" });
  const cv = (await conv.until((v) => v.ready)).data[0];
  assert.equal(cv.messages.length, 3);
  const created = cv.messages.map((m) => m.created);
  assert.deepEqual(created, [...created].sort().reverse()); // newest first
  assert.equal(cv.messages[0].id, inbox.value.data.find((c) => c.id === cv.id).messages[0].id);
  client.close();
});

test("call resolves after its effects are in the data", async () => {
  const client = connect({ url: srv.ws, token: await srv.login(2) });
  const conv = live(client, "conversation", { conversation: "c00000000000002" });
  const inbox = live(client, "inbox", { workspace: WS });
  await conv.until((v) => v.ready);
  await inbox.until((v) => v.ready);
  const r = await client.call("messages.send", { conversation: "c00000000000002", text: "hello from node" });
  // no waiting: the frame with the ack has already been applied
  assert.equal(conv.value.data[0].messages[0].id, r.id);
  assert.equal(conv.value.data[0].messages[0].author.name, "Agent 2");
  assert.equal(inbox.value.data.find((c) => c.id === "c00000000000002").messages[0].text, "hello from node");
  await assert.rejects(client.call("conversations.setStatus", { conversation: "c00000000000002", status: "x" }), (e) => e.code === "bad_request");
  await client.call("conversations.setStatus", { conversation: "c00000000000002", status: "closed" });
  assert.equal(conv.value.data[0].status, "closed");
  assert.ok(!inbox.value.data.some((c) => c.id === "c00000000000002"));
  await client.call("conversations.setStatus", { conversation: "c00000000000002", status: "open" });
  assert.ok(inbox.value.data.some((c) => c.id === "c00000000000002"));
  client.close();
});

test("reconnect resumes with since and retries unacknowledged calls", async () => {
  const log = { sent: [], received: [], sockets: [] };
  const statuses = [];
  const client = connect({ url: srv.ws, token: await srv.login(3), WebSocket: recordingWS(log), onStatus: (s) => statuses.push(s) });
  const conv = live(client, "conversation", { conversation: "c00000000000003" });
  await conv.until((v) => v.ready);
  const other = connect({ url: srv.ws, token: await srv.login(4) });

  // drop the connection; another agent writes meanwhile
  log.sockets[0].close();
  await waitStatus(statuses, "reconnecting");
  const r = await other.call("messages.send", { conversation: "c00000000000003", text: "while you were away" });
  await waitStatus(statuses, "open");
  await conv.until((v) => v.data[0].messages[0].id === r.id);
  const resub = log.sent.filter((m) => m.t === "sub").at(-1);
  assert.equal(typeof resub.since, "number");
  const answer = log.received.filter((m) => m.t === "sync" && m.subs.some((s) => s.id === resub.id)).at(-1);
  const entry = answer.subs.find((s) => s.id === resub.id);
  assert.ok(!entry.reset, "expected missed changes, not a reset");
  assert.ok(entry.ch.length <= 4, `resume sent ${entry.ch.length} changes`);

  // a call whose connection drops right after sending is retried with the same id
  const text = "retried " + Date.now();
  const p = client.call("messages.send", { conversation: "c00000000000003", text });
  log.sockets.at(-1).close();
  const res = await p;
  const sentIds = log.sent.filter((m) => m.t === "call" && m.args.text === text).map((m) => m.id);
  assert.equal(sentIds.length, 2); // sent, then resent after the reconnect
  assert.equal(new Set(sentIds).size, 1); // with the same id
  await conv.until((v) => v.data[0].messages.some((m) => m.id === res.id));
  assert.equal(conv.value.data[0].messages.filter((m) => m.text === text).length, 1);
  client.close();
  other.close();
});

test("refused subscription reports forbidden", async () => {
  const client = connect({ url: srv.ws, token: await srv.login(1) });
  const s = live(client, "inbox", { workspace: "nope" });
  const v = await s.until((v) => v.error);
  assert.equal(v.error.code, "forbidden");
  assert.equal(v.data, null);
  client.close();
});

test("bad token reports an auth error", async () => {
  const statuses = [];
  const client = connect({ url: srv.ws, token: "bad", onStatus: (s, i) => statuses.push([s, i]) });
  await new Promise((r) => setTimeout(r, 300));
  assert.deepEqual(statuses.at(-1)[0], "error");
  assert.equal(statuses.at(-1)[1].code, "auth");
  client.close();
});

test("setToken renews the login on the open socket and for reconnects", async () => {
  const t1 = await srv.login(1);
  await new Promise((r) => setTimeout(r, 1100)); // tokens of the same second are equal
  const t2 = await srv.login(1);
  assert.notEqual(t1, t2);
  const log = { sent: [], received: [], sockets: [] };
  const statuses = [];
  const auths = () => log.sent.filter((m) => m.t === "auth").map((m) => m.token);
  const client = connect({ url: srv.ws, token: t1, WebSocket: recordingWS(log), onStatus: (s, info) => statuses.push([s, info]) });
  const conv = live(client, "conversation", { conversation: "c00000000000001" });
  await conv.until((v) => v.ready);
  const received = log.received.length;
  const opened = statuses.length;
  client.setToken(t2);
  assert.deepEqual(auths(), [t1, t2]);
  await client.call("messages.send", { conversation: "c00000000000001", text: "renewed" });
  assert.equal(conv.value.data[0].messages[0].text, "renewed");
  assert.equal(log.received.length, received + 1); // the call's frame: no hello, no reset
  assert.equal(statuses.length, opened);

  log.sockets[0].close();
  await new Promise((r) => setTimeout(r, 20));
  assert.equal(client.status, "reconnecting");
  client.setToken(t1); // while there is no socket: only stored
  assert.equal(auths().length, 2);
  await client.call("messages.send", { conversation: "c00000000000001", text: "after reconnect" });
  assert.deepEqual(auths(), [t1, t2, t1]);

  // another user's token ends the connection, and the client stops
  client.setToken(await srv.login(2));
  for (let i = 0; client.status !== "error" && i < 500; i++) await new Promise((r) => setTimeout(r, 10));
  assert.equal(statuses.at(-1)[0], "error");
  assert.equal(statuses.at(-1)[1].code, "auth");
  await new Promise((r) => setTimeout(r, 600));
  assert.equal(log.sockets.length, 2); // no reconnect
});

test("setToken before the server has answered is not lost", async () => {
  const t1 = await srv.login(1);
  await new Promise((r) => setTimeout(r, 1100));
  const t2 = await srv.login(1);
  const log = { sent: [], received: [], sockets: [] };
  const client = connect({ url: srv.ws, token: t1, WebSocket: recordingWS(log) });
  await new Promise((r) => log.sockets[0].addEventListener("open", r)); // t1 has been sent
  client.setToken(t2);
  await live(client, "inbox", { workspace: WS }).until((v) => v.ready);
  assert.deepEqual(log.sent.filter((m) => m.t === "auth").map((m) => m.token), [t1, t2]);
  client.close();
});
