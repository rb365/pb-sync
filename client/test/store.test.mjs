// Structural sharing in the query store, and calls when the client stops.
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { connect } from "../pbsync.js";
import { startServer } from "./server.mjs";
import { fakeWS, sleep, until } from "./util.mjs";

const SHAPE = [
  { name: "conversations", kind: "root", parent: -1 },
  { name: "messages", kind: "many", parent: 0, via: "conversation", order: "created", desc: true },
  { name: "author", kind: "one", parent: 1, via: "author" },
];
const RESET = [
  ["a", 0, "c1", "", { subject: "one", tags: ["x", "y"] }],
  ["a", 0, "c2", "", { subject: "two", tags: [] }],
  ["a", 0, "c3", "", { subject: "three", tags: [] }],
  ["a", 1, "m1", "c1", { text: "a", author: "u1", created: 1 }],
  ["a", 1, "m2", "c1", { text: "b", author: "u2", created: 2 }],
  ["a", 1, "m3", "c2", { text: "c", author: "u1", created: 3 }],
  ["a", 2, "u1", "", { name: "Ann" }],
  ["a", 2, "u2", "", { name: "Bob" }],
];

// a client with one query; ch(...changes) applies a frame and returns the data
async function store() {
  const { WS, sockets } = fakeWS();
  const client = connect({ url: "ws://test", token: "t", WebSocket: WS });
  let last = null;
  client.subscribe("q", {}, (s) => (last = s));
  await until("sub", () => sockets[0].of("sub").length);
  let seq = 0;
  const frame = (sub) => {
    sockets.at(-1).push({ t: "sync", seq: ++seq, subs: [{ id: "s1", ...sub }] });
    return last.data;
  };
  const reset = (ch, shape = SHAPE) => frame({ reset: true, shape, ch });
  return { client, sockets, frame, reset, ch: (...ch) => frame({ ch }), state: () => last };
}

const texts = (c) => c.messages.map((m) => m.text).join("");

test("the first result", async () => {
  const s = await store();
  const data = s.reset(RESET);
  assert.deepEqual(data[0], {
    id: "c1", subject: "one", tags: ["x", "y"],
    messages: [
      { id: "m2", text: "b", created: 2, author: { id: "u2", name: "Bob" } },
      { id: "m1", text: "a", created: 1, author: { id: "u1", name: "Ann" } },
    ],
  });
  assert.deepEqual(data[2].messages, []);
  assert.deepEqual(s.state(), { data, error: null, ready: true });
});

test("a change replaces the row and what is above it, nothing else", async () => {
  const s = await store();
  const a = s.reset(RESET);
  const b = s.ch(["c", 0, "c1", { subject: "uno", tags: ["x", "y"] }]);
  assert.notEqual(b, a);
  assert.notEqual(b[0], a[0]);
  assert.equal(b[0].subject, "uno");
  assert.equal(b[0].messages, a[0].messages);
  assert.equal(b[1], a[1]);
  assert.equal(b[2], a[2]);
  assert.equal(a[0].subject, "one", "the old result is unchanged");

  const c = s.ch(["c", 1, "m1", { text: "A", author: "u1", created: 1 }]);
  assert.equal(texts(c[0]), "bA");
  assert.notEqual(c[0], b[0]);
  assert.notEqual(c[0].messages, b[0].messages);
  assert.equal(c[0].messages[0], b[0].messages[0]);
  assert.notEqual(c[0].messages[1], b[0].messages[1]);
  assert.equal(c[0].messages[1].author, b[0].messages[1].author);
  assert.equal(c[1], b[1]);
});

test("a changed One child reaches every parent, a sibling's stays", async () => {
  const s = await store();
  const a = s.reset(RESET);
  const b = s.ch(["c", 2, "u2", { name: "Bert" }]); // only in m2
  assert.equal(b[0].messages[0].author.name, "Bert");
  assert.equal(b[0].messages[1], a[0].messages[1]);
  assert.equal(b[1], a[1]);
  const c = s.ch(["c", 2, "u1", { name: "Anna" }]); // in m1 and m3
  assert.equal(c[0].messages[1].author.name, "Anna");
  assert.equal(c[1].messages[0].author, c[0].messages[1].author);
  assert.equal(c[0].messages[0], b[0].messages[0]);
  assert.equal(c[2], b[2]);
  // another author; then none
  const d = s.ch(["c", 1, "m3", { text: "c", author: "u2", created: 3 }]);
  assert.equal(d[1].messages[0].author, d[0].messages[0].author);
  const e = s.ch(["c", 1, "m3", { text: "c", author: "", created: 3 }]);
  assert.equal(e[1].messages[0].author, null);
  assert.equal(e[0], d[0]);
});

test("inserts and deletes keep the other rows", async () => {
  const s = await store();
  const a = s.reset(RESET);
  const b = s.ch(["a", 1, "m4", "c2", { text: "d", author: "u1", created: 4 }]);
  assert.equal(texts(b[1]), "dc");
  assert.equal(b[1].messages[1], a[1].messages[0]);
  assert.equal(b[0], a[0]);
  const c = s.ch(["d", 1, "m4"]);
  assert.equal(texts(c[1]), "c");
  assert.equal(c[1].messages[0], a[1].messages[0]);
  assert.equal(c[0], a[0]);
  const d = s.ch(["d", 0, "c2"], ["d", 1, "m3"], ["a", 0, "c4", "", { subject: "four", tags: [] }]);
  assert.deepEqual(d.map((r) => r.id), ["c1", "c3", "c4"]);
  assert.equal(d[0], a[0]);
  assert.equal(d[1], a[2]);
});

test("a new order is a new array of the same rows", async () => {
  const s = await store();
  const a = s.reset(RESET);
  const b = s.ch(["c", 1, "m2", { text: "b", author: "u2", created: 0 }]);
  assert.equal(texts(b[0]), "ab");
  assert.equal(b[0].messages[0], a[0].messages[1]);
});

test("changes without a new value change nothing", async () => {
  const s = await store();
  const a = s.reset(RESET);
  assert.equal(s.ch(), a);
  assert.equal(s.ch(["c", 0, "c1", { subject: "one", tags: ["x", "y"] }]), a);
  // removed and added again within a frame, as when a window is reconciled
  assert.equal(s.ch(["d", 1, "m1"], ["a", 1, "m1", "c1", { text: "a", author: "u1", created: 1 }]), a);
  // moved to another parent
  const b = s.ch(["d", 1, "m3"], ["a", 1, "m3", "c3", { text: "c", author: "u1", created: 3 }]);
  assert.equal(b[2].messages[0], a[1].messages[0]);
  assert.deepEqual(b[1].messages, []);
  assert.equal(b[0], a[0]);
});

test("a reset keeps what is the same", async () => {
  const s = await store();
  const a = s.reset(RESET);
  assert.equal(s.reset(RESET), a);
  assert.equal(s.reset([...RESET].reverse()), a);
  const changed = RESET.map((c) => (c[2] === "m3" ? ["a", 1, "m3", "c2", { ...c[4], text: "C" }] : c)).filter((c) => c[2] !== "c3");
  const b = s.reset(changed);
  assert.equal(b.length, 2);
  assert.equal(b[0], a[0]);
  assert.equal(texts(b[1]), "C");
  assert.equal(b[1].messages[0].author, a[1].messages[0].author);
  // another tree: nothing carries over
  const c = s.reset([["a", 0, "c1", "", { subject: "one", tags: ["x", "y"] }]], [SHAPE[0]]);
  assert.deepEqual(c, [{ id: "c1", subject: "one", tags: ["x", "y"] }]);
});

test("the result is frozen", async () => {
  const s = await store();
  const a = s.reset(RESET);
  for (const o of [a, a[0], a[0].messages, a[0].messages[0], a[0].messages[0].author, a[2].messages]) assert.ok(Object.isFrozen(o));
});

test("an error clears the data", async () => {
  const s = await store();
  s.reset(RESET);
  s.frame({ error: { code: "forbidden", message: "no" } });
  assert.deepEqual(s.state(), { data: null, ready: false, error: { code: "forbidden", message: "no" } });
  assert.equal(s.client.subs.size, 0);
});

test("a subscriber that throws does not stop the frame", async (t) => {
  const { WS, sockets } = fakeWS();
  const client = connect({ url: "ws://test", token: "t", WebSocket: WS });
  const seen = [];
  client.subscribe("q", {}, () => { throw new Error("app bug"); });
  client.subscribe("q", {}, (s) => seen.push(s.ready));
  const call = client.call("m");
  await until("call", () => sockets[0].of("call").length);
  const uncaught = [];
  const others = process.listeners("uncaughtException");
  process.removeAllListeners("uncaughtException");
  process.on("uncaughtException", (e) => uncaught.push(e.message));
  t.after(() => {
    process.removeAllListeners("uncaughtException");
    for (const fn of others) process.on("uncaughtException", fn);
  });
  const reset = { reset: true, shape: [SHAPE[0]], ch: [] };
  sockets[0].push({ t: "sync", seq: 1, subs: [{ id: "s1", ...reset }, { id: "s2", ...reset }], acks: [{ id: sockets[0].of("call")[0].id, result: 7 }] });
  assert.equal(await call, 7);
  assert.deepEqual(seen, [true]);
  await sleep(10);
  assert.deepEqual(uncaught, ["app bug"]);
});

test("close rejects unanswered calls", async () => {
  const { WS, sockets } = fakeWS();
  const client = connect({ url: "ws://test", token: "t", WebSocket: WS });
  const early = client.call("m", { n: 1 });
  await until("call", () => sockets[0].of("call").length);
  const late = client.call("m", { n: 2 });
  client.close();
  for (const p of [early, late, client.call("m")]) {
    await assert.rejects(p, (e) => e instanceof Error && e.code === "closed" && e.message === "the client is closed");
  }
  assert.equal(client.calls.size, 0);
  assert.equal(client.status, "closed");
});

test("an auth error rejects unanswered calls and what comes after it", async () => {
  const { WS, sockets } = fakeWS();
  const statuses = [];
  const client = connect({ url: "ws://test", token: "t", WebSocket: WS, onStatus: (s) => statuses.push(s) });
  const watched = [];
  const stop = client.watchStatus((s, info) => watched.push([s, info]));
  const p = client.call("m");
  await until("call", () => sockets[0].of("call").length);
  sockets[0].push({ t: "err", code: "auth", message: "the token has expired" });
  const auth = (e) => e.code === "auth" && e.message === "the token has expired";
  await assert.rejects(p, auth);
  await assert.rejects(client.call("m"), auth);
  assert.deepEqual(client.error, { code: "auth", message: "the token has expired" });
  assert.deepEqual(statuses, ["open", "error"]);
  assert.deepEqual(watched.at(-1), ["error", client.error]);
  stop();
  client.close();
  assert.equal(watched.length, 2);
});

test("messages after close are ignored", async () => {
  const { WS, sockets } = fakeWS({ hello: false });
  const statuses = [];
  const client = connect({ url: "ws://test", token: "t", WebSocket: WS, onStatus: (s) => statuses.push(s) });
  await until("auth", () => sockets[0].of("auth").length);
  client.close();
  sockets[0].push({ t: "hello", user: "u1", build: "b1" });
  assert.deepEqual(statuses, ["closed"]);
});

test("a call waits through a reconnect", async () => {
  const { WS, sockets } = fakeWS();
  const client = connect({ url: "ws://test", token: "t", WebSocket: WS });
  let settled = false;
  const p = client.call("m", { n: 1 }).finally(() => (settled = true));
  await until("call", () => sockets[0].of("call").length);
  sockets[0].close();
  await until("reconnect", () => sockets[1]?.of("call").length);
  assert.equal(settled, false);
  assert.deepEqual(sockets[1].of("call"), sockets[0].of("call"));
  sockets[1].push({ t: "sync", seq: 1, acks: [{ id: sockets[1].of("call")[0].id, result: "ok" }] });
  assert.equal(await p, "ok");
  client.close();
});

test("a message that is too large is not sent: its call, query or room ends, the rest goes on", async () => {
  const { WS, sockets } = fakeWS({ hello: false });
  const client = connect({ url: "ws://test", token: "t", WebSocket: WS });
  const big = { text: "x".repeat(2000) };
  const tooLarge = { code: "too_large", message: "larger than the 1000 bytes that the server takes in one message" };
  const refused = (e) => e instanceof Error && e.code === tooLarge.code && e.message === tooLarge.message;
  const early = client.call("m", big); // before the hello, which names the limit
  await until("auth", () => sockets[0].of("auth").length);
  sockets[0].push({ t: "hello", user: "u1", build: "b1", max: 1000 });
  await assert.rejects(early, refused);
  await assert.rejects(client.call("m", big), refused);
  await assert.rejects(client.call("m", { text: "\u20ac".repeat(400) }), refused); // the limit counts bytes: three each
  assert.equal(client.calls.size, 0);

  let state = null, never = 0;
  client.subscribe("q", big, (s) => (state = s));
  assert.equal(state, null); // not during subscribe
  client.subscribe("q", big, () => never++)(); // ended by the app before the client could
  await until("the query's end", () => state);
  assert.deepEqual(state, { data: null, error: tooLarge, ready: false });
  assert.equal(client.subs.size, 0);

  const ends = [];
  client.presence("p", {}, big, (_, err) => ends.push(err)); // the join is too large
  const room = client.presence("p", {}, null, (_, err) => ends.push(err));
  room.set(big); // a state is
  await until("the rooms' end", () => ends.length === 2);
  assert.deepEqual(ends, [tooLarge, tooLarge]);
  assert.equal(client.rooms.size, 0);
  room.set({ typing: true }); // a room that has ended sends nothing

  const small = client.call("m", { text: "\u20ac".repeat(200) });
  await until("call", () => sockets[0].of("call").length);
  assert.equal(never, 0);
  assert.deepEqual(sockets[0].sent.map((m) => m.t), ["auth", "unsub", "pjoin", "call"]);
  sockets[0].push({ t: "sync", seq: 1, acks: [{ id: sockets[0].of("call")[0].id, result: "ok" }] });
  assert.equal(await small, "ok");
  assert.equal(sockets.length, 1);
  client.close();
});

test("a connection that is closed soon after its hello is tried more and more slowly", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const { WS, sockets } = fakeWS();
  const delays = [];
  const client = connect({ url: "ws://test", token: "t", WebSocket: WS, onStatus: (s, info) => s === "reconnecting" && delays.push(info.delay) });
  const turn = () => new Promise((r) => setImmediate(r));
  const hello = async (n) => {
    for (let i = 0; i < 5 && client.status !== "open"; i++) await turn();
    assert.equal(client.status, "open");
    assert.equal(sockets.length, n);
  };
  const drop = async () => {
    sockets.at(-1).close();
    await turn();
    t.mock.timers.tick(delays.at(-1) + 1);
  };
  await hello(1);
  for (let n = 1; n <= 4; n++) {
    await drop();
    await hello(n + 1);
  }
  // 250 ms, 500 ms, 1 s, 2 s, each within a quarter
  delays.forEach((d, i) => assert.ok(d >= 187 * 2 ** i && d <= 313 * 2 ** i, `wait ${i}: ${d}`));
  t.mock.timers.tick(4999);
  await drop();
  await hello(6);
  assert.ok(delays[4] >= 3000, `after 4999 ms: ${delays[4]}`);
  t.mock.timers.tick(5000); // a connection that has lasted
  await drop();
  await hello(7);
  assert.ok(delays[5] <= 313, `after 5 s: ${delays[5]}`);
  client.close();
});

// --- against a real server ---

let srv;
before(async () => {
  srv = await startServer();
});
after(async () => {
  await srv?.stop();
});

test("real server: a reconnect, resumed or reset, keeps what is the same", async () => {
  const sockets = [], frames = [];
  class WS extends WebSocket {
    constructor(url) {
      super(url);
      sockets.push(this);
      this.addEventListener("message", (ev) => frames.push(JSON.parse(ev.data)));
    }
  }
  const client = connect({ url: srv.ws, token: await srv.login(1), WebSocket: WS });
  const other = connect({ url: srv.ws, token: await srv.login(2) });
  let data = null;
  client.subscribe("inbox", { workspace: "ws0000000000001" }, (s) => (data = s.data));
  await until("inbox", () => data);
  const find = (d, id) => d.find((c) => c.id === id);

  for (const mode of ["resume", "reset"]) {
    const before = data;
    sockets.at(-1).close();
    await until("closed", () => client.status === "reconnecting");
    if (mode === "reset") client.subs.get("s1").ready = false; // sub without since
    await other.call("messages.send", { conversation: "c00000000000002", text: "missed by " + mode });
    await until("the missed message", () => find(data, "c00000000000002").messages[0].text === "missed by " + mode);
    const entry = frames.filter((f) => f.t === "sync").at(-1).subs[0];
    assert.equal(!!entry.reset, mode === "reset");
    assert.notEqual(data, before);
    assert.notEqual(find(data, "c00000000000002"), find(before, "c00000000000002"));
    for (const id of ["c00000000000001", "c00000000000003", "c00000000000004"]) {
      assert.ok(find(before, id));
      assert.equal(find(data, id), find(before, id), mode + " " + id);
    }
  }
  client.close();
  other.close();
});

test("real server: a call of more than 1 MiB is refused by the client, and the connection goes on", async () => {
  const statuses = [];
  const client = connect({ url: srv.ws, token: await srv.login(1), onStatus: (s) => statuses.push(s) });
  const send = (text) => client.call("messages.send", { conversation: "c00000000000001", text });
  await assert.rejects(send("x".repeat((1 << 20) + 1)), (e) => e.code === "too_large"); // before the hello
  await until("open", () => client.status === "open");
  assert.equal(client.max, 1 << 20);
  await assert.rejects(send("x".repeat(1 << 20)), (e) => e.code === "too_large");
  await assert.rejects(send("\u20ac".repeat(350_000)), (e) => e.code === "too_large");
  client.subscribe("inbox", { workspace: "x".repeat(1 << 20) }, () => {})(); // an unsub of what the server never saw
  // What fits is the server's to judge: its own limits on a text apply.
  const fits = await send("x".repeat(4000)).then(() => "sent", (e) => e.code);
  assert.notEqual(fits, "too_large");
  assert.equal((await send("after it")).id.length, 15);
  assert.deepEqual(statuses, ["open"]);
  client.close();
});

test("real server: the hello names the limit, and a connection that sends more is closed", async () => {
  const ws = new WebSocket(srv.ws);
  const messages = [];
  let closed = false;
  ws.onmessage = (ev) => messages.push(JSON.parse(ev.data));
  ws.onclose = () => (closed = true);
  await new Promise((r) => (ws.onopen = r));
  ws.send(JSON.stringify({ t: "auth", token: await srv.login(1) }));
  await until("hello", () => messages.length);
  assert.equal(messages[0].t, "hello");
  assert.equal(messages[0].max, 1 << 20);
  ws.send(JSON.stringify({ t: "call", id: "big", m: "messages.send", args: { conversation: "c00000000000001", text: "x".repeat(1 << 20) } }));
  await until("closed", () => closed);
});
