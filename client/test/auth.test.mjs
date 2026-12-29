// The login helper: renewal with a fake clock and a fake fetch, then a real server.
import { test } from "node:test";
import assert from "node:assert/strict";
import { createAuth } from "../auth.js";
import { connect } from "../pbsync.js";
import { startServer } from "./server.mjs";
import { fakeWS, sleep, until } from "./util.mjs";

const T0 = 1_800_000_000_000;
const HOUR = 3600_000;
const flush = () => new Promise((r) => setImmediate(r));
const ANN = { id: "u1", name: "Ann" };

function token(expMs, extra = {}) {
  const b = (o) => Buffer.from(JSON.stringify(o)).toString("base64url");
  return `${b({ alg: "HS256" })}.${b({ exp: expMs / 1000, note: "?>~ü", ...extra })}.sig`;
}

function fakeClock() {
  let now = T0, next = 1;
  const timers = new Map();
  return {
    timers,
    now: () => now,
    setTimeout(fn, ms) {
      assert.ok(ms >= 0 && ms < 2 ** 31, "setTimeout would overflow: " + ms);
      timers.set(next, { at: now + ms, fn });
      return next++;
    },
    clearTimeout: (id) => timers.delete(id),
    async advance(ms) {
      for (const end = now + ms; ; await flush()) {
        const due = [...timers].filter(([, t]) => t.at <= end).sort((a, b) => a[1].at - b[1].at)[0];
        if (!due) {
          now = end;
          return;
        }
        timers.delete(due[0]);
        now = Math.max(now, due[1].at);
        due[1].fn();
      }
    },
  };
}

function memory(init = {}) {
  const m = new Map(Object.entries(init));
  return { m, getItem: (k) => m.get(k) ?? null, setItem: (k, v) => void m.set(k, v), removeItem: (k) => void m.delete(k) };
}

// a server that answers with what answer(action, request) returns: [status, body], or throws
function setup({ clock = fakeClock(), life = 2 * HOUR, ...opts } = {}) {
  const { storage } = (opts = { storage: memory(), ...opts });
  const t = { clock, storage, requests: [], states: [] };
  t.ok = (user = ANN) => [200, { token: token(clock.now() + life), record: user }];
  t.answer = () => t.ok();
  const fetch = async (url, init) => {
    const action = url.split("/").at(-1);
    t.requests.push({ url, at: clock.now() - T0, action, ...init });
    const [status, body] = await t.answer(action, init);
    return { ok: status < 300, status, json: async () => body };
  };
  t.auth = createAuth({ url: "http://h/", clock, fetch, ...opts });
  t.auth.subscribe((s) => t.states.push(s));
  return t;
}
const stored = (t) => JSON.parse(t.storage.getItem("pbsync.auth"));

test("login keeps the token and the user", async () => {
  const t = setup();
  assert.equal(t.auth.state.user, null);
  const p = t.auth.login("ann@x", "pw");
  assert.equal(t.auth.state.pending, true);
  assert.deepEqual(await p, ANN);
  const [r] = t.requests;
  assert.equal(r.url, "http://h/api/collections/users/auth-with-password");
  assert.equal(r.method, "POST");
  assert.deepEqual(JSON.parse(r.body), { identity: "ann@x", password: "pw" });
  assert.equal(t.auth.state.pending, false);
  assert.equal(t.auth.state.token, token(T0 + 2 * HOUR));
  assert.equal(t.states.length, 2);
  // a new page finds it
  const again = setup({ storage: t.storage, clock: t.clock });
  assert.deepEqual(again.auth.state.user, ANN);
  assert.equal(again.auth.state.token, t.auth.state.token);
  // logout forgets it
  t.auth.logout();
  assert.equal(t.auth.state.token, null);
  assert.equal(t.storage.m.size, 0);
  assert.equal(t.clock.timers.size, 1); // only that of the second page
});

test("a refused login and a server that is away", async () => {
  const t = setup();
  t.answer = () => [400, { message: "Failed to authenticate." }];
  await assert.rejects(t.auth.login("a", "b"), (e) => e.code === "refused" && e.message === "Failed to authenticate.");
  assert.deepEqual(t.auth.state.error, { code: "refused", message: "Failed to authenticate." });
  assert.equal(t.auth.state.pending, false);
  t.answer = () => { throw new TypeError("fetch failed"); };
  t.auth.login("a", "b"); // ignoring the promise is no unhandled rejection
  assert.equal(t.auth.state.error, null);
  await flush();
  assert.equal(t.auth.state.error.code, "unavailable");
  t.answer = () => [200, "not json"];
  await assert.rejects(t.auth.login("a", "b"), { code: "unavailable" });
});

test("the token is renewed at half of its life, again and again", async () => {
  const t = setup();
  await t.auth.login("a", "b");
  const first = t.auth.state;
  await t.clock.advance(HOUR - 1);
  assert.equal(t.requests.length, 1);
  await t.clock.advance(1);
  assert.equal(t.requests[1].action, "auth-refresh");
  assert.equal(t.requests[1].headers.authorization, first.token);
  assert.equal(t.auth.state.token, token(T0 + 3 * HOUR));
  assert.equal(stored(t).token, t.auth.state.token);
  assert.equal(t.auth.state.session, first.session);
  await t.clock.advance(5 * HOUR);
  assert.deepEqual(t.requests.slice(1).map((r) => r.at / HOUR), [1, 2, 3, 4, 5, 6]);
});

test("the renewal is due by when the token was obtained, not by when the page was opened", async () => {
  const t = setup();
  await t.auth.login("a", "b");
  t.auth.close();
  await t.clock.advance(1.5 * HOUR); // no page is open at the time of the renewal
  assert.equal(t.requests.length, 1);
  const again = setup({ storage: t.storage, clock: t.clock });
  assert.ok(again.auth.state.user);
  await t.clock.advance(0);
  assert.equal(again.requests[0].action, "auth-refresh");
  // an expired one is not used
  again.auth.close();
  await t.clock.advance(3 * HOUR);
  assert.equal(setup({ storage: t.storage, clock: t.clock }).auth.state.user, null);
});

test("a life longer than setTimeout allows", async () => {
  const t = setup({ life: 100 * 24 * HOUR });
  await t.auth.login("a", "b");
  await t.clock.advance(50 * 24 * HOUR - 1);
  assert.equal(t.requests.length, 1);
  await t.clock.advance(1);
  assert.equal(t.requests.length, 2);
});

test("a wrong local clock does not renew in a loop", async () => {
  const t = setup({ life: -HOUR });
  await t.auth.login("a", "b");
  await t.clock.advance(10 * 60_000);
  assert.equal(t.requests.length, 11);
  assert.ok(t.auth.state.user);
});

test("a refused renewal logs out", async () => {
  const t = setup();
  await t.auth.login("a", "b");
  t.answer = () => [401, { message: "The request requires valid record authorization token." }];
  await t.clock.advance(HOUR);
  assert.equal(t.auth.state.user, null);
  assert.equal(t.auth.state.token, null);
  assert.equal(t.auth.state.error.code, "auth");
  assert.equal(t.storage.m.size, 0);
  assert.equal(t.clock.timers.size, 0);
});

test("a renewal that gets no answer is repeated, less and less often", async () => {
  const t = setup();
  await t.auth.login("a", "b");
  t.answer = () => (t.requests.length % 2 ? [503, null] : [429, null]);
  await t.clock.advance(HOUR + 200_000);
  assert.deepEqual(t.requests.slice(1).map((r) => (r.at - HOUR) / 1000), [0, 2, 6, 14, 30, 62, 122, 182]);
  assert.ok(t.auth.state.user);
  t.answer = () => t.ok();
  await t.clock.advance(60_000);
  const n = t.requests.length;
  await t.clock.advance(HOUR - 60_000);
  assert.equal(t.requests.length, n);
});

test("answers that come too late are ignored", async () => {
  const t = setup();
  const gates = [];
  t.answer = () => new Promise((r) => gates.push(r));
  const first = t.auth.login("a", "b");
  t.auth.logout();
  gates[0](t.ok());
  await assert.rejects(first, { code: "cancelled" });
  assert.equal(t.auth.state.user, null);
  assert.equal(t.auth.state.error, null);

  const a = t.auth.login("a", "b"), b = t.auth.login("bob", "b");
  await flush();
  gates[2](t.ok({ id: "u2" }));
  assert.equal((await b).id, "u2");
  gates[1](t.ok());
  await assert.rejects(a, { code: "cancelled" });
  assert.equal(t.auth.state.user.id, "u2");

  await t.clock.advance(HOUR); // the renewal is under way
  t.auth.logout();
  gates[3](t.ok({ id: "u2" }));
  await flush();
  assert.equal(t.auth.state.user, null);
});

test("a renewal does not cancel a login under way", async () => {
  const t = setup();
  await t.auth.login("a", "b");
  let gate;
  t.answer = () => new Promise((r) => (gate = r));
  const p = t.auth.login("bob", "b");
  await t.clock.advance(HOUR + 1);
  assert.equal(t.requests.length, 2);
  gate([400, { message: "no" }]);
  await assert.rejects(p, { code: "refused" });
  assert.deepEqual(t.auth.state.user, ANN);
  await t.clock.advance(0);
  assert.equal(t.requests.at(-1).action, "auth-refresh"); // made up for
});

test("attach: renewed tokens go to the client, its auth error logs out", async () => {
  const t = setup();
  const { WS, sockets } = fakeWS();
  await t.auth.login("a", "b");
  const client = connect({ url: "ws://h/sync", token: t.auth.state.token, WebSocket: WS });
  const detach = t.auth.attach(client);
  await until("open", () => client.status === "open");
  await t.clock.advance(HOUR);
  assert.deepEqual(sockets[0].of("auth").map((m) => m.token), [token(T0 + 2 * HOUR), token(T0 + 3 * HOUR)]);
  detach();
  await t.clock.advance(HOUR);
  assert.equal(sockets[0].of("auth").length, 2);

  t.auth.attach(client);
  sockets[0].push({ t: "err", code: "auth", message: "the token is no longer valid" });
  assert.equal(t.auth.state.user, null);
  assert.deepEqual(t.auth.state.error, { code: "auth", message: "the token is no longer valid" });

  // the client of an earlier login has no say
  await t.auth.login("a", "b");
  const old = connect({ url: "ws://h/sync", token: "old", WebSocket: WS });
  t.auth.attach(old);
  t.auth.logout();
  await t.auth.login("bob", "b");
  await until("open", () => old.status === "open");
  sockets.at(-1).push({ t: "err", code: "auth", message: "gone" });
  assert.ok(t.auth.state.user);
  assert.equal(old.token, "old");
});

test("without a storage, or with one that fails, the login lasts as long as the page", async () => {
  const broken = { getItem() { throw new Error("denied"); }, setItem() { throw new Error("full"); }, removeItem() { throw new Error("denied"); } };
  for (const storage of [null, broken]) {
    const t = setup({ storage });
    await t.auth.login("a", "b");
    assert.ok(t.auth.state.user);
    t.auth.logout();
    assert.equal(t.auth.state.user, null);
  }
  assert.equal(setup({ storage: memory({ "pbsync.auth": "{broken" }) }).auth.state.user, null);
});

test("the browser's localStorage is the default, and other tabs are followed", async (t) => {
  const events = new EventTarget();
  Object.assign(globalThis, {
    document: {}, localStorage: memory(),
    addEventListener: (...a) => events.addEventListener(...a), removeEventListener: (...a) => events.removeEventListener(...a),
  });
  t.after(() => ["document", "localStorage", "addEventListener", "removeEventListener"].forEach((k) => delete globalThis[k]));
  const clock = fakeClock();
  const a = setup({ storage: undefined, clock }), b = setup({ storage: undefined, clock });
  // tabs share the storage; the event goes to the others
  const changed = (key = "pbsync.auth") => events.dispatchEvent(Object.assign(new Event("storage"), { key }));
  await a.auth.login("ann", "pw");
  assert.equal(b.auth.state.user, null);
  changed("something else");
  assert.equal(b.auth.state.user, null);
  changed();
  assert.deepEqual(b.auth.state.user, ANN);
  const { session } = b.auth.state;
  const states = b.states.length;
  changed();
  assert.equal(b.states.length, states); // nothing new
  await clock.advance(HOUR / 2);
  await a.auth.refresh();
  changed();
  assert.equal(b.auth.state.token, a.auth.state.token);
  assert.equal(b.auth.state.session, session);
  a.auth.logout();
  changed();
  assert.equal(b.auth.state.user, null);
  a.auth.close();
  b.auth.close();
  await clock.advance(9 * HOUR);
  assert.equal(b.requests.length, 0);
});

test("real server: login, renewal on the open socket", async (t) => {
  const srv = await startServer();
  t.after(() => srv.stop());
  const storage = memory();
  const auth = createAuth({ url: srv.http, storage });
  await assert.rejects(auth.login("agent0001@bench.test", "wrong"), { code: "refused" });
  const user = await auth.login("agent0001@bench.test", "benchpass123");
  assert.equal(user.name, "Agent 1");
  const first = auth.state.token;
  assert.ok(auth.state.renewAt > Date.now() + 60_000);
  const client = connect({ url: srv.ws, token: first });
  auth.attach(client);
  await client.call("messages.send", { conversation: "c00000000000001", text: "one" });
  await sleep(1100); // tokens of the same second are equal
  await auth.refresh();
  assert.notEqual(auth.state.token, first);
  assert.equal(client.token, auth.state.token);
  await client.call("messages.send", { conversation: "c00000000000001", text: "two" });
  assert.equal(client.status, "open");
  assert.equal(auth.state.user.name, "Agent 1");

  // a token the server refuses: the renewal logs out
  const saved = JSON.parse(storage.getItem("pbsync.auth"));
  storage.setItem("pbsync.auth", JSON.stringify({ ...saved, token: saved.token.slice(0, -4) + "AAAA" }));
  const forged = createAuth({ url: srv.http, storage: { ...storage, setItem() {}, removeItem() {} } });
  assert.ok(forged.state.user);
  await forged.refresh();
  assert.equal(forged.state.user, null);
  assert.equal(forged.state.error.code, "auth");

  client.close();
  auth.logout();
});
