import { expect, test } from "bun:test";
import { statSync } from "node:fs";
import { join } from "node:path";
import { conversations, messages, roles, users } from "../src/demo/app";
import { badRequest, forbidden, from, method, notFound, presence, query, t, type MethodCtx } from "../src/pbsync";
import { Db } from "../src/pbsync/db";
import { PRESENCE } from "../src/pbsync/presence";
import { cid, cleanUpAfterEach, quiet, Raw, sleep, start, uid, until, watch, WS1 } from "./helpers";

cleanUpAfterEach();

const count = (s: { db: any }, table: string, where = "1") => s.db.rows(`SELECT count(*) FROM ${table} WHERE ${where}`)[0][0] as number;
const sendCall = (r: Raw, id: string, text: string, conversation = cid(1)) =>
  r.send({ t: "call", id, m: "messages.send", args: { conversation, text } });

// ---- calls ----

for (const groupCommit of [0, 32]) {
  test(`exactly once, group commit ${groupCommit}`, async () => {
    const s = await start({}, { engine: { groupCommit } });
    const a = await s.raw(1), b = await s.raw(2);
    const before = count(s, "messages");
    sendCall(a, "call-1", "once");
    const first = await a.ack("call-1");
    expect(first.result.id).toBeString();
    sendCall(a, "call-1", "once");
    expect((await a.ack("call-1")).result).toEqual(first.result);
    // on another connection of the user, and twice in one batch
    const a2 = await s.raw(1);
    sendCall(a2, "call-1", "once");
    expect((await a2.ack("call-1")).result).toEqual(first.result);
    sendCall(a2, "call-2", "two");
    sendCall(a2, "call-2", "two");
    expect((await a2.ack("call-2")).result).toEqual((await a2.ack("call-2")).result);
    expect(count(s, "messages")).toBe(before + 2);
    // of another user
    sendCall(b, "call-1", "mine");
    expect((await b.ack("call-1")).error).toEqual({ code: "conflict", message: "call id used by another user" });
    sendCall(b, "", "no id");
    expect((await b.ack("")).error.code).toBe("bad_request");
  });

  test(`the ack comes with the effects, group commit ${groupCommit}`, async () => {
    const s = await start({}, { engine: { groupCommit } });
    const a = await s.raw(1), b = await s.raw(2);
    for (const r of [a, b]) {
      r.send({ t: "sub", id: "s", q: "conversation", args: { conversation: cid(1) } });
      expect((await r.sub("s")).reset).toBe(true);
    }
    sendCall(a, "x", "hello");
    const { frame, result } = await a.ack("x");
    expect(frame.subs[0].ch).toEqual([["a", 1, result.id, cid(1), { author: uid(1), created: expect.any(String), internal: false, text: "hello" }]]);
    const other = await b.sub("s");
    expect(other.ch).toEqual(frame.subs[0].ch);
    expect(other.seq).toBe(frame.seq);
    expect(other.acks).toEqual([]);
  });
}

test("a failed call in a group takes back only its own writes, and runs once", async () => {
  const runs: string[] = [];
  const s = await start({
    methods: {
      "t.write": method({ text: t.string(), fail: t.boolean() }, (ctx, a) => {
        runs.push(a.text);
        const id = ctx.insert(messages, { conversation: cid(1), author: ctx.user, text: a.text });
        if (a.fail) throw badRequest("no");
        return { id };
      }),
    },
  }, { engine: { groupCommit: 32, timing: true } });
  const r = await s.raw(1);
  for (let i = 0; i < 10; i++) r.send({ t: "call", id: "g" + i, m: "t.write", args: { text: "g" + i, fail: i % 3 === 0 } });
  for (let i = 0; i < 10; i++) {
    await until("answer " + i, () => r.log.some((m) => m.acks?.some((a: any) => a.id === "g" + i)));
  }
  expect(count(s, "messages", "text GLOB 'g*'")).toBe(6);
  expect(runs).toHaveLength(10);
  expect(s.engine.timing!.transactions).toBeLessThan(10);
  expect(count(s, "_calls", "id GLOB 'g*'")).toBe(6);
});

test("many calls at once: every one is answered and written once", async () => {
  const s = await start({}, { engine: { groupCommit: 8 } });
  const cs = [1, 2, 3, 4].map((n) => s.client(n));
  const before = count(s, "messages");
  const ids = await Promise.all(Array.from({ length: 400 }, (_, i) =>
    cs[i % 4]!.call("messages.send", { conversation: cid(1 + (i % 3)), text: "m" + i }).then((r: any) => r.id)));
  expect(new Set(ids).size).toBe(400);
  expect(count(s, "messages")).toBe(before + 400);
});

test("what a method throws, and async methods", async () => {
  let kept: MethodCtx | null = null;
  const s = await start({
    methods: {
      "t.crash": method({}, (ctx) => {
        ctx.insert(messages, { conversation: cid(1), author: ctx.user, text: "lost" });
        throw new Error("secret detail");
      }),
      // @ts-expect-error: refused by the types, too
      "t.async": method({}, async (ctx) => {
        ctx.insert(messages, { conversation: cid(1), author: ctx.user, text: "lost" });
      }),
      "t.keep": method({}, (ctx) => void (kept = ctx)),
      "t.bad": method({ v: t.record(t.any()) }, (ctx, a) => ctx.insert(messages, a.v as any)),
    },
  });
  const c = s.client(1);
  const before = count(s, "messages");
  await quiet(async () => {
    expect(await c.call("t.crash").catch((e) => [e.code, e.message])).toEqual(["internal", "internal error"]);
    expect(await c.call("t.async").catch((e) => e.code)).toBe("internal");
  });
  expect(s.engine.panics).toBe(2);
  await c.call("t.keep");
  expect(() => kept!.insert(messages, {})).toThrow("the method has ended");
  for (const v of [{ author: "nobody" }, { internal: "yes" }, { text: "x".repeat(5001) }, { id: "Bad id" }]) {
    expect(await c.call("t.bad", { v }).catch((e) => e.code)).toBe("invalid");
  }
  expect(count(s, "messages")).toBe(before);
  await c.call("messages.send", { conversation: cid(1), text: "still works" });
});

test("arguments are checked before anything runs", async () => {
  const s = await start();
  const c = s.client(1);
  const err = (name: string, args: any) => c.call(name, args).then(() => null, (e) => `${e.code}: ${e.message}`);
  expect(await err("messages.send", { conversation: cid(1) })).toBe('bad_args: argument "text" is required');
  expect(await err("messages.send", { conversation: cid(1), text: 5 })).toBe('bad_args: argument "text" must be a string, not a number');
  expect(await err("messages.send", { conversation: cid(1), text: "a", more: 1 })).toBe('bad_args: argument "more" is not known');
  expect(await err("toString", {})).toBe('not_found: unknown method "toString"');
  const q = watch(c, "inbox", { workspace: WS1, status: "x" });
  await until("error", () => q.state.error);
  expect(q.state.error.code).toBe("bad_args");
});

test("a refused call that had committed is answered with its result", async () => {
  const s = await start();
  const r = await s.raw(1);
  s.db.run("INSERT INTO _calls (id, user, result, seq, created) VALUES ('old', ?, '{\"id\":\"m1\"}', 99, ?)", uid(1), Date.now());
  r.send({ t: "call", id: "old", m: "messages.send", args: { theOldName: 1 } });
  expect((await r.ack("old")).result).toEqual({ id: "m1" });
});

// ---- resume ----

test("resume with since: what was missed, or a reset", async () => {
  const s = await start({}, { engine: { ring: 4 } });
  const a = await s.raw(1), w = s.client(2);
  const sub = { t: "sub", id: "s", q: "conversation", args: { conversation: cid(1) } };
  a.send(sub);
  const { seq } = await a.sub("s");
  a.ws.close();
  await w.call("messages.send", { conversation: cid(1), text: "one" });
  await w.call("messages.send", { conversation: cid(2), text: "elsewhere" });
  await w.call("messages.send", { conversation: cid(1), text: "two" });
  const b = await s.raw(1);
  b.send({ ...sub, since: seq });
  const got = await b.sub("s");
  expect(got.reset).toBeUndefined();
  expect(got.ch.filter((c: any) => c[1] === 1).map((c: any) => c[4].text)).toEqual(["one", "two"]);
  // nothing missed
  const c = await s.raw(1);
  c.send({ ...sub, since: got.seq });
  expect((await c.sub("s")).ch).toEqual([]);
  // more than the ring holds
  for (let i = 0; i < 5; i++) await w.call("messages.send", { conversation: cid(1), text: "n" + i });
  const d = await s.raw(1);
  d.send({ ...sub, since: got.seq });
  expect((await d.sub("s")).reset).toBe(true);
  // a position of the future, for example of a database that was restored
  const e = await s.raw(1);
  e.send({ ...sub, since: 1e9 });
  expect((await e.sub("s")).reset).toBe(true);
});

test("no resume across a change of roles or of a looked-up value", async () => {
  const s = await start();
  const sub = { t: "sub", id: "s", q: "conversation", args: { conversation: cid(1) } };
  // a customer keeps the customers' tree alive, so that its ring covers the time before the change
  s.db.run("DELETE FROM roles WHERE user = ?", uid(3));
  s.db.run("INSERT INTO roles (id, user, role, scope) VALUES ('rcust', ?, 'customer', ?)", uid(3), cid(1));
  const customer = await s.raw(3);
  customer.send(sub);
  await customer.sub("s");
  for (const change of [
    () => s.db.run("DELETE FROM roles WHERE user = ? AND role = 'agent'", uid(2)), // was an agent, is a customer: other messages
    () => s.db.run("UPDATE conversations SET workspace = 'other' WHERE id = ?", cid(1)),
  ]) {
    s.db.run("INSERT INTO roles (id, user, role, scope) VALUES (?, ?, 'customer', ?)", "rx" + Math.random().toString(36).slice(2), uid(2), cid(1));
    await sleep(400);
    const a = await s.raw(2), keep = await s.raw(2);
    a.send(sub);
    keep.send(sub);
    const { seq } = await a.sub("s");
    await keep.sub("s");
    a.ws.close();
    change();
    await sleep(400); // the poll
    const b = await s.raw(2);
    b.send({ ...sub, since: seq });
    expect((await b.sub("s")).reset).toBe(true);
    s.db.run("UPDATE conversations SET workspace = ? WHERE id = ?", WS1, cid(1));
  }
});

test("subscriptions are shared, and dropped after the grace time", async () => {
  const s = await start({}, { engine: { grace: 50, sweepEvery: 20 } });
  const cs = [1, 2, 3].map((n) => s.client(n));
  const ws = cs.map((c) => watch(c, "inbox", { workspace: WS1 }));
  await until("ready", () => ws.every((w) => w.state.ready));
  expect(s.engine.subs.size).toBe(1);
  expect(s.engine.index.size).toBeGreaterThan(0);
  cs.forEach((c) => c.close());
  await until("dropped", () => s.engine.subs.size === 0);
  expect(s.engine.index.size).toBe(0);
  expect(s.engine.conns.size).toBe(0);
});

// ---- access ----

test("a revoked role ends the subscription; a granted one changes the tree", async () => {
  const s = await start();
  const admin = s.client(1), c = s.client(2);
  await admin.call("messages.send", { conversation: cid(1), text: "secret note", internal: true });
  const inbox = watch(c, "inbox", { workspace: WS1 }), conv = watch(c, "conversation", { conversation: cid(1) });
  await until("ready", () => inbox.state.ready && conv.state.ready);
  expect(JSON.stringify(conv.state.data)).toContain("secret note");
  await admin.call("roles.grant", { user: uid(2), role: "customer", scope: cid(1) });
  await admin.call("roles.revoke", { user: uid(2), role: "agent", scope: WS1 });
  await until("ended", () => inbox.state.error);
  expect(inbox.state.error.code).toBe("forbidden");
  await until("the customer's view", () => conv.state.ready && !JSON.stringify(conv.state.data).includes("secret note"));
  expect(await c.call("conversations.setStatus", { conversation: cid(1), status: "closed" }).catch((e) => e.code)).toBe("forbidden");
  expect(await c.call("roles.grant", { user: uid(2), role: "admin", scope: WS1 }).catch((e) => e.code)).toBe("forbidden");
});

test("a looked-up value that changes runs the query again; other changes do not", async () => {
  let runs = 0;
  const s = await start({
    queries: {
      "t.look": query({ id: t.string() }, (ctx, a) => {
        runs++;
        const status = ctx.field(conversations, a.id, "status");
        if (status === undefined) throw notFound("conversation");
        if (status === "closed") throw forbidden("closed");
        return from(conversations).where("id", a.id).fields("subject");
      }),
    },
  });
  const c = s.client(1);
  const w = watch(c, "t.look", { id: cid(1) });
  await until("ready", () => w.state.ready);
  s.db.run("UPDATE conversations SET subject = 'other' WHERE id = ?", cid(1));
  s.db.run("UPDATE conversations SET status = 'closed' WHERE id = ?", cid(2));
  await until("subject", () => w.state.data?.[0].subject === "other");
  expect(runs).toBe(1);
  await c.call("conversations.setStatus", { conversation: cid(1), status: "closed" });
  expect(w.state.error).toEqual({ code: "forbidden", message: "closed" });
  expect(runs).toBe(2);
});

test("logins end: expiry, a new token key, a deleted user", async () => {
  const s = await start({}, { engine: { sweepEvery: 50 } });
  const short = new Raw(s.url);
  await short.opened;
  short.send({ t: "auth", token: s.token(1, 1) });
  await short.next((m) => m.t === "hello");
  expect(await short.next((m) => m.t === "err")).toEqual({ t: "err", code: "auth", message: "the token has expired" });
  await until("closed", () => short.closed);

  const a = await s.raw(2), b = await s.raw(3), old = s.token(2);
  s.db.run("UPDATE users SET tokenKey = 'another-key-of-enough-length-0123456789' WHERE id = ?", uid(2));
  s.db.run("DELETE FROM users WHERE id = ?", uid(3));
  for (const r of [a, b]) {
    expect((await r.next((m) => m.t === "err")).message).toBe("the token is no longer valid");
    await until("closed", () => r.closed);
  }
  // s.token(1, -60): a token that had expired before it was sent gets no hello at all
  for (const token of [old, "x", null, old + "x", s.token(1).replace(/\.[^.]*$/, ".AAAA"), s.token(1, -60)]) {
    const r = new Raw(s.url);
    await r.opened;
    r.send({ t: "auth", token });
    expect(await r.next()).toEqual({ t: "err", code: "auth", message: "invalid or expired token" });
  }
});

test("a token can be renewed, but not for another user", async () => {
  const s = await start({}, { engine: { sweepEvery: 50 } });
  const r = new Raw(s.url);
  await r.opened;
  r.send({ t: "auth", token: s.token(1, 2) });
  await r.next((m) => m.t === "hello");
  r.send({ t: "auth", token: s.token(1) });
  await sleep(2300);
  sendCall(r, "later", "after the first token's end");
  expect((await r.ack("later")).result).toBeDefined();
  r.send({ t: "auth", token: s.token(2) });
  expect((await r.next((m) => m.t === "err")).message).toBe("the token belongs to another user");
});

test("login, refresh, and a new password", async () => {
  const s = await start({ methods: { "t.password": method({ p: t.string() }, (ctx, a) => ctx.setPassword(users, ctx.user, a.p)) } });
  const api = `http://127.0.0.1:${s.port}/api/collections/users/`;
  const post = async (path: string, body: any, token?: string) => {
    const r = await fetch(api + path, { method: "POST", body: JSON.stringify(body), headers: token ? { authorization: token } : {} });
    return { status: r.status, body: (await r.json()) as any };
  };
  const other = "benchpass123".repeat(2);
  const login = (password: string, identity = "agent0002@bench.test") => post("auth-with-password", { identity, password });
  const ok = await login("benchpass123");
  expect(ok.status).toBe(200);
  expect(ok.body.record.id).toBe(uid(2));
  expect(Object.keys(ok.body.record)).not.toContain("tokenKey");
  expect(Object.keys(ok.body.record)).not.toContain("password");
  for (const r of [await login("wrong"), await login("benchpass123", "nobody@bench.test"), await post("auth-with-password", {})]) {
    expect(r).toEqual({ status: 400, body: { status: 400, message: "Failed to authenticate.", data: {} } });
  }
  expect((await post("auth-refresh", {}, ok.body.token)).body.record.id).toBe(uid(2));
  expect((await post("auth-refresh", {}, "Bearer " + ok.body.token)).status).toBe(200);
  expect((await post("auth-refresh", {}, ok.body.token.slice(0, -4) + "AAAA")).status).toBe(401);
  expect((await post("auth-refresh", {}, s.token(2, -60))).status).toBe(401); // an expired token is not exchanged for a new one

  const r = await s.raw(2);
  r.send({ t: "call", id: "p", m: "t.password", args: { p: other } });
  expect((await r.next((m) => m.t === "err")).message).toBe("the token is no longer valid");
  expect((await post("auth-refresh", {}, ok.body.token)).status).toBe(401);
  expect((await login("benchpass123")).status).toBe(400);
  expect((await login(other)).status).toBe(200);
});

test("origins", async () => {
  const s = await start({}, { origins: ["https://app.example"] });
  const dial = async (origin?: string) => {
    const r = new Raw(s.url, origin ? { headers: { origin } } : undefined);
    return r.opened.then(() => (r.ws.close(), true), () => false);
  };
  expect(await dial()).toBe(true);
  expect(await dial("https://app.example")).toBe(true);
  expect(await dial(`http://127.0.0.1:${s.port}`)).toBe(true);
  expect(await dial("https://evil.example")).toBe(false);
  expect(await dial("null")).toBe(false);
});

// ---- protocol ----

test("protocol errors", async () => {
  const s = await start();
  const err = async (first: string) => {
    const r = new Raw(s.url);
    await r.opened;
    r.send(first);
    return r.next();
  };
  expect(await err('{"t":"sub"}')).toEqual({ t: "err", code: "proto", message: "expected auth" });
  expect(await err("nonsense")).toEqual({ t: "err", code: "proto", message: "expected auth" });
  const r = await s.raw(1);
  for (const bad of ["{", "[]", "5", "null"]) {
    r.send(bad);
    expect((await r.next()).message).toBe("bad json");
  }
  r.send({ t: "what" });
  expect((await r.next()).message).toBe('unknown message type "what"');
  r.send({ t: "sub", id: "n", q: "constructor" });
  expect((await r.sub("n")).error).toEqual({ code: "not_found", message: 'unknown query "constructor"' });
  r.send("x".repeat((1 << 20) + 1));
  await until("closed: too large", () => r.closed);
});

test("a silent connection is dropped, a live one is kept by pings", async () => {
  const s = await start({}, { idleTimeout: 8 });
  const live = await s.raw(1);
  const net = await import("node:net");
  const dead = net.connect(s.port, "127.0.0.1"); // never answers a ping
  let ended = false;
  dead.on("close", () => (ended = true)).on("error", () => {});
  dead.write("GET /sync HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n");
  dead.resume();
  await until("dropped", () => ended, 20_000);
  await sleep(2000);
  sendCall(live, "l", "alive");
  await live.ack("l");
}, 30_000);

test("a client that does not read is closed, and others go on", async () => {
  const s = await start({ methods: { "t.big": method({ n: t.integer() }, (ctx, a) => { ctx.update(conversations, cid(1), { subject: String(a.n).padEnd(4900, "x") }); }) } });
  const net = await import("node:net");
  const slow = net.connect(s.port, "127.0.0.1");
  slow.on("error", () => {});
  slow.write("GET /sync HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n");
  await sleep(100);
  const frame = (m: any) => {
    const p = Buffer.from(JSON.stringify(m)); // masked with zeros
    const head = p.length < 126 ? Buffer.from([0x81, 0x80 | p.length, 0, 0, 0, 0]) : Buffer.from([0x81, 0xfe, p.length >> 8, p.length & 255, 0, 0, 0, 0]);
    slow.write(Buffer.concat([head, p]));
  };
  frame({ t: "auth", token: s.token(1) });
  // many subscriptions, so that one change makes a large frame
  for (let i = 0; i < 200; i++) frame({ t: "sub", id: "s" + i, q: "conversation", args: { conversation: cid(1) } });
  slow.pause();
  await until("subscribed", () => [...s.engine.conns.values()].some((c) => c.subs.size === 200));
  const c = s.client(2);
  for (let i = 0; i < 60 && s.engine.conns.size > 1 || i === 0; i++) await c.call("t.big", { n: i });
  await until("closed", () => s.engine.conns.size === 1);
  await c.call("t.noop");
  slow.destroy();
}, 30_000);

// ---- containment and housekeeping ----

test("a query that throws costs one subscription", async () => {
  const s = await start({ queries: { "t.crash": query({}, () => { throw new TypeError("secret"); }), "t.plan": query({}, () => from(messages).limit(-1)) } });
  const c = s.client(1);
  const ok = watch(c, "inbox", { workspace: WS1 }), bad = watch(c, "t.crash", {}), plan = watch(c, "t.plan", {});
  await quiet(() => until("answers", () => ok.state.ready && bad.state.error && plan.state.error));
  expect(bad.state.error).toEqual({ code: "internal", message: "internal error" });
  expect(plan.state.error.code).toBe("bad_query");
  await c.call("t.noop");
});

test("an error in the loop: everybody reconnects and nothing is lost", async () => {
  const s = await start();
  const cs = [1, 2, 3].map((n) => s.client(n)), ws = cs.map((c) => watch(c, "inbox", { workspace: WS1 }));
  await until("ready", () => ws.every((w) => w.state.ready));
  const sub = [...s.engine.subs.values()][0]!;
  sub.apply = () => { throw new Error("broken on purpose"); };
  await quiet(async () => {
    await cs[0]!.call("messages.send", { conversation: cid(1), text: "after the crash" });
    await until("all see it", () => ws.every((w) => JSON.stringify(w.state.data).includes("after the crash")));
  });
  expect(s.engine.panics).toBe(1);
  expect(count(s, "messages", "text = 'after the crash'")).toBe(1);
});

test("the log is pruned behind the loop", async () => {
  const s = await start({}, { engine: { keepChanges: 100, pruneEvery: 50 } });
  s.db.run("INSERT INTO _calls (id, user, result, seq, created) VALUES ('ancient', 'u', 'null', 1, 1)");
  s.db.raw.transaction(() => {
    for (let i = 0; i < 2000; i++) s.db.run("UPDATE conversations SET subject = ? WHERE id = ?", "s" + i, cid(1));
  })();
  await until("pruned", () => count(s, "_changes") === 100);
  await until("calls", () => count(s, "_calls") === 0);
});

test("a restart keeps the data and the tokens", async () => {
  const s = await start();
  const c = s.client(1);
  const { id } = (await c.call("messages.send", { conversation: cid(1), text: "kept" })) as any;
  const token = s.token(1);
  c.close();
  await s.stop();
  const s2 = await start({}, { dir: s.dir });
  const r = new Raw(s2.url);
  await r.opened;
  r.send({ t: "auth", token });
  expect((await r.next()).t).toBe("hello");
  r.send({ t: "sub", id: "s", q: "conversation", args: { conversation: cid(1) } });
  expect(JSON.stringify(await r.sub("s"))).toContain(id);
});

// ---- presence ----

const room = { conversation: cid(1) };

test("presence: join, state, leave; nothing is stored", async () => {
  const s = await start();
  const a = await s.raw(1), b = await s.raw(2);
  const seq = s.db.rows("SELECT max(seq) FROM _changes")[0]![0];
  a.send({ t: "pjoin", id: "p", p: "conversation", args: room, state: { typing: false } });
  const ja = await a.next((m) => m.t === "presence");
  expect(ja.full).toEqual([[ja.self, uid(1), { name: "Agent 1" }, { typing: false }]]);
  b.send({ t: "pjoin", id: "q", p: "conversation", args: room, state: { typing: true } });
  const jb = await b.next((m) => m.t === "presence");
  expect(jb.full).toHaveLength(2);
  expect(await a.next((m) => m.t === "presence")).toEqual({ t: "presence", id: "p", ch: [["j", jb.self, uid(2), { name: "Agent 2" }, { typing: true }]] });
  for (const typing of [true, false, true]) a.send({ t: "pset", id: "p", state: { typing } });
  expect(await b.next((m) => m.t === "presence")).toEqual({ t: "presence", id: "q", ch: [["s", ja.self, { typing: true }]] });
  a.ws.close();
  expect(await b.next((m) => m.t === "presence")).toEqual({ t: "presence", id: "q", ch: [["l", ja.self]] });
  await sleep(3 * PRESENCE.flushMs);
  expect(b.log.filter((m) => m.t === "presence")).toHaveLength(3);
  expect(s.db.rows("SELECT max(seq) FROM _changes")[0]![0]).toBe(seq);
});

test("presence: errors, and the end of access", async () => {
  const s = await start({
    presence: { "t.crash": presence({ args: {}, state: {}, join: () => { throw new Error("secret"); } }) },
  });
  const r = await s.raw(2);
  const join = async (m0: any) => {
    r.send({ t: "pjoin", id: "p", p: "conversation", args: room, state: { typing: false }, ...m0 });
    const { err } = await r.next((m) => m.t === "presence" && m.id === (m0.id ?? "p") && !m.ch);
    return err?.code;
  };
  expect(await join({ p: "valueOf" })).toBe("unknown");
  expect(await join({ args: {} })).toBe("bad_args");
  expect(await join({ state: { typing: 1 } })).toBe("bad_state");
  expect(await join({ state: { typing: "x".repeat(3000) } })).toBe("too_large");
  expect(await join({ args: { conversation: "none" } })).toBe("not_found");
  expect(await quiet(() => join({ p: "t.crash", args: {}, state: {} }))).toBe("internal");
  expect(await join({})).toBeUndefined();
  expect(await join({})).toBe("duplicate");
  for (let i = 0; i < PRESENCE.maxJoins; i++) expect(await join({ id: "j" + i })).toBeUndefined();
  expect(await join({ id: "more" })).toBe("too_many");
  for (let i = 1; i < PRESENCE.maxJoins; i++) r.send({ t: "pleave", id: "j" + i });
  await s.client(1).call("roles.revoke", { user: uid(2), role: "agent", scope: WS1 });
  expect((await r.next((m) => m.err?.code === "forbidden")).id).toBe("j0");
});

test("presence: random joins, states and leaves; every member's picture stays right", async () => {
  const s = await start();
  const cs = Array.from({ length: 8 }, (_, i) => s.client(1 + (i % 5)));
  const rooms: any[] = [];
  let x = 7;
  const r = (n: number) => (x = (x * 48271) % 2147483647) % n;
  for (let i = 0; i < 400; i++) {
    const k = r(3), open = rooms.filter((m) => !m.gone), at = open[r(open.length || 1)];
    if (k === 0 || !at) rooms.push({ room: cs[r(8)]!.presence("conversation", room, { typing: false }), typing: false, gone: false });
    else if (k === 1) at.room.set({ typing: (at.typing = !at.typing) });
    else at.room.leave(), (at.gone = true);
    if (r(5) === 0) await sleep(r(30));
  }
  const open = rooms.filter((m) => !m.gone);
  const picture = (m: any) => [...m.room.members.values()].map((x: any) => x.user + x.state.typing).sort().join();
  const want = () => open.map((m: any) => m.room.members.get(m.room.self)?.user + String(m.typing)).sort().join();
  await until("all agree", () => open.every((m) => picture(m) === want()), 3000).catch(() => {});
  for (const m of open) expect(picture(m)).toBe(want());
});

test("the demo's methods", async () => {
  const s = await start();
  const c = s.client(1);
  const err = (name: string, args: any) => c.call(name, args).then(() => null, (e) => e.code);
  expect(await err("messages.send", { conversation: cid(1), text: "" })).toBe("bad_request");
  expect(await err("messages.send", { conversation: "none", text: "x" })).toBe("not_found");
  expect(await err("conversations.setStatus", { conversation: cid(1), status: "x" })).toBe("bad_request");
  expect(await c.call("conversations.setStatus", { conversation: cid(1), status: "closed" })).toEqual({ id: cid(1), status: "closed" });
  const role = { user: uid(5), role: "customer", scope: cid(1) };
  const first = (await c.call("roles.grant", role)) as any;
  expect(first.created).toBe(true);
  expect(await c.call("roles.grant", role)).toEqual({ id: first.id, created: false });
  expect(await c.call("roles.revoke", role)).toEqual({ removed: 1 });
  expect(count(s, roles.name, `user = '${uid(5)}' AND role = 'customer'`)).toBe(0);
});

test("a socket thread that ends is replaced, and its clients come back", async () => {
  const s = await start({}, { workers: 2 });
  const cs = Array.from({ length: 12 }, (_, i) => s.client(1 + (i % 5)));
  const ws = cs.map((c) => watch(c, "inbox", { workspace: WS1 }));
  await until("ready", () => ws.every((w) => w.state.ready));
  await quiet(async () => {
    const first = s.threads[0]!;
    first.terminate();
    await until("another thread", () => s.threads[0] !== first);
  });
  for (let i = 0; i < 5; i++) await cs[i]!.call("messages.send", { conversation: cid(1), text: "after " + i });
  // Not "after 4": two messages of one millisecond are in the order of their ids.
  const newest = JSON.stringify(s.db.get("SELECT text FROM messages WHERE conversation = ? ORDER BY created DESC, id DESC LIMIT 1", cid(1))!.text);
  expect(newest).toContain("after ");
  await until("all see it", () => ws.every((w) => JSON.stringify(w.state.data).includes(newest)), 10_000);
  expect(s.engine.conns.size).toBe(12);
}, 20_000);

test("checkpoints on their own thread: the log stays short, and everything is written", async () => {
  const s = await start({}, { checkpointThread: true, engine: { groupCommit: 32 } });
  const wal = join(s.dir, "data.db-wal");
  const c = s.client(1);
  await c.call("t.noop");
  let largest = 0;
  const text = "x".repeat(4500);
  for (let i = 0; i < 260; i++) { // about 200 MB of log if it were never started again
    await Promise.all(Array.from({ length: 64 }, () => c.call("messages.send", { conversation: cid(1), text })));
    largest = Math.max(largest, statSync(wal).size);
  }
  expect(largest).toBeGreaterThan(50e6);
  expect(largest).toBeLessThan(150e6);
  c.close();
  await s.stop();
  const db = new Db(join(s.dir, "data.db"), false);
  expect(count({ db }, "messages", `text = '${text}'`)).toBe(260 * 64);
  expect(db.rows("PRAGMA integrity_check")[0]![0]).toBe("ok");
  db.close();
}, 60_000);
