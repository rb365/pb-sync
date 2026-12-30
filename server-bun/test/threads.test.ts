// Reader threads, the writer thread, and actions. The other tests run with these
// threads as well: PBSYNC_READERS=2 PBSYNC_WRITER=1 bun test.
import { expect, test } from "bun:test";
import type { ServerOptions } from "../src/pbsync";
import type { Job, JobReply, Readers } from "../src/pbsync/readers";
import { extras, testApp } from "./apps";
import { cid, cleanUpAfterEach, logFile, MODE, quiet, sleep, start, uid, until, watch, WS1, type Raw } from "./helpers";
import { dump, expected } from "./oracle";

cleanUpAfterEach();

const texts = (s: { db: any }, where: string) => s.db.rows(`SELECT text FROM messages WHERE ${where} ORDER BY text`).map((r: any) => r[0]) as string[];
const send = (r: Raw, id: string, text: string) => r.send({ t: "call", id, m: "messages.send", args: { conversation: cid(1), text } });

const modes: [string, Partial<ServerOptions>][] = [
  ["readers", { readers: 2, writerThread: false }],
  ["the writer thread", { readers: 0, writerThread: true }],
  ["both", { readers: 1, writerThread: true }],
];

/** Has fn run between a reader's answer to a job and its use by the engine, or before the reader gets the job. */
function between(readers: Readers, when: "before" | "after", fn: (job: Job) => unknown) {
  const submit = readers.submit.bind(readers);
  readers.submit = (job, done) => {
    if (when === "before") {
      fn(job);
      return submit(job, done);
    }
    submit(job, async (r: JobReply | null) => {
      await fn(job);
      done(r);
    });
  };
}

// ---- consistency ----

for (const [name, mode] of modes) {
  test(`${name}: subscriptions that begin in a stream of writes`, async () => {
    const s = await start(extras.diff, { ...mode, engine: { groupCommit: 32, verify: true } }, [5, 6, 20]);
    const queries = testApp(extras.diff).queries;
    const writers = [1, 2, 3].map((n) => s.client(n));
    let going = true, written = 0;
    const streams = writers.map(async (c, k) => {
      for (let i = 0; going; i++) {
        const conversation = cid(1 + ((i * 7 + k) % 6));
        const calls: Promise<unknown>[] = [1, 2, 3, 4].map((n) => c.call("messages.send", { conversation, text: `w${k}-${i}-${n}`, internal: n === 1 }));
        if (i % 3 === 0) calls.push(c.call("conversations.setStatus", { conversation, status: i % 2 ? "open" : "closed" }));
        written += (await Promise.all(calls)).length;
      }
    });
    const kinds: [string, any][] = [
      ["inbox", { workspace: WS1 }], ["t.unlimited", { ws: WS1 }], ["t.inbox1", { ws: WS1 }], ["t.rootwin", {}], ["t.two", { ws: WS1 }],
      ["t.twice", { ws: WS1 }], ["t.byauthor", { user: uid(1) }], ...[1, 2, 3, 4, 5, 6].map((n): [string, any] => ["t.conv", { conversation: cid(n) }]),
      ...[1, 2, 3, 4, 5, 6].map((n): [string, any] => ["conversation", { conversation: cid(n) }]),
    ];
    const subs: { user: number; q: string; args: any; w: ReturnType<typeof watch> }[] = [];
    for (let i = 0; i < 90; i++) {
      const user = 1 + (i % 5), [q, args] = kinds[(i * 5) % kinds.length]!;
      const w = watch(s.client(user), q, args);
      if (i % 9 === 8) w.stop(); // before it has data, or after
      else subs.push({ user, q, args, w });
      if (i % 4 === 0) await sleep(8);
    }
    await until("every subscription has data", () => subs.every(({ w }) => w.state.ready || w.state.error), 20_000);
    going = false;
    await Promise.all(streams);
    await sleep(100);
    await until("the loop is done", () => s.engine.pos === s.db.rows("SELECT max(seq) FROM _changes")[0]![0]);
    await sleep(100);
    const d = dump(s);
    for (const { user, q, args, w } of subs) {
      expect(w.state.error).toBeNull();
      const want = expected(s, queries, d, user, q, args);
      if (!Bun.deepEquals(w.state.data, want)) expect({ q, args, data: w.state.data }).toEqual({ q, args, data: want });
    }
    expect(written).toBeGreaterThan(50);
    expect(s.engine.panics).toBe(0);
    if (mode.readers) expect(s.engine.bridged).toBeGreaterThan(0); // else this test has tested nothing
  }, 40_000);
}

test("readers: a snapshot older than the loop's position", async () => {
  const s = await start(extras.none, { readers: 1, engine: { verify: true } });
  const w = s.client(1), r = await s.raw(2);
  let n = 0;
  between(s.readers!, "after", async (job) => {
    if (job.kind !== "load") return;
    await w.call("messages.send", { conversation: cid(1), text: "late " + ++n });
    await w.call("messages.send", { conversation: cid(2), text: "elsewhere" });
  });
  r.send({ t: "sub", id: "a", q: "conversation", args: { conversation: cid(1) } });
  const first = await r.sub("a");
  expect(first.reset).toBe(true);
  expect(first.ch.filter((c: any) => c[1] === 1 && c[4].text === "late 1")).toHaveLength(1);
  expect(s.engine.bridged).toBe(1);
  await w.call("messages.send", { conversation: cid(1), text: "after" });
  expect((await r.sub("a")).ch.map((c: any) => c[4].text)).toEqual(["after"]);
  // Held now, but what the last reset was made of has changed: a second client's data is read again.
  const r2 = await s.raw(3);
  r2.send({ t: "sub", id: "b", q: "conversation", args: { conversation: cid(1) } });
  const second = await r2.sub("b");
  for (const t of ["late 1", "after", "late 2"]) expect(second.ch.filter((c: any) => c[1] === 1 && c[4].text === t)).toHaveLength(1);
  expect(s.engine.subs.size).toBe(1);
});

test("readers: a snapshot newer than the loop's position", async () => {
  const s = await start(extras.none, { readers: 1, engine: { verify: true, poll: 0 } });
  const r = await s.raw(2);
  let n = 0;
  const add = () => s.db.run("INSERT INTO messages (id, conversation, author, text, internal, created) VALUES (?, ?, ?, ?, 0, '2030')", "early" + ++n, cid(1), uid(1), "early " + n);
  between(s.readers!, "before", add); // the loop is not told
  r.send({ t: "sub", id: "a", q: "conversation", args: { conversation: cid(1) } });
  const first = await r.sub("a");
  expect(first.ch.filter((c: any) => c[1] === 1 && c[4].text.startsWith("early")).map((c: any) => c[4].text).sort()).toEqual(["early 1", "early 2"]);
  await s.client(1).call("messages.send", { conversation: cid(1), text: "after" });
  expect((await r.sub("a")).ch.map((c: any) => c[4].text)).toEqual(["after"]); // and not the early ones again
});

test("readers: access that ends, or a value that changes, while a reader is at work", async () => {
  const s = await start(extras.none, { readers: 1 });
  s.db.run("DELETE FROM roles WHERE role = 'customer'");
  let change = () => {}, on = "";
  between(s.readers!, "after", async (job) => {
    if (job.kind !== on) return;
    on = "";
    change();
    await s.client(1).call("roles.grant", { user: uid(5), role: "x" + Math.random(), scope: WS1 }); // has the loop see it
  });
  const sub = async (user: number, conversation: number) => { // each time another one, which no reader has read yet
    const r = await s.raw(user);
    r.send({ t: "sub", id: "a", q: "conversation", args: { conversation: cid(conversation) } });
    return r.sub("a");
  };
  for (const [i, kind] of ["resolve", "load"].entries()) {
    const user = uid(2 + i);
    on = kind;
    change = () => s.db.run("DELETE FROM roles WHERE user = ?", user);
    expect((await sub(2 + i, 1 + i)).error?.code).toBe("forbidden");
    on = kind;
    change = () => s.db.run("UPDATE conversations SET workspace = ? WHERE id = ?", "elsewhere", cid(3 + i));
    expect((await sub(4, 3 + i)).error?.code).toBe("forbidden");
  }
  // and access that is given meanwhile
  on = "resolve";
  change = () => s.db.run("INSERT INTO roles (id, user, role, scope) VALUES ('back', ?, 'agent', ?)", uid(2), WS1);
  expect((await sub(2, 1)).reset).toBe(true);
});

test("readers: a subscription is shared, read once for all who wait, and answered once", async () => {
  const s = await start(extras.none, { readers: 2 });
  let loads = 0;
  between(s.readers!, "after", async (job) => {
    if (job.kind === "load") loads++;
    await sleep(50);
  });
  const rs = await Promise.all([1, 2, 3, 4, 5].map((n) => s.raw(n)));
  for (const r of rs) {
    r.send({ t: "sub", id: "gone", q: "inbox", args: { workspace: WS1 } });
    r.send({ t: "unsub", id: "gone" });
    r.send({ t: "sub", id: "a", q: "inbox", args: { workspace: "other" } });
    r.send({ t: "sub", id: "a", q: "inbox", args: { workspace: WS1 } }); // in place of the one before
  }
  for (const r of rs) expect((await r.sub("a")).reset).toBe(true);
  await sleep(150);
  expect(loads).toBe(1);
  expect(s.engine.subs.size).toBe(1);
  for (const r of rs) expect(r.log.flatMap((m) => m.subs ?? []).map((x: any) => x.id)).toEqual(["a"]);
  for (const c of s.engine.conns.values()) expect(c.pending.size).toBe(0);
});

test("readers: a client that resumes gets no ack before what it has missed", async () => {
  const s = await start(extras.none, { readers: 1 });
  const sub = { t: "sub", id: "s", q: "conversation", args: { conversation: cid(1) } };
  const a = await s.raw(1);
  a.send(sub);
  const { seq } = await a.sub("s");
  await s.client(2).call("messages.send", { conversation: cid(1), text: "missed" });
  between(s.readers!, "after", () => sleep(80));
  for (const since of [seq, 1e9]) { // the ring has it; a reset
    const b = await s.raw(1);
    b.send({ ...sub, since });
    send(b, "k" + since, "mine");
    const { result, frame } = await b.ack("k" + since);
    const got = b.log.slice(0, b.log.indexOf(frame) + 1).flatMap((m) => m.subs ?? []).flatMap((x: any) => x.ch);
    expect(got.some((c: any) => c[2] === result.id)).toBe(true);
    expect(got.some((c: any) => c.at(-1).text === "missed")).toBe(true);
    b.send({ ...sub, id: "new", q: "inbox", args: { workspace: WS1 } }); // a new one does not hold up acks
    send(b, "n" + since, "mine");
    expect((await b.ack("n" + since)).frame.subs.map((x: any) => x.id)).toEqual(["s"]);
    b.ws.close();
  }
});

test("readers: large first data goes out in portions, and changes in between are not lost", async () => {
  const s = await start(extras.none, { readers: 1, engine: { verify: true, poll: 5 } }, [5, 2, 3]);
  s.db.raw.transaction(() => {
    for (let i = 0; i < 50; i++) s.db.run("INSERT INTO messages (id, conversation, author, text, internal, created) VALUES (?, ?, ?, ?, 0, '2030')", "big" + i, cid(1), uid(1), "x".repeat(30_000));
  })();
  const rs = await Promise.all(Array.from({ length: 20 }, (_, i) => s.raw(1 + (i % 5))));
  const first = () => rs.some((r) => r.log.some((m) => m.subs?.length)), last = () => rs.every((r) => r.log.some((m) => m.subs?.length));
  between(s.readers!, "after", (job) => job.query === "inbox" && until("the first portion", first));
  const small = await s.raw(1);
  small.send({ t: "sub", id: "i", q: "inbox", args: { workspace: WS1 } });
  for (const r of rs) r.send({ t: "sub", id: "a", q: "conversation", args: { conversation: cid(1) } });
  let i = 0;
  s.engine.onPosition = () => { // a write between any two iterations
    if (i++ < 40) s.db.run("INSERT INTO messages (id, conversation, author, text, internal, created) VALUES (?, ?, ?, 'late', 0, '2031')", "late" + i, cid(1), uid(1));
  };
  await small.sub("i"); // does not wait behind the large ones
  expect(last()).toBe(false);
  const seqs = new Set<number>();
  for (const r of rs) {
    await until("data", () => r.log.some((m) => m.subs?.some((x: any) => x.reset)));
    seqs.add(r.log.find((m) => m.subs?.some((x: any) => x.reset)).seq);
  }
  await until("the last write", () => i > 41);
  await sleep(100);
  const want = s.db.rows("SELECT id FROM messages WHERE conversation = ? ORDER BY created DESC, id DESC LIMIT 50", cid(1)).map((v) => v[0] as string).sort();
  for (const r of rs) {
    const held = new Set<string>();
    for (const c of r.log.flatMap((m) => m.subs ?? []).flatMap((x: any) => x.ch)) {
      if (c[1] !== 1) continue;
      expect(held.has(c[2])).toBe(c[0] === "d"); // added once, and nothing is taken away that is not there
      if (c[0] === "a") held.add(c[2]);
      else held.delete(c[2]);
    }
    expect([...held].sort()).toEqual(want);
  }
  expect(seqs.size).toBeGreaterThan(1);
});

// ---- what is slow holds up only itself ----

test("a slow query on a reader does not delay a write's delivery", async () => {
  const s = await start(extras.threads, { readers: 1 });
  const a = s.client(1), b = s.client(2), c = s.client(3);
  const inbox = watch(b, "inbox", { workspace: WS1 });
  await until("ready", () => inbox.state.ready);
  const slow = watch(c, "t.slow", { ms: 800, ws: WS1 });
  await sleep(50);
  for (let i = 0; i < 5; i++) {
    const t0 = performance.now();
    await a.call("messages.send", { conversation: cid(1), text: "during " + i });
    await until("delivery", () => JSON.stringify(inbox.state.data).includes("during " + i));
    expect(performance.now() - t0).toBeLessThan(150);
  }
  expect(slow.state.ready).toBe(false);
  await until("the slow one", () => slow.state.ready);
});

test("with two readers a slow query leaves one to the others", async () => {
  const s = await start(extras.threads, { readers: 2 });
  const c = s.client(3);
  const first = watch(c, "t.slow", { ms: 100, ws: WS1 }); // now it is known as slow
  await until("ready", () => first.state.ready);
  const slow = [1, 2, 3].map((i) => watch(s.client(i), "t.slow", { ms: 400 + i, ws: WS1 }));
  await sleep(50);
  const t0 = performance.now(), inbox = watch(s.client(4), "inbox", { workspace: WS1 });
  await until("ready", () => inbox.state.ready);
  expect(performance.now() - t0).toBeLessThan(200);
  await until("the slow ones", () => slow.every((w) => w.state.ready));
});

for (const readers of [0, 1]) {
  test(`a slow method on the writer thread does not delay a login or first data, ${readers} readers`, async () => {
    const s = await start(extras.threads, { writerThread: true, readers });
    const a = s.client(1), warm = watch(a, "inbox", { workspace: WS1 });
    await until("ready", () => warm.state.ready);
    let done = false;
    const burn = a.call("t.burn", { ms: 1500 }).then(() => (done = true));
    await sleep(50);
    const t0 = performance.now();
    const res = await fetch(`http://127.0.0.1:${s.port}/api/collections/users/auth-with-password`, {
      method: "POST", body: JSON.stringify({ identity: "agent0002@bench.test", password: "benchpass123" }),
    });
    expect(res.status).toBe(200);
    const conv = watch(s.client(3), "conversation", { conversation: cid(1) });
    await until("first data", () => conv.state.ready);
    expect(performance.now() - t0).toBeLessThan(700);
    expect(done).toBe(false);
    await burn;
  });
}

// ---- acks ----

for (const groupCommit of [0, 32]) {
  test(`the writer thread: no ack comes before its effects, group commit ${groupCommit}`, async () => {
    const s = await start(extras.none, { writerThread: true, readers: 1, engine: { groupCommit } });
    const rs = await Promise.all([1, 2, 3].map((n) => s.raw(n)));
    for (const r of rs) {
      r.send({ t: "sub", id: "s", q: "conversation", args: { conversation: cid(1) } });
      await r.sub("s");
    }
    for (let i = 0; i < 300; i++) {
      send(rs[i % 3]!, "k" + i, "text " + i);
      if (i % 5 === 0) send(rs[i % 3]!, "k" + i, "text " + i); // the second is answered from _calls
      if (i % 20 === 0) await sleep(3);
    }
    await until("acks", () => rs.reduce((n, r) => n + r.log.flatMap((m) => m.acks ?? []).length, 0) === 360);
    for (const r of rs) {
      const held = new Set<string>();
      for (const m of r.log) {
        for (const x of m.subs ?? []) for (const c of x.ch) if (c[0] === "a" && c[1] === 1) held.add(c[2]);
        for (const a of m.acks ?? []) expect(held.has(a.result.id)).toBe(true);
      }
    }
    expect(texts(s, "text GLOB 'text *'")).toHaveLength(300);
  });
}

// ---- threads that end ----

test("a reader that ends is replaced; what it was at is done again, or refused if it was the reason", async () => {
  const s = await start(extras.threads, { readers: 1 });
  const log = logFile();
  await quiet(async () => {
    // terminated from outside while queries wait
    const first = s.readers!.readers[0]!.thread.worker;
    const slow = watch(s.client(1), "t.slow", { ms: 300, ws: WS1 }), others = [2, 3, 4].map((n) => watch(s.client(n), "inbox", { workspace: WS1 }));
    await sleep(50);
    first.terminate();
    await until("all have data", () => slow.state.ready && others.every((w) => w.state.ready), 10_000);
    expect(s.readers!.readers[0]!.thread.worker).not.toBe(first);
    // by a query: once is forgiven
    const once = watch(s.client(1), "t.die", { times: 1, log: log.path });
    await until("data", () => once.state.ready, 10_000);
    const again = logFile(), killer = watch(s.client(1), "t.die", { times: 99, log: again.path }), innocent = watch(s.client(2), "conversation", { conversation: cid(2) });
    await until("the refusal", () => killer.state.error && innocent.state.ready, 10_000);
    expect(killer.state.error).toEqual({ code: "internal", message: "internal error" });
    expect(again.lines.length === 0 && (await Bun.file(again.path).text())).toBe("xx");
  });
  const after = watch(s.client(5), "conversation", { conversation: cid(3) });
  await until("still works", () => after.state.ready);
}, 30_000);

for (const groupCommit of [0, 32]) {
  test(`a writer that ends is replaced, and every call is written once, group commit ${groupCommit}`, async () => {
    const s = await start(extras.threads, { writerThread: true, readers: MODE.readers, engine: { groupCommit } });
    const cs = [1, 2, 3].map((n) => s.client(n));
    await quiet(async () => {
      for (let round = 0; round < 3; round++) {
        const calls = Array.from({ length: 300 }, (_, i) => cs[i % 3]!.call("messages.send", { conversation: cid(1 + (i % 4)), text: `r${round}-${i}` }) as Promise<{ id: string }>);
        await sleep(5 + 7 * round);
        const old = s.writer!.thread.worker;
        old.terminate();
        const ids = (await Promise.all(calls)).map((r) => r.id);
        expect(new Set(ids).size).toBe(300);
        expect(texts(s, `text GLOB 'r${round}-*'`)).toHaveLength(300);
        await until("another writer", () => s.writer!.thread.worker !== old);
      }
      // by a method: once is forgiven, the second time is an answer; its neighbours are not harmed
      const one = logFile(), many = logFile();
      const all = await Promise.all([
        cs[0]!.call("t.die", { times: 1, log: one.path, text: "once" }).then(() => "ok"),
        cs[1]!.call("messages.send", { conversation: cid(1), text: "neighbour" }).then(() => "ok"),
        cs[0]!.call("t.die", { times: 99, log: many.path, text: "never" }).catch((e) => e.code),
        cs[2]!.call("messages.send", { conversation: cid(1), text: "neighbour" }).then(() => "ok"),
      ]);
      expect(all).toEqual(["ok", "ok", "internal", "ok"]);
      expect(await Bun.file(many.path).text()).toMatch(/^xx?$/); // it was there when the first one ended the thread
    });
    expect(texts(s, "text IN ('once', 'never', 'neighbour')")).toEqual(["neighbour", "neighbour", "once"]);
  }, 30_000);
}

test("a thread that cannot start is an error of the server's start", async () => {
  await quiet(async () => {
    const bad = start(extras.none, { readers: 1, appModule: { url: new URL("./thread.ts", import.meta.url).href, app: "nope" } });
    expect(await bad.then(() => "started", (e) => String(e))).toContain("has no app nope");
  });
  expect(await start(extras.none, { readers: 1, appModule: undefined }).then(() => "started", (e) => String(e))).toContain("appModule");
});

// ---- actions ----

for (const writerThread of [false, true]) for (const groupCommit of [0, 32]) {
  const mode = { writerThread, engine: { groupCommit } };
  const label = `${writerThread ? "writer thread" : "one thread"}, group commit ${groupCommit}`;

  test(`an action waits, holds up nobody, and is answered after its effects; ${label}`, async () => {
    const s = await start(extras.threads, mode);
    const log = logFile(), r = await s.raw(1), other = s.client(2);
    r.send({ t: "sub", id: "s", q: "conversation", args: { conversation: cid(1) } });
    await r.sub("s");
    r.send({ t: "call", id: "act", m: "a.send", args: { ms: 150, texts: ["one", "two"], log: log.path } });
    await sleep(20);
    const t0 = performance.now();
    await other.call("t.noop");
    expect(performance.now() - t0).toBeLessThan(100);
    const { result, frame } = await r.ack("act");
    expect(result.ids).toHaveLength(2);
    const seen = r.log.slice(0, r.log.indexOf(frame) + 1).flatMap((m) => m.subs ?? []).flatMap((x: any) => x.ch).map((c: any) => c[2]);
    for (const id of result.ids) expect(seen).toContain(id);
    // finished: the stored result
    r.send({ t: "call", id: "act", m: "a.send", args: { ms: 150, texts: ["one", "two"], log: log.path } });
    expect((await r.ack("act")).result).toEqual(result);
    expect(log.lines()).toEqual(["begin"]);
    expect(texts(s, "text IN ('one', 'two')")).toEqual(["one", "two"]);
  });

  test(`an action sent again while it runs does not begin twice; ${label}`, async () => {
    const s = await start(extras.threads, mode);
    const log = logFile(), call = { t: "call", id: "act", m: "a.send", args: { ms: 200, texts: ["x"], log: log.path } };
    const first = await s.raw(1), stranger = await s.raw(2);
    first.send(call);
    first.send(call);
    await sleep(50);
    first.ws.close(); // as after a lost connection
    const second = await s.raw(1);
    second.send(call);
    stranger.send(call);
    expect((await stranger.ack("act")).error.code).toBe("conflict");
    expect((await second.ack("act")).result.ids).toHaveLength(1);
    second.send(call);
    expect((await second.ack("act")).result.ids).toHaveLength(1);
    stranger.send(call);
    expect((await stranger.ack("act")).error.code).toBe("conflict");
    expect(log.lines()).toEqual(["begin"]);
    expect(texts(s, "text = 'x'")).toHaveLength(1);
    // at every moment, also between its end and the storing of its result
    const log2 = logFile(), busy = { t: "call", id: "act2", m: "a.send", args: { ms: 20, texts: ["y"], log: log2.path } };
    for (let i = 0; i < 40; i++) {
      second.send(busy);
      await sleep(1 + (i % 3));
    }
    await second.ack("act2");
    await sleep(50);
    expect(log2.lines()).toEqual(["begin"]);
    expect(new Set(second.log.flatMap((m) => m.acks ?? []).filter((a: any) => a.id === "act2").map((a: any) => JSON.stringify(a))).size).toBe(1);
  });

  test(`what an action and its methods throw; ${label}`, async () => {
    const s = await start(extras.threads, mode);
    const c = s.client(1), err = (name: string, args: any = {}) => c.call(name, args).then(() => null, (e) => `${e.code}: ${e.message}`);
    expect(await err("a.fail", { method: "t.fail" })).toBe("bad_request: not today");
    expect(await err("a.fail", { method: "toString" })).toStartWith("not_found");
    expect(await err("a.fail", { method: "messages.send" })).toStartWith("bad_args");
    expect(await err("a.fail", {})).toStartWith("bad_args");
    expect(texts(s, "text = 'before the failure'")).toHaveLength(3); // an action is not a transaction
    expect(await c.call("a.catch")).toEqual({ why: "bad_request: not today", user: uid(1), sync: 1 });
    expect(await quiet(() => err("a.crash"))).toBe("internal: internal error");
    expect(s.engine.panics).toBe(1);
    // the methods check the user's roles, as ever
    await s.client(1).call("roles.revoke", { user: uid(2), role: "agent", scope: WS1 });
    expect(await s.client(2).call("a.send", { ms: 0, texts: ["x"], log: logFile().path }).catch((e) => e.code)).toBe("forbidden");
  });
}

test("an action that the server's end has cut off runs again, but not the steps it had done", async () => {
  const s = await start(extras.threads);
  const log = logFile(), call = { t: "call", id: "act", m: "a.send", args: { ms: 300, texts: ["one", "two"], log: log.path } };
  (await s.raw(1)).send(call);
  await until("the first step", () => texts(s, "text = 'one'").length === 1);
  await s.stop();
  const s2 = await start(extras.threads, { dir: s.dir });
  const r = await s2.raw(1);
  r.send(call);
  expect((await r.ack("act")).result.ids).toHaveLength(2);
  expect(log.lines()).toEqual(["begin", "begin"]);
  expect(texts(s2, "text IN ('one', 'two')")).toEqual(["one", "two"]);
});

test("an action goes on when the loop is reset", async () => {
  const s = await start(extras.threads);
  const log = logFile(), c = s.client(1), w = watch(c, "inbox", { workspace: WS1 });
  await until("ready", () => w.state.ready);
  const p = c.call("a.send", { ms: 100, texts: ["one", "two", "three"], log: log.path }) as Promise<any>;
  await quiet(async () => {
    [...s.engine.subs.values()][0]!.apply = () => { throw new Error("broken on purpose"); };
    expect((await p).ids).toHaveLength(3);
  });
  expect(s.engine.panics).toBe(1);
  expect(log.lines()).toEqual(["begin"]);
  expect(texts(s, "text IN ('one', 'two', 'three')")).toHaveLength(3);
});

test("a name cannot be both a method and an action", () => {
  const app = testApp({ ...extras.threads, methods: { "a.send": extras.threads.methods!["t.fail"]! } });
  expect(startWith(app)).rejects.toThrow("both a method and an action");
});

async function startWith(app: ReturnType<typeof testApp>) {
  const { Engine } = await import("../src/pbsync/engine");
  return new Engine(app, null, null as any, null as any);
}
