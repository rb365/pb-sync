// Differential test after server/diff_test.go: random writes, several per
// batch, with roles and connections that come and go. After each batch the data
// of every client must equal a plain evaluation of the query on the tables.
import { expect, test } from "bun:test";
import { conversations, messages, users, workspaces } from "../src/demo/app";
import { AppError, forbidden, from, notFound, query, t, type QueryCtx } from "../src/pbsync";
import { QueryCtx as Ctx } from "../src/pbsync/context";
import type { Node } from "../src/pbsync/query";
import { cmpText } from "../src/pbsync/subscription";
import { cid, cleanUpAfterEach, start, uid, until, watch, WS1, WS2, type TestServer } from "./helpers";

cleanUpAfterEach();

const agent = (c: QueryCtx, ws: string) => {
  if (!c.hasRole(ws, "agent", "admin")) throw forbidden("not an agent");
};
const name = from(users).fields("name");
const ws = { ws: t.string() }, conv = { conversation: t.string() };

const queries = {
  "t.unlimited": query(ws, (c, a) => { // unlimited many, unordered, with a nested one
    agent(c, a.ws);
    return from(conversations).where("workspace", a.ws).fields("subject", "status")
      .many("messages", "conversation", from(messages).fields("text", "internal").one("author", "author", name));
  }),
  "t.inbox1": query(ws, (c, a) => { // window of 1, and users at two levels
    agent(c, a.ws);
    return from(conversations).where("workspace", a.ws).where("status", "open").fields("subject").one("customer", "customer", name)
      .many("last", "conversation", from(messages).fields("text").orderDesc("created").limit(1).one("author", "author", name));
  }),
  "t.conv": query(conv, (c, a) => { // window of 3; the tree depends on roles and on a looked-up field
    const w = c.field(conversations, a.conversation, "workspace");
    if (w === undefined) throw notFound("conversation");
    let msgs = from(messages).fields("text", "internal", "author").orderDesc("created").limit(3).one("author", "author", name);
    if (!c.hasRole(w, "agent", "admin")) {
      if (!c.hasRole(a.conversation, "customer")) throw forbidden("no access");
      msgs = msgs.where("internal", false);
    }
    return from(conversations).where("id", a.conversation).fields("subject", "status").many("messages", "conversation", msgs);
  }),
  "t.rootwin": query({}, (c) => { // windowed root, one under one, a "not" condition
    agent(c, WS1);
    return from(messages).where("internal", false).fields("text").orderDesc("created").limit(4).one("author", "author", name)
      .one("conversation", "conversation", from(conversations).fields("subject").whereNot("status", "closed").one("customer", "customer", name));
  }),
  "t.rootkeyed": query(conv, (c, a) => { // windowed root with a routing key
    agent(c, WS1);
    return from(messages).where("conversation", a.conversation).fields("text").orderDesc("created").limit(2).one("author", "author", name);
  }),
  "t.two": query(ws, (c, a) => { // two levels of many, ascending
    agent(c, a.ws);
    return from(workspaces).where("id", a.ws).fields("name")
      .many("conversations", "workspace", from(conversations).fields("subject", "status").order("subject")
        .many("messages", "conversation", from(messages).fields("text").order("created").limit(2).one("author", "author", name)));
  }),
  "t.byauthor": query({ user: t.string() }, (c, a) => { // many through the author, unordered window
    agent(c, WS1);
    return from(users).where("id", a.user).fields("name")
      .many("messages", "author", from(messages).fields("text").limit(2).one("conversation", "conversation", from(conversations).fields("subject")));
  }),
  "t.twice": query(ws, (c, a) => { // two levels with the same routing keys
    agent(c, a.ws);
    return from(conversations).where("workspace", a.ws).fields("subject").one("customer", "customer", name)
      .many("first", "conversation", from(messages).fields("text").order("created").limit(1).one("author", "author", name))
      .many("notes", "conversation", from(messages).where("internal", true).fields("text"));
  }),
};

type Tables = Record<string, Record<string, any>[]>;

function dump(s: TestServer): Tables {
  const out: Tables = {};
  for (const c of [users, workspaces, conversations, messages]) {
    out[c.name] = s.db.all(`SELECT * FROM ${c.name}`);
    for (const r of out[c.name]!) for (const k in r) if (["internal", "verified", "emailVisibility"].includes(k)) r[k] = r[k] !== 0;
  }
  return out;
}

/** Evaluates a tree the obvious way. */
function oracle(n: Node, d: Tables, belongs: (r: any) => boolean = () => true): any[] {
  let rows = d[n.table.name]!.filter((r) => belongs(r) && n.where.every((c) => (r[c.field] === c.value) !== c.not));
  const cmp = (a: any, b: any) => (n.order ? cmpText(String(a[n.order]), String(b[n.order])) : 0) || cmpText(a.id, b.id);
  rows.sort((a, b) => (n.desc ? -cmp(a, b) : cmp(a, b)));
  if (n.limit) rows = rows.slice(0, n.limit);
  return rows.map((r) => {
    const o: any = { id: r.id };
    for (const f of n.fields) o[f] = r[f];
    if (n.order) o[n.order] = r[n.order];
    for (const c of n.children) if (c.kind === "one") o[c.via] = r[c.via];
    for (const c of n.children) {
      const list = oracle(c, d, (x) => (c.kind === "one" ? x.id === r[c.via] : x[c.via] === r.id));
      o[c.name] = c.kind === "one" ? list[0] ?? null : list;
    }
    return o;
  });
}

function random(seed: number) {
  return (n: number) => {
    seed = (seed + 0x6d2b79f5) | 0;
    let x = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    x = (x + Math.imul(x ^ (x >>> 7), 61 | x)) ^ x;
    return ((x ^ (x >>> 14)) >>> 0) % n;
  };
}

async function run(seed: number, batches: number, groupCommit: number) {
  const s = await start({ queries }, { engine: { poll: 0, verify: true, groupCommit } }, [6, 6, 5]);
  const r = random(seed);
  const exec = (sql: string, ...args: any[]) => s.db.run(sql, ...args);
  exec("INSERT INTO workspaces (id, name) VALUES (?, 'Workspace 2')", WS2);
  exec("DELETE FROM roles WHERE user = ?", uid(4)); // u4 is a customer of c1 only
  let next = 100;
  const newID = (p: string) => p + String(++next).padStart(14, "0");
  const grant = (u: string, role: string, scope: string) => exec("INSERT INTO roles (id, user, role, scope) VALUES (?, ?, ?, ?)", newID("r"), u, role, scope);
  grant(uid(4), "customer", cid(1));
  grant(uid(2), "agent", WS2);

  const clients = [1, 2, 3, 4].map((n) => s.client(n));
  const want: [number, string, any][] = [
    [0, "t.unlimited", { ws: WS1 }], [0, "t.inbox1", { ws: WS1 }], [0, "t.conv", { conversation: cid(1) }], [0, "t.rootwin", {}],
    [0, "t.two", { ws: WS1 }], [0, "t.byauthor", { user: uid(2) }], [0, "inbox", { workspace: WS1 }], [0, "conversation", { conversation: cid(2) }],
    [0, "t.rootkeyed", { conversation: cid(3) }], [0, "t.rootkeyed", { conversation: cid(4) }], [0, "t.twice", { ws: WS1 }],
    [1, "t.unlimited", { ws: WS1 }], [1, "t.two", { ws: WS2 }], [1, "t.inbox1", { ws: WS2 }], [1, "t.conv", { conversation: cid(2) }],
    [1, "t.twice", { ws: WS2 }], [2, "t.inbox1", { ws: WS1 }], [2, "t.conv", { conversation: cid(1) }], [2, "t.unlimited", { ws: WS2 }],
    [3, "t.conv", { conversation: cid(1) }], [3, "t.conv", { conversation: cid(2) }], [0, "t.conv", { conversation: cid(3) }],
    [1, "t.conv", { conversation: cid(3) }], [2, "t.conv", { conversation: cid(4) }], [1, "t.conv", { conversation: cid(8) }],
  ];
  const subs = want.map(([c, q, args]) => ({ c, q, args, w: watch(clients[c]!, q, args), dead: false }));

  const pick = (table: string) => {
    const ids = s.db.rows(`SELECT id FROM ${table} ORDER BY id`);
    return ids.length ? (ids[r(ids.length)]![0] as string) : "";
  };
  const created = () => `2030-01-01 00:00:${String(r(25)).padStart(2, "0")}.000Z`;
  const conv = () => cid(1 + r(9)), user = () => uid(1 + r(8)); // some may not exist
  const toggle = "status = CASE status WHEN 'open' THEN 'closed' ELSE 'open' END";
  const move = `workspace = CASE workspace WHEN '${WS1}' THEN '${WS2}' ELSE '${WS1}' END`;
  const insert = (id: string, c: string, text: string, internal = 0) =>
    exec("INSERT INTO messages (id, conversation, author, text, internal, created) VALUES (?, ?, ?, ?, ?, ?)", id, c, user(), text, internal, created());
  const addUser = (id: string, name: string) => exec(
    "INSERT OR IGNORE INTO users (id, email, emailVisibility, verified, password, tokenKey, name, avatar, created, updated) VALUES (?, '', 0, 0, 'x', ?, ?, '', '', '')",
    id, "tk" + id, name);
  const roleToggles = [[uid(3), "agent", WS1], [uid(2), "agent", WS2], [uid(4), "customer", cid(1)], [uid(4), "customer", cid(2)],
    [uid(3), "customer", cid(1)], [uid(4), "agent", WS1]] as const;
  const ops: [number, () => void][] = [
    [5, () => insert(newID("x"), conv(), "t" + r(1000), Number(r(4) === 0))],
    [2, () => exec("UPDATE messages SET text = ? WHERE id = ?", ["u" + r(1000), "\uffee", "😀", "quote \" \\ \n"][r(4)]!, pick("messages"))],
    [1, () => exec("UPDATE messages SET internal = NOT internal WHERE id = ?", pick("messages"))],
    [3, () => exec("DELETE FROM messages WHERE id = ?", pick("messages"))],
    [2, () => exec("DELETE FROM messages WHERE id = (SELECT id FROM messages WHERE conversation = ? ORDER BY created DESC, id DESC LIMIT 1)", conv())],
    [2, () => exec("UPDATE messages SET conversation = ? WHERE id = ?", conv(), pick("messages"))],
    [2, () => exec("UPDATE messages SET author = ? WHERE id = ?", user(), pick("messages"))],
    [3, () => exec("UPDATE messages SET created = ? WHERE id = ?", created(), pick("messages"))],
    [2, () => exec(`UPDATE conversations SET ${toggle} WHERE id = ?`, conv())],
    [1, () => exec("UPDATE conversations SET created = ? WHERE id = ?", created(), conv())],
    [2, () => exec("UPDATE conversations SET subject = ? WHERE id = ?", ["S1", "S2", "\uffee", "😀", "é"][r(5)]!, conv())],
    [1, () => exec(`UPDATE conversations SET ${move} WHERE id = ?`, cid(3 + r(7)))],
    [1, () => exec("INSERT OR IGNORE INTO conversations (id, workspace, subject, status, customer, created, updated) VALUES (?, ?, 'New', 'open', ?, ?, '')",
      cid(8 + r(2)), [WS1, WS2][r(2)]!, user(), created())],
    [1, () => exec("DELETE FROM conversations WHERE id = ?", cid(8 + r(2)))],
    [1, () => exec("UPDATE conversations SET customer = ? WHERE id = ?", user(), conv())],
    [1, () => exec("DELETE FROM users WHERE id = ?", uid(5 + r(4)))],
    [1, () => addUser(uid(5 + r(4)), "Re")],
    [1, () => exec("UPDATE users SET name = ? WHERE id = ?", "N" + r(100), user())],
    [1, () => exec("UPDATE users SET emailVisibility = NOT emailVisibility WHERE id = ?", user())],
    [2, () => { // a parent enters, then its new child's older entries replay
      const c = conv(), m = newID("x");
      exec(`UPDATE conversations SET ${toggle} WHERE id = ?`, c);
      insert(m, c, "v1");
      exec("UPDATE messages SET text = 'v2', created = ? WHERE id = ?", created(), m);
      if (r(2)) exec("UPDATE messages SET author = ?, internal = NOT internal WHERE id = ?", user(), m);
    }],
    [1, () => { // a conversation moves in, is written to, and loses a message
      const c = cid(3 + r(7));
      exec(`UPDATE conversations SET ${move} WHERE id = ?`, c);
      insert(newID("x"), c, "w");
      exec("UPDATE messages SET conversation = ? WHERE id = (SELECT id FROM messages WHERE conversation = ? ORDER BY created DESC, id DESC LIMIT 1 OFFSET 1)", conv(), c);
    }],
    [1, () => { // inserted, moved twice, perhaps deleted
      const m = newID("x");
      insert(m, conv(), "z");
      exec("UPDATE messages SET conversation = ? WHERE id = ?", conv(), m);
      exec("UPDATE messages SET conversation = ?, created = ? WHERE id = ?", conv(), created(), m);
      if (r(2)) exec("DELETE FROM messages WHERE id = ?", m);
    }],
    [1, () => { // a user is deleted and comes back in the same batch
      const id = uid(5 + r(2));
      exec("DELETE FROM users WHERE id = ?", id);
      addUser(id, "Back " + r(9));
    }],
    [2, () => {
      const [u, role, scope] = roleToggles[r(roleToggles.length)]!;
      if (exec("DELETE FROM roles WHERE user = ? AND role = ? AND scope = ?", u, role, scope).changes === 0) grant(u, role, scope);
    }],
    [1, () => { // a connection is lost: the client resumes
      const cs = [...s.engine.conns.values()];
      const c = cs[r(cs.length)];
      if (c) c.port.close(c, true), c.port.flush();
    }],
  ];
  const total = ops.reduce((n, [w]) => n + w, 0);

  let compared = 0;
  for (let b = 0; b < batches; b++) {
    for (let n = 1 + r(10); n > 0; n--) {
      let x = r(total);
      ops.find(([w]) => (x -= w) < 0)![1]();
    }
    // The answer of a call comes with everything that was committed before it.
    await Promise.all(clients.map((c) => c.call("t.noop")));
    await until("every subscription is answered", () => subs.every(({ w }) => w.state.ready || w.state.error));
    const d = dump(s);
    for (const sub of subs) {
      let tree: any[] | null = null;
      const def = { ...queries, inbox: null as any, conversation: null as any }[sub.q] ?? (await import("../src/demo/app")).app.queries[sub.q as "inbox"];
      try {
        tree = oracle(def.run(new Ctx(uid(sub.c + 1), s.db, "roles", new Map([users, workspaces, conversations, messages].map((c) => [c.name, c as any])), { track() {} }), sub.args).node, d);
      } catch (e) {
        if (!(e instanceof AppError)) throw e;
      }
      const st = sub.w.state;
      const at = `seed ${seed}, batch ${b}, user ${sub.c + 1}, ${sub.q} ${JSON.stringify(sub.args)}`;
      if (!tree) {
        if (!st.error) throw new Error(`${at}: refused now, but the subscription lives`);
      } else if (st.error) {
        if (!sub.dead) throw new Error(`${at}: ended with ${st.error.message}, but the query is allowed`);
      } else {
        if (!Bun.deepEquals(st.data, tree)) expect({ at, data: st.data }).toEqual({ at, data: tree });
        compared++;
      }
      if (st.error) { // ask again, as the hooks do on the next mount
        sub.w.stop();
        sub.w = watch(clients[sub.c]!, sub.q, sub.args);
      }
    }
    await until("subscriptions asked again", () => subs.every(({ w }) => w.state.ready || w.state.error));
    for (const sub of subs) sub.dead = sub.w.state.error !== null;
  }
  expect(s.engine.panics).toBe(0);
  return compared;
}

const batches = Number(process.env.DIFF_BATCHES ?? 200);
for (const seed of (process.env.DIFF_SEEDS ?? "1,2,3,4").split(",").map(Number)) {
  test(`random writes, seed ${seed}`, async () => {
    expect(await run(seed, batches, seed % 2 ? 0 : 32)).toBeGreaterThan(batches * 8);
  }, 120_000);
}
