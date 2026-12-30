// The bench app (--bench-app): what generic apps do and the help desk does not.
// An ordered list with large texts, bulk writes, and methods and a query that
// take a long time, for the scenarios of bench/real*.go. Its twin for Go is
// server/benchapp.go; the two must behave the same.
import {
  action, collection, dateString, defineApp, f, forbidden, from, method, notFound, openDatabase, query, t, AppError,
  type MethodCtx, type QueryCtx,
} from "../pbsync";
import { app, workspaces } from "./app";

const BIG_WORKSPACE = "wsbig0000000001";
const MAX_NOTE = 2 << 20; // characters; a message may have 1 MiB
const MAX_BULK = 50_000;
const MAX_SLOW_MS = 60_000;

export const items = collection("items", {
  workspace: f.relation(workspaces),
  text: f.text(),
  done: f.bool(),
  pos: f.number(),
  note: f.text({ max: MAX_NOTE }),
  created: f.autodate({ onCreate: true }),
  updated: f.autodate({ onCreate: true, onUpdate: true }),
}, { indexes: { idx_items_workspace_pos: ["workspace", "pos"] } });

function inRange(name: string, v: number, min: number, max: number) {
  if (v < min || v > max) throw new AppError("bad_args", `argument "${name}" must be from ${min} to ${max}`);
}

/** Wall time, which is CPU time here: nothing else runs on this thread meanwhile. */
function burn(ms: number) {
  for (const end = performance.now() + ms; performance.now() < end; );
}

function list(ctx: QueryCtx, workspace: string, limit = 0) {
  if (!ctx.hasRole(workspace, "agent", "admin")) throw forbidden("not an agent of this workspace");
  return from(items).where("workspace", workspace).fields("text", "done", "pos", "note", "created", "updated").order("pos").limit(limit);
}

const itemsList = query({ workspace: t.string(), limit: t.optional(t.integer()) }, (ctx, a) => {
  if (a.limit !== undefined && a.limit < 1) throw new AppError("bad_args", 'argument "limit" must be at least 1');
  return list(ctx, a.workspace, a.limit);
});

const slowList = query({ workspace: t.string(), ms: t.integer() }, (ctx, a) => {
  inRange("ms", a.ms, 0, MAX_SLOW_MS);
  burn(a.ms);
  return list(ctx, a.workspace);
});

function mayWrite(ctx: MethodCtx, workspace: string) {
  if (!ctx.hasRole(workspace, "agent", "admin")) throw forbidden("not an agent of this workspace");
}

function writableItem(ctx: MethodCtx, id: string) {
  const item = ctx.get(items, id);
  if (!item) throw notFound("item");
  mayWrite(ctx, item.workspace);
}

const lastPos = (ctx: MethodCtx, workspace: string) =>
  ctx.sql<{ pos: number }>("SELECT COALESCE(MAX(pos), 0) AS pos FROM items WHERE workspace = ?", workspace)[0]!.pos;

const add = method({ workspace: t.string(), text: t.string() }, (ctx, a) => {
  mayWrite(ctx, a.workspace);
  return { id: ctx.insert(items, { workspace: a.workspace, text: a.text, pos: lastPos(ctx, a.workspace) + 1 }) };
});

const update = method({
  id: t.string(), text: t.optional(t.string()), done: t.optional(t.boolean()), pos: t.optional(t.number()), note: t.optional(t.string()),
}, (ctx, { id, ...values }) => {
  writableItem(ctx, id);
  ctx.update(items, id, Object.fromEntries(Object.entries(values).filter(([, v]) => v !== undefined)));
  return { id };
});

const remove = method({ id: t.string() }, (ctx, a) => {
  writableItem(ctx, a.id);
  ctx.delete(items, a.id);
  return { id: a.id };
});

const bulkAdd = method({ workspace: t.string(), n: t.integer() }, (ctx, a) => {
  inRange("n", a.n, 1, MAX_BULK);
  mayWrite(ctx, a.workspace);
  const pos = lastPos(ctx, a.workspace);
  for (let i = 1; i <= a.n; i++) ctx.insert(items, { workspace: a.workspace, text: `Bulk item ${i}`, pos: pos + i });
  return { count: a.n };
});

/** The slow methods end with one small write, to an item of no workspace. */
const slow = (text: string, wait: (ms: number) => void) => method({ ms: t.integer() }, (ctx, a) => {
  inRange("ms", a.ms, 0, MAX_SLOW_MS);
  wait(a.ms);
  return { id: ctx.insert(items, { text, pos: 0 }) };
});

/** Waits like bench.sleep, but as an action: outside the transaction. */
const sleepAction = action({ ms: t.integer() }, async (ctx, a) => {
  inRange("ms", a.ms, 0, MAX_SLOW_MS);
  await Bun.sleep(a.ms);
  return ctx.call<{ id: string }>("bench.sleep", { ms: 0 });
});

export const benchApp = defineApp({
  ...app,
  collections: [...app.collections, items],
  queries: { ...app.queries, "items.list": itemsList, "bench.slowList": slowList },
  methods: {
    ...app.methods, "items.add": add, "items.update": update, "items.remove": remove, "items.bulkAdd": bulkAdd,
    "bench.burn": slow("burn", burn), "bench.sleep": slow("sleep", (ms) => Bun.sleepSync(ms)),
  },
  actions: { "bench.sleepAction": sleepAction },
});

/** After seed(): the items of the first workspace, and a workspace with many items in which every agent has the role agent. */
export function seedBench(dir: string, count: number, bigCount: number) {
  const db = openDatabase(benchApp, dir);
  const now = dateString();
  db.raw.transaction(() => {
    db.run("DELETE FROM items");
    db.run("INSERT INTO workspaces (id, name) VALUES (?, 'Big workspace')", BIG_WORKSPACE);
    db.run("INSERT INTO roles (id, user, role, scope) SELECT 'b' || substr(id, 2), id, 'agent', ? FROM users", BIG_WORKSPACE);
    let k = 0;
    for (const [ws, n] of [["ws0000000000001", count], [BIG_WORKSPACE, bigCount]] as const) {
      for (let i = 1; i <= n; i++) {
        db.run("INSERT INTO items (id, workspace, text, done, pos, note, created, updated) VALUES (?, ?, ?, 0, ?, '', ?, ?)",
          "i" + String(++k).padStart(14, "0"), ws, `Item ${i}`, i, now, now);
      }
    }
  }).immediate();
  db.run("ANALYZE");
  db.close();
  console.log(`bench app: ${count} items, and ${bigCount} in ${BIG_WORKSPACE}`);
}
