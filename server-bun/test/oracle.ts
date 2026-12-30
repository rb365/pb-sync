// Evaluates queries the obvious way, to compare what clients hold with.
import { conversations, messages, users, workspaces } from "../src/demo/app";
import { AppError, type AppDef } from "../src/pbsync";
import { QueryCtx } from "../src/pbsync/context";
import type { Node } from "../src/pbsync/query";
import { cmpText } from "../src/pbsync/subscription";
import { uid, type TestServer } from "./helpers";

export type Tables = Record<string, Record<string, any>[]>;

export function dump(s: TestServer): Tables {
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

const tables = new Map([users, workspaces, conversations, messages].map((c) => [c.name, c as any]));

/** What a user's subscription must hold now; null: the query refuses. */
export function expected(s: TestServer, queries: AppDef["queries"], d: Tables, user: number, query: string, args: unknown): any[] | null {
  try {
    return oracle(queries[query]!.run(new QueryCtx(uid(user), s.db, "roles", tables, { track() {} }), args).node, d);
  } catch (e) {
    if (!(e instanceof AppError)) throw e;
    return null;
  }
}
