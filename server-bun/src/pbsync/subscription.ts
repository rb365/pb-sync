// A shared server-side subscription: the ids, links and hashes of the rows a
// query tree holds now, kept current from the change log. Row contents are never kept.
//
// Reads made while an entry is applied (children of an entering row, a one()
// target, a window refill) see the snapshot at the end of the batch, not the
// state at that entry. That is safe because every later entry of the batch is
// replayed after them, the last entry for each row restores its end state, and
// the whole batch is sent as one frame. So a row can already be held when an
// entry wants it to enter; then it is left alone, and a later entry settles it.
import type { Db } from "./db";
import { str, type Level, type Plan, type Route, type Row } from "./plan";

export interface Entry {
  seq: number;
  table: string;
  id: string;
  old: Row | null;
  new: Row | null;
}

type SortKey = null | number | string;

interface Held {
  hash: number;
  parent: string;
  out: string[]; // targets of the level's one() children
  sort: SortKey;
}

export interface LevelState {
  rows: Map<string, Held>;
  /** root, many: parent id ("" for root) -> child ids in order. */
  kids: Map<string, string[]>;
  /** one: target id -> number of held rows linking to it. The target itself may be absent. */
  refs: Map<string, number>;
}

const none = new Map<never, never>() as Map<any, any>; // for the map a level's kind does not use
const newState = (l: Level): LevelState => ({
  rows: new Map(),
  kids: l.kind === "one" ? none : new Map(),
  refs: l.kind === "one" ? new Map() : none,
});

const NO_LINKS: string[] = [];
const hash = (s: string) => Number(Bun.hash(s)); // 53 of 64 bits

const links = (l: Level, r: Row): string[] => (l.ones.length ? l.ones.map((c) => str(r, c.via)) : NO_LINKS);

const sortKey = (l: Level, r: Row): SortKey => {
  if (!l.order) return null;
  const v = r[l.order];
  return typeof v === "boolean" ? Number(v) : ((v ?? null) as SortKey);
};

/** By code point, which is SQLite's order of UTF-8 text; JavaScript's own order is by UTF-16 unit. */
export function cmpText(a: string, b: string): number {
  if (a === b) return 0;
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    let x = a.charCodeAt(i), y = b.charCodeAt(i);
    if (x === y) continue;
    // surrogates stand for code points above every other unit
    if (x >= 0xd800 && y >= 0xd800) {
      x += x >= 0xe000 ? -0x800 : 0x2000;
      y += y >= 0xe000 ? -0x800 : 0x2000;
    }
    return x - y;
  }
  return a.length - b.length;
}

const cls = (k: SortKey) => (k === null ? 0 : typeof k === "number" ? 1 : 2);

/** Whether (ka, a) comes before (kb, b) at this level: null < numbers < text, then the id. */
function before(l: Level, ka: SortKey, a: string, kb: SortKey, b: string): boolean {
  let c = cls(ka) - cls(kb);
  if (c === 0 && ka !== kb) c = typeof ka === "number" ? ka - (kb as number) : cmpText(ka as string, kb as string);
  if (c === 0) c = cmpText(a, b);
  return l.desc ? c > 0 : c < 0;
}

// ---- reads ----

export interface QRow { id: string; parent: string; r: Row }

function read(db: Db, l: Level, sql: string, args: (string | number | boolean)[]): QRow[] {
  const rows = db.rows(sql, ...args);
  const out: QRow[] = new Array(rows.length);
  for (let i = 0; i < rows.length; i++) {
    const v = rows[i]!;
    out[i] = { id: v[0] as string, parent: v[1] as string, r: l.row(v) };
  }
  return out;
}

/** The members of the root, or of a many() level under the given parents. */
function readLevel(db: Db, p: Plan, l: Level, parents: string[]): QRow[] {
  const vs = p.values[l.idx]!;
  if (l.kind === "root") return read(db, l, l.sqlRoot, vs);
  if (parents.length === 0) return [];
  if (parents.length === 1) return read(db, l, l.sqlParent, [parents[0]!, ...vs]);
  return read(db, l, l.sqlParents, [JSON.stringify(parents), ...vs]);
}

/** The rows of a one() level with the given ids that match its conditions. */
function readByIds(db: Db, p: Plan, l: Level, ids: string[]): QRow[] {
  const vs = p.values[l.idx]!;
  if (ids.length === 0) return [];
  if (ids.length === 1) return read(db, l, l.sqlById, [ids[0]!, ...vs]);
  return read(db, l, l.sqlByIds, [JSON.stringify(ids), ...vs]);
}

/** A complete result: the state to hold and the changes that send it. */
export interface Full { state: LevelState[]; changes: string }

export function runFull(db: Db, p: Plan): Full {
  const state: LevelState[] = [];
  const order: string[][] = [];
  let ch = "";
  for (const l of p.shape.levels) {
    const st = newState(l);
    let rows: QRow[];
    if (l.kind === "one") {
      countRefs(l, state, st);
      rows = readByIds(db, p, l, [...st.refs.keys()]);
    } else {
      rows = readLevel(db, p, l, l.parent ? order[l.parent.idx]! : []);
    }
    const ids: string[] = [];
    for (const { id, parent, r } of rows) {
      const json = l.project(r);
      st.rows.set(id, { hash: hash(json), parent, out: links(l, r), sort: sortKey(l, r) });
      ids.push(id);
      ch += (ch ? "," : "") + added(l, id, parent, json);
      if (l.kind !== "one") {
        const ks = st.kids.get(parent);
        if (ks) ks.push(id);
        else st.kids.set(parent, [id]);
      }
    }
    for (const ks of st.kids.values()) {
      ks.sort((a, b) => (before(l, st.rows.get(a)!.sort, a, st.rows.get(b)!.sort, b) ? -1 : 1));
    }
    state.push(st);
    order.push(ids);
  }
  return { state, changes: `[${ch}]` };
}

/** The changes a and then b; both, and the result, are JSON arrays. */
export const joinChanges = (a: string, b: string) => (a === "[]" ? b : b === "[]" ? a : a.slice(0, -1) + "," + b.slice(1));

// A state as a string, for another thread. Per level: the parents with their
// numbers of children, then for all rows in that order: ids, hashes, sort keys and
// the targets of the one() children. What follows from them is not sent.
type PackedLevel = [parents: (string | number)[], ids: string[], hashes: number[], sort: SortKey[], out: string[]];

export function packState(p: Plan, state: LevelState[]): string {
  return JSON.stringify(p.shape.levels.map((l): PackedLevel => {
    const st = state[l.idx]!;
    const parents: (string | number)[] = [], hashes: number[] = [], sort: SortKey[] = [], out: string[] = [];
    let ids: string[];
    if (l.kind === "one") {
      ids = [...st.rows.keys()];
    } else {
      ids = [];
      for (const [parent, ks] of st.kids) {
        parents.push(parent, ks.length);
        for (const k of ks) ids.push(k);
      }
    }
    for (const id of ids) {
      const h = st.rows.get(id)!;
      hashes.push(h.hash);
      if (l.order) sort.push(h.sort);
      for (const t of h.out) out.push(t);
    }
    return [parents, ids, hashes, sort, out];
  }));
}

export function unpackState(p: Plan, packed: string): LevelState[] {
  const levels = JSON.parse(packed) as PackedLevel[];
  const state: LevelState[] = [];
  for (const l of p.shape.levels) {
    const st = newState(l), [parents, ids, hashes, sort, out] = levels[l.idx]!, n = l.ones.length;
    const row = (i: number, parent: string) =>
      st.rows.set(ids[i]!, { hash: hashes[i]!, parent, out: n ? out.slice(i * n, i * n + n) : NO_LINKS, sort: l.order ? sort[i]! : null });
    if (l.kind === "one") {
      countRefs(l, state, st);
      for (let i = 0; i < ids.length; i++) row(i, "");
    } else {
      let i = 0;
      for (let k = 0; k < parents.length; k += 2) {
        const parent = parents[k] as string, end = i + (parents[k + 1] as number);
        st.kids.set(parent, ids.slice(i, end));
        for (; i < end; i++) row(i, parent);
      }
    }
    state.push(st);
  }
  return state;
}

/** Counts the links of the parent level's rows to a one() level. */
function countRefs(l: Level, state: LevelState[], st: LevelState) {
  for (const h of state[l.parent!.idx]!.rows.values()) {
    const t = h.out[l.slot]!;
    if (t !== "") st.refs.set(t, (st.refs.get(t) ?? 0) + 1);
  }
}

// ---- changes as clients get them ----

const added = (l: Level, id: string, parent: string, row: string) => `["a",${l.idx},${JSON.stringify(id)},${JSON.stringify(parent)},${row}]`;
const changed = (l: Level, id: string, row: string) => `["c",${l.idx},${JSON.stringify(id)},${row}]`;
const deleted = (l: Level, id: string) => `["d",${l.idx},${JSON.stringify(id)}]`;

// ---- the routing index ----

/**
 * Which subscriptions a log entry can affect. A subscription is found through
 *  - its root: the value of one "=" condition on a text field, or the whole table;
 *  - every held row that is a parent of a many() level: (table, via, parent id);
 *  - every target of a one() level: (table, target id).
 * An entry is looked up with the values of its old and its new row. That a
 * subscription which is not found can be skipped is argued in server/sync/index.go.
 */
export class RoutingIndex {
  /**
   * Key -> the subscriptions that need it, with how often: two levels of one can
   * need the same key. Most keys have one user, which is then stored without a map.
   */
  private subs = new Map<string, Subscription | Map<Subscription, number>>();
  /** table -> prefix -> a route in use, with the number of (key, subscription) pairs that use it. */
  private routes = new Map<string, Map<string, { route: Route; keys: number }>>();
  private stamp = 0;

  add(s: Subscription, route: Route, id: string) {
    const key = route.prefix + id;
    const users = this.subs.get(key);
    if (!users) this.subs.set(key, s);
    else if (users instanceof Subscription) this.subs.set(key, new Map(users === s ? [[s, 2]] : [[users, 1], [s, 1]]));
    else users.set(s, (users.get(s) ?? 0) + 1);
    let routes = this.routes.get(route.table);
    if (!routes) this.routes.set(route.table, (routes = new Map()));
    const r = routes.get(route.prefix);
    if (r) r.keys++;
    else routes.set(route.prefix, { route, keys: 1 });
  }

  remove(s: Subscription, route: Route, id: string) {
    const key = route.prefix + id;
    const users = this.subs.get(key);
    if (users === s) {
      this.subs.delete(key);
    } else if (users instanceof Map && users.has(s)) {
      const n = users.get(s)! - 1;
      if (n > 0) users.set(s, n);
      else users.delete(s);
      if (users.size === 0) this.subs.delete(key);
    } else {
      throw new Error("routing key " + key + " is not held");
    }
    const routes = this.routes.get(route.table)!;
    const r = routes.get(route.prefix)!;
    if (--r.keys === 0) routes.delete(route.prefix);
  }

  /** How many keys are held (tests: 0 when no subscription is left). */
  get size() {
    return this.subs.size;
  }

  count(s: Subscription, key: string): number {
    const users = this.subs.get(key);
    return users === s ? 1 : users instanceof Map ? users.get(s) ?? 0 : 0;
  }

  candidates(e: Entry): Subscription[] {
    const out: Subscription[] = [];
    const routes = this.routes.get(e.table);
    if (!routes) return out;
    const stamp = ++this.stamp;
    const look = (key: string) => {
      const users = this.subs.get(key);
      if (!users) return;
      if (users instanceof Subscription) {
        if (users.stamp !== stamp) {
          users.stamp = stamp;
          out.push(users);
        }
        return;
      }
      for (const s of users.keys()) {
        if (s.stamp === stamp) continue;
        s.stamp = stamp;
        out.push(s);
      }
    };
    for (const { route: { prefix, kind, field } } of routes.values()) {
      if (kind === "all") look(prefix);
      else if (kind === "one") look(prefix + e.id);
      else {
        const a = e.old && str(e.old, field), b = e.new && str(e.new, field);
        if (a !== null) look(prefix + a);
        if (b !== null && b !== a) look(prefix + b);
      }
    }
    return out;
  }
}

// ---- incremental maintenance ----

export class Subscription {
  state: LevelState[];
  ch = ""; // changes of the current iteration, comma separated
  iter = 0; // the last iteration that touched it
  stamp = 0;
  /** Recent changes for clients that reconnect, oldest first; every change after ringBase is there. */
  ring: { seq: number; ch: string }[] = [];
  ringBase: number;
  /** The changes that send the whole state; null when it has changed since. */
  reset: string | null;
  /** Clients are waiting for reset: it is to be extended by the next changes, not dropped. */
  keepReset = false;
  idleSince = 0;
  /** The client subscriptions that share this one. */
  readonly users = new Set<object>();

  constructor(readonly plan: Plan, private db: Db, private index: RoutingIndex, pos: number, full: Full = runFull(db, plan)) {
    this.state = full.state;
    this.reset = full.changes;
    this.ringBase = pos;
    for (const { route, id } of this.keys()) index.add(this, route, id);
  }

  /**
   * Makes a subscription for position pos from what was read at an older one and
   * the entries in between, which are one batch for it. It is added to the index
   * only when that is done, so that an error in it leaves nothing behind.
   */
  static caughtUp(plan: Plan, db: Db, index: RoutingIndex, pos: number, full: Full, entries: Entry[]): Subscription {
    if (entries.length === 0) return new Subscription(plan, db, index, pos, full);
    const s = new Subscription(plan, db, new RoutingIndex(), pos, full);
    for (const e of entries) s.apply(e);
    s.reset = joinChanges(full.changes, `[${s.ch}]`);
    s.ch = "";
    s.index = index;
    for (const { route, id } of s.keys()) index.add(s, route, id);
    return s;
  }

  /** The routing keys the state needs. */
  private *keys() {
    yield { route: this.plan.shape.rootRoute, id: this.plan.rootId() };
    for (const l of this.plan.shape.levels) {
      const st = this.state[l.idx]!;
      for (const c of l.manys) for (const id of st.rows.keys()) yield { route: c.route, id };
      if (l.kind === "one") for (const id of st.refs.keys()) yield { route: l.route, id };
    }
  }

  drop() {
    for (const { route, id } of this.keys()) this.index.remove(this, route, id);
  }

  private emit(c: string) {
    this.ch += this.ch ? "," + c : c;
  }

  apply(e: Entry) {
    for (const l of this.plan.shape.levels) {
      if (l.table.name !== e.table) continue;
      if (l.kind === "one") this.applyOne(l, e.id, e.new);
      else this.applyList(l, e.id, e.new);
    }
  }

  private parentHeld(l: Level, p: string) {
    return l.parent === null || this.state[l.parent.idx]!.rows.has(p);
  }

  /** The window holds `limit` rows, so rows beyond it may exist. */
  private windowFull(l: Level, p: string) {
    return l.limit > 0 && (this.state[l.idx]!.kids.get(p)?.length ?? 0) >= l.limit;
  }

  private applyList(l: Level, id: string, nw: Row | null) {
    const h = this.state[l.idx]!.rows.get(id);
    let par = "", qual = false;
    if (nw) {
      if (l.kind === "many") par = str(nw, l.via);
      qual = l.matches(nw, this.plan.values[l.idx]!) && this.parentHeld(l, par);
    }
    if (!h) {
      if (qual) this.tryEnter(l, id, par, nw!);
    } else if (!qual || par !== h.parent) { // leave; another parent: leave and enter
      const old = h.parent, wasFull = this.windowFull(l, old);
      this.leave(l, id);
      if (wasFull) this.refill(l, old);
      if (qual) this.tryEnter(l, id, par, nw!);
    } else {
      this.update(l, id, h, nw!, true);
    }
  }

  private applyOne(l: Level, id: string, nw: Row | null) {
    const st = this.state[l.idx]!;
    if (!st.refs.has(id)) return;
    const h = st.rows.get(id);
    const qual = nw !== null && l.matches(nw, this.plan.values[l.idx]!);
    if (!h) {
      if (qual) this.enter(l, id, "", nw);
    } else if (!qual) {
      this.leave(l, id); // the references stay: the target re-enters if it comes back
    } else {
      this.update(l, id, h, nw, true);
    }
  }

  private tryEnter(l: Level, id: string, par: string, r: Row) {
    const st = this.state[l.idx]!;
    if (st.rows.has(id)) return;
    if (this.windowFull(l, par)) {
      const last = st.kids.get(par)!.at(-1)!;
      if (!before(l, sortKey(l, r), id, st.rows.get(last)!.sort, last)) return;
      this.leave(l, last);
    }
    this.enter(l, id, par, r);
  }

  private enter(l: Level, id: string, par: string, r: Row) {
    const st = this.state[l.idx]!;
    if (st.rows.has(id)) return; // from a snapshot read; a later entry settles it
    const json = l.project(r);
    const h: Held = { hash: hash(json), parent: par, out: links(l, r), sort: sortKey(l, r) };
    st.rows.set(id, h);
    if (l.kind !== "one") this.insertKid(l, par, id, h);
    this.emit(added(l, id, par, json));
    for (const c of l.manys) this.index.add(this, c.route, id);
    for (const c of l.ones) this.acquire(c, h.out[c.slot]!);
    for (const c of l.manys) {
      for (const q of readLevel(this.db, this.plan, c, [id])) this.enter(c, q.id, id, q.r);
    }
  }

  private leave(l: Level, id: string) {
    const st = this.state[l.idx]!;
    const h = st.rows.get(id);
    if (!h) return;
    for (const c of l.manys) {
      for (const k of [...(this.state[c.idx]!.kids.get(id) ?? [])]) this.leave(c, k);
      this.index.remove(this, c.route, id);
    }
    for (const c of l.ones) this.release(c, h.out[c.slot]!);
    if (l.kind !== "one") this.removeKid(l, h.parent, id);
    st.rows.delete(id);
    this.emit(deleted(l, id));
  }

  private acquire(c: Level, t: string) {
    if (t === "") return;
    const st = this.state[c.idx]!;
    const n = (st.refs.get(t) ?? 0) + 1;
    st.refs.set(t, n);
    if (n > 1) return;
    this.index.add(this, c.route, t);
    if (st.rows.has(t)) return;
    for (const q of readByIds(this.db, this.plan, c, [t])) this.enter(c, q.id, "", q.r);
  }

  private release(c: Level, t: string) {
    if (t === "") return;
    const st = this.state[c.idx]!;
    const n = st.refs.get(t)! - 1;
    if (n > 0) {
      st.refs.set(t, n);
      return;
    }
    st.refs.delete(t);
    this.index.remove(this, c.route, t);
    this.leave(c, t);
  }

  /** New contents for a held row that stays under its parent. window: rows outside may take its place. */
  private update(l: Level, id: string, h: Held, r: Row, window: boolean) {
    const json = l.project(r), hs = hash(json);
    if (hs !== h.hash) {
      h.hash = hs;
      this.emit(changed(l, id, json));
    }
    for (const c of l.ones) {
      const t = str(r, c.via), old = h.out[c.slot]!;
      if (t === old) continue;
      h.out[c.slot] = t;
      this.acquire(c, t);
      this.release(c, old);
    }
    const k = sortKey(l, r);
    if (l.kind !== "one" && k !== h.sort) {
      const wasFull = this.windowFull(l, h.parent);
      this.removeKid(l, h.parent, id);
      h.sort = k;
      this.insertKid(l, h.parent, id, h);
      if (wasFull && window) this.refill(l, h.parent);
    }
  }

  /** Reads one parent's window again and reconciles it with the held rows. */
  private refill(l: Level, p: string) {
    if (!this.parentHeld(l, p)) return;
    const rows = readLevel(this.db, this.plan, l, [p]);
    const st = this.state[l.idx]!;
    const ids = new Set(rows.map((q) => q.id));
    for (const k of [...(st.kids.get(p) ?? [])]) if (!ids.has(k)) this.leave(l, k);
    for (const q of rows) {
      const h = st.rows.get(q.id);
      if (!h) this.enter(l, q.id, p, q.r);
      else if (h.parent === p) this.update(l, q.id, h, q.r, false);
      // held under another parent: a later entry moves it
    }
  }

  private insertKid(l: Level, parent: string, id: string, h: Held) {
    const st = this.state[l.idx]!;
    const ks = st.kids.get(parent);
    if (!ks) {
      st.kids.set(parent, [id]);
      return;
    }
    let lo = 0, hi = ks.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1, k = ks[mid]!;
      if (before(l, h.sort, id, st.rows.get(k)!.sort, k)) hi = mid;
      else lo = mid + 1;
    }
    ks.splice(lo, 0, id);
  }

  private removeKid(l: Level, parent: string, id: string) {
    const kids = this.state[l.idx]!.kids, ks = kids.get(parent);
    const i = ks ? ks.indexOf(id) : -1;
    if (i < 0) return;
    if (ks!.length === 1) kids.delete(parent);
    else ks!.splice(i, 1);
  }

  /** Compares the state with a full run (--verify); "" when they agree. */
  verify(): string {
    const want = runFull(this.db, this.plan).state;
    for (const l of this.plan.shape.levels) {
      const g = this.state[l.idx]!, w = want[l.idx]!;
      const plain = (st: LevelState) => ({
        rows: Object.fromEntries([...st.rows].sort(([a], [b]) => (a < b ? -1 : 1))),
        kids: Object.fromEntries([...st.kids].sort(([a], [b]) => (a < b ? -1 : 1))),
        refs: Object.fromEntries([...st.refs].sort(([a], [b]) => (a < b ? -1 : 1))),
      });
      if (!Bun.deepEquals(plain(g), plain(w))) return `level ${l.name}: holds ${JSON.stringify(plain(g))}, the query has ${JSON.stringify(plain(w))}`;
    }
    const keys = new Map<string, number>();
    for (const { route: { prefix }, id } of this.keys()) keys.set(prefix + id, (keys.get(prefix + id) ?? 0) + 1);
    for (const [key, n] of keys) if (this.index.count(this, key) !== n) return `routing key ${key}: ${this.index.count(this, key)} instead of ${n}`;
    return "";
  }
}
