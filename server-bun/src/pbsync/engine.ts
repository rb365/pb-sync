// The sync engine: runs methods in the one write connection, and keeps every
// subscription current from the change log. Everything here runs on one thread
// and nothing waits, so a transaction or an iteration is never interleaved.
import type { AppDef } from "./app";
import { EXPIRED, REVOKED, type Accounts, type Login } from "./auth";
import type { Collection } from "./collections";
import { Conn, type ConnSub, type Frame, type Port } from "./conn";
import { lookupKey, MethodCtx, QueryCtx, type Lookup } from "./context";
import type { Db } from "./db";
import { AppError, internal } from "./errors";
import { Planner, PlanError, type Plan, type Row } from "./plan";
import { Presence, type Admission } from "./presence";
import { RoutingIndex, runFull, Subscription, type Entry } from "./subscription";
import { Timing } from "./timing";

export interface EngineOptions {
  /** > 1: run up to this many waiting calls in one transaction. */
  groupCommit: number;
  /** After every batch compare each subscription with a full run of its query. */
  verify: boolean;
  onVerifyFail: (message: string) => void;
  timing: boolean;
  poll: number; // ms: look at the log this often without a wake-up, for writes by other processes; 0: never
  grace: number; // ms: keep an unused subscription for clients that reconnect
  ring: number; // recent changes kept per subscription, for the same
  keepChanges: number; // log rows kept behind the loop when pruning
  pruneEvery: number; // ms
  sweepEvery: number; // ms: look for expired logins this often
}

export const defaults: EngineOptions = {
  groupCommit: 0, verify: false, onVerifyFail: (m) => { throw new Error("verify: " + m); }, timing: false,
  poll: 250, grace: 30_000, ring: 256, keepChanges: 10_000, pruneEvery: 30_000, sweepEvery: 15_000,
};

/** A message of an authenticated client (PLAN.md "Wire protocol"). */
export interface ClientMsg {
  t?: unknown; token?: unknown; id?: unknown; q?: unknown; m?: unknown; p?: unknown;
  args?: unknown; since?: unknown; state?: unknown;
}

interface Call { c: Conn; id: string; name: string; args: unknown }
interface Request { kind: "sub" | "unsub"; c: Conn; m: ClientMsg }
/** Goes out with the next iteration, whose snapshot has everything committed before. */
interface PendingAck { c: Conn; ack: string }

const js = JSON.stringify;
const text = (v: unknown) => (typeof v === "string" ? v : "");
const errorJson = (e: AppError) => js({ code: e.code, message: e.message });
const ackResult = (id: string, result: string) => `{"id":${js(id)},"result":${result}}`;
const ackError = (id: string, e: AppError) => `{"id":${js(id)},"error":${errorJson(e)}}`;
export const errMessage = (code: string, message: string) => js({ t: "err", code, message });

/** Most values whose last change is remembered for resume; then older clients get a reset. */
const MAX_CHANGED = 10_000;
/** Sends a socket thread may be behind: about 5 ms of its work. */
const MAX_BACKLOG = 1000;

export class Engine {
  readonly timing: Timing | null;
  readonly presence: Presence;
  panics = 0;
  /** The log position the loop has processed. */
  pos = 0;
  onPosition: ((pos: number) => void) | null = null;
  conns = new Map<number, Conn>();
  subs = new Map<string, Subscription>();
  index = new RoutingIndex();

  private opts: EngineOptions;
  private tables: Map<string, Collection>;
  private roles: string | undefined;
  private planner: Planner;
  private nextConn = 1;
  private calls: Call[] = [];
  private draining = false;
  private requests: Request[] = [];
  private acks: PendingAck[] = [];
  private scheduled = false;
  private later: Timer | null = null;
  /** Where connections come from. */
  readonly ports = new Set<Port>();
  private out: Conn[] = []; // connections with a frame in this iteration
  private iter = 0;
  private idle = new Set<Subscription>();
  private roleSeq = new Map<string, number>(); // user -> last change of its roles
  private authSeq = 0; // last change of a user record
  private floor = -1; // clients at or before this position cannot resume (after a reset of the loop)
  private timers: Timer[] = [];
  private pruning = false;
  private stopped = false;

  // tracked lookups
  private watched = new Map<string, Map<string, number>>(); // table -> field -> position since when
  private lookups = new Map<string, Set<ConnSub>>();
  private changedAt = new Map<string, number>();
  private forgot = 0;

  constructor(
    private app: AppDef,
    private write: Db,
    private read: Db,
    private accounts: Accounts,
    opts: Partial<EngineOptions> = {},
  ) {
    this.opts = { ...defaults, ...opts };
    this.timing = this.opts.timing ? new Timing() : null;
    this.tables = new Map(app.collections.map((c) => [c.name, c]));
    this.roles = app.roles?.name;
    this.planner = new Planner(this.tables);
    this.presence = new Presence(app.presence ?? {}, (c, name, args) => this.admit(c, name, args), (w, fn) => this.guard(w, fn));
  }

  start() {
    this.pos = this.lastSeq();
    const { poll, pruneEvery, sweepEvery } = this.opts;
    if (poll) this.timers.push(setInterval(() => this.runIteration(), poll));
    this.timers.push(
      setInterval(() => this.guard("prune", () => this.prune()), pruneEvery),
      setInterval(() => this.guard("sweep", () => this.sweep()), sweepEvery),
    );
  }

  stop() {
    this.stopped = true;
    this.timers.forEach(clearInterval);
    for (const c of [...this.conns.values()]) this.drop(c, false);
  }

  private lastSeq(): number {
    return this.read.rows("SELECT COALESCE(MAX(seq), 0) FROM _changes")[0]![0] as number;
  }

  // ---- crash containment: what a user function throws costs one query, call or join ----

  /** Runs fn; false when it threw, which is logged and counted. */
  guard(where: string, fn: () => void): boolean {
    try {
      fn();
      return true;
    } catch (e) {
      this.panicked(where, e);
      return false;
    }
  }

  private panicked(where: string, e: unknown) {
    this.panics++;
    console.error(`pbsync: error in ${where}:`, e);
  }

  /** What a client is told: the text of an unexpected error stays in the log. */
  private clientError(where: string, e: unknown): AppError {
    if (e instanceof AppError) return e;
    if (e instanceof PlanError) return new AppError("bad_query", e.message);
    this.panicked(where, e);
    return internal();
  }

  // ---- connections ----

  open(login: Login, port: Port, sock: unknown): Conn {
    const c = new Conn(this.nextConn++, login, port, sock);
    this.conns.set(c.id, c);
    this.ports.add(port);
    if (this.authSeq > login.pos) this.checkLogin(c, login); // the user's record may have changed since it was read
    return c;
  }

  /** The socket has closed. */
  gone(c: Conn) {
    this.guard("presence", () => this.presence.drop(c));
    if (c.closed) return;
    c.closed = true;
    this.conns.delete(c.id);
    for (const cs of c.subs.values()) this.detach(cs);
  }

  private drop(c: Conn, now: boolean) {
    if (c.closed) return;
    this.gone(c);
    c.port.close(c, now);
    c.port.flush();
  }

  /** Tells a client that its login has ended, and closes. */
  expel(c: Conn, message: string) {
    if (c.closed) return;
    c.port.send(c, errMessage("auth", message));
    this.drop(c, false);
  }

  /** A new token on an open connection. */
  renew(c: Conn, l: Login) {
    if (c.closed) return;
    if (l.user !== c.user || l.coll !== c.coll) return this.expel(c, "the token belongs to another user");
    if (this.authSeq <= l.pos || this.checkLogin(c, l)) c.login = l;
  }

  /** Compares a login with the user's record now. */
  private checkLogin(c: Conn, l: Login): boolean {
    if (this.accounts.tokenKey(l.coll, l.user) === l.key) return true;
    this.expel(c, REVOKED);
    return false;
  }

  private sweep() {
    const now = Date.now();
    for (const c of [...this.conns.values()]) if (c.login.exp && c.login.exp <= now) this.expel(c, EXPIRED);
    for (const s of this.idle) {
      if (now - s.idleSince <= this.opts.grace) continue;
      this.idle.delete(s);
      this.dropSub(s);
    }
  }

  /** Handles one message of a client, but auth. */
  message(c: Conn, m: ClientMsg) {
    if (c.closed) return;
    const id = text(m.id);
    switch (m.t) {
      case "sub":
      case "unsub":
        this.requests.push({ kind: m.t, c, m });
        this.wake();
        break;
      case "call":
        this.call({ c, id, name: text(m.m), args: m.args });
        break;
      case "pjoin":
        this.guard("presence", () => this.presence.join(c, id, text(m.p), m.args, m.state));
        c.port.flush();
        break;
      case "pset":
        this.guard("presence", () => this.presence.set(c, id, m.state));
        c.port.flush();
        break;
      case "pleave":
        this.guard("presence", () => this.presence.leave(c, id));
        break;
      default:
        c.port.send(c, errMessage("proto", "unknown message type " + js(text(m.t))));
        c.port.flush();
    }
  }

  // ---- methods ----
  //
  // On commit the same transaction has stored the result in _calls and put a
  // '_call' marker into the log. The loop sends the ack when it reads the marker,
  // in the frame that carries the transaction's effects. A call id seen before is
  // answered with the stored result. Errors are answered without the log.

  private call(j: Call) {
    const def = this.app.methods[j.name];
    if (j.id === "") return this.ack(j.c, ackError("", new AppError("bad_request", "missing call id")));
    if (!def || !Object.hasOwn(this.app.methods, j.name)) return this.ack(j.c, ackError(j.id, new AppError("not_found", "unknown method " + js(j.name))));
    try {
      j.args = def.parse(j.args); // before the write transaction
    } catch (e) {
      // It may have committed under an older version of the app, and its ack been lost.
      const error = this.clientError("the argument check of method " + j.name, e);
      this.guard("a refused call", () => {
        const stored = this.storedCall(this.read, j);
        if (typeof stored === "object") this.ack(j.c, ackResult(j.id, stored.result));
        else this.ack(j.c, ackError(j.id, error));
      });
      return;
    }
    if (this.opts.groupCommit <= 1) {
      this.runCalls([j]);
      this.wake();
      return;
    }
    // Every call that has arrived when the drain runs is waiting for it: nothing waits for a batch to fill.
    this.calls.push(j);
    if (!this.draining) {
      this.draining = true;
      setImmediate(() => this.drain());
    }
  }

  private drain() {
    const batch = this.calls.splice(0, this.opts.groupCommit);
    this.runCalls(batch);
    this.runIteration();
    this.draining = this.calls.length > 0;
    if (this.draining) setImmediate(() => this.drain());
  }

  private ack(c: Conn, ack: string) {
    this.acks.push({ c, ack });
    this.wake();
  }

  private storedCall(db: Db, j: Call): { result: string } | "none" | "conflict" {
    const row = db.rows("SELECT user, result FROM _calls WHERE id = ?", j.id)[0];
    if (!row) return "none";
    return row[0] === j.c.user ? { result: row[1] as string } : "conflict";
  }

  /**
   * Runs calls in one transaction, each in a savepoint of its own, so that one
   * that fails takes back only its own writes and no method runs twice. (Only
   * if the transaction itself breaks, for example because the disk is full, does
   * each call run again alone.)
   */
  private runCalls(batch: Call[]) {
    const db = this.write, tm = this.timing;
    const answers: PendingAck[] = [];
    try {
      db.run("BEGIN IMMEDIATE");
      for (const j of batch) {
        const a = this.runCall(j, batch.length > 1);
        if (a) answers.push(a);
      }
      const t = tm ? performance.now() : 0;
      db.run("COMMIT");
      if (tm) {
        const d = performance.now() - t;
        tm.commit += d;
        tm.commitMax = Math.max(tm.commitMax, d);
        tm.transactions++;
        tm.calls += batch.length;
      }
    } catch (e) {
      if (db.raw.inTransaction) this.guard("rollback", () => db.run("ROLLBACK"));
      if (batch.length > 1) {
        for (const j of batch) this.runCalls([j]);
        return;
      }
      const j = batch[0]!;
      answers.push({ c: j.c, ack: ackError(j.id, this.clientError("method " + j.name, e)) });
    }
    for (const a of answers) this.acks.push(a);
  }

  /** Runs one call. What it returns is to be answered by ack; null: the loop finds the marker. */
  private runCall(j: Call, savepoint: boolean): PendingAck | null {
    const db = this.write, tm = this.timing;
    const t0 = tm ? performance.now() : 0;
    const stored = this.storedCall(db, j);
    if (stored === "conflict") return { c: j.c, ack: ackError(j.id, new AppError("conflict", "call id used by another user")) };
    if (stored !== "none") return { c: j.c, ack: ackResult(j.id, stored.result) };
    if (savepoint) db.run("SAVEPOINT call");
    const ctx = new MethodCtx(j.c.user, j.id, db, this.roles, this.tables);
    let t1 = 0;
    try {
      t1 = tm ? performance.now() : 0;
      const res = this.app.methods[j.name]!.run(ctx, j.args);
      if (res instanceof Promise) {
        res.catch(() => {});
        throw new Error("a method must not be async: its transaction cannot wait");
      }
      ctx.close();
      const t2 = tm ? performance.now() : 0;
      const result = js(res) ?? "null";
      const { lastInsertRowid: seq } = db.run(
        "INSERT INTO _changes (tbl, rid, old, new) VALUES ('_call', ?, NULL, ?)", j.id, `{"conn":${j.c.id},"result":${result}}`);
      db.run("INSERT INTO _calls (id, user, result, seq, created) VALUES (?, ?, ?, ?, ?)", j.id, j.c.user, result, seq as number, Date.now());
      if (savepoint) db.run("RELEASE call");
      if (tm) {
        tm.methods += t2 - t1;
        tm.bookkeeping += t1 - t0 + performance.now() - t2;
      }
      return null;
    } catch (e) {
      ctx.close();
      if (!db.raw.inTransaction || !savepoint) throw e; // nothing left to go on with, or nothing else in it
      db.run("ROLLBACK TO call");
      db.run("RELEASE call");
      return { c: j.c, ack: ackError(j.id, this.clientError("method " + j.name, e)) };
    }
  }

  // ---- the loop ----

  /** Has an iteration run once the messages that have arrived are handled. */
  wake() {
    if (this.scheduled) return;
    this.scheduled = true;
    setImmediate(() => {
      this.scheduled = false;
      this.runIteration();
    });
  }

  private runIteration() {
    if (this.stopped) return;
    // While a socket thread has work for some milliseconds, more frames would only
    // queue up for it. One that covers more writes, a little later, is cheaper.
    for (const p of this.ports) {
      if (p.backlog() > MAX_BACKLOG) {
        this.later ??= setTimeout(() => {
          this.later = null;
          this.runIteration();
        }, 1);
        return;
      }
    }
    if (this.guard("the sync loop", () => this.iterate())) return;
    this.guard("the reset of the sync loop", () => this.resetLoop());
  }

  private frameOf(c: Conn): Frame {
    if (!c.frame) {
      c.frame = { subs: [], acks: [] };
      this.out.push(c);
    }
    return c.frame;
  }

  private readEntries(): Entry[] {
    const rows = this.read.rows("SELECT seq, tbl, rid, old, new FROM _changes WHERE seq > ? ORDER BY seq", this.pos);
    return rows.map((v) => ({
      seq: v[0] as number, table: v[1] as string, id: v[2] as string,
      old: v[3] === null ? null : (JSON.parse(v[3] as string) as Row), new: v[4] === null ? null : (JSON.parse(v[4] as string) as Row),
    }));
  }

  private iterate() {
    const tm = this.timing;
    const t0 = tm ? performance.now() : 0;
    const roleUsers = new Set<string>();
    const changed = new Map<string, string | undefined>(); // looked-up values this batch changes
    let entries: Entry[], pos: number;
    let t1 = 0, t2 = 0, t3 = 0;
    try {
      this.read.run("BEGIN");
      entries = this.readEntries(); // the first read fixes the snapshot
    } catch (e) { // nothing has changed yet: the next wake-up tries again
      if (this.read.raw.inTransaction) this.read.run("COMMIT");
      this.panicked("reading the log", e);
      return;
    }
    try {
      this.pos = pos = entries.at(-1)?.seq ?? this.pos;
      if (tm) t1 = performance.now();
      this.applyBatch(entries, pos, roleUsers, changed);
      if (tm) t2 = performance.now();

      // The queries of users whose roles changed, and those that read a value that changed, run again.
      if (roleUsers.size) {
        for (const c of [...this.conns.values()]) if (roleUsers.has(c.user)) for (const cs of [...c.subs.values()]) this.subscribe(cs.c, cs, pos, undefined, true);
      }
      for (const [k, v] of changed) {
        for (const cs of [...(this.lookups.get(k) ?? [])]) {
          if (roleUsers.has(cs.c.user) || cs.c.subs.get(cs.id) !== cs) continue;
          if (cs.lookups.some((l) => l.key === k && l.value !== v)) this.subscribe(cs.c, cs, pos, undefined, true);
        }
      }

      const requests = this.requests;
      this.requests = [];
      for (const { kind, c, m } of requests) {
        if (c.closed) continue;
        const id = text(m.id);
        if (kind === "sub") {
          this.subscribe(c, { id, query: text(m.q), args: m.args }, pos, typeof m.since === "number" ? m.since : undefined, false);
        } else {
          const cs = c.subs.get(id);
          if (cs) this.detach(cs);
        }
      }
    } finally {
      this.read.run("COMMIT");
    }
    for (const a of this.acks) if (!a.c.closed) this.frameOf(a.c).acks.push(a.ack);
    this.acks = [];
    if (tm) t3 = performance.now();
    this.onPosition?.(pos);
    this.sendFrames(pos);
    if (tm) {
      tm.iterations++;
      tm.entries += entries.length;
      tm.read += t1 - t0;
      tm.apply += t2 - t1;
      tm.requests += t3 - t2;
      tm.send += performance.now() - t3;
    }
    if (roleUsers.size || changed.size) this.presence.recheck(roleUsers, changed);
  }

  /** Applies the entries to the subscriptions each is routed to, and puts their changes into frames. */
  private applyBatch(entries: Entry[], pos: number, roleUsers: Set<string>, changed: Map<string, string | undefined>) {
    if (entries.length === 0) return;
    const iter = ++this.iter;
    const touched: Subscription[] = [];
    let authUsers: Set<string> | null = null;
    for (const e of entries) {
      if (e.table === "_call") {
        const { conn, result } = e.new as { conn: number; result: unknown };
        const c = this.conns.get(conn);
        if (c) this.frameOf(c).acks.push(ackResult(e.id, js(result)));
        continue;
      }
      if (e.table === this.roles) {
        for (const r of [e.old, e.new]) {
          if (!r || typeof r.user !== "string" || r.user === "") continue;
          roleUsers.add(r.user);
          this.roleSeq.set(r.user, e.seq);
        }
      }
      const fields = this.watched.get(e.table);
      if (fields) this.noteChanges(e, fields, changed);
      if (this.tables.get(e.table)?.auth) {
        (authUsers ??= new Set()).add(e.table + "|" + e.id);
        this.authSeq = e.seq;
      }
      for (const s of this.index.candidates(e)) {
        if (s.iter !== iter) {
          s.iter = iter;
          touched.push(s);
        }
        s.apply(e);
      }
    }
    if (authUsers) for (const c of [...this.conns.values()]) if (authUsers.has(c.coll + "|" + c.user)) this.checkLogin(c, c.login);
    if (this.opts.verify) {
      for (const s of this.subs.values()) {
        const diff = s.verify();
        if (diff) this.opts.onVerifyFail(`after seq ${pos}, query ${s.plan.key}: ${diff}`);
      }
    }
    for (const s of touched) {
      if (!s.ch) continue;
      const ch = `[${s.ch}]`;
      s.ch = "";
      s.reset = null;
      s.ring.push({ seq: pos, ch });
      if (s.ring.length > this.opts.ring) s.ringBase = s.ring.shift()!.seq;
      let id = "", part = ""; // clients of a kind use the same ids, so most parts are the same string
      for (const cs of s.users as Set<ConnSub>) {
        if (cs.id !== id || !part) {
          id = cs.id;
          part = `{"id":${js(id)},"ch":${ch}}`;
        }
        this.frameOf(cs.c).subs.push(part);
      }
    }
  }

  /** One frame per connection. Equal frames are made once. */
  private sendFrames(pos: number) {
    const out = this.out;
    if (out.length === 0) return;
    this.out = [];
    const head = `{"t":"sync","seq":${pos},"subs":[`;
    const ports = new Set<Port>();
    const groups = new Map<string, Conn[]>();
    for (const c of out) {
      const f = c.frame!;
      c.frame = null;
      if (c.closed) continue;
      ports.add(c.port);
      if (this.timing) this.timing.frames++;
      if (f.acks.length === 0 && f.subs.length === 1) {
        const part = f.subs[0]!, g = groups.get(part);
        if (g) g.push(c);
        else groups.set(part, [c]);
        continue;
      }
      c.port.send(c, `${head}${f.subs.join()}],"acks":[${f.acks.join()}]}`);
    }
    for (const [part, cs] of groups) {
      const msg = `${head}${part}],"acks":[]}`;
      if (cs.length === 1) cs[0]!.port.send(cs[0]!, msg);
      else for (const p of ports) p.sendMany(ports.size === 1 ? cs : cs.filter((c) => c.port === p), msg);
    }
    for (const p of ports) p.flush();
  }

  /**
   * After an error in an iteration any of the loop's state may be half changed.
   * Does what a restart would: closes every connection, forgets all subscriptions,
   * goes to the end of the log. Clients reconnect and load everything again;
   * calls without an ack are sent again and found in _calls.
   */
  private resetLoop() {
    const conns = [...this.conns.values()];
    this.conns.clear();
    for (const c of conns) {
      c.closed = true;
      c.frame = null;
      c.subs.clear();
      this.guard("presence", () => this.presence.drop(c));
      c.port.close(c, true);
      c.port.flush();
    }
    this.subs = new Map();
    this.index = new RoutingIndex();
    this.idle.clear();
    this.out = [];
    this.requests = [];
    this.acks = [];
    this.roleSeq.clear();
    this.lookups.clear();
    this.changedAt.clear();
    this.pos = this.floor = this.authSeq = this.forgot = this.lastSeq();
  }

  // ---- queries ----

  private ctx(user: string): QueryCtx {
    return new QueryCtx(user, this.read, this.roles, this.tables, this);
  }

  /** Runs a query function and plans its tree; throws AppErrors only. */
  private resolve(user: string, name: string, args: unknown): { plan: Plan; lookups: Lookup[] } {
    const def = this.app.queries[name];
    if (!def || !Object.hasOwn(this.app.queries, name)) throw new AppError("not_found", "unknown query " + js(name));
    try {
      const ctx = this.ctx(user);
      const q = def.run(ctx, args);
      return { plan: this.planner.plan(q.node), lookups: ctx.lookups };
    } catch (e) {
      throw this.clientError("query " + name, e);
    }
  }

  /**
   * Resolves a query for a connection and attaches it to the shared subscription
   * of the tree, which is created from this snapshot if needed. With since the
   * client gets what it missed, if that is still known, else a reset. again: after
   * a change of roles or of a looked-up value; nothing is sent if the tree is the same.
   */
  private subscribe(c: Conn, r: { id: string; query: string; args: unknown }, pos: number, since: number | undefined, again: boolean) {
    const { id, query, args } = r;
    let old = c.subs.get(id);
    try {
      const { plan, lookups } = this.resolve(c.user, query, args);
      if (again && old && old.s.plan.key === plan.key) {
        this.setLookups(old, lookups);
        return;
      }
      let s = this.subs.get(plan.key);
      if (!s) {
        s = new Subscription(plan, this.read, this.index, pos);
        this.subs.set(plan.key, s);
        s.idleSince = Date.now(); // until a user is added below
        this.idle.add(s);
      }
      if (old) this.detach(old);
      const cs: ConnSub = { c, id, query, args, s, lookups: [] };
      c.subs.set(id, cs);
      s.users.add(cs);
      this.idle.delete(s);
      this.setLookups(cs, lookups);
      old = cs;
      // Resume only if the ring covers (since, pos] and the client's data comes from the same
      // tree: neither the user's roles nor the values looked up have changed since then.
      if (since !== undefined && since > this.floor && since >= s.ringBase && since <= pos &&
          (this.roleSeq.get(c.user) ?? 0) <= since && !this.changedSince(lookups, since, pos)) {
        const missed = s.ring.filter((x) => x.seq > since).map((x) => x.ch.slice(1, -1)).join();
        this.frameOf(c).subs.push(`{"id":${js(id)},"ch":[${missed}]}`);
        return;
      }
      s.reset ??= runFull(this.read, plan).changes;
      this.frameOf(c).subs.push(`{"id":${js(id)},"reset":true,"shape":${plan.shape.json},"ch":${s.reset}}`);
    } catch (e) {
      const error = this.clientError("subscribing to " + query, e);
      if (old) this.detach(old);
      this.frameOf(c).subs.push(`{"id":${js(id)},"error":${errorJson(error)}}`);
    }
  }

  /** Ends a client subscription; a shared one that is not used any more is kept for a while. */
  private detach(cs: ConnSub) {
    if (cs.c.subs.get(cs.id) === cs) cs.c.subs.delete(cs.id);
    this.setLookups(cs, []);
    const s = cs.s;
    if (!s.users.delete(cs) || s.users.size > 0) return;
    s.idleSince = Date.now();
    this.idle.add(s);
  }

  private dropSub(s: Subscription) {
    if (this.subs.get(s.plan.key) === s) this.subs.delete(s.plan.key);
    s.drop();
  }

  private admit(c: Conn, name: string, args: unknown): Admission {
    this.read.run("BEGIN");
    try {
      const ctx = this.ctx(c.user);
      const { key, info } = this.app.presence![name]!.run(ctx, args);
      return { key, info: js(info) ?? "null", lookups: ctx.lookups };
    } catch (e) {
      throw this.clientError("presence " + name, e);
    } finally {
      this.read.run("COMMIT");
    }
  }

  // ---- tracked lookups ----

  /** QueryCtx.field has read a field: note its changes from now on. */
  track(table: string, field: string) {
    let fields = this.watched.get(table);
    if (!fields) this.watched.set(table, (fields = new Map()));
    if (!fields.has(field)) fields.set(field, this.pos);
  }

  private noteChanges(e: Entry, fields: Map<string, number>, changed: Map<string, string | undefined>) {
    for (const f of fields.keys()) {
      const a = e.old ? js(e.old[f]) : undefined, b = e.new ? js(e.new[f]) : undefined;
      if (a === b) continue;
      if (this.changedAt.size >= MAX_CHANGED) {
        this.changedAt.clear();
        this.forgot = e.seq;
      }
      const k = lookupKey(e.table, e.id, f);
      changed.set(k, b);
      this.changedAt.set(k, e.seq);
    }
  }

  private changedSince(ls: Lookup[], since: number, pos: number): boolean {
    if (since === pos) return false;
    return ls.some(({ key }) => {
      const [table, field] = key.split("|", 2) as [string, string];
      const from = this.watched.get(table)?.get(field);
      return from === undefined || since < from || since < this.forgot || since < (this.changedAt.get(key) ?? 0);
    });
  }

  private setLookups(cs: ConnSub, ls: Lookup[]) {
    for (const l of cs.lookups) {
      const set = this.lookups.get(l.key);
      if (set?.delete(cs) && set.size === 0) this.lookups.delete(l.key);
    }
    for (const l of ls) {
      const set = this.lookups.get(l.key);
      if (set) set.add(cs);
      else this.lookups.set(l.key, new Set([cs]));
    }
    cs.lookups = ls;
  }

  // ---- housekeeping ----

  /** Deletes old log entries and calls in small steps, because everything else waits meanwhile. */
  private prune() {
    if (this.pruning) return;
    this.pruning = true;
    const upTo = this.pos - this.opts.keepChanges, before = Date.now() - 24 * 3600_000;
    const step = () => {
      let more = false;
      if (!this.stopped) {
        this.guard("prune", () => {
          const a = upTo > 0 ? this.write.run("DELETE FROM _changes WHERE seq IN (SELECT seq FROM _changes WHERE seq <= ? ORDER BY seq LIMIT 500)", upTo).changes : 0;
          const b = this.write.run("DELETE FROM _calls WHERE id IN (SELECT id FROM _calls WHERE created < ? LIMIT 500)", before).changes;
          more = a > 0 || b > 0;
        });
      }
      if (more) setTimeout(step, 5);
      else this.pruning = false;
    };
    step();
  }
}
