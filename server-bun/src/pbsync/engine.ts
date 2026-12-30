// The sync engine: has methods run in the one write connection, and keeps every
// subscription current from the change log. Everything here runs on one thread
// and nothing waits, so a transaction or an iteration is never interleaved.
// Two things can be done elsewhere: query functions and first loads (readers.ts),
// and the calls with their transactions (writer.ts).
import { Actions } from "./actions";
import type { AppDef } from "./app";
import { EXPIRED, REVOKED, type Accounts, type Login } from "./auth";
import type { Collection } from "./collections";
import { Caller, storedCall, type Answer, type Call } from "./calls";
import { Conn, type ConnSub, type Frame, type Pending, type Port } from "./conn";
import { lookUp, lookupKey, QueryCtx, type Lookup } from "./context";
import type { Db } from "./db";
import { AppError, internal } from "./errors";
import { Planner, PlanError, type Plan, type Row } from "./plan";
import { Presence, type Admission } from "./presence";
import { unpackNode } from "./query";
import type { JobReply, Readers, Resolved } from "./readers";
import { joinChanges, RoutingIndex, runFull, Subscription, unpackState, type Entry } from "./subscription";
import { Timing } from "./timing";
import type { Writer } from "./writer";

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

interface Request { kind: "sub" | "unsub"; c: Conn; m: ClientMsg }
/** Goes out with the next iteration, whose snapshot has everything committed before. */
interface PendingAck { c: Conn; ack: string }
/** A tree that a reader is reading, and who waits for it. from: the loop's position when it was asked. */
interface Load { plan: Plan; from: number; waiting: Pending[] }

const js = JSON.stringify;
const text = (v: unknown) => (typeof v === "string" ? v : "");
const errorJson = (e: { code: string; message: string }) => js({ code: e.code, message: e.message });
const ackResult = (id: string, result: string) => `{"id":${js(id)},"result":${result}}`;
const ackError = (id: string, e: { code: string; message: string }) => `{"id":${js(id)},"error":${errorJson(e)}}`;
export const errMessage = (code: string, message: string) => js({ t: "err", code, message });

/** Most values whose last change is remembered for resume; then older clients get a reset. */
const MAX_CHANGED = 10_000;
/** Sends a socket thread may be behind: about 5 ms of its work. */
const MAX_BACKLOG = 1000;
/** With readers: characters of first data sent in one iteration; the rest waits for the next, so that others get their turn. */
const FIRST_DATA = 2 << 20;
/** Data up to this size does not wait for its turn behind larger data. */
const SMALL = 64 << 10;
/** How often a query function runs again on a reader because something it depends on has changed meanwhile; then it runs here. */
const MAX_TRIES = 3;

export class Engine {
  readonly timing: Timing | null;
  readonly presence: Presence;
  panics = 0;
  /** Trees from readers that had to be brought forward with entries of the log. */
  bridged = 0;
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
  private caller: Caller | null;
  private actions: Actions;
  // what readers are at, and what they have done since the last iteration
  private loads = new Map<string, Load>(); // by Plan.key
  private resolved: { p: Pending; r: JobReply | null }[] = [];
  private loaded: { key: string; l: Load; r: JobReply | null }[] = [];
  private kept: Subscription[] = []; // with keepReset
  private ready: Pending[] = []; // have a plan, and get their data as soon as it is there

  // tracked lookups
  private watched = new Map<string, Map<string, number>>(); // table -> field -> position since when
  private lookups = new Map<string, Set<ConnSub>>();
  private changedAt = new Map<string, number>();
  private forgot = 0;

  constructor(
    private app: AppDef,
    /** null: a writer thread has it. */
    write: Db | null,
    private read: Db,
    private accounts: Accounts,
    opts: Partial<EngineOptions> = {},
    private readers: Readers | null = null,
    private writer: Writer | null = null,
  ) {
    this.opts = { ...defaults, ...opts };
    this.timing = this.opts.timing ? new Timing() : null;
    this.tables = new Map(app.collections.map((c) => [c.name, c]));
    this.roles = app.roles?.name;
    this.planner = new Planner(this.tables);
    this.presence = new Presence(app.presence ?? {}, (c, name, args) => this.admit(c, name, args), (w, fn) => this.guard(w, fn));
    this.caller = write && new Caller(app, write, this.timing, (where, e) => this.panicked(where, e));
    this.actions = new Actions(app.actions ?? {}, app.methods, (j) => this.runCall(j), (id, user) => storedCall(this.read, id, user), (conn, id, result) =>
      this.answer(typeof result === "string" ? { conn, id, result } : { conn, id, error: result }), (where, e) => this.clientError(where, e));
    if (writer) {
      writer.onReport = (r) => {
        this.panics += r.panics;
        if (r.timing) Object.assign(this.timing!, r.timing);
        for (const a of r.answers) this.answer(a);
        this.wake();
      };
      writer.onKiller = (j) => {
        this.guard("the answer to a call that ended the writer", () => {
          const stored = storedCall(this.read, j.id, j.user); // it may have ended after the commit
          this.answer(typeof stored === "object" ? { conn: j.conn, id: j.id, result: stored.result } : { conn: j.conn, id: j.id, error: internal() });
        });
      };
    }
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
    this.actions.stop();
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

  /** Handles one message of a client, but auth. raw: the same, as it came. */
  message(c: Conn, m: ClientMsg, raw: string) {
    if (c.closed) return;
    const id = text(m.id);
    switch (m.t) {
      case "sub":
      case "unsub":
        this.requests.push({ kind: m.t, c, m });
        this.wake();
        break;
      case "call":
        this.call({ conn: c.id, user: c.user, id, name: text(m.m), args: m.args, raw });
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
  // Acks: see calls.ts. Errors and results stored before are answered without the
  // log, but never before the next iteration, whose snapshot has their effects.

  private call(j: Call) {
    if (j.id === "") return this.answer({ conn: j.conn, id: "", error: new AppError("bad_request", "missing call id") });
    if (this.actions.takes(j)) return this.actions.start(j);
    if (!Object.hasOwn(this.app.methods, j.name)) return this.answer({ conn: j.conn, id: j.id, error: new AppError("not_found", "unknown method " + js(j.name)) });
    this.runCall(j);
  }

  private runCall(j: Call) {
    if (this.writer) return this.writer.call(j);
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

  private runCalls(batch: Call[]) {
    for (const a of this.caller!.run(batch)) this.answer(a);
  }

  /** An answer that is not in the log. */
  private answer(a: Answer) {
    if (a.conn === 0) return this.actions.settle(a.id, a.result ?? new AppError(a.error!.code, a.error!.message));
    const c = this.conns.get(a.conn);
    if (!c) return;
    this.acks.push({ c, ack: a.result !== undefined ? ackResult(a.id, a.result) : ackError(a.id, a.error!) });
    this.wake();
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

  /** The log after a position, or only what it has about some tables. */
  private readEntries(after: number, tables?: string[]): Entry[] {
    const rows = tables
      ? this.read.rows("SELECT seq, tbl, rid, old, new FROM _changes WHERE seq > ? AND tbl IN (SELECT value FROM json_each(?)) ORDER BY seq", after, js(tables))
      : this.read.rows("SELECT seq, tbl, rid, old, new FROM _changes WHERE seq > ? ORDER BY seq", after);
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
      entries = this.readEntries(this.pos); // the first read fixes the snapshot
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
          const query = text(m.q), since = typeof m.since === "number" ? m.since : undefined;
          if (this.readers && Object.hasOwn(this.app.queries, query)) this.ask({ c, id, query, args: m.args, since, at: 0, lookups: [], plan: null, tree: null, tries: 0 });
          else this.subscribe(c, { id, query, args: m.args }, pos, since, false);
        } else {
          c.pending.delete(id);
          const cs = c.subs.get(id);
          if (cs) this.detach(cs);
        }
      }
      if (this.readers) this.takeResults(pos);
    } finally {
      this.read.run("COMMIT");
    }
    this.sendAcks();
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

  /**
   * Puts the acks into the frames, except those of clients that are resuming a subscription
   * on a reader: such a client still shows what it had before it lost its connection, and an
   * ack must not come before its effects. A new subscription, which shows nothing yet, holds up none.
   */
  private sendAcks() {
    const acks = this.acks;
    this.acks = [];
    for (const a of acks) {
      if (a.c.closed) continue;
      let resuming = false;
      for (const p of a.c.pending.values()) resuming ||= p.since !== undefined;
      if (resuming) this.acks.push(a);
      else this.frameOf(a.c).acks.push(a.ack);
    }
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
        if (conn === 0) this.actions.settle(e.id, js(result));
        const c = this.conns.get(conn);
        if (c) this.acks.push({ c, ack: ackResult(e.id, js(result)) });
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
      s.reset = s.keepReset && s.reset !== null ? joinChanges(s.reset, ch) : null;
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
    this.loads.clear();
    this.resolved = [];
    this.loaded = [];
    this.ready = [];
    this.pos = this.floor = this.authSeq = this.forgot = this.lastSeq();
    this.actions.recheck();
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
      const s = this.subs.get(plan.key) ?? this.addSub(new Subscription(plan, this.read, this.index, pos));
      old = this.attach(c, id, query, args, s, lookups);
      const missed = this.missed(c, s, lookups, pos, since);
      if (missed === null) s.reset ??= runFull(this.read, plan).changes;
      this.sendData(old, missed);
    } catch (e) {
      const error = this.clientError("subscribing to " + query, e);
      if (old) this.detach(old);
      this.frameOf(c).subs.push(`{"id":${js(id)},"error":${errorJson(error)}}`);
    }
  }

  private addSub(s: Subscription): Subscription {
    this.subs.set(s.plan.key, s);
    s.idleSince = Date.now(); // until it gets a user
    this.idle.add(s);
    return s;
  }

  /** Makes a client a user of a shared subscription, in place of what it had under this id. */
  private attach(c: Conn, id: string, query: string, args: unknown, s: Subscription, lookups: Lookup[]): ConnSub {
    const old = c.subs.get(id);
    if (old) this.detach(old);
    const cs: ConnSub = { c, id, query, args, s, lookups: [] };
    c.subs.set(id, cs);
    s.users.add(cs);
    this.idle.delete(s);
    this.setLookups(cs, lookups);
    return cs;
  }

  /**
   * The changes a client at position since has missed; null: it needs a reset. The ring must
   * cover (since, pos], and the client's data must come from the same tree: neither the user's
   * roles nor the values looked up have changed since then.
   */
  private missed(c: Conn, s: Subscription, lookups: Lookup[], pos: number, since: number | undefined): string | null {
    if (since === undefined || since <= this.floor || since < s.ringBase || since > pos ||
        (this.roleSeq.get(c.user) ?? 0) > since || this.changedSince(lookups, since, pos)) return null;
    return `[${s.ring.filter((x) => x.seq > since).map((x) => x.ch.slice(1, -1)).join()}]`;
  }

  private sendData(cs: ConnSub, missed: string | null) {
    this.frameOf(cs.c).subs.push(missed !== null
      ? `{"id":${js(cs.id)},"ch":${missed}}`
      : `{"id":${js(cs.id)},"reset":true,"shape":${cs.s.plan.shape.json},"ch":${cs.s.reset}}`);
  }

  // ---- queries on readers (--readers) ----
  //
  // A client's subscription is pending while (1) a reader runs the query function,
  // then (2) a reader reads the tree, unless it is held already. Both come back with
  // the log position S of the snapshot they were made from, and are used in an
  // iteration, after it has read the log. That iteration's snapshot was taken after
  // the reader's, so its position P is never behind S, even if the loop was when the
  // reader read. What happened in (S, P] is then made up for:
  //  - the function's outcome counts only if neither the user's roles nor a value it
  //    looked up has changed; else it runs again;
  //  - the tree's state is brought forward with the log entries of (S, P], as one batch.
  // From then on the subscription is like any other.

  /** Has a reader run the query function of a pending subscription. */
  private ask(p: Pending) {
    p.c.pending.set(p.id, p);
    p.plan = p.tree = null;
    this.readers!.submit({ kind: "resolve", user: p.c.user, query: p.query, args: p.args }, (r) => {
      this.resolved.push({ p, r });
      this.wake();
    });
  }

  /** Not when the client has unsubscribed, asked again with the same id, or gone. */
  private waits = (p: Pending) => !p.c.closed && p.c.pending.get(p.id) === p;

  /** Whether what the query function saw is still so at pos. */
  private upToDate(p: Pending, pos: number): boolean {
    if ((this.roleSeq.get(p.c.user) ?? 0) > p.at) return false;
    return p.lookups.every(({ key, value }) => {
      const a = key.indexOf("|"), b = key.indexOf("|", a + 1);
      const table = key.slice(0, a), field = key.slice(a + 1, b);
      this.track(table, field);
      return p.at === pos || lookUp(this.read, this.tables.get(table)!, key.slice(b + 1), field).json === value;
    });
  }

  /** Runs the function of a pending subscription again. */
  private askAgain(p: Pending, pos: number) {
    if (++p.tries < MAX_TRIES) return this.ask(p);
    p.c.pending.delete(p.id);
    this.subscribe(p.c, p, pos, p.since, false);
  }

  private refuse(p: Pending, error: string) {
    p.c.pending.delete(p.id);
    const old = p.c.subs.get(p.id);
    if (old) this.detach(old);
    this.frameOf(p.c).subs.push(`{"id":${js(p.id)},"error":${error}}`);
  }

  private takeResults(pos: number) {
    const resolved = this.resolved, loaded = this.loaded;
    this.resolved = [];
    this.loaded = [];
    for (const { p, r } of resolved) {
      if (!this.waits(p)) continue;
      if (!r) { // it has ended a reader twice
        this.refuse(p, errorJson(internal()));
        continue;
      }
      if (r.panic) this.panics++;
      const { tree, lookups } = JSON.parse(r.data) as Resolved;
      p.at = r.seq;
      p.lookups = lookups;
      if (!this.upToDate(p, pos)) this.askAgain(p, pos);
      else if (r.error) this.refuse(p, r.error);
      else {
        p.plan = this.planner.plan(unpackNode(tree!, this.tables));
        p.tree = tree;
        this.ready.push(p);
      }
    }
    for (const { key, l, r } of loaded) {
      if (this.loads.get(key) !== l) continue; // from before a reset of the loop
      this.loads.delete(key);
      if (r?.panic) this.panics++;
      if (!r || r.error) {
        for (const p of l.waiting) if (this.waits(p)) this.refuse(p, r?.error || errorJson(internal()));
        continue;
      }
      this.useLoad(l.plan, r, pos);
      this.ready.push(...l.waiting);
    }
    this.serve(pos);
  }

  /** Brings a loaded tree to pos. If the loop holds the tree already, only its reset was wanted. */
  private useLoad(plan: Plan, r: JobReply, pos: number) {
    const held = this.subs.get(plan.key);
    if (held && held.reset !== null) return;
    const entries = r.seq < pos ? this.readEntries(r.seq, plan.tables()) : [];
    if (held && entries.length === 0) {
      held.reset = r.changes;
      return;
    }
    if (entries.length) this.bridged++;
    const full = { state: unpackState(plan, r.data), changes: r.changes };
    if (held) held.reset = Subscription.caughtUp(plan, this.read, new RoutingIndex(), pos, full, entries).reset;
    else this.addSub(Subscription.caughtUp(plan, this.read, this.index, pos, full, entries));
  }

  /** Attaches the pending subscriptions whose data is there, and has the data of the others loaded. */
  private serve(pos: number) {
    let size = 0;
    const later: Pending[] = [];
    for (const p of this.ready) {
      if (!this.waits(p)) continue;
      const { key } = p.plan!;
      if (size >= FIRST_DATA && (this.subs.get(key)?.reset?.length ?? 0) > SMALL) {
        later.push(p);
        continue;
      }
      if (!this.upToDate(p, pos)) {
        this.askAgain(p, pos);
        continue;
      }
      const s = this.subs.get(key);
      const missed = s ? this.missed(p.c, s, p.lookups, pos, p.since) : null;
      if (!s || (missed === null && s.reset === null)) {
        this.load(p, pos);
        continue;
      }
      p.c.pending.delete(p.id);
      this.sendData(this.attach(p.c, p.id, p.query, p.args, s, p.lookups), missed);
      size += (missed ?? s.reset!).length;
    }
    this.ready = later;
    for (const s of this.kept) s.keepReset = false;
    this.kept = [];
    if (this.ready.length === 0) return;
    for (const p of this.ready) {
      const s = this.subs.get(p.plan!.key);
      if (!s || s.keepReset) continue;
      s.keepReset = true;
      this.kept.push(s);
    }
    this.wake();
  }

  private load(p: Pending, pos: number) {
    const { key } = p.plan!;
    const now = this.loads.get(key);
    if (now) {
      now.waiting.push(p);
      return;
    }
    const l: Load = { plan: p.plan!, from: pos, waiting: [p] };
    this.loads.set(key, l);
    this.readers!.submit({ kind: "load", query: p.query, tree: p.tree! }, (r) => {
      this.loaded.push({ key, l, r });
      this.wake();
    });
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
    let from = this.pos; // the oldest position a reader's result may still come from
    for (const l of this.loads.values()) from = Math.min(from, l.from);
    const upTo = from - this.opts.keepChanges, before = Date.now() - 24 * 3600_000;
    if (this.writer) return this.writer.prune(upTo, before);
    this.pruning = true;
    const step = () => {
      let more = false;
      if (!this.stopped) this.guard("prune", () => (more = this.caller!.prune(upTo, before)));
      if (more) setTimeout(step, 5);
      else this.pruning = false;
    };
    step();
  }
}
