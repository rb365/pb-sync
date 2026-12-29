// Who is in a room, and a small state each member sets for itself. It lives in
// memory only: not in the change log, not in sync frames, gone with the connection.
import type { AppDef } from "./app";
import type { Conn } from "./conn";
import type { Lookup } from "./context";
import { AppError } from "./errors";

export const PRESENCE = {
  flushMs: 50, // a room's changes are sent at most this often
  maxState: 2048, // bytes of JSON
  maxJoins: 32, // per connection
  maxRoom: 1000, // members
};

/**
 * A room counts its changes in ver. What a member has been told is one number,
 * the ver its client is current to; a flush derives from it what it still needs.
 */
interface Room {
  key: string;
  members: Set<Member>;
  ver: number;
  flushed: number;
  dirty: Set<Member>; // changed since the last flush, including members that left
  timer: Timer | null;
}

export interface Member {
  c: Conn;
  join: string; // the client's id for this join
  name: string;
  args: unknown;
  lookups: Lookup[];
  room: Room;
  id: string;
  info: string;
  state: string;
  // room.ver at the join, the last state change and the leave (0: still here)
  joined: number;
  changed: number;
  left: number;
  seen: number;
}

export interface Admission { key: string; info: string; lookups: Lookup[] }

export class Presence {
  private rooms = new Map<string, Room>();
  private users = new Map<string, Set<Member>>();
  private lookups = new Map<string, Set<Member>>();
  private nextId = 1;

  constructor(
    private defs: NonNullable<AppDef["presence"]>,
    /** Runs a presence function in a snapshot; throws only AppErrors. */
    private admit: (c: Conn, name: string, args: unknown) => Admission,
    private guard: (where: string, fn: () => void) => boolean,
  ) {}

  private parseState(name: string, raw: unknown): string {
    const json = JSON.stringify(raw ?? null);
    if (json.length > PRESENCE.maxState || Buffer.byteLength(json) > PRESENCE.maxState) throw new AppError("too_large", "state too large");
    return JSON.stringify(this.defs[name]!.parseState(raw));
  }

  join(c: Conn, id: string, name: string, args: unknown, state: unknown) {
    const old = c.joins?.get(id);
    if (old) { // the error ends the join with this id, so the first goes too: the client cannot tell them apart
      this.remove(old);
      return fail(c, id, "duplicate", "join id already used on this connection");
    }
    if (!Object.hasOwn(this.defs, name)) return fail(c, id, "unknown", "unknown presence " + JSON.stringify(name));
    let a: Admission, st: string;
    try {
      st = this.parseState(name, state);
      if ((c.joins?.size ?? 0) >= PRESENCE.maxJoins) throw new AppError("too_many", "too many joins on this connection");
      a = this.admit(c, name, args);
      if ((this.rooms.get(roomKey(name, a.key))?.members.size ?? 0) >= PRESENCE.maxRoom) throw new AppError("room_full", "room is full");
    } catch (e) {
      if (!(e instanceof AppError)) throw e;
      return fail(c, id, e.code, e.message);
    }
    const key = roomKey(name, a.key);
    let room = this.rooms.get(key);
    if (!room) this.rooms.set(key, (room = { key, members: new Set(), ver: 0, flushed: 0, dirty: new Set(), timer: null }));
    const m: Member = {
      c, join: id, name, args, lookups: [], room, id: "m" + this.nextId++, info: a.info, state: st, joined: 0, changed: 0, left: 0, seen: 0,
    };
    (c.joins ??= new Map()).set(id, m);
    getOrAdd(this.users, c.user).add(m);
    this.setLookups(m, a.lookups);
    room.members.add(m);
    this.touch(m);
    m.joined = m.changed = m.seen = room.ver;
    const full = [...room.members].map((o) => `[${encode(o)}]`).join();
    c.port.send(c, `{"t":"presence","id":${JSON.stringify(id)},"self":"${m.id}","full":[${full}]}`);
  }

  set(c: Conn, id: string, state: unknown) {
    const m = c.joins?.get(id);
    if (!m) return; // ended by the server meanwhile
    try {
      m.state = this.parseState(m.name, state);
    } catch (e) {
      if (!(e instanceof AppError)) throw e;
      this.end(m, e.code, e.message);
      return;
    }
    this.touch(m);
    m.changed = m.room.ver;
  }

  leave(c: Conn, id: string) {
    const m = c.joins?.get(id);
    if (m) this.remove(m);
  }

  /** The connection has ended. */
  drop(c: Conn) {
    if (c.joins) for (const m of [...c.joins.values()]) this.remove(m);
  }

  /** Runs the functions again of the joins of users whose roles changed, and of those that read a value that changed. */
  recheck(users: Set<string>, changed: Map<string, string | undefined>) {
    const ms = new Set<Member>();
    for (const u of users) for (const m of this.users.get(u) ?? []) ms.add(m);
    for (const [k, v] of changed) {
      for (const m of this.lookups.get(k) ?? []) if (m.lookups.some((l) => l.key === k && l.value !== v)) ms.add(m);
    }
    for (const m of ms) {
      const ok = this.guard("presence recheck", () => {
        if (m.left) return;
        try {
          const a = this.admit(m.c, m.name, m.args);
          if (roomKey(m.name, a.key) !== m.room.key) this.end(m, "changed", "the presence now refers to another room");
          else this.setLookups(m, a.lookups);
        } catch (e) {
          if (!(e instanceof AppError)) throw e;
          this.end(m, "forbidden", e.message);
        }
      });
      if (!ok) m.c.port.close(m.c, true); // it must not keep access that was not confirmed
      m.c.port.flush();
    }
  }

  private end(m: Member, code: string, message: string) {
    this.remove(m);
    fail(m.c, m.join, code, message);
  }

  private setLookups(m: Member, ls: Lookup[]) {
    for (const l of m.lookups) remove(this.lookups, l.key, m);
    for (const l of ls) getOrAdd(this.lookups, l.key).add(m);
    m.lookups = ls;
  }

  private remove(m: Member) {
    m.c.joins?.delete(m.join);
    remove(this.users, m.c.user, m);
    this.setLookups(m, []);
    const r = m.room;
    r.members.delete(m);
    this.touch(m);
    m.left = r.ver;
    if (r.members.size === 0) {
      this.rooms.delete(r.key);
      if (r.timer) clearTimeout(r.timer);
    }
  }

  /** Records a change of m; the first one after a flush schedules the next. */
  private touch(m: Member) {
    const r = m.room;
    r.ver++;
    r.dirty.add(m);
    r.timer ??= setTimeout(() => this.guard("presence flush", () => this.flush(r)), PRESENCE.flushMs);
  }

  private flush(r: Room) {
    r.timer = null;
    // Members that were here at the last flush and did not change all get the same list.
    let shared: string | null = null;
    const ports = new Set<Conn["port"]>();
    for (const to of r.members) {
      const ch = to.seen === r.flushed && !r.dirty.has(to) ? (shared ??= changes(r, to)) : changes(r, to);
      to.seen = r.ver;
      if (!ch) continue;
      to.c.port.send(to.c, `{"t":"presence","id":${JSON.stringify(to.join)},"ch":[${ch}]}`);
      ports.add(to.c.port);
    }
    r.dirty.clear();
    r.flushed = r.ver;
    for (const p of ports) p.flush();
  }
}

/** What a member has not been told yet, without its own changes. */
function changes(r: Room, to: Member): string {
  let s = "";
  for (const m of r.dirty) {
    if (m === to) continue;
    const known = m.joined <= to.seen;
    let c = "";
    if (m.left) {
      if (known && m.left > to.seen) c = `["l","${m.id}"]`;
    } else if (!known) {
      c = `["j",${encode(m)}]`;
    } else if (m.changed > to.seen) {
      c = `["s","${m.id}",${m.state}]`;
    }
    if (c) s += (s ? "," : "") + c;
  }
  return s;
}

const encode = (m: Member) => `"${m.id}",${JSON.stringify(m.c.user)},${m.info},${m.state}`;
const roomKey = (name: string, key: string) => name + "|" + key;

function fail(c: Conn, join: string, code: string, message: string) {
  c.port.send(c, `{"t":"presence","id":${JSON.stringify(join)},"err":${JSON.stringify({ code, message })}}`);
}

function getOrAdd<K, V>(m: Map<K, Set<V>>, k: K): Set<V> {
  let s = m.get(k);
  if (!s) m.set(k, (s = new Set()));
  return s;
}
function remove<K, V>(m: Map<K, Set<V>>, k: K, v: V) {
  const s = m.get(k);
  if (s?.delete(v) && s.size === 0) m.delete(k);
}
