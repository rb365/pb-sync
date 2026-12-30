import type { Login } from "./auth";
import type { Lookup } from "./context";
import type { Plan } from "./plan";
import type { Member } from "./presence";
import type { PackedNode } from "./query";
import type { Subscription } from "./subscription";

/** Where a connection's frames go: the sockets of this thread, or a worker (channel.ts). */
export interface Port {
  send(c: Conn, text: string): void;
  /** The same frame for several connections. */
  sendMany(cs: Conn[], text: string): void;
  /** Closes the socket after what has been sent. now: without waiting for it. */
  close(c: Conn, now: boolean): void;
  /** The engine has sent all it has for now. */
  flush(): void;
  /** Sends handed to another thread that it has not done yet. */
  backlog(): number;
}

/** One client subscription. */
export interface ConnSub {
  c: Conn;
  id: string;
  query: string;
  args: unknown; // as received
  s: Subscription;
  lookups: Lookup[];
}

/** A subscription of a client that a reader thread is at work for. */
export interface Pending {
  c: Conn;
  id: string;
  query: string;
  args: unknown;
  since: number | undefined;
  /** Log position of the snapshot the query function ran in, what it looked up, and its tree. */
  at: number;
  lookups: Lookup[];
  plan: Plan | null;
  tree: PackedNode | null;
  tries: number;
}

/** What one connection receives from one iteration. */
export interface Frame { subs: string[]; acks: string[] }

/** An authenticated connection, as the engine sees it. */
export class Conn {
  readonly user: string;
  readonly coll: string;
  readonly subs = new Map<string, ConnSub>();
  /** Subscriptions that wait for a reader thread. */
  readonly pending = new Map<string, Pending>();
  joins: Map<string, Member> | null = null;
  frame: Frame | null = null;
  closed = false;

  /** sock: what the port needs to find the socket. */
  constructor(readonly id: number, public login: Login, readonly port: Port, readonly sock: unknown) {
    this.user = login.user;
    this.coll = login.coll;
  }
}
