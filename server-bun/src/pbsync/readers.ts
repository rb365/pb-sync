// Reader threads (--readers N): query functions and first loads run on threads of
// their own, each with a read-only connection. This is the engine's side; the
// threads' is in thread.ts.
//
// Two kinds of jobs, each answered from one read transaction and with its log
// position, so that the engine can tell what has changed since:
//  - resolve: runs a query function for a user; returns the tree, unplanned;
//  - load: reads a tree; returns the state to hold and the changes that send it.
// They are apart because many users share a tree, which is then loaded once.
import { AppThread, type AppModule, type AppThreadInit } from "./appthread";
import type { Lookup } from "./context";
import type { PackedNode } from "./query";

export type Job =
  | { kind: "resolve"; user: string; query: string; args: unknown }
  | { kind: "load"; query: string; tree: PackedNode };

/** What goes over for each: [number, kind, ...]. */
export type JobMessage = [n: number, kind: "resolve", user: string, query: string, args: unknown] | [n: number, kind: "load", tree: PackedNode];

/** From a thread; strings and numbers only, which cross threads much faster than anything else. */
export interface JobReply {
  n: number;
  ms: number;
  /** The log position of the snapshot. */
  seq: number;
  /** JSON { code, message }, or "". */
  error: string;
  /** The error was unexpected and is in the log. */
  panic: boolean;
  /** resolve: JSON of { tree, lookups }, also with an error (without the tree); load: a packed state (subscription.ts). */
  data: string;
  /** load: the changes that send it. */
  changes: string;
}

export interface Resolved { tree: PackedNode | null; lookups: Lookup[] }

interface Waiting { n: number; job: Job; tries: number; done: (r: JobReply | null) => void }
interface Reader { thread: AppThread; busy: Map<number, Waiting>; slow: boolean }

/** Jobs that go to a thread at once, if they are expected to be fast. */
const BATCH = 16;
/** ms from which a query counts as slow. */
const SLOW = 5;

export class Readers {
  readonly readers: Reader[] = [];
  private fast: Waiting[] = [];
  private slow: Waiting[] = [];
  private next = 1;
  private turn = false;
  /** How long the jobs of a query take, a moving average in ms, by kind and query. */
  private cost = new Map<string, number>();
  private costOf = (job: Job) => this.cost.get(job.kind + " " + job.query);

  constructor(n: number, module: AppModule, init: Pick<AppThreadInit, "dir">) {
    for (let i = 0; i < n; i++) {
      const r: Reader = {
        busy: new Map(), slow: false,
        thread: new AppThread(`reader ${i}`, module, () => ({ ...init, role: "reader", groupCommit: 0, timing: false, autoCheckpoint: 0 }), {
          ready: () => this.pump(),
          message: (m: JobReply) => this.finished(r, m),
          died: () => this.died(r),
        }),
      };
      this.readers.push(r);
    }
  }

  async start() {
    await Promise.all(this.readers.map((r) => r.thread.start()));
  }

  stop() {
    for (const r of this.readers) void r.thread.stop();
  }

  /** done gets null when the job has ended its thread twice. */
  submit(job: Job, done: Waiting["done"]) {
    this.enqueue({ n: this.next++, job, tries: 0, done });
    this.pump();
  }

  private enqueue(w: Waiting) {
    ((this.costOf(w.job) ?? 0) > SLOW ? this.slow : this.fast).push(w);
  }

  private pump() {
    for (const r of this.readers) {
      if (!r.thread.ready || r.busy.size) continue;
      const jobs = this.take();
      if (jobs.length === 0) return;
      r.slow = jobs.length === 1 && (this.costOf(jobs[0]!.job) ?? 0) > SLOW;
      for (const w of jobs) r.busy.set(w.n, w);
      r.thread.post(JSON.stringify(jobs.map(({ n, job }): JobMessage =>
        job.kind === "load" ? [n, "load", job.tree] : [n, "resolve", job.user, job.query, job.args])));
    }
  }

  /** The next jobs for a free thread. Slow ones go alone, and leave one thread, if there are several, to the rest. */
  private take(): Waiting[] {
    const slow = this.slow.length > 0 && this.readers.reduce((k, r) => k + Number(r.busy.size > 0 && r.slow), 0) < Math.max(1, this.readers.length - 1);
    this.turn = !this.turn;
    if (slow && (this.fast.length === 0 || this.turn)) return [this.slow.shift()!];
    if (this.fast[0]?.tries) return [this.fast.shift()!]; // it may have ended a thread: alone, to be sure next time
    const end = this.fast.findIndex((w) => w.tries > 0);
    return this.fast.splice(0, end < 0 ? BATCH : Math.min(end, BATCH));
  }

  private finished(r: Reader, m: JobReply) {
    const w = r.busy.get(m.n);
    if (!w) return;
    r.busy.delete(m.n);
    const before = this.costOf(w.job);
    if (before === undefined && this.cost.size >= 10_000) this.cost.clear();
    this.cost.set(w.job.kind + " " + w.job.query, before === undefined ? m.ms : (before + m.ms) / 2);
    w.done(m);
    if (r.busy.size === 0) this.pump();
  }

  private died(r: Reader) {
    const jobs = [...r.busy.values()];
    r.busy.clear();
    for (const w of jobs.reverse()) {
      if (w.tries++ > 0) w.done(null);
      else this.fast.unshift(w);
    }
    this.pump();
  }
}
