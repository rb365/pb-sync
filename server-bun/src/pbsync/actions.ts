// Actions: server functions that wait for something outside. They run on the
// engine's thread, outside any transaction, and write by calling methods.
//
// An action is identified by the id of the client's call. While it runs, the same
// id again only adds a connection that gets the ack. When it has succeeded, its
// result is stored as a method's is, by a call of its own (Call.result), whose
// marker in the log brings the ack after the effects of everything it called.
// Nothing is stored about an action that has begun: after the server has ended,
// or the action has failed, the same id runs it again. The methods it calls have ids
// made from its own, so that a step which had committed is not done twice.
import type { ActionDef } from "./app";
import { conflict, type Call, type Stored } from "./calls";
import { AppError, notFound } from "./errors";

/** For actions. Reads and writes go through methods. */
export interface ActionCtx {
  readonly user: string;
  readonly callId: string;
  /**
   * Runs a method as the action's user, in a transaction of its own, and returns its result;
   * throws what the method threw, as an AppError. If the action runs again with the same id,
   * the n-th call returns the result it had the first time, if it is of the same method.
   */
  call<T = unknown>(method: string, args?: object): Promise<T>;
}

interface Running { user: string; conns: Set<number> }
interface Step { user: string; ok: (result: string) => void; fail: (e: AppError) => void }

export class Actions {
  private running = new Map<string, Running>();
  /** Calls made here that have no answer yet: id -> what waits for it. */
  private steps = new Map<string, Step>();
  private stopped = false;

  constructor(
    private defs: Record<string, ActionDef>,
    private methods: object,
    /** Has the engine run a method, or store a result; the answer comes to settle. */
    private submit: (j: Call) => void,
    private stored: (id: string, user: string) => Stored,
    private ack: (conn: number, id: string, result: string | AppError) => void,
    private clientError: (where: string, e: unknown) => AppError,
  ) {
    for (const k of Object.keys(defs)) if (Object.hasOwn(methods, k)) throw new Error(`${k} is both a method and an action`);
  }

  /** Whether a call is for this class: of an action, or with the id of one that runs. */
  takes(j: Call): boolean {
    return Object.hasOwn(this.defs, j.name) || this.running.has(j.id);
  }

  start(j: Call) {
    const now = this.running.get(j.id);
    if (now) {
      if (now.user === j.user) now.conns.add(j.conn);
      else this.ack(j.conn, j.id, conflict());
      return;
    }
    const def = this.defs[j.name]!;
    let args: unknown;
    try {
      const stored = this.stored(j.id, j.user);
      if (stored === "conflict") throw conflict();
      if (stored !== "none") return this.ack(j.conn, j.id, stored.result);
      args = def.parse(j.args);
    } catch (e) {
      return this.ack(j.conn, j.id, this.clientError("the start of action " + j.name, e));
    }
    this.running.set(j.id, { user: j.user, conns: new Set([j.conn]) });
    void this.run(def, j, args);
  }

  private async run(def: ActionDef, j: Call, args: unknown) {
    let nth = 0, ended = false;
    const step = (id: string, call: Partial<Call>) => new Promise<string>((ok, fail) => {
      if (this.stopped) return fail(new AppError("internal", "the server has stopped"));
      this.steps.set(id, { user: j.user, ok, fail });
      this.submit({ conn: 0, user: j.user, id, name: "", args: undefined, ...call });
    });
    const ctx: ActionCtx = {
      user: j.user, callId: j.id,
      call: <T>(method: string, given: object = {}) => {
        const p = (async () => {
          if (ended) throw new Error("the action has ended: its context cannot be used any more");
          if (!Object.hasOwn(this.methods, method)) throw notFound("method: " + method);
          const raw = JSON.stringify({ id: `${j.id}/${++nth}/${method}`, m: method, args: given });
          const m = JSON.parse(raw) as { id: string; args: unknown };
          return JSON.parse(await step(m.id, { name: method, args: m.args, raw })) as T;
        })();
        p.catch(() => {}); // one that the action does not wait for must not end the process
        return p;
      },
    };
    let answer: string | AppError;
    try {
      const result = JSON.stringify(await def.run(ctx, args)) ?? "null";
      ended = true;
      answer = await step(j.id, { result });
    } catch (e) {
      if (this.stopped) return; // the client asks the next server
      answer = this.clientError("action " + j.name, e);
    }
    ended = true;
    // Not before now: until the result is stored, the same id would start it again.
    const { conns } = this.running.get(j.id)!;
    this.running.delete(j.id);
    for (const c of conns) this.ack(c, j.id, answer);
  }

  /** The answer to a call with connection 0. */
  settle(id: string, result: string | AppError) {
    const s = this.steps.get(id);
    if (!s) return;
    this.steps.delete(id);
    if (typeof result === "string") s.ok(result);
    else s.fail(result);
  }

  /** The loop has skipped a part of the log, and perhaps the answers of some steps in it. */
  recheck() {
    for (const [id, s] of [...this.steps]) {
      const stored = this.stored(id, s.user);
      if (typeof stored === "object") this.settle(id, stored.result);
    }
  }

  stop() {
    this.stopped = true;
    for (const s of this.steps.values()) s.fail(new AppError("internal", "the server has stopped"));
    this.steps.clear();
  }
}
