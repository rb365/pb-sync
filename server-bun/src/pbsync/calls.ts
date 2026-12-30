// The write side: runs calls in the one write connection. It is used by the
// engine's thread, or by the writer thread (--writer-thread, writer.ts).
//
// On commit the same transaction has stored the result in _calls and put a
// '_call' marker into the log. The loop sends the ack when it reads the marker,
// in the frame that carries the transaction's effects. A call id seen before is
// answered with the stored result. What is not in the log is returned as an Answer.
import type { AppDef } from "./app";
import type { Collection } from "./collections";
import { MethodCtx } from "./context";
import type { Db } from "./db";
import { AppError, internal } from "./errors";
import type { Timing } from "./timing";

export interface Call {
  /** The number of the connection that gets the ack; 0: a step or the end of an action (actions.ts). */
  conn: number;
  user: string;
  id: string;
  name: string;
  args: unknown;
  /** The message as it came, if there is one; it crosses to the writer thread like this. */
  raw?: string;
  /** JSON. The call has run already, as an action: only store this. */
  result?: string;
}

/** result: JSON. */
export interface Answer { conn: number; id: string; result?: string; error?: { code: string; message: string } }

export type Stored = { result: string } | "none" | "conflict";

export function storedCall(db: Db, id: string, user: string): Stored {
  const row = db.rows("SELECT user, result FROM _calls WHERE id = ?", id)[0];
  if (!row) return "none";
  return row[0] === user ? { result: row[1] as string } : "conflict";
}

export const conflict = () => new AppError("conflict", "call id used by another user");

const js = JSON.stringify;
const ok = (j: Call, result: string): Answer => ({ conn: j.conn, id: j.id, result });
const refuse = (j: Call, e: AppError): Answer => ({ conn: j.conn, id: j.id, error: { code: e.code, message: e.message } });

export class Caller {
  private tables: Map<string, Collection>;

  constructor(
    private app: AppDef,
    private db: Db,
    private timing: Timing | null,
    /** Reports an unexpected error. */
    private panicked: (where: string, e: unknown) => void,
  ) {
    this.tables = new Map(app.collections.map((c) => [c.name, c]));
  }

  private error(where: string, e: unknown): AppError {
    if (e instanceof AppError) return e;
    this.panicked(where, e);
    return internal();
  }

  /** Runs calls, whose methods exist, in one transaction. */
  run(batch: Call[]): Answer[] {
    const answers: Answer[] = [];
    const checked: Call[] = [];
    for (const j of batch) {
      if (j.result !== undefined) {
        checked.push(j);
        continue;
      }
      try {
        checked.push({ ...j, args: this.app.methods[j.name]!.parse(j.args) }); // before the write transaction
      } catch (e) {
        // It may have committed under an older version of the app, and its ack been lost.
        const error = this.error("the argument check of method " + j.name, e);
        try {
          const stored = storedCall(this.db, j.id, j.user);
          answers.push(typeof stored === "object" ? ok(j, stored.result) : refuse(j, error));
        } catch (e) {
          answers.push(refuse(j, this.error("a refused call", e)));
        }
      }
    }
    if (checked.length) this.transaction(checked, answers);
    return answers;
  }

  /**
   * Each call has a savepoint of its own, so that one that fails takes back only
   * its own writes and no method runs twice. (Only if the transaction itself
   * breaks, for example because the disk is full, does each call run again alone.)
   */
  private transaction(batch: Call[], answers: Answer[]) {
    const db = this.db, tm = this.timing;
    const mine: Answer[] = [];
    try {
      db.run("BEGIN IMMEDIATE");
      for (const j of batch) {
        const a = this.one(j, batch.length > 1);
        if (a) mine.push(a);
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
      if (db.raw.inTransaction) {
        try {
          db.run("ROLLBACK");
        } catch (e) {
          this.panicked("rollback", e);
        }
      }
      if (batch.length > 1) {
        for (const j of batch) this.transaction([j], answers);
        return;
      }
      const j = batch[0]!;
      answers.push(refuse(j, this.error("method " + j.name, e)));
      return;
    }
    answers.push(...mine);
  }

  /** Runs one call. null: the loop finds the marker. */
  private one(j: Call, savepoint: boolean): Answer | null {
    const db = this.db, tm = this.timing;
    const t0 = tm ? performance.now() : 0;
    const stored = storedCall(db, j.id, j.user);
    if (stored === "conflict") return refuse(j, conflict());
    if (stored !== "none") return ok(j, stored.result);
    if (savepoint) db.run("SAVEPOINT call");
    const ctx = new MethodCtx(j.user, j.id, db, this.app.roles?.name, this.tables);
    let t1 = 0;
    try {
      t1 = tm ? performance.now() : 0;
      let result = j.result;
      if (result === undefined) {
        const res = this.app.methods[j.name]!.run(ctx, j.args);
        if (res instanceof Promise) {
          res.catch(() => {});
          throw new Error("a method must not be async: its transaction cannot wait (see action)");
        }
        result = js(res) ?? "null";
      }
      ctx.close();
      const t2 = tm ? performance.now() : 0;
      const { lastInsertRowid: seq } = db.run(
        "INSERT INTO _changes (tbl, rid, old, new) VALUES ('_call', ?, NULL, ?)", j.id, `{"conn":${j.conn},"result":${result}}`);
      db.run("INSERT INTO _calls (id, user, result, seq, created) VALUES (?, ?, ?, ?, ?)", j.id, j.user, result, seq as number, Date.now());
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
      return refuse(j, this.error("method " + j.name, e));
    }
  }

  /** Deletes some old log entries (up to a position) and calls (created before a time); false when none are left. */
  prune(upTo: number, before: number): boolean {
    const a = upTo > 0 ? this.db.run("DELETE FROM _changes WHERE seq IN (SELECT seq FROM _changes WHERE seq <= ? ORDER BY seq LIMIT 500)", upTo).changes : 0;
    const b = this.db.run("DELETE FROM _calls WHERE id IN (SELECT id FROM _calls WHERE created < ? LIMIT 500)", before).changes;
    return a > 0 || b > 0;
  }
}
