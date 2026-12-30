// What a reader or the writer thread runs. The app's module for threads calls
// runThread, for example:
//   runThread({ helpdesk: app });
import { join } from "node:path";
import type { AppDef } from "./app";
import type { AppThreadInit } from "./appthread";
import { Caller, type Call } from "./calls";
import { readBatch } from "./channel";
import { QueryCtx, type Lookup } from "./context";
import { Db } from "./db";
import { AppError, internal } from "./errors";
import { Planner, PlanError } from "./plan";
import { packNode, unpackNode } from "./query";
import type { JobMessage, JobReply } from "./readers";
import { packState, runFull } from "./subscription";
import { Timing } from "./timing";
import { WriterOp, type Report } from "./writer";

declare const self: Worker; // the type of a worker's global scope in Bun

const js = JSON.stringify;

/** apps: by the names that startServer's appModule gives. */
export function runThread(apps: Record<string, AppDef>) {
  self.onmessage = (e: MessageEvent<AppThreadInit>) => {
    const init = e.data, app = apps[init.app];
    if (!app) throw new Error(`the module for threads has no app ${init.app}`);
    (init.role === "reader" ? reader : writer)(app, init, join(init.dir, "data.db"));
    postMessage("ready");
  };
}

function reader(app: AppDef, _: AppThreadInit, file: string) {
  const db = new Db(file, true, 8); // what it misses there it finds in the system's cache
  const tables = new Map(app.collections.map((c) => [c.name, c]));
  const planner = new Planner(tables);

  const work = (m: JobMessage): JobReply => {
    const t0 = performance.now();
    const r: JobReply = { n: m[0], ms: 0, seq: 0, error: "", panic: false, data: "", changes: "" };
    let lookups: Lookup[] = [];
    db.run("BEGIN");
    try {
      // The first read fixes the snapshot of the transaction, and this is its position.
      r.seq = db.rows("SELECT COALESCE(MAX(seq), 0) FROM _changes")[0]![0] as number;
      if (m[1] === "resolve") {
        const [, , user, query, args] = m;
        const ctx = new QueryCtx(user, db, app.roles?.name, tables, { track() {} });
        lookups = ctx.lookups;
        const { node } = app.queries[query]!.run(ctx, args);
        planner.plan(node); // to refuse here what the engine would refuse
        r.data = js({ tree: packNode(node), lookups });
      } else {
        const plan = planner.plan(unpackNode(m[2], tables));
        const { state, changes } = runFull(db, plan);
        r.data = packState(plan, state);
        r.changes = changes;
      }
    } catch (e) {
      let error = e instanceof PlanError ? new AppError("bad_query", e.message) : e;
      if (!(error instanceof AppError)) {
        console.error("pbsync: error in " + (m[1] === "resolve" ? "query " + m[3] : "a first load") + ":", e);
        r.panic = true;
        error = internal();
      }
      const { code, message } = error as AppError;
      r.error = js({ code, message });
      r.data = js({ tree: null, lookups });
    } finally {
      db.run("COMMIT");
    }
    r.ms = performance.now() - t0;
    return r;
  };

  self.onmessage = (e: MessageEvent<string>) => {
    for (const m of JSON.parse(e.data) as JobMessage[]) postMessage(work(m));
  };
}

/** ms: without group commit, as many calls as fit in this time share a report, and so an iteration of the loop. */
const REPORT_EVERY = 1;

function writer(app: AppDef, init: AppThreadInit, file: string) {
  const db = new Db(file, false);
  db.raw.run("PRAGMA wal_autocheckpoint = " + init.autoCheckpoint);
  const timing = init.timing ? new Timing() : null;
  let panics = 0;
  const panicked = (where: string, e: unknown) => {
    panics++;
    console.error(`pbsync: error in ${where}:`, e);
  };
  const caller = new Caller(app, db, timing, panicked);
  let queue: Call[] = [], draining = false, pruning = false, stopping = false;

  const drain = () => {
    const report: Report = { done: 0, answers: [], panics: 0, timing: null };
    const end = performance.now() + REPORT_EVERY;
    do {
      const batch = queue.splice(0, Math.max(1, init.groupCommit));
      report.done += batch.length;
      report.answers.push(...caller.run(batch));
    } while (init.groupCommit <= 1 && queue.length && performance.now() < end);
    report.timing = timing && timing.calling();
    report.panics = panics;
    panics = 0;
    postMessage(js(report));
    draining = queue.length > 0 && !stopping;
    if (draining) setImmediate(drain); // the calls that have arrived meanwhile come first
    else if (stopping) stop();
  };
  const stop = () => {
    stopping = true;
    if (draining) return;
    db.close();
    postMessage("stopped");
  };
  const prune = (upTo: number, before: number) => {
    let more = false;
    try {
      more = !stopping && caller.prune(upTo, before);
    } catch (e) {
      panicked("prune", e);
    }
    if (more) setTimeout(prune, 5, upTo, before);
    else pruning = false;
  };

  self.onmessage = (e: MessageEvent<string>) => {
    readBatch(e.data, (op: number, numbers, text) => {
      if (op === WriterOp.Call || op === WriterOp.Store) {
        const at = text.indexOf("\n"), m = JSON.parse(text.slice(at + 1));
        queue.push({ conn: numbers[0]!, user: text.slice(0, at), id: m.id, name: op === WriterOp.Call ? m.m : "", args: m.args, result: m.result });
      } else if (op === WriterOp.Prune) {
        if (!pruning) {
          pruning = true;
          prune(numbers[0]!, numbers[1]!);
        }
      } else if (op === WriterOp.AutoCheckpoint) db.raw.run("PRAGMA wal_autocheckpoint = " + numbers[0]!);
      else if (op === WriterOp.Checkpoint) db.rows("PRAGMA wal_checkpoint(PASSIVE)");
      else if (op === WriterOp.Stop) stop();
    });
    if (queue.length && !draining) {
      draining = true;
      setImmediate(drain);
    }
  };
}
