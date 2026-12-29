// What writes cost, and what a second thread for WAL checkpoints saves:
//   env -u BUN_OPTIONS bun bench/checkpoint.ts <empty dir> [writes]
import { mkdirSync, rmSync, statSync } from "node:fs";
import { join } from "node:path";
import { isMainThread } from "node:worker_threads";
import { app } from "../src/demo/app";
import { seed } from "../src/demo/seed";
import { Db, installTriggers } from "../src/pbsync/db";

declare const self: Worker; // the type of a worker's global scope in Bun

const size = (f: string) => { try { return statSync(f).size; } catch { return 0; } };

if (!isMainThread) {
  self.onmessage = ({ data: { file, mode } }: MessageEvent) => {
    const db = new Db(file, false);
    postMessage("ready");
    const step = () => {
      const pages = size(file + "-wal") / 4120;
      // PASSIVE never blocks the writer; RESTART waits for it to be able to start the WAL again.
      if (pages > 1000) db.raw.run(`PRAGMA wal_checkpoint(${mode})`);
      setTimeout(step, 5);
    };
    step();
  };
} else {
  const dir = process.argv[2]!, n = Number(process.argv[3] ?? 40_000);
  for (const round of [1, 2, 3]) for (const [batch, mode] of [[1, "none"], [1, "auto"], [1, "PASSIVE"], [1, "RESTART"], [32, "none"], [32, "auto"], [32, "PASSIVE"], [32, "RESTART"]] as const) {
    const d = join(dir, "cp");
    rmSync(d, { recursive: true, force: true });
    mkdirSync(d);
    console.log = () => {};
    seed(d, 100, 200, 50);
    const file = join(d, "data.db");
    const db = new Db(file, false);
    installTriggers(db, app.collections);
    let w: Worker | null = null;
    if (mode !== "auto") db.raw.run("PRAGMA wal_autocheckpoint = 0");
    if (mode === "PASSIVE" || mode === "RESTART") {
      w = new Worker(import.meta.url);
      await new Promise((r) => { w!.onmessage = r; w!.postMessage({ file, mode }); });
    }
    let maxWal = 0, slow = 0;
    const t0 = performance.now(), c0 = process.cpuUsage();
    for (let i = 0; i < n;) {
      const t = performance.now();
      db.run("BEGIN IMMEDIATE");
      for (let j = 0; j < batch; j++, i++) {
        db.run("INSERT INTO messages (id, conversation, author, text, internal, created) VALUES (?, ?, 'u00000000000001', 'hello there', 0, '2026-01-01 00:00:00.000Z')",
          "x" + i + Math.random().toString(36).slice(2, 10), "c" + String(1 + (i * 7919) % 200).padStart(14, "0"));
        const { lastInsertRowid } = db.run("INSERT INTO _changes (tbl, rid, new) VALUES ('_call', ?, '{\"conn\":1,\"result\":{\"id\":\"x\"}}')", "call" + i);
        db.run("INSERT INTO _calls (id, user, result, seq, created) VALUES (?, 'u00000000000001', '{\"id\":\"x\"}', ?, 1)", crypto.randomUUID(), lastInsertRowid as number);
      }
      db.run("COMMIT");
      slow = Math.max(slow, performance.now() - t);
      if (i % 1024 === 0) {
        maxWal = Math.max(maxWal, size(file + "-wal"));
        await new Promise(setImmediate);
      }
    }
    const ms = performance.now() - t0, c = process.cpuUsage(c0);
    process.stdout.write(`round ${round} batch ${String(batch).padEnd(2)} checkpoints ${mode.padEnd(8)} ${Math.round(n / ms * 1000)} writes/s, ${(ms * 1000 / n).toFixed(1)} us each, cpu ${((c.user + c.system) / n).toFixed(1)} us, slowest ${slow.toFixed(1)} ms, largest WAL ${(maxWal / 1e6).toFixed(0)} MB\n`);
    w?.terminate();
    db.close();
  }
  process.exit(0);
}
