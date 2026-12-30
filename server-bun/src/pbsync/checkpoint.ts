// WAL checkpoints on a thread of their own (--checkpoint-thread). SQLite does a
// checkpoint inside the COMMIT that fills the 1000th page of the log, so the
// writer, and with it everything else on the engine's thread, waits for the disk.
// Another connection can copy the pages while the writer goes on. What it cannot
// do is catch up with a writer that never pauses, and only a log that was copied
// completely is written from the start again. So when the log has grown long, the
// engine's thread is asked to copy the last few pages itself, between two transactions.
import { Db } from "./db";
import { WORKER } from "./workers";

const MIN_PAGES = 1000; // as SQLite's own wal_autocheckpoint
const LONG_LOG = 16_000; // pages of 4 kB: 64 MB
const EVERY = 10; // ms

/** Runs in the thread. */
export function checkpointLoop(file: string, finish: () => void) {
  const db = new Db(file, false);
  db.raw.run("PRAGMA wal_autocheckpoint = 0");
  let asked = 0;
  const step = () => {
    try {
      let [, log, copied] = db.rows("PRAGMA wal_checkpoint(NOOP)")[0] as number[];
      if (log! - copied! >= MIN_PAGES) [, log, copied] = db.rows("PRAGMA wal_checkpoint(PASSIVE)")[0] as number[];
      if (log! >= LONG_LOG && Date.now() - asked > 200) {
        asked = Date.now();
        finish();
      }
    } catch (e) { // busy: the engine's thread is at it
      if (!/busy|locked/i.test(String(e))) console.error("pbsync: error in a checkpoint:", e);
    }
    setTimeout(step, EVERY);
  };
  step();
}

/** The write connection, on this thread or on another. */
export interface Checkpointed {
  setAutoCheckpoint(pages: number): void;
  checkpoint(): void;
}

export const checkpointed = (db: Db): Checkpointed => ({
  setAutoCheckpoint: (pages) => db.raw.run("PRAGMA wal_autocheckpoint = " + pages),
  checkpoint() {
    if (!db.raw.inTransaction) db.rows("PRAGMA wal_checkpoint(PASSIVE)");
  },
});

/** Starts the thread. Returns the function that ends it. */
export function startCheckpoints(db: Checkpointed, file: string): () => void {
  const worker = new Worker(WORKER);
  db.setAutoCheckpoint(0);
  worker.addEventListener("message", () => db.checkpoint());
  let ended = false;
  worker.addEventListener("close", () => {
    if (ended) return;
    console.error("pbsync: the checkpoint thread has ended; the writer takes over");
    db.setAutoCheckpoint(1000);
  });
  worker.postMessage({ checkpoint: file });
  return () => {
    ended = true;
    worker.terminate();
  };
}
