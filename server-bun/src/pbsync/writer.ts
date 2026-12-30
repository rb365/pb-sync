// The writer thread (--writer-thread): methods run on a thread of their own,
// which has the only write connection. This is the engine's side; the thread's is
// in thread.ts.
//
// Calls go over in the order they came. After each transaction the thread reports
// how many calls it has dealt with, and the answers that are not in the change log
// (errors, results stored before). The report comes after the commit, so the
// iteration it wakes has the effects of all calls it counts in its snapshot.
import { AppThread, type AppModule, type AppThreadInit } from "./appthread";
import type { Answer, Call } from "./calls";
import { Batch } from "./channel";
import type { Timing } from "./timing";

export const enum WriterOp {
  /** The text is the user, a line end, and the client's message. */
  Call,
  /** The same, but of a message { id, result }: the result of an action. */
  Store,
  /** Two numbers: Caller.prune's arguments. */
  Prune,
  /** SQLite's wal_autocheckpoint, in pages. */
  AutoCheckpoint,
  /** Copy the rest of the log now. */
  Checkpoint,
  Stop,
}

/** From the thread. */
export interface Report { done: number; answers: Answer[]; panics: number; timing: ReturnType<Timing["calling"]> | null }

export class Writer {
  readonly thread: AppThread;
  onReport: (r: Report) => void = () => {};
  /** A call has ended the thread twice: it needs an answer. */
  onKiller: (j: Call) => void = () => {};

  private queue: Call[] = []; // not sent
  private sent: Call[] = []; // sent, and not in a report yet
  // After the thread has ended, the calls it had go over one at a time, to find out which one did it.
  private suspects = 0; // at the head of the queue
  private alone = false; // sent holds one of them
  private out = new Batch();
  private scheduled = false;
  private autoCheckpoint = 1000;

  constructor(module: AppModule, init: Pick<AppThreadInit, "dir" | "groupCommit" | "timing">) {
    this.thread = new AppThread("the writer thread", module, () => ({ ...init, role: "writer", autoCheckpoint: this.autoCheckpoint }), {
      ready: () => this.flush(),
      message: (text: string) => {
        const r = JSON.parse(text) as Report;
        if (r.done) this.sent.splice(0, r.done);
        this.onReport(r);
        if (this.sent.length === 0) this.alone = false;
        if (this.queue.length) this.flush();
      },
      died: () => {
        this.out = new Batch();
        const calls = this.sent;
        this.sent = [];
        if (this.alone) {
          this.alone = false;
          this.onKiller(calls[0]!);
        } else {
          // Those that had committed are answered with their stored results.
          this.suspects += calls.length;
          this.queue.unshift(...calls);
        }
      },
    });
  }

  call(j: Call) {
    this.queue.push(j);
    if (this.scheduled) return; // what arrives in one turn of the event loop goes over together
    this.scheduled = true;
    setImmediate(() => {
      this.scheduled = false;
      this.flush();
    });
  }

  private flush() {
    if (!this.thread.ready || this.queue.length === 0) return;
    let calls: Call[];
    if (this.suspects > 0) {
      if (this.sent.length) return;
      this.suspects--;
      this.alone = true;
      calls = [this.queue.shift()!];
    } else {
      if (this.alone) return;
      calls = this.queue;
      this.queue = [];
    }
    for (const j of calls) {
      this.sent.push(j);
      if (j.result !== undefined) this.out.add(WriterOp.Store, [j.conn], `${j.user}\n{"id":${JSON.stringify(j.id)},"result":${JSON.stringify(j.result)}}`);
      else this.out.add(WriterOp.Call, [j.conn], j.user + "\n" + (j.raw ?? JSON.stringify({ id: j.id, m: j.name, args: j.args })));
    }
    this.thread.post(this.out.take());
  }

  private tell(op: WriterOp, numbers: number[] = []) {
    if (!this.thread.ready) return;
    const b = new Batch();
    b.add(op, numbers, "");
    this.thread.post(b.take());
  }

  prune(upTo: number, before: number) {
    this.tell(WriterOp.Prune, [upTo, before]);
  }

  // for checkpoint.ts
  setAutoCheckpoint(pages: number) {
    this.autoCheckpoint = pages;
    this.tell(WriterOp.AutoCheckpoint, [pages]);
  }
  checkpoint() {
    this.tell(WriterOp.Checkpoint);
  }

  stop(): Promise<void> {
    const b = new Batch();
    b.add(WriterOp.Stop, [], "");
    return this.thread.stop(b.take());
  }
}
