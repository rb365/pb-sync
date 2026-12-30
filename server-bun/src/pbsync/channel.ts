// Batches of small messages between the engine's thread and a worker. A batch is
// one string, because that is what crosses threads cheapest in Bun: a line of
// numbers (for each message: op, length of its text, count of ids, the ids),
// then all texts one after the other. bench/threads.ts has the measurements.
export const enum Op {
  // engine -> worker: ids are sockets
  Send, Close, Terminate,
  // worker -> engine: one id; the text is a login (Open, Renew), a frame (Message), a reason (Expel)
  Open, Message, Renew, Expel, Gone,
}

export class Batch {
  private head: number[] = [];
  private body = "";

  add(op: number, ids: number[], text: string) {
    this.head.push(op, text.length, ids.length);
    for (const id of ids) this.head.push(id);
    this.body += text;
  }
  get empty() {
    return this.head.length === 0;
  }
  take(): string {
    const s = this.head.join() + "\n" + this.body;
    this.head = [];
    this.body = "";
    return s;
  }
}

export function readBatch(s: string, fn: (op: Op, ids: number[], text: string) => void) {
  const end = s.indexOf("\n");
  const head = JSON.parse("[" + s.slice(0, end) + "]") as number[];
  let at = end + 1;
  for (let i = 0; i < head.length;) {
    const len = head[i + 1]!, n = head[i + 2]!;
    fn(head[i]!, head.slice(i + 3, i + 3 + n), s.slice(at, at + len));
    at += len;
    i += 3 + n;
  }
}
