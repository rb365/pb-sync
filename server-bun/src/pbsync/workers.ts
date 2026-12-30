// The engine's side of --workers: starts the socket threads and passes messages.
import type { Login } from "./auth";
import type { AppDef } from "./app";
import { Batch, Op, readBatch } from "./channel";
import type { Collection, Field, Fields } from "./collections";
import type { Conn, Port } from "./conn";
import type { Engine } from "./engine";
import type { GatewayOptions } from "./gateway";

/** The first message to a worker. Later ones are batches. */
export interface WorkerInit {
  dir: string;
  secret: string;
  auth: { name: string; fields: Record<string, { type: Field<any>["type"]; hidden: boolean }> }[];
  gateway: GatewayOptions;
  /** [0]: the loop's position; [1 + index]: how many sends this worker has done. */
  shared: SharedArrayBuffer;
  index: number;
}

/** What a worker needs to know about the app; functions cannot cross threads. */
const describeAuth = (collections: readonly Collection<any>[]): WorkerInit["auth"] =>
  collections.filter((c) => c.auth).map((c) => ({
    name: c.name,
    fields: Object.fromEntries(Object.entries(c.fields as Fields).map(([k, fd]) => [k, { type: fd.type, hidden: fd.opts.hidden ?? false }])),
  }));

// In an executable all modules are one file at the root, and build.sh adds the worker as a second one.
export const WORKER = new URL(import.meta.url.includes("/$bunfs/") ? "./pbsync/worker.ts" : "./worker.ts", import.meta.url).href;

class WorkerPort implements Port {
  readonly conns = new Map<number, Conn>();
  private out = new Batch();
  private sent = 0; // sends asked for since the start

  constructor(readonly worker: Worker, private done: () => number) {}

  send(c: Conn, text: string) {
    this.out.add(Op.Send, [c.sock as number], text);
    this.sent++;
  }
  sendMany(cs: Conn[], text: string) {
    this.out.add(Op.Send, cs.map((c) => c.sock as number), text);
    this.sent += cs.length;
  }
  close(c: Conn, now: boolean) {
    this.out.add(now ? Op.Terminate : Op.Close, [c.sock as number], "");
  }
  flush() {
    if (!this.out.empty) this.worker.postMessage(this.out.take());
  }
  backlog() {
    return this.sent - this.done();
  }
}

export interface Workers {
  port: number;
  threads: Worker[];
  /** The loop has moved on. */
  position(pos: number): void;
  stop(): void;
}

export async function startWorkers(n: number, app: AppDef, dir: string, secret: string, engine: Engine, gateway: GatewayOptions): Promise<Workers> {
  const shared = new BigInt64Array(new SharedArrayBuffer(8 * (1 + n)));
  const auth = describeAuth(app.collections);
  const threads: Worker[] = [];
  let stopped = false, port = gateway.port;

  const start = async (index: number) => {
    const worker = new Worker(WORKER);
    threads[index] = worker;
    Atomics.store(shared, 1 + index, 0n);
    const wp = new WorkerPort(worker, () => Number(Atomics.load(shared, 1 + index)));
    const listening = new Promise<number>((ok, fail) => {
      worker.addEventListener("message", (e: MessageEvent) => {
        if (typeof e.data === "string") receive(wp, e.data);
        else ok(e.data.port);
      });
      worker.addEventListener("error", (e) => {
        console.error(`pbsync: error in worker ${index}:`, e.message);
        fail(new Error(e.message));
      });
      worker.addEventListener("close", () => {
        fail(new Error("the worker has ended"));
        for (const c of [...wp.conns.values()]) engine.gone(c);
        engine.ports.delete(wp);
        if (stopped) return;
        // Its clients reconnect to the other threads, and to the new one.
        console.error(`pbsync: worker ${index} has ended, starting another`);
        setTimeout(() => { if (!stopped) start(index).catch(() => {}); }, 100);
      });
    });
    worker.postMessage({ dir, secret, auth, gateway: { ...gateway, port, reusePort: true }, shared: shared.buffer, index } as WorkerInit);
    return listening;
  };

  const receive = (wp: WorkerPort, batch: string) => {
    readBatch(batch, (op, [id], text) => {
      if (op === Op.Open) {
        wp.conns.set(id!, engine.open(JSON.parse(text) as Login, wp, id));
        return;
      }
      const c = wp.conns.get(id!)!;
      if (op === Op.Message) engine.message(c, JSON.parse(text), text);
      else if (op === Op.Renew) engine.renew(c, JSON.parse(text) as Login);
      else if (op === Op.Expel) engine.expel(c, text);
      else if (op === Op.Gone) {
        wp.conns.delete(id!);
        engine.gone(c);
      }
    });
  };

  for (let i = 0; i < n; i++) port = await start(i); // one by one: the first chooses the port if it is 0
  return {
    port, threads,
    position: (pos) => void Atomics.store(shared, 0, BigInt(pos)),
    stop() {
      stopped = true;
      for (const w of threads) w.terminate();
    },
  };
}
