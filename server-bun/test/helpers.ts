import { afterEach } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { connect, type AnySchema, type Client } from "../../client/pbsync.js";
import { users } from "../src/demo/app";
import { seed } from "../src/demo/seed";
import { startServer, type RunningServer, type ServerOptions } from "../src/pbsync";
import { extras, testApp, type Extra } from "./apps";
import { uid } from "./ids";

export * from "./ids";
export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export async function until(what: string, fn: () => unknown, ms = 5000) {
  const end = Date.now() + ms;
  while (!fn()) {
    if (Date.now() > end) throw new Error("timeout: " + what);
    await sleep(5);
  }
}

const cleanups: (() => unknown)[] = [];
/** To be called by every test file: a hook made here would belong to the first file only. */
export const cleanUpAfterEach = () => afterEach(async () => {
  for (const fn of cleanups.splice(0).reverse()) await fn();
});

export interface TestServer extends RunningServer {
  dir: string;
  url: string;
  token(user: number, life?: number): string;
  client(user: number): Client<AnySchema>;
  raw(user?: number): Promise<Raw>;
  options: ServerOptions;
}

/**
 * The threads to run every test with, for example
 *   PBSYNC_READERS=2 PBSYNC_WRITER=1 bun test
 * with PBSYNC_WORKERS (socket threads), PBSYNC_CHECKPOINT=1, and PBSYNC_GROUP_COMMIT=32
 * for the tests that do not set it themselves.
 */
const env = (name: string) => Number(process.env["PBSYNC_" + name] ?? 0);
export const MODE = { workers: env("WORKERS"), readers: env("READERS"), writerThread: env("WRITER") > 0, checkpointThread: env("CHECKPOINT") > 0 };

/** A server in this process with the demo's data, and queries and methods of the test. */
export async function start(extra: Extra = extras.none, opts: Partial<ServerOptions> = {},
  size: [agents: number, convs: number, msgs: number] = [5, 4, 3]): Promise<TestServer> {
  const dir = opts.dir ?? mkdtempSync(join(process.env.PBSYNC_TMP ?? tmpdir(), "pbsync-bun-"));
  if (!opts.dir) {
    seed(dir, ...size);
    cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  }
  const app = Object.entries(extras).find(([, e]) => e === extra)?.[0];
  if (!app) throw new Error("what a test adds to the app must be one of the extras in test/apps.ts");
  const options: ServerOptions = {
    ...MODE, appModule: { url: new URL("./thread.ts", import.meta.url).href, app }, ...opts, dir,
    engine: { groupCommit: env("GROUP_COMMIT"), ...opts.engine },
  };
  const s = await startServer(testApp(extra), options);
  let stopped = false;
  const stop = async () => {
    if (!stopped) {
      stopped = true;
      await s.stop();
    }
  };
  cleanups.push(stop);
  const url = `ws://127.0.0.1:${s.port}/sync`;
  const token = (n: number, life?: number) =>
    s.accounts.token(users, uid(n), s.db.get("SELECT tokenKey FROM users WHERE id = ?", uid(n))!.tokenKey as string, life);
  return {
    ...s, stop, dir, url, options, token,
    get db() { return s.db; },
    client(n) {
      const c = connect<AnySchema>({ url, token: token(n) });
      cleanups.push(() => c.close());
      return c;
    },
    async raw(n) {
      const r = new Raw(url);
      cleanups.push(() => r.ws.close());
      await r.opened;
      if (n) {
        r.send({ t: "auth", token: token(n) });
        await r.next((m) => m.t === "hello");
      }
      return r;
    },
  };
}

/** A WebSocket that speaks the protocol by hand. */
export class Raw {
  ws: WebSocket;
  log: any[] = [];
  closed = false;
  opened: Promise<void>;
  private read = 0;

  constructor(url: string, options?: any) {
    this.ws = new WebSocket(url, options);
    this.opened = new Promise((ok, fail) => {
      this.ws.onopen = () => ok();
      this.ws.onerror = () => fail(new Error("refused"));
    });
    this.ws.onmessage = (e) => this.log.push(JSON.parse(e.data as string));
    this.ws.onclose = () => (this.closed = true);
  }
  send(m: unknown) {
    this.ws.send(typeof m === "string" ? m : JSON.stringify(m));
  }
  /** The next message that fits; those before it are skipped. */
  async next(fits: (m: any) => boolean = () => true, ms = 5000): Promise<any> {
    const end = Date.now() + ms;
    for (;;) {
      while (this.read < this.log.length) {
        const m = this.log[this.read++];
        if (fits(m)) return m;
      }
      if (Date.now() > end) throw new Error("no such message; got " + JSON.stringify(this.log.slice(-3)));
      await sleep(2);
    }
  }
  /** The next entry of a sync frame about a subscription. */
  async sub(id: string) {
    const m = await this.next((m) => m.t === "sync" && m.subs.some((s: any) => s.id === id));
    return { seq: m.seq as number, acks: m.acks, ...m.subs.find((s: any) => s.id === id) };
  }
  private acked = 0;
  /** The next ack of a call, and its frame. Acks are counted apart from next(). */
  async ack(id: string) {
    let found: any;
    await until("ack of " + id, () => {
      const all = this.log.flatMap((frame) => (frame.acks ?? []).map((a: any) => ({ frame, ...a })));
      const i = all.findIndex((a, i) => i >= this.acked && a.id === id);
      if (i >= 0) {
        this.acked = i + 1;
        found = all[i];
      }
      return found;
    });
    return found;
  }
}

/** Subscribes and keeps the last state and all states. */
export function watch(c: Client<AnySchema>, name: string, args: any) {
  const w = { state: { data: null, ready: false, error: null } as any, states: [] as any[], stop: () => {} };
  w.stop = c.subscribe(name, args, (s) => {
    w.state = s;
    w.states.push(s);
  });
  return w;
}

/** A file for what must be counted across threads. */
export function logFile() {
  const dir = mkdtempSync(join(process.env.PBSYNC_TMP ?? tmpdir(), "pbsync-log-"));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  const path = join(dir, "log");
  writeFileSync(path, "");
  return { path, lines: () => readFileSync(path, "utf8").split("\n").slice(0, -1) };
}

/** Hides the engine's report of an error a test causes on purpose. */
export async function quiet<T>(fn: () => Promise<T>): Promise<T> {
  const old = console.error;
  console.error = () => {};
  try {
    return await fn();
  } finally {
    console.error = old;
  }
}
