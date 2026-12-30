// Puts the pieces together: database, engine and gateway, on one thread or several.
import { mkdirSync } from "node:fs";
import { join } from "node:path";
import type { AppDef } from "./app";
import { Accounts, loadSecret } from "./auth";
import type { Conn, Port } from "./conn";
import type { AppModule } from "./appthread";
import { checkpointed, startCheckpoints } from "./checkpoint";
import { createTables, Db, installTriggers } from "./db";
import { Engine, type EngineOptions } from "./engine";
import { startGateway, type GatewayOptions, type Hub, type Socket } from "./gateway";
import { Readers } from "./readers";
import { startWorkers } from "./workers";
import { Writer } from "./writer";

export interface ServerOptions {
  dir: string;
  hostname?: string;
  /** 0: a free one. */
  port?: number;
  build?: string;
  origins?: string[];
  files?: GatewayOptions["files"];
  idleTimeout?: number;
  /** Threads for the sockets; 0: everything on this one. */
  workers?: number;
  /** WAL checkpoints on their own thread. */
  checkpointThread?: boolean;
  /** Threads for query functions and first loads; 0: they run on the engine's thread. Needs appModule. */
  readers?: number;
  /** Methods run on a thread of their own. Needs appModule. */
  writerThread?: boolean;
  /** The module that calls runThread with the app, for the threads that run its code. */
  appModule?: AppModule;
  engine?: Partial<EngineOptions>;
}

export interface RunningServer {
  port: number;
  engine: Engine;
  /** The write connection, or with a writer thread another one, for tests and scripts; the loop sees what is written after at most EngineOptions.poll. */
  readonly db: Db;
  accounts: Accounts;
  /** The socket threads. */
  threads: Worker[];
  readers: Readers | null;
  writer: Writer | null;
  stop(): Promise<void>;
}

/** Opens the database, creating tables that are missing. */
export function openDatabase(app: AppDef, dir: string): Db {
  mkdirSync(dir, { recursive: true });
  const db = new Db(join(dir, "data.db"), false);
  createTables(db, app.collections, app.views);
  return db;
}

/** Sockets of the engine's own thread. */
const localPort: Port = {
  send: (c, text) => void (c.sock as Socket).sendText(text),
  sendMany(cs, text) {
    for (const c of cs) (c.sock as Socket).sendText(text);
  },
  close(c, now) {
    const ws = c.sock as Socket;
    ws.data.state = "ended";
    if (now) ws.terminate();
    else ws.close();
  },
  flush() {},
  backlog: () => 0,
};

function localHub(engine: Engine): Hub {
  return {
    pos: () => engine.pos,
    open: (ws, l) => void (ws.data.conn = engine.open(l, localPort, ws)),
    message: (ws, m, raw) => engine.message(ws.data.conn as Conn, m, raw),
    renew: (ws, l) => engine.renew(ws.data.conn, l),
    expel: (ws, message) => engine.expel(ws.data.conn, message),
    gone: (ws) => engine.gone(ws.data.conn),
  };
}

export async function startServer(app: AppDef, opts: ServerOptions): Promise<RunningServer> {
  if ((opts.readers || opts.writerThread) && !opts.appModule) throw new Error("reader and writer threads need the option appModule");
  let db: Db | null = openDatabase(app, opts.dir);
  installTriggers(db, app.collections);
  const file = join(opts.dir, "data.db");
  const read = new Db(file, true);
  const secret = loadSecret(opts.dir);
  const accounts = new Accounts(read, app.collections, secret);
  const { dir } = opts;
  const readers = opts.readers ? new Readers(opts.readers, opts.appModule!, { dir }) : null;
  const writer = opts.writerThread ? new Writer(opts.appModule!, { dir, groupCommit: opts.engine?.groupCommit ?? 0, timing: opts.engine?.timing ?? false }) : null;
  if (writer) {
    db.close();
    db = null;
  }
  const engine = new Engine(app, db, read, accounts, opts.engine, readers, writer);
  try {
    await Promise.all([readers?.start(), writer?.thread.start()]);
  } catch (e) {
    readers?.stop();
    void writer?.stop();
    throw e;
  }
  engine.start();
  const gateway: GatewayOptions = {
    hostname: opts.hostname ?? "127.0.0.1", port: opts.port ?? 0, reusePort: false, build: opts.build ?? String(Date.now()),
    origins: opts.origins ?? [], files: opts.files ?? {}, idleTimeout: opts.idleTimeout ?? 45,
  };
  const threads = opts.workers ? await startWorkers(opts.workers, app, opts.dir, secret, engine, gateway) : null;
  const stopCheckpoints = opts.checkpointThread ? startCheckpoints(writer ?? checkpointed(db!), file) : null;
  if (threads) engine.onPosition = threads.position;
  const server = threads ? null : startGateway(accounts, localHub(engine), gateway);
  return {
    port: threads?.port ?? server!.port!, threads: threads?.threads ?? [], engine, readers, writer, accounts,
    get db() {
      return (db ??= new Db(file, false));
    },
    async stop() {
      engine.stop();
      threads?.stop();
      stopCheckpoints?.();
      await server?.stop(true);
      readers?.stop();
      await writer?.stop();
      if (engine.timing) console.log("pbsync timing:", engine.timing.report());
      read.close();
      db?.close();
    },
  };
}
