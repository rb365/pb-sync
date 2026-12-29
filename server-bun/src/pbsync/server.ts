// Puts the pieces together: database, engine and gateway, on one thread or several.
import { mkdirSync } from "node:fs";
import { join } from "node:path";
import type { AppDef } from "./app";
import { Accounts, loadSecret } from "./auth";
import type { Conn, Port } from "./conn";
import { startCheckpoints } from "./checkpoint";
import { createTables, Db, installTriggers } from "./db";
import { Engine, type EngineOptions } from "./engine";
import { startGateway, type GatewayOptions, type Hub, type Socket } from "./gateway";
import { startWorkers } from "./workers";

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
  engine?: Partial<EngineOptions>;
}

export interface RunningServer {
  port: number;
  engine: Engine;
  /** The write connection, for tests and scripts; the loop sees what is written after at most EngineOptions.poll. */
  db: Db;
  accounts: Accounts;
  /** The socket threads. */
  threads: Worker[];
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
    message: (ws, m) => engine.message(ws.data.conn as Conn, m),
    renew: (ws, l) => engine.renew(ws.data.conn, l),
    expel: (ws, message) => engine.expel(ws.data.conn, message),
    gone: (ws) => engine.gone(ws.data.conn),
  };
}

export async function startServer(app: AppDef, opts: ServerOptions): Promise<RunningServer> {
  const db = openDatabase(app, opts.dir);
  installTriggers(db, app.collections);
  const file = join(opts.dir, "data.db");
  const read = new Db(file, true);
  const secret = loadSecret(opts.dir);
  const accounts = new Accounts(read, app.collections, secret);
  const engine = new Engine(app, db, read, accounts, opts.engine);
  engine.start();
  const gateway: GatewayOptions = {
    hostname: opts.hostname ?? "127.0.0.1", port: opts.port ?? 0, reusePort: false, build: opts.build ?? String(Date.now()),
    origins: opts.origins ?? [], files: opts.files ?? {}, idleTimeout: opts.idleTimeout ?? 45,
  };
  const threads = opts.workers ? await startWorkers(opts.workers, app, opts.dir, secret, engine, gateway) : null;
  const stopCheckpoints = opts.checkpointThread ? startCheckpoints(db, file) : null;
  if (threads) engine.onPosition = threads.position;
  const server = threads ? null : startGateway(accounts, localHub(engine), gateway);
  return {
    port: threads?.port ?? server!.port!, threads: threads?.threads ?? [], engine, db, accounts,
    async stop() {
      engine.stop();
      threads?.stop();
      stopCheckpoints?.();
      await server?.stop(true);
      if (engine.timing) console.log("pbsync timing:", engine.timing.report());
      read.close();
      db.close();
    },
  };
}
