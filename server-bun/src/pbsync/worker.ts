// A socket thread (--workers): HTTP, logins, WebSocket framing, heartbeat and
// the check that a message is JSON. Calls and queries go to the engine's thread
// as they came; frames come back as finished strings, one for many sockets.
// The same file runs the thread of --checkpoint-thread.
import { join } from "node:path";
import { Accounts, type Login } from "./auth";
import { checkpointLoop } from "./checkpoint";
import { Batch, Op, readBatch } from "./channel";
import { Collection, Field, HiddenField } from "./collections";
import { Db } from "./db";
import { startGateway, type Hub, type Socket } from "./gateway";
import type { WorkerInit } from "./workers";

declare const self: Worker; // the type of a worker's global scope in Bun

function run(init: WorkerInit) {
  const collections = init.auth.map(({ name, fields }) => new Collection(name,
    Object.fromEntries(Object.entries(fields).map(([k, { type, hidden }]) => [k, hidden ? new HiddenField(type, { hidden }) : new Field(type)])), { auth: true }));
  const accounts = new Accounts(new Db(join(init.dir, "data.db"), true), collections, init.secret);
  const shared = new BigInt64Array(init.shared);
  const sockets = new Map<number, Socket>();
  let nextId = 1;

  // What arrives in one turn of the event loop goes over together.
  const out = new Batch();
  let scheduled = false;
  const post = (op: Op, ws: Socket, text: string) => {
    out.add(op, [ws.data.conn], text);
    if (scheduled) return;
    scheduled = true;
    setImmediate(() => {
      scheduled = false;
      postMessage(out.take());
    });
  };

  const hub: Hub = {
    pos: () => Number(Atomics.load(shared, 0)),
    open(ws, login: Login) {
      ws.data.conn = nextId++;
      sockets.set(ws.data.conn, ws);
      post(Op.Open, ws, JSON.stringify(login));
    },
    message: (ws, _, raw) => post(Op.Message, ws, raw),
    renew: (ws, login) => post(Op.Renew, ws, JSON.stringify(login)),
    expel: (ws, message) => post(Op.Expel, ws, message),
    gone(ws) {
      sockets.delete(ws.data.conn);
      post(Op.Gone, ws, "");
    },
  };

  self.onmessage = (e: MessageEvent<string>) => {
    readBatch(e.data, (op, ids, text) => {
      for (const id of ids) {
        const ws = sockets.get(id);
        if (!ws) continue; // closed meanwhile; the engine is being told
        if (op === Op.Send) {
          ws.sendText(text);
          continue;
        }
        ws.data.state = "ended";
        if (op === Op.Close) ws.close();
        else ws.terminate();
      }
      if (op === Op.Send) Atomics.add(shared, 1 + init.index, BigInt(ids.length));
    });
  };
  const server = startGateway(accounts, hub, init.gateway);
  postMessage({ port: server.port });
}

self.onmessage = (e: MessageEvent<WorkerInit | { checkpoint: string }>) => {
  if ("checkpoint" in e.data) checkpointLoop(e.data.checkpoint, () => postMessage("finish"));
  else run(e.data);
};
