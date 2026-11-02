import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { mutators } from "../client/mutators.js";
import { ReplicacheLite } from "../client/replicache-lite.js";
import { memoryStorage } from "../client/storage.js";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const bin = process.env.PBCHAT_BIN || path.join(root, "pbchat");

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function freePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer();
    server.on("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      const port = typeof address === "object" && address ? address.port : 0;
      server.close(() => resolve(port));
    });
  });
}

async function startServer(dir, port) {
  const child = spawn(bin, ["serve", `--http=127.0.0.1:${port}`, `--dir=${dir}`], {
    cwd: root,
    stdio: ["ignore", "pipe", "pipe"],
  });
  let log = "";
  const take = (buf) => {
    log += buf.toString();
    if (log.length > 20_000) log = log.slice(-20_000);
  };
  child.stdout.on("data", take);
  child.stderr.on("data", take);
  const base = `http://127.0.0.1:${port}`;
  const deadline = Date.now() + 20_000;
  let last = "";
  while (Date.now() < deadline) {
    if (child.exitCode != null) break;
    try {
      const res = await fetch(`${base}/api/health`);
      if (res.ok) {
        return {
          base,
          child,
          log: () => log,
          async stop() {
            if (child.exitCode != null) return;
            child.kill("SIGTERM");
            const exited = new Promise((resolve) => child.once("exit", resolve));
            const killer = setTimeout(() => child.kill("SIGKILL"), 3000);
            await exited;
            clearTimeout(killer);
          },
        };
      }
      last = `status ${res.status}`;
    } catch (err) {
      last = err instanceof Error ? err.message : String(err);
    }
    await sleep(40);
  }
  child.kill("SIGKILL");
  throw new Error(`server did not start (${last})\n${log}`);
}

async function openClient(base, extra = {}) {
  return ReplicacheLite.open({
    pushURL: `${base}/replicache-push`,
    pullURL: `${base}/replicache-pull`,
    pokeURL: `${base}/replicache-poke`,
    mutators,
    schemaVersion: "chat-v1",
    storage: memoryStorage(),
    pushDelay: 0,
    pullInterval: 60_000,
    retryBaseMs: 40,
    retryMaxMs: 250,
    ...extra,
  });
}

async function messages(rep) {
  return rep.query(async (tx) => (await tx.scan("message/")).map((row) => row.value));
}

async function waitFor(fn, ms = 8_000) {
  const start = Date.now();
  let last;
  while (Date.now() - start < ms) {
    last = await fn();
    if (last) return last;
    await sleep(25);
  }
  throw new Error(`timed out: ${JSON.stringify(last)}`);
}

test("two clients subscribe, propagate, drop, reconnect, and delete", async () => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "kindling-e2e-"));
  const port = await freePort();
  const server = await startServer(dir, port);
  const a = await openClient(server.base);
  const b = await openClient(server.base);
  try {
    await a.ready;
    await b.ready;
    const id1 = crypto.randomUUID();
    await a.mutate.createMessage({
      id: id1,
      channelID: "general",
      author: "Ada",
      body: "hello from A",
      createdAt: Date.now(),
    });
    await waitFor(async () => (await messages(b)).some((m) => m.id === id1));

    b.setConnected(false);
    const id2 = crypto.randomUUID();
    await a.mutate.createMessage({
      id: id2,
      channelID: "general",
      author: "Ada",
      body: "while B is gone",
      createdAt: Date.now(),
    });
    const id3 = crypto.randomUUID();
    await b.mutate.createMessage({
      id: id3,
      channelID: "general",
      author: "Grace",
      body: "offline from B",
      createdAt: Date.now(),
    });
    assert.equal((await messages(b)).some((m) => m.id === id3), true);
    await sleep(250);
    assert.equal((await messages(b)).some((m) => m.id === id2), false);

    b.setConnected(true);
    await waitFor(async () => {
      const am = await messages(a);
      const bm = await messages(b);
      return (
        am.some((m) => m.id === id3) &&
        bm.some((m) => m.id === id2) &&
        bm.some((m) => m.id === id3)
      );
    });

    await a.mutate.deleteMessage({ id: id1 });
    await waitFor(async () => {
      const bm = await messages(b);
      return !bm.some((m) => m.id === id1) && bm.some((m) => m.id === id2);
    });
  } finally {
    a.close();
    b.close();
    await server.stop();
    await rm(dir, { recursive: true, force: true });
  }
});

test("kill the server, send offline, restart, and converge", async () => {
  const dir = await mkdtemp(path.join(os.tmpdir(), "kindling-e2e-"));
  const port = await freePort();
  let server = await startServer(dir, port);
  const a = await openClient(server.base);
  try {
    await a.ready;
    const id1 = crypto.randomUUID();
    await a.mutate.createMessage({
      id: id1,
      channelID: "general",
      author: "Ada",
      body: "before the outage",
      createdAt: Date.now(),
    });
    await waitFor(async () => a.pendingCount() === 0);

    await server.stop();
    const id2 = crypto.randomUUID();
    await a.mutate.createMessage({
      id: id2,
      channelID: "general",
      author: "Ada",
      body: "written while the server was down",
      createdAt: Date.now(),
    });
    assert.ok(a.pendingCount() >= 1);
    assert.equal((await messages(a)).some((m) => m.id === id2), true);

    server = await startServer(dir, port);
    await waitFor(async () => a.pendingCount() === 0, 12_000);
    const b = await openClient(server.base);
    try {
      await waitFor(async () => {
        const rows = await messages(b);
        return rows.some((m) => m.id === id1) && rows.some((m) => m.id === id2);
      });
      const rows = await messages(a);
      assert.equal(rows.filter((m) => m.id === id2).length, 1);
    } finally {
      b.close();
    }
  } finally {
    a.close();
    await server.stop();
    await rm(dir, { recursive: true, force: true });
  }
});
