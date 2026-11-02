// End-to-end bench for the Kindling server.
// Measures the binary and the sync protocol, not a microbenchmark of SQLite.
//
//   node bench/bench.mjs
//
// Writes bench/latest.json and docs/RESULTS.md.

import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { performance } from "node:perf_hooks";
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

function percentile(samples, p) {
  const sorted = [...samples].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx];
}

function median(samples) {
  const sorted = [...samples].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  if (sorted.length % 2) return sorted[mid];
  return (sorted[mid - 1] + sorted[mid]) / 2;
}

function fmt(n, digits = 1) {
  if (n == null || Number.isNaN(n)) return "n/a";
  return n.toFixed(digits);
}

async function stopChild(child) {
  if (!child || child.exitCode != null) return;
  child.kill("SIGTERM");
  const exited = new Promise((resolve) => child.once("exit", resolve));
  const killer = setTimeout(() => child.kill("SIGKILL"), 3000);
  await exited;
  clearTimeout(killer);
}

function spawnServer(dir, port) {
  const child = spawn(bin, ["serve", `--http=127.0.0.1:${port}`, `--dir=${dir}`], {
    cwd: root,
    stdio: ["ignore", "pipe", "pipe"],
  });
  let log = "";
  const take = (buf) => {
    log += buf.toString();
    if (log.length > 30_000) log = log.slice(-30_000);
  };
  child.stdout.on("data", take);
  child.stderr.on("data", take);
  return { child, base: `http://127.0.0.1:${port}`, log: () => log };
}

async function waitHealth(base, child, log, timeoutMs = 20_000) {
  const deadline = Date.now() + timeoutMs;
  let last = "";
  while (Date.now() < deadline) {
    if (child.exitCode != null) break;
    try {
      const res = await fetch(`${base}/api/health`);
      if (res.ok) return;
      last = `status ${res.status}`;
    } catch (err) {
      last = err instanceof Error ? err.message : String(err);
    }
    await sleep(20);
  }
  throw new Error(`server did not start (${last})\n${log()}`);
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
    retryMaxMs: 300,
    ...extra,
  });
}

async function messages(rep) {
  return rep.query(async (tx) => (await tx.scan("message/")).map((row) => row.value));
}

async function waitFor(fn, ms, label) {
  const start = Date.now();
  let last;
  while (Date.now() - start < ms) {
    last = await fn();
    if (last) return last;
    await sleep(20);
  }
  throw new Error(`${label || "wait"} timed out: ${JSON.stringify(last)}`);
}

async function setWindow(base, profileID, messageLimit) {
  const res = await fetch(`${base}/api/bench/window`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ profileID, messageLimit }),
  });
  if (!res.ok) throw new Error(`window ${res.status} ${await res.text()}`);
}

function rssKB(pid) {
  const status = readFileSync(`/proc/${pid}/status`, "utf8");
  const rss = Number(status.match(/VmRSS:\s+(\d+)/)[1]);
  const hwm = Number(status.match(/VmHWM:\s+(\d+)/)[1]);
  return { rss, hwm };
}

async function coldStarts(n) {
  const samples = [];
  for (let i = 0; i < n; i++) {
    const dir = mkdtempSync(path.join(os.tmpdir(), "kindling-cold-"));
    const port = await freePort();
    const started = spawnServer(dir, port);
    const t0 = performance.now();
    try {
      await waitHealth(started.base, started.child, started.log);
      samples.push(performance.now() - t0);
    } finally {
      await stopChild(started.child);
      rmSync(dir, { recursive: true, force: true });
    }
  }
  return samples;
}

async function messageRoundTrip(a, b, channelID) {
  const id = crypto.randomUUID();
  let resolve;
  const done = new Promise((r) => {
    resolve = r;
  });
  const unsub = b.subscribe(
    async (tx) => (await tx.scan("message/")).some((row) => row.value.id === id),
    (yes) => {
      if (yes) resolve(true);
    },
  );
  const t0 = performance.now();
  await a.mutate.createMessage({
    id,
    channelID,
    author: "Ada",
    body: "ping",
    createdAt: Date.now(),
  });
  const timeout = setTimeout(() => resolve(false), 8_000);
  const ok = await done;
  clearTimeout(timeout);
  unsub();
  if (!ok) throw new Error("latency sample missed the second client");
  return performance.now() - t0;
}

async function measureInitialLoad() {
  console.log("seed 5000 + initial load...");
  const dir = mkdtempSync(path.join(os.tmpdir(), "kindling-load-"));
  const port = await freePort();
  const server = spawnServer(dir, port);
  try {
    await waitHealth(server.base, server.child, server.log);
    const seedRes = await fetch(`${server.base}/api/bench/seed`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        channelID: "bench",
        channelName: "Bench",
        messages: 5000,
        startCreatedAt: 1_700_000_000_000,
      }),
    });
    if (!seedRes.ok) throw new Error(await seedRes.text());
    const seeded = await seedRes.json();

    let firstPullBytes = 0;
    const origFetch = globalThis.fetch;
    let counted = false;
    globalThis.fetch = async (...args) => {
      const res = await origFetch(...args);
      const url = String(args[0] ?? args[0]);
      if (!counted && url.includes("/replicache-pull")) {
        counted = true;
        firstPullBytes = (await res.clone().arrayBuffer()).byteLength;
      }
      return res;
    };
    const loadStart = performance.now();
    const loader = await openClient(server.base, {
      profileID: `load-${crypto.randomUUID()}`,
    });
    try {
      await loader.ready;
      const rows = (await messages(loader)).filter((m) => m.channelID === "bench");
      const loadMs = performance.now() - loadStart;
      if (rows.length !== 120) throw new Error(`expected 120 bench messages, got ${rows.length}`);
      if (!rows.some((m) => m.id === seeded.newestID)) throw new Error("newest seed missing");
      if (rows.some((m) => m.id === "s000000")) throw new Error("oldest seed was included");
      console.log(`initial load ${fmt(loadMs, 0)} ms, ${firstPullBytes} bytes, ${rows.length} messages`);
      return {
        seeded: 5000,
        received: rows.length,
        ms: loadMs,
        firstPullBytes,
        newestID: seeded.newestID,
      };
    } finally {
      globalThis.fetch = origFetch;
      loader.close();
    }
  } finally {
    await stopChild(server.child);
    rmSync(dir, { recursive: true, force: true });
  }
}

async function run() {
  const binaryBytes = statSync(bin).size;
  console.log(`binary ${binaryBytes} bytes`);

  console.log("cold starts...");
  const cold = await coldStarts(5);

  const dir = mkdtempSync(path.join(os.tmpdir(), "kindling-bench-"));
  const port = await freePort();
  const server = spawnServer(dir, port);
  const results = {
    binaryBytes,
    coldStartMs: cold,
  };
  try {
    await waitHealth(server.base, server.child, server.log);
    await sleep(3000);
    const idle = rssKB(server.child.pid);
    results.idleRssKB = idle.rss;
    results.idleHwmKB = idle.hwm;
    console.log(`idle RSS ${idle.rss} kB`);

    const aProfile = `bench-a-${crypto.randomUUID()}`;
    const bProfile = `bench-b-${crypto.randomUUID()}`;
    await setWindow(server.base, aProfile, 0);
    await setWindow(server.base, bProfile, 0);
    const a = await openClient(server.base, { profileID: aProfile });
    const b = await openClient(server.base, { profileID: bProfile });
    try {
      await a.ready;
      await b.ready;

      console.log("latency x200...");
      for (let i = 0; i < 20; i++) await messageRoundTrip(a, b, "general");
      const samples = [];
      for (let i = 0; i < 200; i++) samples.push(await messageRoundTrip(a, b, "general"));
      results.latency = {
        n: samples.length,
        p50: percentile(samples, 50),
        p95: percentile(samples, 95),
        min: Math.min(...samples),
        max: Math.max(...samples),
      };
      console.log(`latency p50 ${fmt(results.latency.p50)} p95 ${fmt(results.latency.p95)}`);

      console.log("burst 1000...");
      a.holdSync(true);
      const burstIDs = [];
      const burstStart = performance.now();
      for (let i = 0; i < 1000; i++) {
        const id = crypto.randomUUID();
        burstIDs.push(id);
        await a.mutate.createMessage({
          id,
          channelID: "general",
          author: "Ada",
          body: `burst ${i}`,
          createdAt: Date.now(),
        });
      }
      const queuedAt = performance.now();
      a.holdSync(false);
      await waitFor(async () => {
        const rows = await messages(b);
        const have = new Set(rows.map((m) => m.id));
        return burstIDs.every((id) => have.has(id));
      }, 60_000, "burst");
      const burstEnd = performance.now();
      results.burst = {
        messages: 1000,
        e2eMs: burstEnd - burstStart,
        queueMs: queuedAt - burstStart,
        perSec: 1000 / ((burstEnd - burstStart) / 1000),
      };
      console.log(`burst ${fmt(results.burst.perSec)} msg/s (${fmt(results.burst.e2eMs, 0)} ms)`);

      console.log("catch-up 500...");
      b.setConnected(false);
      a.holdSync(true);
      const missed = [];
      for (let i = 0; i < 500; i++) {
        const id = crypto.randomUUID();
        missed.push(id);
        await a.mutate.createMessage({
          id,
          channelID: "general",
          author: "Ada",
          body: `missed ${i}`,
          createdAt: Date.now(),
        });
      }
      a.holdSync(false);
      await waitFor(async () => a.pendingCount() === 0, 30_000, "sender catch-up confirm");
      const catchStart = performance.now();
      b.setConnected(true);
      await waitFor(async () => {
        const have = new Set((await messages(b)).map((m) => m.id));
        return missed.every((id) => have.has(id));
      }, 30_000, "catch-up");
      results.catchUp = { messages: 500, ms: performance.now() - catchStart };
      console.log(`catch-up ${fmt(results.catchUp.ms, 0)} ms`);
    } finally {
      a.close();
      b.close();
    }

    const after = rssKB(server.child.pid);
    results.rssAfterWorkKB = after.rss;
  } finally {
    await stopChild(server.child);
    rmSync(dir, { recursive: true, force: true });
  }

  results.initialLoad = await measureInitialLoad();

  const meminfo = readFileSync("/proc/meminfo", "utf8");
  const memTotal = meminfo.match(/MemTotal:\s+(\d+)/);
  const cpuinfo = readFileSync("/proc/cpuinfo", "utf8");
  const model = (cpuinfo.match(/model name\s+:\s+(.*)/) || [])[1] || os.cpus()[0].model;
  results.hardware = {
    uname: `${os.type()} ${os.release()} ${os.arch()}`,
    cpu: model.trim(),
    cpus: os.cpus().length,
    memTotalKB: memTotal ? Number(memTotal[1]) : Math.round(os.totalmem() / 1024),
    go: process.env.GO_VERSION || "",
    node: process.version,
  };

  const out = path.join(root, "bench", "latest.json");
  writeFileSync(out, JSON.stringify(results, null, 2));
  writeFileSync(path.join(root, "docs", "RESULTS.md"), render(results));
  console.log(`wrote ${out}`);
}

function render(r) {
  const mb = r.binaryBytes / (1024 * 1024);
  const coldMed = median(r.coldStartMs);
  return `# Results

Measured on this machine with \`node bench/bench.mjs\` against the \`pbchat\` binary. The binary had already been executed earlier in the session, so these cold starts are process start plus a fresh SQLite directory, not a cold page cache. Each cold start uses its own data directory. The sync numbers are end to end through the same client the UI uses: local mutate, HTTP push, server poke over SSE, HTTP pull, rebase.

## Hardware

| | |
| --- | --- |
| OS | ${r.hardware.uname} |
| CPU | ${r.hardware.cpu} × ${r.hardware.cpus} |
| MemTotal | ${fmt(r.hardware.memTotalKB / 1024 / 1024, 1)} GiB |
| Go | ${r.hardware.go || "n/a"} |
| Node | ${r.hardware.node} |

Guest is KVM. \`MemTotal\` is what the guest reports; a hypervisor balloon can make \`free\` look tighter than the process RSS.

## Summary

| Measurement | Result |
| --- | --- |
| Binary size (\`CGO_ENABLED=0\`, \`-ldflags="-s -w"\`) | ${fmt(mb, 2)} MiB (${r.binaryBytes} bytes) |
| Idle RSS | ${fmt(r.idleRssKB / 1024, 1)} MiB |
| Cold start to first \`/api/health\` 200, median of 5 | ${fmt(coldMed, 1)} ms |
| Write → second client, p50 / p95, n=200 | ${fmt(r.latency.p50, 1)} ms / ${fmt(r.latency.p95, 1)} ms |
| 1,000-message burst, second client caught up | ${fmt(r.burst.perSec, 0)} msg/s end to end (${fmt(r.burst.e2eMs, 0)} ms). ${fmt(r.burst.e2eMs - r.burst.queueMs, 0)} ms of that is after the local queue was released |
| Initial load, newest 120 of 5,000 | ${fmt(r.initialLoad.ms, 1)} ms, ${r.initialLoad.received} rows, ${r.initialLoad.firstPullBytes} bytes on the first pull |
| Reconnect catch-up after 500 missed messages | ${fmt(r.catchUp.ms, 1)} ms |

## How each number was taken

**Binary size.** \`ls\` of the embedded binary. PocketBase compiles in its admin UI, which dominates the size. The chat UI is embedded too and is small next to that.

**Idle RSS.** \`VmRSS\` from \`/proc/<pid>/status\` three seconds after the first health check, before seed or chat traffic. After the workload RSS was ${fmt(r.rssAfterWorkKB / 1024, 1)} MiB. Peak during the run (\`VmHWM\` at idle sample) was ${fmt(r.idleHwmKB / 1024, 1)} MiB.

**Cold start.** Five processes, fresh directories. Samples: ${r.coldStartMs.map((n) => fmt(n, 1)).join(" ms, ")} ms. Median ${fmt(coldMed, 1)} ms, min ${fmt(Math.min(...r.coldStartMs), 1)} ms, max ${fmt(Math.max(...r.coldStartMs), 1)} ms. The timer starts at \`spawn\` and stops at the first HTTP 200 from \`/api/health\`. That includes PocketBase bootstrap, schema migrate, and the demo superuser.

**Latency.** Two clients with the per-profile message window set to 0 (full history) so samples are not mixed with window eviction. Twenty warm-up messages, then 200. Each sample is the time from \`mutate.createMessage\` on client A until client B's subscription observes that id. p50 ${fmt(r.latency.p50, 2)} ms, p95 ${fmt(r.latency.p95, 2)} ms, min ${fmt(r.latency.min, 2)} ms, max ${fmt(r.latency.max, 2)} ms.

**Burst.** Client A queued 1,000 mutations locally with sync held, then released. They go out as one push. Throughput is 1,000 divided by the wall time from the first local mutate until client B's view contains every id. Queue time on A was ${fmt(r.burst.queueMs, 0)} ms of that ${fmt(r.burst.e2eMs, 0)} ms.

**Initial load.** A separate profile with the default window of 120 pulled a channel of 5,000 seeded messages. The timed interval is client open through the first successful pull. The view contained ${r.initialLoad.received} of those messages, including \`${r.initialLoad.newestID}\`, and not \`s000000\`. First pull body: ${r.initialLoad.firstPullBytes} bytes. This is the row-version client view doing its job: the other 4,880 rows stay in SQLite and are not shipped.

**Catch-up.** Client B dropped its connection. Client A committed 500 messages (one batched push) while B was offline. The timer starts when B reconnects and stops when all 500 ids are in B's view. Window was unlimited, so this is a real 500-row patch, not a 120-row window replacement.

## Strategy note

Row versioning is why the initial load can be 120 rows out of 5,000. A global version cookie would have shipped the whole channel. The catch-up number above deliberately turns the window off so "500 missed messages" means 500 messages arrived.
`;
}

run().catch((err) => {
  console.error(err);
  process.exit(1);
});
