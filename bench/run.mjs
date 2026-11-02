import { spawn } from "node:child_process";
import { mkdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const outDir = path.join(root, "bench", "out");
mkdirSync(outDir, { recursive: true });

function read(file) {
  try {
    return readFileSync(file, "utf8");
  } catch {
    return "";
  }
}

function rssBytes(pid) {
  const status = read(`/proc/${pid}/status`);
  const match = status.match(/VmRSS:\s+(\d+)\s+kB/);
  return match ? Number(match[1]) * 1024 : null;
}

function hardware() {
  const cpuinfo = read("/proc/cpuinfo");
  const model = cpuinfo.match(/model name\s+:\s+(.*)/)?.[1] ?? "unknown";
  const mem = read("/proc/meminfo");
  const total = mem.match(/MemTotal:\s+(\d+)\s+kB/)?.[1];
  return {
    uname: read("/proc/sys/kernel/osrelease").trim(),
    model,
    cpus: cpuinfo.split("processor").length - 1,
    bogomips: cpuinfo.match(/bogomips\s+:\s+(.*)/i)?.[1] ?? "",
    memTotalBytes: total ? Number(total) * 1024 : null,
  };
}

function du(paths) {
  return new Promise((resolve) => {
    const child = spawn("du", ["-sb", ...paths], { cwd: root });
    let out = "";
    child.stdout.on("data", (chunk) => {
      out += chunk;
    });
    child.on("close", () => {
      const rows = out
        .trim()
        .split("\n")
        .filter(Boolean)
        .map((line) => {
          const [bytes, file] = line.split("\t");
          return { path: file, bytes: Number(bytes) };
        });
      resolve(rows);
    });
  });
}

async function waitHealth(url, child, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  let last = "";
  while (Date.now() < deadline) {
    if (child.exitCode != null) throw new Error(`exited ${child.exitCode}: ${last}`);
    try {
      const res = await fetch(url);
      if (res.ok) return;
      last = String(res.status);
    } catch (err) {
      last = err instanceof Error ? err.message : String(err);
    }
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  throw new Error(last || "health timeout");
}

function stop(child) {
  if (!child || child.exitCode != null) return Promise.resolve();
  child.kill("SIGTERM");
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      resolve();
    }, 3000);
    child.once("exit", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

async function coldStarts(spawnServer, samples = 5) {
  const times = [];
  for (let i = 0; i < samples; i++) {
    const dir = await mkdtemp(path.join(tmpdir(), "jazz-cold-"));
    const started = performance.now();
    const child = spawnServer(dir);
    try {
      await waitHealth(child.health, child.proc, 20000);
      times.push(performance.now() - started);
    } finally {
      await stop(child.proc);
      await rm(dir, { recursive: true, force: true });
    }
    console.error(`cold ${i + 1}: ${times[times.length - 1].toFixed(1)}ms`);
  }
  const sorted = [...times].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  const median = sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
  return { samples: times, medianMs: median };
}

async function runSession(base) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path.join(root, "web/bench/session.mjs"), base], {
      cwd: root,
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => {
      stdout += chunk;
    });
    child.stderr.on("data", (chunk) => {
      stderr += chunk;
      process.stderr.write(chunk);
    });
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error(`session timeout\n${stderr}`));
    }, 12 * 60 * 1000);
    child.on("close", (code) => {
      clearTimeout(timer);
      if (code !== 0) {
        reject(new Error(`session exit ${code}\n${stderr}\n${stdout}`));
        return;
      }
      const line = stdout.trim().split("\n").filter(Boolean).pop();
      resolve(JSON.parse(line));
    });
  });
}

async function benchOne(name, spawnServer) {
  console.error(`\n=== ${name} cold start ===`);
  const cold = await coldStarts(spawnServer);
  const dir = await mkdtemp(path.join(tmpdir(), `jazz-bench-${name}-`));
  const child = spawnServer(dir);
  try {
    await waitHealth(child.health, child.proc, 20000);
    await new Promise((resolve) => setTimeout(resolve, 1000));
    const idleRss = rssBytes(child.proc.pid);
    console.error(`idle RSS ${idleRss}`);
    console.error(`=== ${name} session ===`);
    const session = await runSession(child.base);
    return { cold, idleRssBytes: idleRss, session };
  } finally {
    await stop(child.proc);
    await rm(dir, { recursive: true, force: true });
  }
}

function jazzpb(dir) {
  const port = 43131;
  const proc = spawn(path.join(root, "jazzpb"), ["serve", "--http", `127.0.0.1:${port}`, "--dir", dir], {
    stdio: "ignore",
  });
  return { proc, health: `http://127.0.0.1:${port}/health`, base: `http://127.0.0.1:${port}` };
}

function jazzRun(dir) {
  const port = 43132;
  const db = path.join(dir, "storage.db");
  writeFileSync(db, "");
  const proc = spawn(
    process.execPath,
    [
      path.join(root, "web/node_modules/jazz-run/dist/index.js"),
      "sync",
      "--host",
      "127.0.0.1",
      "--port",
      String(port),
      "--db",
      db,
    ],
    { stdio: "ignore", cwd: dir },
  );
  return { proc, health: `http://127.0.0.1:${port}/health`, base: `http://127.0.0.1:${port}` };
}

const report = {
  hardware: hardware(),
  node: process.version,
  binary: {
    jazzpbBytes: statSync(path.join(root, "jazzpb")).size,
    nodeBytes: statSync(process.execPath).size,
  },
  packages: await du([
    "web/node_modules/jazz-run",
    "web/node_modules/cojson",
    "web/node_modules/cojson-storage-sqlite",
    "web/node_modules/cojson-transport-ws",
    "web/node_modules/cojson-core-wasm",
  ]),
};

try {
  report.jazzpb = await benchOne("jazzpb", jazzpb);
} catch (err) {
  report.jazzpbError = err instanceof Error ? err.stack : String(err);
  console.error(report.jazzpbError);
}
try {
  report.jazzRun = await benchOne("jazz-run", jazzRun);
} catch (err) {
  report.jazzRunError = err instanceof Error ? err.stack : String(err);
  console.error(report.jazzRunError);
}

writeFileSync(path.join(outDir, "results.json"), JSON.stringify(report, null, 2));
console.log(JSON.stringify(report, null, 2));
if (report.jazzpbError || report.jazzRunError) process.exit(1);
