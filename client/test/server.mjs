// Starts a real pbsync server (built from ../server) on a free port with a
// small seeded data set, for the Node client tests and the browser check.
import { spawn, execFileSync } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const serverDir = join(here, "..", "..", "server");

function freePort() {
  return new Promise((resolve) => {
    const s = createServer();
    s.listen(0, "127.0.0.1", () => {
      const { port } = s.address();
      s.close(() => resolve(port));
    });
  });
}

export async function startServer({ agents = 5, conversations = 4, messages = 3, args = [] } = {}) {
  const base = process.env.PBSYNC_TMP || tmpdir();
  const dir = mkdtempSync(join(base, "pbsync-test-"));
  let bin = process.env.PBSYNC_BIN;
  if (!bin) {
    bin = join(dir, "server");
    execFileSync("go", ["build", "-o", bin, "."], { cwd: serverDir, stdio: "inherit" });
  }
  const data = join(dir, "pb_data");
  execFileSync(bin, ["seed", "--dir", data, "--agents", String(agents), "--conversations", String(conversations), "--messages", String(messages)]);
  const port = await freePort();
  const more = (process.env.PBSYNC_ARGS ?? "").split(" ").filter(Boolean); // for example "--readers 1 --writer-thread"
  const proc = spawn(bin, ["serve", "--dir", data, "--http", `127.0.0.1:${port}`, ...args, ...more], { stdio: ["ignore", "pipe", "pipe"] });
  let log = "";
  proc.stdout.on("data", (d) => (log += d));
  proc.stderr.on("data", (d) => (log += d));
  const http = `http://127.0.0.1:${port}`;
  for (let i = 0; ; i++) {
    try {
      const r = await fetch(`${http}/api/health`);
      if (r.ok) break;
    } catch {}
    if (i > 100 || proc.exitCode !== null) throw new Error("server did not start:\n" + log);
    await new Promise((r) => setTimeout(r, 100));
  }
  return {
    http,
    ws: `ws://127.0.0.1:${port}/sync`,
    log: () => log,
    async login(n) {
      const r = await fetch(`${http}/api/collections/users/auth-with-password`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ identity: `agent${String(n).padStart(4, "0")}@bench.test`, password: "benchpass123" }),
      });
      if (!r.ok) throw new Error("login failed: " + (await r.text()));
      return (await r.json()).token;
    },
    async stop() {
      proc.kill("SIGTERM");
      await new Promise((r) => (proc.exitCode !== null ? r() : proc.on("exit", r)));
      rmSync(dir, { recursive: true, force: true });
    },
  };
}
