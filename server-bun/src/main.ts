// The demo server's command line; the same as the Go server's as far as tests and benchmarks use it.
import indexHtml from "../../server/web/index.html" with { type: "text" };
// @ts-expect-error: the page has no types
import appJs from "../../server/web/app.js" with { type: "text" };
import clientJs from "../../client/pbsync.js" with { type: "text" };
import { app } from "./demo/app";
import { benchApp, seedBench } from "./demo/bench";
import { seed } from "./demo/seed";
import { startServer } from "./pbsync";

declare const BUILD_ID: string | undefined; // set by build.sh
const build = typeof BUILD_ID === "string" ? BUILD_ID : "dev-" + Date.now();

// In an executable all modules are one file at the root, and build.sh adds this one as another.
const THREAD = new URL("./thread.ts", import.meta.url).href;

const html = "text/html; charset=utf-8", js = "text/javascript; charset=utf-8";
const files = {
  "/": { type: html, body: indexHtml as unknown as string },
  "/index.html": { type: html, body: indexHtml as unknown as string },
  "/app.js": { type: js, body: appJs as unknown as string },
  "/pbsync.js": { type: js, body: clientJs as unknown as string },
};

const usage = `usage:
  pbsync-server-bun seed  --dir D [--agents 500] [--conversations 200] [--messages 100]
  pbsync-server-bun serve --dir D [--http 127.0.0.1:8090] [--group-commit N] [--workers N] [--readers N] [--writer-thread] [--checkpoint-thread] [--origins a,b] [--verify] [--timing]
  both: [--bench-app], the app of bench/real*.go; seed: [--items 50] [--big-items 20000]`;

const switches = new Set(["dev", "verify", "timing", "prepare", "raw-send", "checkpoint-thread", "bench-app", "writer-thread"]); // flags that may stand without a value
const known = new Set(["dir", "http", "group-commit", "origins", "verify", "timing", "agents", "conversations", "messages", "idle-timeout", "workers", "checkpoint-thread", "readers", "writer-thread", "bench-app", "items", "big-items"]);

function parseFlags(argv: string[]): Map<string, string> {
  const flags = new Map<string, string>();
  for (let i = 0; i < argv.length; i++) {
    const m = /^--?([a-z-]+)(?:=(.*))?$/s.exec(argv[i]!);
    if (!m) throw new Error(`unexpected argument ${argv[i]}`);
    const name = m[1]!;
    flags.set(name, m[2] ?? (switches.has(name) ? "true" : argv[++i] ?? ""));
  }
  return flags;
}

async function main() {
  const [command, ...rest] = process.argv.slice(2);
  const flags = parseFlags(rest);
  const str = (name: string, or: string) => flags.get(name) ?? or;
  const num = (name: string, or: number) => {
    const n = Number(flags.get(name) ?? or);
    if (!Number.isInteger(n) || n < 0) throw new Error(`--${name} must be a whole number`);
    return n;
  };
  const on = (name: string) => str(name, "false") === "true";
  const dir = str("dir", "pb_data");
  if (command === "seed") {
    seed(dir, num("agents", 500), num("conversations", 200), num("messages", 100));
    if (on("bench-app")) seedBench(dir, num("items", 50), num("big-items", 20_000));
    return;
  }
  if (command !== "serve") {
    console.error(usage);
    process.exit(2);
  }
  const [hostname, port] = str("http", "127.0.0.1:8090").split(/:(?=\d+$)/) as [string, string | undefined];
  const origins = str("origins", "*").split(",");
  const server = await startServer(on("bench-app") ? benchApp : app, {
    dir, hostname, port: Number(port ?? 8090), build, files, origins: origins.includes("*") ? [] : origins, idleTimeout: num("idle-timeout", 45), workers: num("workers", 0), checkpointThread: on("checkpoint-thread"),
    readers: num("readers", 0), writerThread: on("writer-thread"), appModule: { url: THREAD, app: on("bench-app") ? "bench" : "demo" },
    engine: {
      groupCommit: num("group-commit", 0), verify: on("verify"), timing: on("timing"),
      onVerifyFail(message) { // the flag exists to find bugs in the engine
        console.error("pbsync: verify failed:", message);
        process.exit(1);
      },
    },
  });
  const ignored = [...flags.keys()].filter((k) => !known.has(k));
  console.log(`pbsync: bun ${Bun.version}, build ${build}, http://${hostname}:${server.port}, group-commit=${num("group-commit", 0)}, workers=${num("workers", 0)}, readers=${num("readers", 0)}, writer-thread=${on("writer-thread")}, checkpoint-thread=${on("checkpoint-thread")}` +
    ` BUN_OPTIONS=${JSON.stringify(process.env.BUN_OPTIONS ?? "")} execArgv=${JSON.stringify(process.execArgv)}` +
    (ignored.length ? `; ignored flags: ${ignored.join(" ")}` : ""));
  const stop = async () => {
    await server.stop();
    process.exit(0);
  };
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
}

main().catch((e) => {
  console.error("pbsync-server-bun:", e instanceof Error ? e.message : e);
  process.exit(1);
});
