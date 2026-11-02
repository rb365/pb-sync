import { spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  connectAccount,
  createHarbor,
  loadWorkspace,
  postMessage,
  reconnect,
  waitForBody,
} from "../src/node-sync.mjs";

const here = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(here, "../..");
const port = process.env.JAZZPB_PORT || "43119";
const bin = process.env.JAZZPB_BIN || path.join(root, "jazzpb");
const externalURL = process.env.JAZZPB_URL || "";

async function waitForHealth(base, child) {
  const deadline = Date.now() + 15000;
  let last = "";
  while (Date.now() < deadline) {
    if (child && child.exitCode != null) {
      throw new Error(`jazzpb exited ${child.exitCode} before health: ${last}`);
    }
    try {
      const res = await fetch(`${base}/health`);
      if (res.ok) return;
      last = `status ${res.status}`;
    } catch (err) {
      last = err instanceof Error ? err.message : String(err);
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`health check failed: ${last}`);
}

async function main() {
  let child = null;
  let dir = "";
  let base = externalURL;
  if (!base) {
    dir = await mkdtemp(path.join(tmpdir(), "jazzpb-e2e-"));
    base = `http://127.0.0.1:${port}`;
    child = spawn(bin, ["serve", "--http", `127.0.0.1:${port}`, "--dir", dir], {
      stdio: ["ignore", "pipe", "pipe"],
    });
    let logs = "";
    child.stdout.on("data", (chunk) => {
      logs += chunk;
    });
    child.stderr.on("data", (chunk) => {
      logs += chunk;
    });
    try {
      await waitForHealth(base, child);
    } catch (err) {
      console.error(logs);
      throw err;
    }
  }
  const wsURL = base.replace(/^http/, "ws") + "/sync";
  try {
    const ada = await connectAccount(wsURL, "Ada");
    const basil = await connectAccount(wsURL, "Basil");
    const workspace = createHarbor(ada.account);
    const channel = workspace.channels[0];
    if (!channel?.$isLoaded) {
      throw new Error("general channel was not created");
    }
    postMessage(channel, ada.account, "first light");
    await workspace.$jazz.waitForSync({ timeout: 30000 });

    const loaded = await loadWorkspace(basil.account, workspace.$jazz.id);
    const first = loaded.channels[0];
    if (!first?.$isLoaded || first.messages[0]?.body !== "first light") {
      throw new Error(`load did not return the first message: ${JSON.stringify(first)}`);
    }

    const live = waitForBody(basil.account, channel.$jazz.id, "live-1");
    postMessage(channel, ada.account, "live-1");
    await live;

    const seenWhileDown = waitForBody(basil.account, channel.$jazz.id, "offline-1", 800).then(
      () => true,
      () => false,
    );
    basil.ws.close();
    await new Promise((resolve) => basil.ws.once("close", resolve));
    postMessage(channel, ada.account, "offline-1");
    if (await seenWhileDown) {
      throw new Error("Basil received a message while the socket was down");
    }

    const caughtUp = waitForBody(basil.account, channel.$jazz.id, "offline-1", 20000);
    await reconnect(basil.account, basil.ws, wsURL);
    await caughtUp;
    console.log("e2e ok: load, live, offline, reconnect");
  } finally {
    if (child) {
      child.kill("SIGTERM");
      await new Promise((resolve) => child.once("exit", resolve));
    }
    if (dir) await rm(dir, { recursive: true, force: true });
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
