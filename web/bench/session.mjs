import { performance } from "node:perf_hooks";
import {
  Channel,
  Message,
  Workspace,
  connectAccount,
  createHarbor,
  postMessage,
  reconnect,
} from "../src/node-sync.mjs";

const base = process.argv[2];
if (!base) {
  console.error("usage: node web/bench/session.mjs http://127.0.0.1:port");
  process.exit(2);
}
const wsURL = base.replace(/^http/, "ws") + "/sync";

function log(message) {
  console.error(message);
}

function hasBody(channel, body) {
  if (!channel?.$isLoaded || !channel.messages?.$isLoaded) return false;
  for (let i = 0; i < channel.messages.length; i++) {
    const msg = channel.messages[i];
    if (msg?.$isLoaded && msg.body === body) return true;
  }
  return false;
}

function loadedCount(channel) {
  if (!channel?.$isLoaded || !channel.messages?.$isLoaded) return 0;
  let n = 0;
  for (let i = 0; i < channel.messages.length; i++) {
    if (channel.messages[i]?.$isLoaded) n++;
  }
  return n;
}

function watchChannel(account, channelId) {
  let current = null;
  const waiters = new Set();
  const unsub = Channel.subscribe(
    channelId,
    {
      loadAs: account,
      resolve: { messages: { $each: true } },
      onError: (value) => log(`subscribe error ${channelId} ${value?.$jazz?.loadingState}`),
    },
    (value) => {
      current = value;
      for (const waiter of [...waiters]) waiter();
    },
  );
  function when(predicate, timeoutMs, label) {
    if (current && predicate(current)) return Promise.resolve();
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        waiters.delete(check);
        reject(new Error(`timeout waiting for ${label}`));
      }, timeoutMs);
      function check() {
        if (current && predicate(current)) {
          clearTimeout(timer);
          waiters.delete(check);
          resolve();
        }
      }
      waiters.add(check);
    });
  }
  return { unsub, when, snapshot: () => current };
}

function percentile(sorted, p) {
  if (sorted.length === 0) return null;
  const rank = (sorted.length - 1) * p;
  const lo = Math.floor(rank);
  const hi = Math.ceil(rank);
  if (lo === hi) return sorted[lo];
  return sorted[lo] + (sorted[hi] - sorted[lo]) * (rank - lo);
}

async function addChannel(workspace, name) {
  const index = workspace.channels.length;
  workspace.channels.$jazz.push({ name, messages: [] });
  const channel = workspace.channels[index];
  await channel.$jazz.waitForSync({ timeout: 60000 });
  return channel;
}

async function main() {
  log("connecting accounts");
  const ada = await connectAccount(wsURL, "Ada");
  const basil = await connectAccount(wsURL, "Basil");
  const workspace = createHarbor(ada.account);
  const latencyChannel = workspace.channels[0];
  await workspace.$jazz.waitForSync({ timeout: 60000 });

  const latencyWatch = watchChannel(basil.account, latencyChannel.$jazz.id);
  await latencyWatch.when((value) => value.$isLoaded, 20000, "latency channel");

  const samples = [];
  for (let i = 0; i < 200; i++) {
    const body = `lat-${i}`;
    const pending = latencyWatch.when((value) => hasBody(value, body), 20000, body);
    const started = performance.now();
    postMessage(latencyChannel, ada.account, body);
    await pending;
    samples.push(performance.now() - started);
    if (i === 0 || i === 199) log(`latency ${i + 1}/200 ${samples[samples.length - 1].toFixed(1)}ms`);
  }
  latencyWatch.unsub();
  const sorted = [...samples].sort((a, b) => a - b);
  const latency = {
    n: samples.length,
    p50: percentile(sorted, 0.5),
    p95: percentile(sorted, 0.95),
    min: sorted[0],
    max: sorted[sorted.length - 1],
  };

  log("burst");
  const burstChannel = await addChannel(workspace, "burst");
  const burstWatch = watchChannel(basil.account, burstChannel.$jazz.id);
  await burstWatch.when((value) => value.$isLoaded, 20000, "burst channel");
  const burstTarget = 1000;
  const burstDone = burstWatch.when(
    (value) => loadedCount(value) >= burstTarget,
    180000,
    "burst 1000",
  );
  const burstStarted = performance.now();
  for (let i = 0; i < burstTarget; i++) postMessage(burstChannel, ada.account, `burst-${i}`);
  await burstDone;
  const burstMs = performance.now() - burstStarted;
  burstWatch.unsub();
  const burst = { n: burstTarget, ms: burstMs, perSec: (burstTarget * 1000) / burstMs };

  log("history 5000");
  const history = await addChannel(workspace, "history");
  for (let i = 0; i < 5000; i++) {
    postMessage(history, ada.account, `hist-${i}`);
    if (i % 100 === 99) {
      await history.$jazz.waitForSync({ timeout: 180000 });
      log(`history stored ${i + 1}`);
    }
  }
  await history.$jazz.waitForSync({ timeout: 180000 });

  const cleo = await connectAccount(wsURL, "Cleo");
  const loadStarted = performance.now();
  const loadedChannel = await Channel.load(history.$jazz.id, {
    loadAs: cleo.account,
    resolve: { messages: true },
  });
  if (!loadedChannel.$isLoaded) {
    throw new Error(`history channel ${loadedChannel.$jazz.loadingState}`);
  }
  const list = loadedChannel.messages;
  const headAlreadyLoaded = list.length > 0 && list[0]?.$isLoaded === true;
  const refs = list.$jazz.refs;
  const tailN = Math.min(120, refs.length);
  const start = refs.length - tailN;
  const tails = [];
  for (let i = start; i < refs.length; i++) {
    tails.push(Message.load(refs[i].id, { loadAs: cleo.account }));
  }
  const tailValues = await Promise.all(tails);
  for (const msg of tailValues) {
    if (!msg.$isLoaded) throw new Error(`tail ${msg.$jazz.loadingState}`);
  }
  const load120 = {
    ms: performance.now() - loadStarted,
    listLength: list.length,
    tailLoaded: tailValues.length,
    headAlreadyLoaded,
    model:
      "The channel is a CoList of Message CoValues. Jazz has no partial CoValue read, so the list log is synced in full to learn the tail ids. Only the newest 120 message CoValues are then loaded.",
  };
  log(`load120 ${load120.ms.toFixed(0)}ms list=${list.length} headLoaded=${headAlreadyLoaded}`);

  log("catch-up 500");
  const missed = await addChannel(workspace, "missed");
  const catchWatch = watchChannel(basil.account, missed.$jazz.id);
  await catchWatch.when((value) => value.$isLoaded, 20000, "missed channel");
  log(`closing basil ready=${basil.ws.readyState}`);
  // terminate() drops the TCP session immediately. A graceful close waits for
  // the server's handshake, and a peer with a full send buffer can sit in
  // CLOSING until the bench's outer timeout.
  basil.ws.terminate();
  await new Promise((resolve) => basil.ws.once("close", resolve));
  log(`basil closed ready=${basil.ws.readyState}`);
  for (let i = 0; i < 500; i++) {
    postMessage(missed, ada.account, `miss-${i}`);
    if (i % 100 === 99) {
      await missed.$jazz.waitForSync({ timeout: 180000 });
      log(`missed stored ${i + 1}`);
    }
  }
  log("final sync");
  await missed.$jazz.waitForSync({ timeout: 180000 });
  log("reconnecting");
  const catchDone = catchWatch.when((value) => loadedCount(value) >= 500, 180000, "catch-up 500");
  const catchStarted = performance.now();
  await reconnect(basil.account, basil.ws, wsURL);
  log("reconnected, waiting for rows");
  await catchDone;
  log("catch-up visible");
  const catchup = { n: 500, ms: performance.now() - catchStarted, serverHadMessagesBeforeReconnect: true };
  catchWatch.unsub();

  console.log(JSON.stringify({ latency, burst, load120, catchup }));
  // Open Jazz sockets and ping timers keep the event loop alive.
  process.exit(0);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
