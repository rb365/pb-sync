// Browser check of the demo UI: node client/test/demo.e2e.mjs
// Two agents in two browser contexts; a message sent by one appears for the
// other, as does typing; close/reopen propagates; saves results/demo.png.
import { createRequire } from "node:module";
import { mkdirSync } from "node:fs";
import { join, dirname } from "node:path";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import { startServer } from "./server.mjs";

const require = createRequire(import.meta.url);
const { chromium } = require("playwright");
const results = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "results");

const srv = await startServer({ agents: 5, conversations: 6, messages: 8 });
const browser = await chromium.launch();
try {
  const open = async (n) => {
    const ctx = await browser.newContext({ viewport: { width: 1100, height: 700 }, deviceScaleFactor: 2 });
    const page = await ctx.newPage();
    page.on("pageerror", (e) => console.error(`page ${n} error:`, e));
    await page.goto(srv.http + "/");
    await page.fill("#email", `agent${String(n).padStart(4, "0")}@bench.test`);
    await page.click("#login button");
    await page.waitForSelector("#inbox .item");
    await page.waitForFunction(() => document.getElementById("statusText").textContent === "live");
    return page;
  };
  const a = await open(1);
  const b = await open(2);
  for (const p of [a, b]) {
    await p.click('#inbox .item[data-id="c00000000000001"]');
    await p.waitForSelector("#messages .msg");
  }
  assert.equal(await b.locator("#inbox .item").count(), 6);

  // record whether the "sending…" state was shown while the call was pending
  await a.evaluate(() => {
    window.sawSending = false;
    const el = document.getElementById("pending");
    new MutationObserver(() => {
      if (el.textContent === "sending…") window.sawSending = true;
    }).observe(el, { childList: true, characterData: true, subtree: true });
  });
  const text = "Hello from agent 1 at " + new Date().toISOString();
  await a.fill("#text", text);
  // B sees that agent 1 is typing, and that it stops when the message is sent
  await b.waitForSelector('#viewers:has-text("Agent 1 (typing…)")', { timeout: 1900 });
  await a.click("#send");
  await b.waitForFunction(() => document.getElementById("viewers").textContent === "Also here: Agent 1", null, { timeout: 1900 });
  await b.waitForSelector(`#messages .msg:has-text("${text}")`, { timeout: 5000 });
  await b.waitForSelector(`#inbox .item[data-id="c00000000000001"] .last:has-text("${text}")`, { timeout: 5000 });
  await a.waitForSelector(`#messages .msg.mine:has-text("${text}")`);
  assert.equal(await a.evaluate(() => window.sawSending), true, "sending… state not shown");
  assert.equal(await a.inputValue("#text"), "");

  // close in A: B sees the status and the conversation leaves B's inbox; then reopen
  await a.click("#toggle");
  await b.waitForSelector("#conv .badge.closed");
  await b.waitForFunction(() => !document.querySelector('#inbox .item[data-id="c00000000000001"]'));
  await a.waitForSelector("#toggle:has-text('Reopen')");
  await a.click("#toggle");
  await b.waitForSelector('#inbox .item[data-id="c00000000000001"]');
  await b.waitForSelector("#conv .badge.open");

  // a reply from B shows up in A
  await b.fill("#text", "Reply from agent 2");
  await b.click("#send");
  await a.waitForSelector('#messages .msg:has-text("Reply from agent 2")');

  mkdirSync(results, { recursive: true });
  await a.screenshot({ path: join(results, "demo.png") });
  console.log("demo UI check passed; screenshot saved to results/demo.png");
} finally {
  await browser.close();
  await srv.stop();
}
