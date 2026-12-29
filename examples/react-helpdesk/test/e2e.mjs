// Browser check: npm test   (needs Go and Playwright, see README.md)
// Starts a seeded server and Vite's dev server. Two agents in two browser
// contexts: messages, typing and the status arrive live. SCREENSHOT=file saves a picture.
import { createRequire } from "node:module";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import { createServer } from "vite";
import { startServer } from "../../../client/test/server.mjs";

const { chromium } = createRequire(import.meta.url)("playwright");
const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const CONV = "c00000000000001";

const srv = await startServer({ agents: 5, conversations: 6, messages: 8 });
process.env.PBSYNC_SERVER = srv.http;
const vite = await createServer({ root, logLevel: "warn", server: { host: "127.0.0.1", port: 0 } });
await vite.listen();
const url = `http://127.0.0.1:${vite.httpServer.address().port}/`;
const browser = await chromium.launch();
const problems = [];
try {
  const open = async (n) => {
    const ctx = await browser.newContext({ viewport: { width: 1100, height: 700 }, deviceScaleFactor: 2 });
    const page = await ctx.newPage();
    page.setDefaultTimeout(10000);
    page.on("pageerror", (e) => problems.push(`page ${n}: ${e}`));
    page.on("console", (m) => ["error", "warning"].includes(m.type()) && problems.push(`page ${n}: ${m.text()}`));
    await page.goto(url);
    await page.getByLabel("Email").fill(`agent000${n}@bench.test`);
    return page;
  };
  const enter = async (page) => {
    await page.getByRole("button", { name: "Log in" }).click();
    await page.locator(".status", { hasText: "live" }).waitFor();
    await page.locator(`.item[data-id="${CONV}"]`).click();
    await page.locator(".message").first().waitFor();
  };
  const a = await open(1);
  const b = await open(2);

  // a wrong password
  await a.getByLabel("Password").fill("wrong");
  await a.getByRole("button", { name: "Log in" }).click();
  await a.getByRole("alert").waitFor();
  assert.match(problems.splice(0).join(), /400/); // the browser logs the refused request
  await a.getByLabel("Password").fill("benchpass123");
  await enter(a);
  await enter(b);
  assert.equal(await b.locator(".item").count(), 6);

  // presence, both ways; typing starts and stops
  await a.locator(".viewers", { hasText: "Also here: Agent 2" }).waitFor();
  await b.locator(".viewers", { hasText: "Also here: Agent 1" }).waitFor();
  const text = "Hello from agent 1 at " + new Date().toISOString();
  await a.getByLabel("Reply").fill(text);
  await b.locator(".viewers", { hasText: "Agent 1 (typing…)" }).waitFor();

  // sending: when the input is empty again, the message is in the list
  await a.evaluate((text) => {
    window.gaps = 0;
    const input = document.querySelector("[aria-label=Reply]");
    const look = () => {
      if (!input.value && !document.querySelector(".messages").textContent.includes(text)) window.gaps++;
    };
    new MutationObserver(look).observe(document.body, { childList: true, subtree: true, characterData: true, attributes: true });
  }, text);
  await a.getByRole("button", { name: "Send" }).click();
  await b.locator(".message", { hasText: text }).waitFor();
  await b.locator(`.item[data-id="${CONV}"] .last`, { hasText: text }).waitFor();
  await a.locator(".message.mine", { hasText: text }).waitFor();
  await a.waitForFunction(() => document.querySelector("[aria-label=Reply]").value === "");
  assert.equal(await a.evaluate(() => window.gaps), 0);
  await b.waitForFunction(() => document.querySelector(".viewers").textContent === "Also here: Agent 1");

  // close: b sees it, and the conversation leaves the inbox; then reopen
  await a.getByRole("button", { name: "Close" }).click();
  await b.locator(".badge.closed").waitFor();
  await b.locator(`.item[data-id="${CONV}"]`).waitFor({ state: "detached" });
  await a.getByRole("button", { name: "Reopen" }).click();
  await b.locator(`.item[data-id="${CONV}"]`).waitFor();
  await b.locator(".badge.open").waitFor();

  await b.getByLabel("Reply").fill("Reply from agent 2");
  await b.getByLabel("Reply").press("Enter");
  await a.locator(".message", { hasText: "Reply from agent 2" }).waitFor();
  if (process.env.SCREENSHOT) await a.screenshot({ path: process.env.SCREENSHOT });

  // a reload stays logged in; logging out leaves the room
  await a.reload();
  await a.locator(".status", { hasText: "live" }).waitFor();
  await b.waitForFunction(() => document.querySelector(".viewers").textContent === "");
  await b.getByRole("button", { name: "Log out" }).click();
  await b.getByLabel("Email").waitFor();
  await b.reload();
  await b.getByLabel("Email").waitFor();
  // StrictMode mounts twice in development, so a stored login's first socket is closed at once
  assert.deepEqual(problems.filter((p) => !p.includes("closed before the connection is established")), []);
  console.log("React example check passed");
} finally {
  await browser.close();
  await vite.close();
  await srv.stop();
}
