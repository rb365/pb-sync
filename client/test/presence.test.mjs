// Presence in the client, against a real server.
import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import { connect } from "../pbsync.js";
import { startServer } from "./server.mjs";

const CONV = { conversation: "c00000000000001" };
let srv;

before(async () => {
  srv = await startServer();
});
after(async () => {
  await srv?.stop();
});

async function until(what, cond, ms = 5000) {
  for (const end = Date.now() + ms; !cond(); ) {
    if (Date.now() > end) throw new Error("timeout waiting for " + what);
    await new Promise((r) => setTimeout(r, 10));
  }
}

// the only member that is not oneself
const other = (room) => [...room.members.values()].find((m) => !m.self);

test("presence between two clients", async () => {
  const a = connect({ url: srv.ws, token: await srv.login(1) });
  const b = connect({ url: srv.ws, token: await srv.login(2) });
  let calls = 0;
  // set before the connection is open: the last state counts
  const ra = a.presence("conversation", CONV, { typing: true }, () => calls++);
  ra.set({ typing: false });
  await until("own snapshot", () => ra.self);
  assert.deepEqual([...ra.members], [[ra.self, { user: a.user, info: { name: "Agent 1" }, state: { typing: false }, self: true }]]);

  const rb = b.presence("conversation", CONV, { typing: false });
  await until("b in a", () => other(ra));
  assert.deepEqual(other(ra), { user: b.user, info: { name: "Agent 2" }, state: { typing: false }, self: false });
  assert.equal(rb.members.size, 2);
  assert.notEqual(ra.self, rb.self);

  const before = calls;
  ra.set({ typing: true });
  assert.deepEqual(ra.members.get(ra.self).state, { typing: true }); // at once
  await until("typing", () => other(rb).state.typing);
  assert.equal(calls, before); // no echo

  rb.leave();
  rb.set({ typing: true }); // ignored after leave
  await until("leave", () => ra.members.size === 1);
  b.close();
  a.close();
});

test("a refused join reports the error and ends the room", async () => {
  const a = connect({ url: srv.ws, token: await srv.login(1) });
  let got = null;
  const room = a.presence("conversation", { conversation: "nope" }, { typing: false }, (members, err) => (got = { members, err }));
  await until("error", () => got);
  assert.equal(got.err.code, "not_found");
  assert.equal(got.members.size, 0);
  assert.equal(room.self, null);
  assert.equal(a.rooms.size, 0);
  a.close();
});

test("rooms are joined again after a reconnect", async () => {
  const sockets = [];
  class WS extends WebSocket {
    constructor(url) {
      super(url);
      sockets.push(this);
    }
  }
  const a = connect({ url: srv.ws, token: await srv.login(1), WebSocket: WS });
  const b = connect({ url: srv.ws, token: await srv.login(2) });
  const ra = a.presence("conversation", CONV, { typing: false });
  const left = a.presence("conversation", { conversation: "c00000000000002" }, { typing: false });
  const rb = b.presence("conversation", CONV, { typing: false });
  await until("both", () => ra.members.size === 2 && rb.members.size === 2 && left.self);
  ra.set({ typing: true });
  await until("state", () => other(rb).state.typing === true);
  const oldSelf = ra.self;

  sockets[0].close();
  await until("a gone", () => rb.members.size === 1);
  rb.set({ typing: true }); // a misses this
  ra.set({ typing: false }); // while offline
  left.leave();
  await until("a back", () => rb.members.size === 2);
  assert.equal(sockets.length, 2);
  assert.deepEqual(other(rb).state, { typing: false });
  await until("new snapshot", () => ra.self !== oldSelf);
  assert.equal(ra.members.size, 2);
  assert.ok(!ra.members.has(oldSelf));
  assert.deepEqual(ra.members.get(ra.self).state, { typing: false });
  assert.deepEqual(other(ra).state, { typing: true });

  // the room left while offline was not joined again
  const probe = b.presence("conversation", { conversation: "c00000000000002" }, { typing: false });
  await until("probe", () => probe.self);
  assert.equal(probe.members.size, 1);
  a.close();
  b.close();
});
