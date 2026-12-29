// AuthProvider and useAuth against a real server.
import { test, before, after, afterEach } from "node:test";
import assert from "node:assert/strict";
import { h, mount, problems } from "./env.mjs";
import { useEffect } from "react";
import { createAuth } from "../../auth.js";
import { AuthProvider, createHooks, useAuth } from "../../react.js";
import { startServer } from "../server.mjs";
import { sleep, until } from "../util.mjs";

const WS1 = "ws0000000000001";
const { useQuery, useMethod, useStatus, useClient } = createHooks({ grace: 50 });
const PASSWORD = "benchpass123";

let srv;
before(async () => {
  srv = await startServer();
});
after(async () => {
  await srv?.stop();
});
afterEach(() => {
  assert.deepEqual(problems.splice(0), []);
  assert.equal(seen.withoutClient, 0, "rendered with a user but no client");
});

function memory() {
  const m = new Map();
  return { m, getItem: (k) => m.get(k) ?? null, setItem: (k, v) => void m.set(k, v), removeItem: (k) => void m.delete(k) };
}

const sockets = [];
class Recording extends WebSocket {
  constructor(url) {
    super(url);
    this.auths = [];
    sockets.push(this);
  }
  send(data) {
    const m = JSON.parse(data);
    if (m.t === "auth") this.auths.push(m.token);
    super.send(data);
  }
}
const openSockets = () => sockets.filter((s) => s.readyState <= WebSocket.OPEN);

// what the last render saw, and every render's user and client
const seen = { renders: [], calls: 0, withoutClient: 0 };
function Desk() {
  const { user, logout } = useAuth();
  const client = useClient();
  const { data } = useQuery("inbox", { workspace: WS1 });
  const status = useStatus();
  const send = useMethod("messages.send");
  seen.renders.push([user, client]);
  if (!client) seen.withoutClient++;
  Object.assign(seen, { logout, client, status });
  // a call from the first effect must reach the server
  useEffect(() => {
    send.run({ conversation: "c00000000000001", text: "mounted" }).then(() => seen.calls++, () => {});
  }, [send.run]);
  return `${user.name} ${status.status} ${data ? data.length : "loading"}`;
}
function App() {
  const auth = useAuth();
  seen.auth = auth;
  return auth.user ? h(Desk) : `login ${auth.pending} ${auth.error?.code}`;
}
const app = (auth) => h(AuthProvider, { auth, options: { WebSocket: Recording } }, h(App));

test("login, live data, renewal, logout", async () => {
  const storage = memory();
  const auth = createAuth({ url: srv.http, storage });
  const m = mount(app(auth), { strict: true });
  await until("the form", () => m.text() === "login false undefined");
  assert.equal(sockets.length, 0);
  seen.auth.login("agent0001@bench.test", "wrong"); // its promise is ignored
  await until("pending", () => m.text() === "login true undefined");
  await until("refused", () => m.text() === "login false refused");

  seen.auth.login("agent0001@bench.test", PASSWORD);
  await until("the desk", () => m.text() === "Agent 1 open 4");
  assert.equal(openSockets().length, 1);
  await until("the calls", () => seen.calls >= 1);

  await sleep(1100); // tokens of the same second are equal
  const client = seen.client;
  await auth.refresh();
  assert.equal(sockets.at(-1).auths.length, 2);
  assert.equal(sockets.at(-1).auths[1], auth.state.token);
  await sleep(50);
  assert.equal(m.text(), "Agent 1 open 4");
  assert.equal(seen.client, client, "a renewal keeps the client");

  // another user: another client, and never one user with the other's client
  await auth.login("agent0002@bench.test", PASSWORD);
  await until("the other desk", () => m.text() === "Agent 2 open 4");
  assert.notEqual(seen.client, client);
  assert.equal(client.status, "closed");
  for (const [user, c] of seen.renders) assert.equal(c === client, user.name === "Agent 1");

  seen.logout();
  await until("the form", () => m.text() === "login false undefined");
  await until("no socket", () => openSockets().length === 0);
  assert.equal(storage.m.size, 0);
  m.unmount();
});

test("a stored login: no form in between; unmounting closes the client", async () => {
  const storage = memory();
  const first = createAuth({ url: srv.http, storage });
  await first.login("agent0003@bench.test", PASSWORD);
  first.close();
  const calls = seen.calls;
  const auth = createAuth({ url: srv.http, storage });
  const texts = new Set();
  const Watch = ({ children }) => {
    texts.add(useAuth().user?.name);
    return children;
  };
  const m = mount(h(AuthProvider, { auth, options: { WebSocket: Recording } }, h(Watch, null, h(App))), { strict: true });
  await until("the desk", () => m.text() === "Agent 3 open 4");
  assert.deepEqual([...texts], ["Agent 3"]);
  await until("the call from the first effect", () => seen.calls > calls);
  await until("one socket", () => openSockets().length === 1);
  m.unmount();
  await until("no socket", () => openSockets().length === 0);
  assert.ok(auth.state.user, "still logged in");
  auth.close();
});

test("the socket's auth error logs out", async () => {
  const auth = createAuth({ url: srv.http, storage: memory() });
  await auth.login("agent0001@bench.test", PASSWORD);
  const m = mount(app(auth));
  await until("the desk", () => m.text() === "Agent 1 open 4");
  seen.client.setToken("no longer valid");
  await until("the form", () => m.text() === "login false auth");
  await until("no socket", () => openSockets().length === 0);
  // and in again
  await auth.login("agent0001@bench.test", PASSWORD);
  await until("the desk", () => m.text() === "Agent 1 open 4");
  m.unmount();
  auth.logout();
});
