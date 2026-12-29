// The React hooks against a real server. npm run test:react, or test:react18.
import { test, before, after, afterEach } from "node:test";
import assert from "node:assert/strict";
import { h, mount, problems, version } from "./env.mjs";
import { memo, startTransition, useEffect, useLayoutEffect, useState } from "react";
import { connect } from "../../pbsync.js";
import { createHooks, PbsyncProvider } from "../../react.js";
import { startServer } from "../server.mjs";
import { fakeWS, sleep, until } from "../util.mjs";

const WS1 = "ws0000000000001";
const conv = (n) => "c" + String(n).padStart(14, "0");
const GRACE = 150;
const { useQuery, useMethod, usePresence, useStatus, useClient } = createHooks({ grace: GRACE });

let srv;
const tokens = {};
const clients = [];
before(async () => {
  console.log("React " + version);
  srv = await startServer();
  for (const n of [1, 2, 3]) tokens[n] = await srv.login(n);
});
after(async () => {
  await srv?.stop();
});
afterEach(() => {
  for (const c of clients.splice(0)) c.close();
  assert.deepEqual(problems.splice(0), []);
});

// a client that records what it sends; log.sockets has its sockets
function open(n = 1) {
  const log = { sent: [], sockets: [] };
  class Recording extends WebSocket {
    constructor(url) {
      super(url);
      log.sockets.push(this);
    }
    send(data) {
      log.sent.push(JSON.parse(data));
      super.send(data);
    }
  }
  const client = connect({ url: srv.ws, token: tokens[n], WebSocket: Recording });
  clients.push(client);
  log.of = (t) => log.sent.filter((m) => m.t === t);
  log.drop = () => log.sockets.at(-1).close();
  return [client, log];
}
const provide = (client, ...children) => h(PbsyncProvider, { client }, ...children);
const subs = (client) => client.subs.size;

test("React versions", () => {
  // proves that test:react18 runs what it says
  assert.match(version, process.execArgv.some((a) => a.includes("react18")) ? /^18\./ : /^19\./);
});

test("useQuery: loading, data, live changes, a stable snapshot", async () => {
  const [client] = open(1);
  const [other] = open(2);
  const seen = [];
  let rerender;
  function Inbox() {
    const [, set] = useState(0);
    rerender = () => set((n) => n + 1);
    const q = useQuery("inbox", { workspace: WS1 });
    seen.push(q);
    return q.ready ? q.data.map((c) => c.subject + ":" + c.messages[0].text).join("|") : "loading";
  }
  const m = mount(provide(client, h(Inbox)));
  await until("loading", () => m.text() === "loading");
  await until("data", () => m.text().includes("Conversation 1"));
  assert.deepEqual(seen[0], { data: null, ready: false, error: null });
  const last = seen.at(-1);
  const n = seen.length;
  rerender();
  await until("render", () => seen.length > n);
  assert.equal(seen.at(-1), last);
  await other.call("messages.send", { conversation: conv(1), text: "live!" });
  await until("the message", () => m.text().includes("live!"));
  const now = seen.at(-1);
  assert.notEqual(now, last);
  const [a, b] = [last, now].map((s) => new Map(s.data.map((c) => [c.id, c])));
  assert.notEqual(a.get(conv(1)), b.get(conv(1)));
  assert.equal(a.get(conv(2)), b.get(conv(2)));
  m.unmount();
});

test("a memoized row renders only when it changes", async () => {
  const [client] = open(1);
  const renders = {};
  const Row = memo(({ c }) => {
    renders[c.id] = (renders[c.id] || 0) + 1;
    return c.messages[0].text;
  });
  function Inbox() {
    const { data } = useQuery("inbox", { workspace: WS1 });
    return data && data.map((c) => h(Row, { key: c.id, c }));
  }
  const m = mount(provide(client, h(Inbox)));
  await until("data", () => Object.keys(renders).length === 4);
  await client.call("messages.send", { conversation: conv(2), text: "only two" });
  await until("the message", () => m.text().includes("only two"));
  assert.deepEqual(renders, { [conv(1)]: 1, [conv(2)]: 2, [conv(3)]: 1, [conv(4)]: 1 });
  m.unmount();
});

test("args are compared by value; components share a subscription until after the grace period", async () => {
  const [client, log] = open(1);
  let renders = 0;
  let setN;
  function One({ swap }) {
    renders++;
    // a new object every time, with another order of the fields
    const q = useQuery("inbox", swap ? { extra: { a: 1, b: 2 }, workspace: WS1 } : { workspace: WS1, extra: { b: 2, a: 1 } });
    return q.ready ? "x" : "-";
  }
  function App() {
    const [s, set] = useState({ n: 3, k: 0 });
    setN = set;
    return Array.from({ length: s.n }, (_, i) => h(One, { key: i, swap: (i + s.k) % 2 === 1 }));
  }
  const m = mount(provide(client, h(App)));
  await until("data", () => m.text() === "xxx");
  for (let k = 1; k <= 3; k++) {
    const before = renders;
    setN({ n: 3, k });
    await until("rerender", () => renders > before);
  }
  await sleep(20);
  assert.equal(log.of("sub").length, 1);
  assert.equal(subs(client), 1);

  // the last one of several keeps it
  setN({ n: 1, k: 0 });
  await until("one", () => m.text() === "x");
  await sleep(GRACE * 2);
  assert.equal(subs(client), 1);

  // gone and back within the grace period: still subscribed, data at once
  setN({ n: 0, k: 0 });
  await until("none", () => m.text() === "");
  await sleep(GRACE / 3);
  assert.equal(subs(client), 1);
  setN({ n: 2, k: 0 });
  await until("two", () => m.text() !== "");
  assert.equal(m.text(), "xx");
  await sleep(GRACE * 2);
  assert.equal(subs(client), 1);
  assert.equal(log.of("sub").length, 1);
  assert.equal(log.of("unsub").length, 0);

  // gone for longer
  setN({ n: 0, k: 0 });
  await until("the release", () => subs(client) === 0);
  assert.equal(log.of("unsub").length, 1);
  setN({ n: 1, k: 0 });
  await until("again", () => m.text() === "x");
  assert.equal(log.of("sub").length, 2);
  m.unmount();
  await until("the release", () => subs(client) === 0);
});

test("a released query updates nobody", async () => {
  const [client] = open(1);
  let renders = 0;
  function Inbox() {
    renders++;
    return useQuery("inbox", { workspace: WS1 }).ready ? "x" : "-";
  }
  const m = mount(provide(client, h(Inbox)));
  await until("data", () => m.text() === "x");
  m.unmount();
  const before = renders;
  await client.call("messages.send", { conversation: conv(1), text: "in the grace period" });
  assert.equal(subs(client), 1);
  await until("the release", () => subs(client) === 0);
  assert.equal(renders, before);
});

test("StrictMode subscribes and joins once", async () => {
  const [client, log] = open(1);
  function View() {
    const q = useQuery("conversation", { conversation: conv(1) });
    const p = usePresence("conversation", { conversation: conv(1) }, { typing: false });
    const send = useMethod("messages.send");
    return `${q.ready} ${p.members.length} ${send.pending}`;
  }
  const m = mount(provide(client, h(View)), { strict: true });
  await until("ready", () => m.text() === "true 1 false");
  await sleep(GRACE * 2);
  assert.equal(m.text(), "true 1 false");
  assert.equal(log.of("sub").length, 1);
  assert.equal(log.of("unsub").length, 0);
  assert.equal(subs(client), 1);
  assert.equal(client.rooms.size, 1);
  m.unmount();
  await until("the release", () => subs(client) === 0);
  assert.equal(client.rooms.size, 0);
});

test("changed args: never the data of the old ones; null skips", async () => {
  const [client, log] = open(1);
  const seen = [];
  let show;
  function View() {
    const [n, set] = useState(null);
    show = set;
    const q = useQuery("conversation", n && { conversation: conv(n) });
    seen.push([n, q]);
    return n ? (q.ready ? q.data[0].subject : "loading") : "none";
  }
  const m = mount(provide(client, h(View)), { strict: true });
  await until("none", () => m.text() === "none");
  await sleep(50);
  assert.equal(log.of("sub").length, 0);
  assert.equal(subs(client), 0);
  for (const n of [1, 2, 1, null, 3]) {
    show(n);
    await until("view " + n, () => m.text() === (n ? "Conversation " + n : "none"));
  }
  for (const [n, q] of seen) assert.ok(n ? !q.ready || q.data[0].id === conv(n) : !q.ready);
  await until("one left", () => subs(client) === 1);
  assert.equal([...client.subs.values()][0].args.conversation, conv(3));
  m.unmount();
  await until("the release", () => subs(client) === 0);
});

test("errors: forbidden, and asking again on the next mount", async () => {
  const [client, log] = open(1);
  let show;
  function View() {
    const { data, ready, error } = useQuery("inbox", { workspace: "nope" });
    return error ? `${error.code}: ${error.message} ${data} ${ready}` : "loading";
  }
  function App() {
    const [k, set] = useState(1);
    show = set;
    return k && h(View, { key: k });
  }
  const m = mount(provide(client, h(App)));
  await until("the error", () => m.text() === "forbidden: not an agent of this workspace null false");
  assert.equal(subs(client), 0);
  assert.equal(log.of("sub").length, 1);
  show(2);
  await until("a second try", () => log.of("sub").length === 2);
  await until("the error", () => m.text().startsWith("forbidden"));
  m.unmount();
  assert.equal(subs(client), 0);
});

test("access revoked while subscribed", async () => {
  const [admin] = open(1);
  const [client] = open(3);
  function View() {
    const { data, error } = useQuery("inbox", { workspace: WS1 });
    return error ? error.code : data ? "data" : "loading";
  }
  const m = mount(provide(client, h(View)));
  await until("data", () => m.text() === "data");
  const role = { user: "u00000000000003", role: "agent", scope: WS1 };
  await admin.call("roles.revoke", role);
  await until("forbidden", () => m.text() === "forbidden");
  await admin.call("roles.grant", role);
  m.unmount();
});

test("reconnect: data stays, missed changes arrive, status follows", async () => {
  const [client, log] = open(1);
  const [other] = open(2);
  const seen = [];
  function View() {
    const q = useQuery("conversation", { conversation: conv(3) });
    const s = useStatus();
    seen.push([s.status, q.ready]);
    return `${s.status} ${s.user} ${q.ready ? q.data[0].messages[0].text : "loading"}`;
  }
  const m = mount(provide(client, h(View)));
  await until("open", () => m.text().startsWith("open u00000000000001 Message"));
  assert.equal(seen[0][0], "connecting");
  const n = seen.length;
  log.drop();
  await until("reconnecting", () => m.text().startsWith("reconnecting u00000000000001 Message"));
  await other.call("messages.send", { conversation: conv(3), text: "missed" });
  await until("the missed message", () => m.text() === "open u00000000000001 missed");
  assert.ok(seen.slice(n).every(([, ready]) => ready));
  client.close();
  await until("closed", () => m.text().startsWith("closed"));
  m.unmount();
});

test("useStatus reports the auth error", async () => {
  const client = connect({ url: srv.ws, token: "bad" });
  clients.push(client);
  function View() {
    const { status, error } = useStatus();
    return `${status} ${error?.code}`;
  }
  const m = mount(provide(client, h(View)));
  await until("the error", () => m.text() === "error auth");
  m.unmount();
});

test("useMethod: pending, result, error, reset", async () => {
  const { WS, sockets } = fakeWS();
  const client = connect({ url: "ws://test", token: "t", WebSocket: WS });
  clients.push(client);
  await until("open", () => client.status === "open");
  const sends = [];
  let effects = 0;
  function View() {
    const send = useMethod("m");
    useEffect(() => void effects++, [send.run, send.reset]);
    if (sends.at(-1) !== send) sends.push(send);
    return `${send.pending} ${send.error?.code}`;
  }
  const m = mount(provide(client, h(View)));
  const calls = () => sockets[0].of("call");
  const answer = (i, a) => sockets[0].push({ t: "sync", seq: 1, acks: [{ id: calls()[i].id, ...a }] });
  await until("idle", () => m.text() === "false undefined");
  const send = sends[0];
  const p = send({ n: 1 });
  const q = send.run({ n: 2 });
  await until("pending", () => m.text() === "true undefined");
  assert.deepEqual(calls().map((c) => [c.m, c.args]), [["m", { n: 1 }], ["m", { n: 2 }]]);
  answer(0, { result: { id: "r" } });
  assert.deepEqual(await p, { id: "r" });
  await sleep(20);
  assert.equal(m.text(), "true undefined"); // the second one is still out
  answer(1, { error: { code: "forbidden", message: "no" } });
  await assert.rejects(q, (e) => e.code === "forbidden" && e.message === "no");
  await until("the error", () => m.text() === "false forbidden");
  send(); // clears the error; its own promise is ignored
  await until("cleared", () => m.text() === "true undefined");
  answer(2, { error: { code: "bad_args", message: "x" } });
  await until("the error", () => m.text() === "false bad_args");
  sends.at(-1).reset();
  await until("reset", () => m.text() === "false undefined");
  assert.equal(effects, 1, "run and reset keep their identity");
  m.unmount();
});

test("useMethod: a call outlives its component, and closing the client settles it", async () => {
  const { WS, sockets } = fakeWS();
  const client = connect({ url: "ws://test", token: "t", WebSocket: WS });
  await until("open", () => client.status === "open");
  let send, renders = 0;
  function View() {
    renders++;
    send = useMethod("m");
    return String(send.pending);
  }
  const m = mount(provide(client, h(View)));
  await until("idle", () => m.text() === "false");
  const p = send(), q = send();
  await until("pending", () => m.text() === "true");
  m.unmount();
  const before = renders;
  sockets[0].push({ t: "sync", seq: 1, acks: [{ id: sockets[0].of("call")[0].id, result: 1 }] });
  assert.equal(await p, 1);
  client.close();
  await assert.rejects(q, { code: "closed" });
  await sleep(20);
  assert.equal(renders, before);
});

// The central guarantee. Every render, of whichever component, checks that the
// message of every call that has resolved is in the data it renders.
for (const drop of [false, true]) {
  test("no render between a resolved call and its effects" + (drop ? ", with lost connections" : ""), async () => {
    const [client, log] = open(1);
    const [noise] = open(2);
    const resolved = new Set(); // recent ones: the query has the last 50 messages
    let count = 0;
    const missing = [];
    const C = { conversation: conv(4) };
    let checks = 0, pendings = 0, go;
    const check = (where, q) => {
      if (!q.ready) return;
      checks++;
      const ids = new Set(q.data[0].messages.map((m) => m.id));
      for (const id of resolved) if (!ids.has(id)) missing.push(`${where}: ${id}`);
    };
    const Reader = ({ done }) => {
      check("sibling", useQuery("conversation", C));
      return done;
    };
    function Writer() {
      const q = useQuery("conversation", C);
      const [done, setDone] = useState(0);
      const send = useMethod("messages.send");
      if (send.pending) pendings++;
      check("writer", q);
      go = (text) => send({ ...C, text }).then((r) => {
        resolved.add(r.id);
        count++;
        if (resolved.size > 10) resolved.delete([...resolved][0]);
        // updates of both kinds of priority, right when the call resolves
        setDone((n) => n + 1);
        startTransition(() => setDone((n) => n + 1));
      });
      return [String(q.ready), h(Reader, { key: 1, done })];
    }
    const m = mount(provide(client, h(Writer)), { strict: true });
    await until("ready", () => m.text().startsWith("true"));
    const total = drop ? 6 : 20;
    for (let i = 0; i < total; i++) {
      const sent = [go("one"), go("two")];
      noise.call("messages.send", { ...C, text: "noise" });
      if (drop) {
        await sleep(i % 3); // before, during or after the method runs
        log.drop();
      }
      await Promise.all(sent);
    }
    await until("the last render", () => m.text() === "true" + total * 4);
    assert.equal(count, total * 2);
    assert.deepEqual(missing, []);
    assert.ok(checks > total * 2 && pendings >= total, `${checks} checks, ${pendings} pending`);
    // fewer than total when an answer still came in on the closing socket
    if (drop) assert.ok(log.sockets.length > 2, log.sockets.length + " sockets");
    m.unmount();
  });
}

test("what is on the page: a call is not shown as done before its effects are, wherever they are shown", async () => {
  const [client] = open(1);
  const C = { conversation: conv(3) };
  // renders only when its own query changes
  const List = memo(() => {
    const { data } = useQuery("conversation", C);
    return h("ul", null, data ? data[0].messages.map((m) => m.id).join() : "loading");
  });
  const missing = [];
  let go, commits = 0;
  function Writer() {
    const send = useMethod("messages.send");
    const [done, setDone] = useState(null);
    go = () => send({ ...C, text: "x" }).then((r) => setDone(r.id));
    useLayoutEffect(() => {
      if (!done) return;
      commits++;
      if (!document.querySelector("ul").textContent.includes(done)) missing.push(done);
    }, [done]);
    return h(List);
  }
  const m = mount(provide(client, h(Writer)));
  await until("data", () => m.text().includes("m0"));
  for (let i = 0; i < 10; i++) await go();
  await until("the last commit", () => commits === 10);
  assert.deepEqual(missing, []);
  m.unmount();
});

test("a frame that changes nothing renders nothing", async () => {
  const { WS, sockets } = fakeWS();
  const client = connect({ url: "ws://test", token: "t", WebSocket: WS });
  clients.push(client);
  let renders = 0;
  function View() {
    renders++;
    return String(useQuery("q").data?.length);
  }
  const m = mount(provide(client, h(View)));
  await until("sub", () => sockets[0].of("sub").length);
  const frame = (sub) => sockets[0].push({ t: "sync", seq: 1, subs: [{ id: "s1", ...sub }] });
  const reset = { reset: true, shape: [{ name: "q", kind: "root", parent: -1 }], ch: [["a", 0, "x", "", { n: 1 }]] };
  frame(reset);
  await until("data", () => m.text() === "1");
  const before = renders;
  frame({ ch: [] });
  frame(reset);
  await sleep(20);
  assert.equal(renders, before);
  m.unmount();
});

test("usePresence: members, own state, others, leaving", async () => {
  const [a, alog] = open(1);
  const [b] = open(2);
  const seen = {};
  let showB;
  function View({ who }) {
    const p = usePresence("conversation", { conversation: conv(1) }, { typing: false });
    seen[who] = p;
    return p.members.map((m) => `${m.info.name}${m.self ? "*" : ""}${m.state.typing ? "…" : ""}`).sort().join(",");
  }
  function B() {
    const [on, set] = useState(true);
    showB = set;
    return on ? h(View, { who: "b" }) : "away";
  }
  const ma = mount(provide(a, h(View, { who: "a" })));
  await until("a", () => ma.text() === "Agent 1*");
  assert.equal(seen.a.ready, true);
  const mb = mount(provide(b, h(B)));
  await until("b sees a", () => mb.text() === "Agent 1,Agent 2*");
  await until("a sees b", () => ma.text() === "Agent 1*,Agent 2");
  const { set, members } = seen.a;
  const self = members.find((m) => m.self), other = members.find((m) => !m.self);
  assert.ok(self.id && other.id && self.id !== other.id);
  set({ typing: true });
  await until("own state", () => ma.text() === "Agent 1*…,Agent 2");
  assert.equal(seen.a.set, set);
  assert.equal(seen.a.members.find((m) => !m.self), other, "an unchanged member keeps its identity");
  await until("b sees typing", () => mb.text() === "Agent 1…,Agent 2*");
  set({ typing: true });
  assert.equal(alog.of("pset").length, 1); // equal: not sent
  showB(false);
  await until("b left", () => ma.text() === "Agent 1*…");
  assert.equal(b.rooms.size, 0);
  // a reconnect joins again with the last state
  showB(true);
  await until("b back", () => mb.text() === "Agent 1…,Agent 2*");
  alog.drop();
  await until("a gone", () => mb.text() === "Agent 2*");
  await until("a back", () => mb.text() === "Agent 1…,Agent 2*");
  await until("a sees both", () => ma.text() === "Agent 1*…,Agent 2");
  ma.unmount();
  assert.equal(a.rooms.size, 0);
  await until("a left", () => mb.text() === "Agent 2*");
  mb.unmount();
});

test("usePresence: changed args, null, errors", async () => {
  const [client, log] = open(1);
  const seen = [];
  let go;
  function View() {
    const [c, set] = useState(null);
    go = set;
    const p = usePresence("conversation", c && { conversation: c }, { typing: false });
    seen.push([c, p]);
    return `${c} ${p.ready} ${p.members.length} ${p.error?.code}`;
  }
  const m = mount(provide(client, h(View)), { strict: true });
  await until("none", () => m.text() === "null false 0 undefined");
  seen[0][1].set({ typing: true }); // ignored
  go(conv(1));
  await until("joined", () => m.text() === conv(1) + " true 1 undefined");
  seen.at(-1)[1].set({ typing: true });
  go(conv(2));
  await until("the other", () => m.text() === conv(2) + " true 1 undefined");
  assert.equal(client.rooms.size, 1);
  assert.deepEqual(log.of("pjoin").at(-1), { t: "pjoin", id: log.of("pjoin").at(-1).id, p: "conversation", args: { conversation: conv(2) }, state: { typing: false } });
  const first = seen.find(([c]) => c === conv(2))[1];
  assert.deepEqual([first.ready, first.members.length], [false, 0], "no members of the old room");
  go("nope");
  await until("the error", () => m.text() === "nope false 0 not_found");
  assert.equal(client.rooms.size, 0);
  seen.at(-1)[1].set({ typing: true });
  go(null);
  await until("none", () => m.text() === "null false 0 undefined");
  m.unmount();
});

test("another client: everything moves to it", async () => {
  const [a] = open(1);
  const [b] = open(2);
  function View() {
    const q = useQuery("inbox", { workspace: WS1 });
    const p = usePresence("conversation", { conversation: conv(1) }, { typing: false });
    return `${q.ready} ${useStatus().user} ${p.members.map((m) => m.info.name)} ${useClient() === a ? "a" : "b"}`;
  }
  const m = mount(provide(a, h(View)));
  await until("a", () => m.text() === "true u00000000000001 Agent 1 a");
  m.render(provide(b, h(View)));
  await until("b", () => /^true u00000000000002 .*Agent 2.* b$/.test(m.text()));
  await until("a released", () => subs(a) === 0 && a.rooms.size === 0);
  // nobody logged in
  m.render(provide(null, h(View)));
  await until("none", () => m.text() === "false null  b");
  m.unmount();
});

test("without a provider the hooks say so", async () => {
  let caught = null;
  function View() {
    try {
      useStatus();
    } catch (e) {
      caught = e;
    }
    return null;
  }
  const m = mount(h(View));
  await until("the error", () => caught);
  assert.match(caught.message, /PbsyncProvider/);
  m.unmount();
});
