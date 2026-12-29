// Checked by tsc only (npm run test:types), never run.
import { connect, type Client, type PbsyncError, type QueryRow } from "pbsync";
import { createAuth } from "pbsync/auth";
import type { Empty, Schema } from "./schema.js";

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
function is<_T extends true>() {}

const client = connect<Schema>({ url: "ws://x/sync", token: "t", onStatus: (status, info) => {
  if (status === "error") console.log(info.message?.length);
  // @ts-expect-error no such status
  if (status === "offline") return;
} });

const stop = client.subscribe("inbox", { workspace: "w" }, ({ data, ready, error }) => {
  // @ts-expect-error data may be null here
  data.length;
  if (error) {
    is<Equal<typeof error, PbsyncError>>();
    is<Equal<typeof data, null>>();
    return;
  }
  if (!ready) {
    is<Equal<typeof data, null>>();
    return;
  }
  is<Equal<typeof data, QueryRow<Schema, "inbox">[]>>();
  for (const c of data) {
    c.subject.toUpperCase();
    c.messages[0]?.author?.name.toUpperCase();
    // @ts-expect-error unknown field
    c.subjct;
    // @ts-expect-error unknown field of a child row
    c.messages[0]?.body;
    // @ts-expect-error a One child can be null
    c.messages[0]?.author.name;
  }
});
stop();
client.subscribe("inbox", { workspace: "w" }, (s) => s.ready && s.data.length);
client.subscribe("me", {}, () => {});
client.subscribe("me", null, () => {});
client.subscribe("untyped", { anything: 1 }, ({ data }) => data?.[0]?.["x"]);
// @ts-expect-error no such query
client.subscribe("inbx", { workspace: "w" }, () => {});
// @ts-expect-error a method, not a query
client.subscribe("messages.send", { workspace: "w" }, () => {});
// @ts-expect-error missing argument
client.subscribe("inbox", {}, () => {});
// @ts-expect-error args are required
client.subscribe("inbox", null, () => {});
// @ts-expect-error misspelled argument
client.subscribe("inbox", { workspce: "w" }, () => {});
// @ts-expect-error wrong type
client.subscribe("inbox", { workspace: 1 }, () => {});

async function calls() {
  const r = await client.call("messages.send", { conversation: "c", text: "t" });
  is<Equal<typeof r, { id: string }>>();
  await client.call("messages.send", { conversation: "c", text: "t", internal: true });
  (await client.call("logs.clear")).removed.toFixed();
  await client.call("logs.clear", {});
  await client.call("untyped");
  const u = await client.call("untyped", { a: 1 });
  is<Equal<typeof u, unknown>>();
  // @ts-expect-error no such field in the result
  r.text;
  // @ts-expect-error the result is not a string
  const s: string = r;
  // @ts-expect-error no such method
  client.call("messages.sent", { conversation: "c", text: "t" });
  // @ts-expect-error args are required
  client.call("messages.send");
  // @ts-expect-error missing argument
  client.call("messages.send", { conversation: "c" });
  // @ts-expect-error misspelled optional argument
  client.call("messages.send", { conversation: "c", text: "t", intrnal: true });
  // @ts-expect-error wrong type
  client.call("messages.send", { conversation: "c", text: 5 });
  // @ts-expect-error this method takes no arguments
  client.call("logs.clear", { all: true });
}

const room = client.presence("conversation", { conversation: "c" }, { typing: false }, (members, error) => {
  for (const m of members.values()) [m.user, m.info.name, m.state.typing, m.self];
  error?.code;
});
room.set({ typing: true });
// @ts-expect-error wrong state
room.set({ typing: "yes" });
// @ts-expect-error no such presence
client.presence("room", { conversation: "c" });
// @ts-expect-error missing argument
client.presence("conversation", {});
// @ts-expect-error unknown field of info
room.members.get("x")?.info.nme;

client.setToken("t2");
client.watchStatus((s) => s === "open")();
client.close();

// without a Schema: loosely typed
const loose = connect({ url: "ws://x/sync", token: "t" });
loose.subscribe("anything", { a: 1 }, ({ data }) => data?.[0].whatever.deep);
loose.call("anything").then((r) => r.x.y);
loose.presence("anything", {}, null, (m) => m.size).set({ a: 1 });
const passed: Client<any> = client;
passed.close();
// @ts-expect-error url is required
connect({ token: "t" });

// a Schema without entries
// @ts-expect-error there are no queries
connect<Empty>({ url: "", token: "" }).subscribe("x", {}, () => {});
// @ts-expect-error not a Schema
connect<{ queries: string }>({ url: "", token: "" });

const auth = createAuth<{ id: string; name: string }>({ url: "https://x", storage: sessionStorage });
auth.login("a", "b").then((u) => u.name);
if (auth.state.user) {
  is<Equal<typeof auth.state.token, string>>();
  auth.state.user.name;
}
// @ts-expect-error may be null
auth.state.user.name;
auth.attach(client)();
createAuth({ storage: null }).state.user?.["email"];
// @ts-expect-error a storage needs these methods
createAuth({ storage: {} });
calls;
