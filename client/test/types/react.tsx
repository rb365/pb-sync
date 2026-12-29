// Checked by tsc only (npm run test:types), never run.
import { AuthProvider, createHooks, PbsyncProvider, useAuth } from "pbsync/react";
import { createAuth } from "pbsync/auth";
import { connect } from "pbsync";
import type { Schema } from "./schema.js";

const { useQuery, useMethod, usePresence, useStatus, useClient } = createHooks<Schema>({ grace: 500 });
const auth = createAuth();

export function Inbox({ workspace }: { workspace: string | null }) {
  const { data, ready, error } = useQuery("inbox", workspace === null ? null : { workspace });
  const send = useMethod("messages.send");
  const clear = useMethod("logs.clear");
  const status = useStatus();
  const client = useClient();
  const { user, login, logout } = useAuth<{ id: string; name: string }>();
  useQuery("me").data?.[0]?.name;
  useQuery("me", null);
  if (error) return <p>{error.message}</p>;
  if (!ready) return <p>{status.status}</p>;
  data.map((c) => c.subject.length);
  // @ts-expect-error unknown field on a row
  data.map((c) => c.sbject);
  send({ conversation: "c", text: "t" }).then((r) => r.id.length);
  send.run({ conversation: "c", text: "t" });
  // @ts-expect-error wrong result use
  send({ conversation: "c", text: "t" }).then((r) => r.length);
  // @ts-expect-error missing argument
  send({ conversation: "c" });
  // @ts-expect-error missing argument
  send.run({ conversation: "c" });
  // @ts-expect-error args are required
  send();
  clear();
  // @ts-expect-error pending is read-only
  send.pending = true;
  // @ts-expect-error user may be null
  user.name;
  login("a", "b").then((u) => u.name);
  client?.call("logs.clear");
  return <button disabled={send.pending} onClick={() => clear()} onBlur={logout}>{send.error?.message}{user?.name}</button>;
}

export function Viewers(props: { conversation: string }) {
  const { members, error, set, ready } = usePresence("conversation", props, { typing: false });
  usePresence("conversation", null, { typing: false });
  set({ typing: true });
  // @ts-expect-error wrong state
  set({ typng: true });
  // @ts-expect-error unknown field of the state
  members[0]?.state.typng;
  return <p>{ready && members.filter((m) => !m.self && m.state.typing).map((m) => m.id + m.info.name)}{error?.code}</p>;
}

export function Wrong() {
  // @ts-expect-error no such query
  useQuery("inbx", { workspace: "w" });
  // @ts-expect-error args are required
  useQuery("inbox");
  // @ts-expect-error misspelled argument
  useQuery("inbox", { workspce: "w" });
  // @ts-expect-error wrong type
  useQuery("inbox", { workspace: 1 });
  // @ts-expect-error no such method
  useMethod("messages.sent");
  // @ts-expect-error wrong state
  usePresence("conversation", { conversation: "c" }, {});
  // @ts-expect-error no such presence
  usePresence("inbox", { conversation: "c" }, { typing: false });
  return null;
}

export const app = (
  <AuthProvider auth={auth} url="ws://x/sync" options={{ onStatus: (s) => s }}>
    <PbsyncProvider client={connect<Schema>({ url: "", token: "" })}><Wrong /></PbsyncProvider>
    <PbsyncProvider client={null} />
  </AuthProvider>
);
// @ts-expect-error auth is required
export const bad = <AuthProvider />;

const loose = createHooks();
export function Loose() {
  loose.useMethod("x")({ a: 1 }).then((r) => r.y);
  return <p>{loose.useQuery("x", { a: 1 }).data?.[0].y}{loose.usePresence("x", {}, null).members[0]?.info.name}</p>;
}
