// What the tests add to the demo app. It is here, and not in the tests, because
// reader and writer threads load it too (test/thread.ts): a function that a test
// made would exist on its own thread only. What must be counted across threads
// goes into a file the test names.
import { appendFileSync, readFileSync } from "node:fs";
import { app, conversations, messages, users, workspaces } from "../src/demo/app";
import { benchApp } from "../src/demo/bench";
import { action, badRequest, forbidden, from, method, notFound, presence, query, t, type AppDef, type MethodCtx, type QueryCtx } from "../src/pbsync";
import { cid, WS1 } from "./ids";

type Extra = Partial<Pick<AppDef, "collections" | "queries" | "methods" | "presence" | "actions">>;
const extra = <E extends Extra>(e: E) => e;

let kept: MethodCtx | null = null;

const agent = (c: QueryCtx, ws: string) => {
  if (!c.hasRole(ws, "agent", "admin")) throw forbidden("not an agent");
};
const burn = (ms: number) => { for (const end = performance.now() + ms; performance.now() < end; ); };
/** Ends the thread, but not if it has done so this many times. */
function dies(a: { times: number; log: string }) {
  if (readFileSync(a.log, "utf8").length >= a.times) return;
  appendFileSync(a.log, "x");
  process.exit(1);
}
const name = from(users).fields("name");
const ws = { ws: t.string() }, conv = { conversation: t.string() };

export const extras = {
  none: extra({}),
  bench: benchApp as Extra,
  calls: extra({
    methods: {
      "t.write": method({ text: t.string(), fail: t.boolean(), log: t.string() }, (ctx, a) => {
        appendFileSync(a.log, a.text + "\n");
        const id = ctx.insert(messages, { conversation: cid(1), author: ctx.user, text: a.text });
        if (a.fail) throw badRequest("no");
        return { id };
      }),
      "t.crash": method({}, (ctx) => {
        ctx.insert(messages, { conversation: cid(1), author: ctx.user, text: "lost" });
        throw new Error("secret detail");
      }),
      // @ts-expect-error: refused by the types, too
      "t.async": method({}, async (ctx) => {
        ctx.insert(messages, { conversation: cid(1), author: ctx.user, text: "lost" });
      }),
      "t.keep": method({}, (ctx) => void (kept = ctx)),
      "t.useKept": method({}, () => {
        try {
          return kept!.insert(messages, {});
        } catch (e) {
          return String(e);
        }
      }),
      "t.bad": method({ v: t.record(t.any()) }, (ctx, a) => ctx.insert(messages, a.v as any)),
      "t.password": method({ p: t.string() }, (ctx, a) => ctx.setPassword(users, ctx.user, a.p)),
      "t.big": method({ n: t.integer() }, (ctx, a) => { ctx.update(conversations, cid(1), { subject: String(a.n).padEnd(4900, "x") }); }),
    },
  }),
  queries: extra({
    queries: {
      "t.look": query({ id: t.string(), log: t.string() }, (ctx, a) => {
        appendFileSync(a.log, "run\n");
        const status = ctx.field(conversations, a.id, "status");
        if (status === undefined) throw notFound("conversation");
        if (status === "closed") throw forbidden("closed");
        return from(conversations).where("id", a.id).fields("subject");
      }),
      "t.crash": query({}, () => { throw new TypeError("secret"); }),
      "t.plan": query({}, () => from(messages).limit(-1)),
    },
    presence: { "t.crash": presence({ args: {}, state: {}, join: () => { throw new Error("secret"); } }) },
  }),
  /** What takes long, and what ends its thread. */
  threads: extra({
    queries: {
      "t.slow": query({ ms: t.integer(), ws: t.string() }, (c, a) => {
        agent(c, a.ws);
        burn(a.ms);
        return from(conversations).where("workspace", a.ws).fields("subject");
      }),
      "t.die": query({ times: t.integer(), log: t.string() }, (_, a) => {
        dies(a);
        return from(conversations).fields("subject");
      }),
    },
    methods: {
      "t.burn": method({ ms: t.integer() }, (_, a) => burn(a.ms)),
      "t.die": method({ times: t.integer(), log: t.string(), text: t.string() }, (ctx, a) => {
        const id = ctx.insert(messages, { conversation: cid(1), author: ctx.user, text: a.text });
        dies(a);
        return { id };
      }),
      "t.fail": method({}, () => { throw badRequest("not today"); }),
    },
    actions: {
      "a.send": action({ ms: t.integer(), texts: t.array(t.string()), log: t.string() }, async (ctx, a) => {
        appendFileSync(a.log, "begin\n");
        const ids: string[] = [];
        for (const text of a.texts) {
          await Bun.sleep(a.ms);
          ids.push((await ctx.call<{ id: string }>("messages.send", { conversation: cid(1), text })).id);
        }
        return { ids };
      }),
      "a.fail": action({ method: t.string() }, async (ctx, a) => {
        await ctx.call("messages.send", { conversation: cid(1), text: "before the failure" });
        void ctx.call("t.fail"); // nobody waits for this one
        return ctx.call(a.method);
      }),
      "a.catch": action({}, async (ctx) => {
        const why = await ctx.call("t.fail").then(() => "", (e) => `${e.code}: ${e.message}`);
        return { why, user: ctx.user, sync: action({}, () => 1).run(ctx, {}) };
      }),
      "a.crash": action({}, async () => { throw new Error("secret"); }),
    },
  }),
  diff: extra({
    queries: {
      "t.unlimited": query(ws, (c, a) => { // unlimited many, unordered, with a nested one
        agent(c, a.ws);
        return from(conversations).where("workspace", a.ws).fields("subject", "status")
          .many("messages", "conversation", from(messages).fields("text", "internal").one("author", "author", name));
      }),
      "t.inbox1": query(ws, (c, a) => { // window of 1, and users at two levels
        agent(c, a.ws);
        return from(conversations).where("workspace", a.ws).where("status", "open").fields("subject").one("customer", "customer", name)
          .many("last", "conversation", from(messages).fields("text").orderDesc("created").limit(1).one("author", "author", name));
      }),
      "t.conv": query(conv, (c, a) => { // window of 3; the tree depends on roles and on a looked-up field
        const w = c.field(conversations, a.conversation, "workspace");
        if (w === undefined) throw notFound("conversation");
        let msgs = from(messages).fields("text", "internal", "author").orderDesc("created").limit(3).one("author", "author", name);
        if (!c.hasRole(w, "agent", "admin")) {
          if (!c.hasRole(a.conversation, "customer")) throw forbidden("no access");
          msgs = msgs.where("internal", false);
        }
        return from(conversations).where("id", a.conversation).fields("subject", "status").many("messages", "conversation", msgs);
      }),
      "t.rootwin": query({}, (c) => { // windowed root, one under one, a "not" condition
        agent(c, WS1);
        return from(messages).where("internal", false).fields("text").orderDesc("created").limit(4).one("author", "author", name)
          .one("conversation", "conversation", from(conversations).fields("subject").whereNot("status", "closed").one("customer", "customer", name));
      }),
      "t.rootkeyed": query(conv, (c, a) => { // windowed root with a routing key
        agent(c, WS1);
        return from(messages).where("conversation", a.conversation).fields("text").orderDesc("created").limit(2).one("author", "author", name);
      }),
      "t.two": query(ws, (c, a) => { // two levels of many, ascending
        agent(c, a.ws);
        return from(workspaces).where("id", a.ws).fields("name")
          .many("conversations", "workspace", from(conversations).fields("subject", "status").order("subject")
            .many("messages", "conversation", from(messages).fields("text").order("created").limit(2).one("author", "author", name)));
      }),
      "t.byauthor": query({ user: t.string() }, (c, a) => { // many through the author, unordered window
        agent(c, WS1);
        return from(users).where("id", a.user).fields("name")
          .many("messages", "author", from(messages).fields("text").limit(2).one("conversation", "conversation", from(conversations).fields("subject")));
      }),
      "t.twice": query(ws, (c, a) => { // two levels with the same routing keys
        agent(c, a.ws);
        return from(conversations).where("workspace", a.ws).fields("subject").one("customer", "customer", name)
          .many("first", "conversation", from(messages).fields("text").order("created").limit(1).one("author", "author", name))
          .many("notes", "conversation", from(messages).where("internal", true).fields("text"));
      }),
    },
  }),
};

export const testApp = (e: Extra): AppDef => ({
  ...app,
  collections: e.collections ?? app.collections,
  queries: { ...app.queries, ...e.queries },
  methods: { ...app.methods, "t.noop": method({}, () => {}), ...e.methods },
  presence: { ...app.presence, ...e.presence },
  actions: e.actions,
});
export type { Extra };
