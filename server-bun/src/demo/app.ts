// The help desk demo: server/demo.go and server/schema.go in TypeScript.
import {
  authCollection, badRequest, collection, defineApp, f, forbidden, from, method, notFound, presence, query, t,
  type MethodCtx, type QueryCtx, type SchemaOf,
} from "../pbsync";

// ---- collections ----

export const users = authCollection("users", { name: f.text(), avatar: f.text() });

export const workspaces = collection("workspaces", { name: f.text() });

export const conversations = collection("conversations", {
  workspace: f.relation(workspaces),
  subject: f.text(),
  status: f.select("open", "closed"),
  customer: f.relation(users),
  created: f.autodate({ onCreate: true }),
  updated: f.autodate({ onCreate: true, onUpdate: true }),
}, { indexes: { idx_conversations_workspace_status: ["workspace", "status"] } });

export const messages = collection("messages", {
  conversation: f.relation(conversations),
  author: f.relation(users),
  text: f.text(),
  internal: f.bool(),
  created: f.autodate({ onCreate: true }),
}, { indexes: { idx_messages_conversation_created: ["conversation", "created", "id"] } });

export const roles = collection("roles", {
  user: f.relation(users),
  role: f.text(),
  scope: f.text(), // a workspace or conversation id
}, { indexes: { idx_roles_user_scope: ["user", "scope"] } });

// ---- reads ----

const author = from(users).fields("name");
const message = from(messages).fields("text", "author", "internal", "created").orderDesc("created").one("author", "author", author);

const inbox = query({ workspace: t.string(), status: t.optional(t.enum("open", "closed")) }, (ctx, a) => {
  if (!ctx.hasRole(a.workspace, "agent", "admin")) throw forbidden("not an agent of this workspace");
  return from(conversations).where("workspace", a.workspace).where("status", a.status ?? "open")
    .fields("subject", "status", "customer", "updated")
    .many("messages", "conversation", message.limit(1));
});

/** The read rule of a conversation: agents of its workspace and its customers. */
function conversationAccess(ctx: QueryCtx, id: string): "agent" | "customer" {
  const workspace = ctx.field(conversations, id, "workspace"); // tracked: a move is a change of access
  if (workspace === undefined) throw notFound("conversation");
  if (ctx.hasRole(workspace, "agent", "admin")) return "agent";
  if (ctx.hasRole(id, "customer")) return "customer";
  throw forbidden("no access to this conversation");
}

const conversation = query({ conversation: t.string() }, (ctx, a) => {
  const latest = message.limit(50);
  const visible = conversationAccess(ctx, a.conversation) === "agent" ? latest : latest.where("internal", false);
  return from(conversations).where("id", a.conversation)
    .fields("subject", "status", "customer", "workspace", "updated")
    .many("messages", "conversation", visible);
});

// ---- presence ----

/** Who has a conversation open, and whether they are typing. */
const viewers = presence({
  args: { conversation: t.string() },
  state: { typing: t.boolean() },
  join(ctx, a) {
    conversationAccess(ctx, a.conversation);
    const { name } = ctx.queryRow<{ name: string }>("SELECT name FROM users WHERE id = ?", ctx.user)!;
    return { key: a.conversation, info: { name } };
  },
});

// ---- writes ----

function loadConversation(ctx: MethodCtx, id: string) {
  const conv = ctx.get(conversations, id);
  if (!conv) throw notFound("conversation");
  return { ...conv, agent: ctx.hasRole(conv.workspace, "agent", "admin") };
}

const send = method({ conversation: t.string(), text: t.string(), internal: t.optional(t.boolean()) }, (ctx, a) => {
  const conv = loadConversation(ctx, a.conversation);
  if (a.text === "") throw badRequest("empty text");
  if (!conv.agent) {
    if (!ctx.hasRole(conv.id, "customer")) throw forbidden("no access to this conversation");
    if (a.internal) throw forbidden("customers cannot write internal notes");
  }
  return { id: ctx.insert(messages, { conversation: conv.id, author: ctx.user, text: a.text, internal: a.internal ?? false }) };
});

// The status is checked here, not by t.enum: the client's tests expect bad_request, not bad_args.
const setStatus = method({ conversation: t.string(), status: t.string() }, (ctx, a) => {
  const conv = loadConversation(ctx, a.conversation);
  if (!conv.agent) throw forbidden("not an agent of this workspace");
  if (a.status !== "open" && a.status !== "closed") throw badRequest("status must be open or closed");
  ctx.update(conversations, conv.id, { status: a.status });
  return { id: conv.id, status: a.status };
});

const roleArgs = { user: t.string(), role: t.string(), scope: t.string() };

/** Requires the role admin on the workspace of scope (a workspace or a conversation id). */
function requireAdmin(ctx: MethodCtx, scope: string) {
  if (!ctx.hasRole(ctx.get(conversations, scope)?.workspace ?? scope, "admin")) throw forbidden("not an admin of this workspace");
}

const grant = method(roleArgs, (ctx, a) => {
  requireAdmin(ctx, a.scope);
  if (a.user === "" || a.role === "") throw badRequest("user and role are required");
  const has = ctx.first(roles, a);
  return has ? { id: has.id, created: false } : { id: ctx.insert(roles, a), created: true };
});

const revoke = method(roleArgs, (ctx, a) => {
  requireAdmin(ctx, a.scope);
  const rows = ctx.all(roles, a);
  for (const r of rows) ctx.delete(roles, r.id);
  return { removed: rows.length };
});

export const app = defineApp({
  collections: [users, workspaces, conversations, messages, roles],
  roles,
  views: { // not used here; the seed of the PocketBase baseline has it
    inbox_last: `SELECT c.id AS id, c.id AS conversation, c.workspace AS workspace,
	m.text AS text, m.author AS author, m.created AS created
FROM conversations c
JOIN messages m ON m.id = (SELECT m2.id FROM messages m2 WHERE m2.conversation = c.id ORDER BY m2.created DESC, m2.id DESC LIMIT 1)`,
  },
  queries: { inbox, conversation },
  methods: { "messages.send": send, "conversations.setStatus": setStatus, "roles.grant": grant, "roles.revoke": revoke },
  presence: { conversation: viewers },
});

/** Clients import this type; nothing of the server ends up in their bundle. */
export type Schema = SchemaOf<typeof app>;
