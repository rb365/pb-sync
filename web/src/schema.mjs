import { co, z } from "jazz-tools";

// Nested messages and channels share the container group, so a public
// writer group on the workspace is enough for a second account to append.
const permissions = { onInlineCreate: "sameAsContainer" };

export const Message = co
  .map({
    body: z.string(),
    authorName: z.string(),
    authorId: z.string(),
    createdAt: z.number(),
  })
  .withPermissions(permissions);

export const Channel = co
  .map({
    name: z.string(),
    messages: co.list(Message),
  })
  .withPermissions(permissions);

export const Workspace = co
  .map({
    name: z.string(),
    channels: co.list(Channel),
  })
  .withPermissions(permissions);
