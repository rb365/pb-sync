// A Schema in the generator's form, with every kind of entry.
interface Message {
  id: string;
  author: { id: string; name: string } | null;
  text: string;
}
export interface Schema {
  queries: {
    "inbox": { args: { workspace: string }; row: { id: string; subject: string; messages: Array<Message> } };
    "me": { args: Record<string, never>; row: { id: string; name: string } };
    "untyped": { args: Record<string, unknown>; row: Record<string, unknown> };
  };
  methods: {
    "messages.send": { args: { conversation: string; text: string; internal?: boolean }; result: { id: string } };
    "logs.clear": { args: Record<string, never>; result: { removed: number } };
    "untyped": { args: Record<string, unknown>; result: unknown };
  };
  presence: {
    "conversation": { args: { conversation: string }; info: { name: string }; state: { typing: boolean } };
  };
}
export interface Empty {
  queries: {};
  methods: {};
  presence: {};
}
