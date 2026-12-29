// Written by hand in the form of the generator's output, until that exists.
// To be replaced by the generated file; do not add anything else here.
export interface Schema {
  queries: {
    "conversation": {
      args: { conversation: string };
      row: {
        id: string;
        customer: string;
        messages: Array<{
          id: string;
          author: { id: string; name: string } | null;
          created: string;
          internal: boolean;
          text: string;
        }>;
        status: "open" | "closed";
        subject: string;
        updated: string;
        workspace: string;
      };
    };
    "inbox": {
      args: { workspace: string };
      row: {
        id: string;
        customer: string;
        messages: Array<{
          id: string;
          author: { id: string; name: string } | null;
          created: string;
          internal: boolean;
          text: string;
        }>;
        status: "open" | "closed";
        subject: string;
        updated: string;
      };
    };
  };
  methods: {
    "conversations.setStatus": { args: { conversation: string; status: "open" | "closed" }; result: { id: string; status: string } };
    "messages.send": { args: { conversation: string; text: string; internal?: boolean }; result: { id: string } };
    "roles.grant": { args: { user: string; role: string; scope: string }; result: { id: string; created: boolean } };
    "roles.revoke": { args: { user: string; role: string; scope: string }; result: { removed: number } };
  };
  presence: {
    "conversation": { args: { conversation: string }; info: { name: string }; state: { typing: boolean } };
  };
}
