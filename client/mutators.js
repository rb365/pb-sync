// Client mutators. The server re-executes the same names in Go.
// They are not shared source: each side writes its own store, and the
// server's result wins on the next pull.

export const mutators = {
  async createChannel(tx, { id, name, createdAt }) {
    await tx.set(`channel/${id}`, { id, name, createdAt });
  },

  async createMessage(tx, { id, channelID, author, body, createdAt }) {
    await tx.set(`message/${id}`, { id, channelID, author, body, createdAt });
  },

  async deleteMessage(tx, { id }) {
    await tx.del(`message/${id}`);
  },

  async setWindow(tx, { messageLimit }) {
    await tx.set("control/query", { messageLimit });
  },
};
