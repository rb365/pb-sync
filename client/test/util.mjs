// Helpers shared by the client tests.
import assert from "node:assert/strict";

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export async function until(what, cond, ms = 5000) {
  for (const end = Date.now() + ms; ; await sleep(5)) {
    const v = cond();
    if (v) return v;
    if (Date.now() > end) throw new Error("timeout waiting for " + what);
  }
}

// A WebSocket class whose server is the test: sockets[i].push(message) delivers
// a message to the client, sockets[i].sent has what the client sent.
export function fakeWS({ hello = true } = {}) {
  const sockets = [];
  class WS {
    constructor(url) {
      this.url = url;
      this.sent = [];
      this.closed = false;
      sockets.push(this);
      queueMicrotask(() => this.closed || this.onopen());
    }
    send(data) {
      assert.ok(!this.closed, "send on a closed socket");
      const m = JSON.parse(data);
      this.sent.push(m);
      if (m.t === "auth" && hello && this.sent.length === 1) this.push({ t: "hello", user: "u1", build: "b1" });
    }
    push(m) {
      this.onmessage({ data: JSON.stringify(m) });
    }
    close() {
      if (this.closed) return;
      this.closed = true;
      queueMicrotask(() => this.onclose());
    }
    of(t) {
      return this.sent.filter((m) => m.t === t);
    }
  }
  return { WS, sockets };
}
