/** Where the engine's time goes (--timing); printed when the server stops. All times in ms. */
export class Timing {
  calls = 0;
  transactions = 0;
  /** Inside methods; the engine's own statements around them; COMMIT. */
  methods = 0;
  bookkeeping = 0;
  commit = 0;
  commitMax = 0;
  iterations = 0;
  entries = 0;
  /** The loop: reading the log, updating subscriptions, client requests, sending. */
  read = 0;
  apply = 0;
  requests = 0;
  send = 0;
  frames = 0;

  /** What the thread that runs the calls has counted. */
  calling() {
    const { calls, transactions, methods, bookkeeping, commit, commitMax } = this;
    return { calls, transactions, methods, bookkeeping, commit, commitMax };
  }

  report(): string {
    const n = Math.max(1, this.calls);
    const us = (ms: number) => +((ms / n) * 1000).toFixed(1);
    return JSON.stringify({
      calls: this.calls, transactions: this.transactions, iterations: this.iterations, entries: this.entries, frames: this.frames,
      us_per_call: {
        methods: us(this.methods), bookkeeping: us(this.bookkeeping), commit: us(this.commit),
        read: us(this.read), apply: us(this.apply), requests: us(this.requests), send: us(this.send),
      },
      commit_max_ms: +this.commitMax.toFixed(1),
    });
  }
}
