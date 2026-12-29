// What a message between two threads costs in Bun: env -u BUN_OPTIONS bun bench/threads.ts
// The numbers behind the split of --workers (see src/pbsync/channel.ts).
import { isMainThread } from "node:worker_threads";

const FRAME = JSON.stringify({ t: "sync", seq: 123456, subs: [{ id: "s1", ch: [["a", 1, "m00000000012345", "c00000000000012", { author: "u00000000000001", created: "2026-01-01 00:00:00.000Z", internal: false, text: "hello there" }]] }], acks: [] });

declare const self: Worker; // the type of a worker's global scope in Bun

type Kind = "string" | "object" | "array32" | "joined32" | "bytes32" | "ring";
// every frame is made anew, as in the server: a string that has crossed once is cheaper the next time
let nth = 1e9;
const frame = () => FRAME.slice(0, 50) + nth++ + FRAME.slice(60);
const encoder = new TextEncoder();
const payload: Record<Exclude<Kind, "ring">, () => unknown> = {
  string: () => frame(),
  object: () => ({ c: 17, m: frame() }),
  array32: () => Array.from({ length: 32 }, () => [17, frame()]),
  joined32: () => {
    let head = "", body = "";
    for (let i = 0; i < 32; i++) head += "17," + FRAME.length + ",", body += frame();
    return head + "\n" + body;
  },
  bytes32: () => {
    let s = "";
    for (let i = 0; i < 32; i++) s += frame();
    return encoder.encode(s);
  },
};
const per: Record<Kind, number> = { string: 1, object: 1, array32: 32, joined32: 32, bytes32: 32, ring: 1 };

const cpu = () => process.cpuUsage().user + process.cpuUsage().system;

// A ring of frames in shared memory: head and tail in the first words, then length-prefixed UTF-8.
const RING = 1 << 22;
class Ring {
  ctl: Int32Array;
  data: Uint8Array;
  constructor(readonly sab: SharedArrayBuffer) {
    this.ctl = new Int32Array(sab, 0, 4);
    this.data = new Uint8Array(sab, 16);
  }
}

if (!isMainThread) {
  let n = 0, want = 0, sink = 0;
  self.onmessage = async (e: MessageEvent) => {
    const m = e.data;
    if (m?.start !== undefined) {
      want = m.start;
      n = 0;
      if (m.ring) {
        const r = new Ring(m.ring), dec = new TextDecoder();
        let tail = 0;
        while (n < want) {
          let head = Atomics.load(r.ctl, 0);
          if (head === tail) {
            const w = Atomics.waitAsync(r.ctl, 0, head, 1000);
            if (w.async) await w.value;
            continue;
          }
          while (tail !== head) {
            const len = r.data[tail]! | (r.data[tail + 1]! << 8);
            if (len === 0) tail = 0;
            else {
              sink += dec.decode(r.data.slice(tail + 2, tail + 2 + len)).length;
              tail += 2 + len;
              n++;
            }
          }
          Atomics.store(r.ctl, 1, tail);
        }
        postMessage("done");
      }
      return;
    }
    if (m === "ping") return postMessage("pong");
    sink += m.length ?? 1;
    if (++n === want) postMessage("done");
  };
  postMessage("ready");
} else {
  const w = new Worker(import.meta.url);
  let on: (v: unknown) => void = () => {};
  w.onmessage = (e) => on(e.data);
  const next = () => new Promise((r) => (on = r));
  await next();

  for (let i = 0; i < 2000; i++) { w.postMessage("ping"); await next(); }
  const rtt: number[] = [];
  for (let i = 0; i < 10_000; i++) {
    const t = performance.now();
    w.postMessage("ping");
    await next();
    rtt.push((performance.now() - t) * 1000);
  }
  rtt.sort((a, b) => a - b);
  console.log(`there and back: p50 ${rtt[5000]!.toFixed(1)} us, p95 ${rtt[9500]!.toFixed(1)} us, p99 ${rtt[9900]!.toFixed(1)} us`);

  console.log(`frames of ${FRAME.length} characters; per frame:\nkind       sender us   both threads' cpu us   frames/s end to end`);
  for (const kind of [...Object.keys(payload), "ring"] as Kind[]) {
    for (const round of [0, 1]) {
      const N = kind === "string" || kind === "object" ? 200_000 : kind === "ring" ? 200_000 : 640_000, k = per[kind];
      const c0 = cpu(), t0 = performance.now();
      let sending = 0;
      const done = next();
      if (kind === "ring") {
        const r = new Ring(new SharedArrayBuffer(RING + 16)), enc = new TextEncoder();
        w.postMessage({ start: N, ring: r.sab });
        let head = 0;
        for (let i = 0; i < N;) {
          const t = performance.now();
          for (let j = 0; j < 200 && i < N; j++) {
            const tail = Atomics.load(r.ctl, 1);
            const max = FRAME.length * 3 + 4;
            if (head >= tail ? head + max > r.data.length && tail === 0 : head + max >= tail) break; // full
            if (head + max > r.data.length) { r.data[head] = r.data[head + 1] = 0; head = 0; Atomics.store(r.ctl, 0, 0); continue; }
            const { written } = enc.encodeInto(frame(), r.data.subarray(head + 2, head + max));
            r.data[head] = written & 255;
            r.data[head + 1] = written >> 8;
            head += 2 + written;
            i++;
          }
          Atomics.store(r.ctl, 0, head);
          Atomics.notify(r.ctl, 0);
          sending += performance.now() - t;
          await new Promise(setImmediate);
        }
      } else {
        w.postMessage({ start: N / k });
        const make = payload[kind];
        for (let i = 0; i < N / k;) {
          const t = performance.now();
          for (let j = 0; j < 200 / k + 1 && i < N / k; j++, i++) w.postMessage(make());
          sending += performance.now() - t;
          await new Promise(setImmediate);
        }
      }
      await done;
      const ms = performance.now() - t0;
      if (round) console.log(`${kind.padEnd(10)} ${((sending * 1000) / N).toFixed(2).padStart(8)} ${((cpu() - c0) / N).toFixed(2).padStart(17)} ${Math.round(N / ms * 1000).toLocaleString().padStart(24)}`);
    }
  }
  process.exit(0);
}
