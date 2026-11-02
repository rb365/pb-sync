// A small Replicache-shaped client: optimistic mutators, a pending log,
// push, pull, rebase, and poke-driven sync.
//
// The npm `replicache` package is not under a permissive license (see
// docs/GAPS.md), so this is an original client that speaks the documented
// push/pull/poke protocol. It is not the upstream implementation.

import { memoryStorage } from "./storage.js";

export class ReplicacheLite {
  /**
   * @param {object} options
   * @param {string} options.pushURL
   * @param {string} options.pullURL
   * @param {string} options.pokeURL
   * @param {Record<string, Function>} options.mutators
   * @param {string} [options.schemaVersion]
   * @param {string} [options.name]
   * @param {string} [options.profileID]
   * @param {object} [options.storage]
   * @param {() => string} [options.getAuth]
   * @param {number} [options.pushDelay]
   * @param {number} [options.pullInterval]
   * @param {number} [options.retryBaseMs]
   * @param {number} [options.retryMaxMs]
   */
  constructor(options) {
    this.pushURL = options.pushURL;
    this.pullURL = options.pullURL;
    this.pokeURL = options.pokeURL;
    this.mutators = options.mutators;
    this.schemaVersion = options.schemaVersion ?? "chat-v1";
    this.name = options.name ?? "default";
    this.profileID = options.profileID ?? null;
    this.storage = options.storage ?? memoryStorage();
    this.getAuth = options.getAuth ?? null;
    this.pushDelay = options.pushDelay ?? 0;
    this.pullIntervalMs = options.pullInterval ?? 60_000;
    this.retryBaseMs = options.retryBaseMs ?? 250;
    this.retryMaxMs = options.retryMaxMs ?? 5_000;

    this.clientID = "";
    this.clientGroupID = "";
    this.nextMutationID = 1;
    this.cookie = null;
    this.pending = [];
    this.base = new Map();

    this.subs = new Set();
    this.statusFns = new Set();
    this.state = "connecting";
    this.lastError = "";
    this.statusSig = "";
    this.closed = false;
    this.forceOffline = false;
    this.syncing = false;
    this.syncAgain = false;
    this.hold = false;
    this.syncQueued = false;
    this.failStreak = 0;
    this.req = 0;
    this.pokeGen = 0;
    this.readySettled = false;
    this.ready = new Promise((resolve, reject) => {
      this.resolveReady = resolve;
      this.rejectReady = reject;
    });
  }

  static async open(options) {
    const rep = new ReplicacheLite(options);
    await rep.init();
    return rep;
  }

  get mutate() {
    const api = {};
    for (const name of Object.keys(this.mutators)) {
      api[name] = (args) => this.invoke(name, args ?? {});
    }
    return api;
  }

  async init() {
    const saved = await this.storage.load().catch(() => null);
    if (saved && saved.clientID) {
      this.clientID = saved.clientID;
      this.clientGroupID = saved.clientGroupID;
      this.profileID = this.profileID || saved.profileID;
      this.nextMutationID = saved.nextMutationID || 1;
      this.cookie = saved.cookie ?? null;
      this.pending = Array.isArray(saved.pending) ? saved.pending : [];
      this.base = new Map(saved.base || []);
    } else {
      this.clientID = crypto.randomUUID();
      this.clientGroupID = crypto.randomUUID();
      this.profileID = this.profileID || crypto.randomUUID();
      await this.persist();
    }
    this.connectPoke();
    this.pullTimer = setInterval(() => this.scheduleSync(), this.pullIntervalMs);
    await this.notify();
    this.scheduleSync();
  }

  async invoke(name, args) {
    if (!this.mutators[name]) throw new Error(`unknown mutator ${name}`);
    const mutation = {
      clientID: this.clientID,
      id: this.nextMutationID++,
      name,
      args: structuredClone(args),
      timestamp: Date.now(),
    };
    this.pending.push(mutation);
    await this.persist();
    await this.notify();
    this.emit(this.state === "connecting" ? "connecting" : this.forceOffline ? "offline" : "online");
    this.scheduleSync();
  }

  subscribe(query, onData, onError) {
    const sub = { query, onData, onError, sig: undefined };
    this.subs.add(sub);
    void this.notify();
    return () => this.subs.delete(sub);
  }

  async query(fn) {
    const map = await this.materialize();
    return fn(readTx(map));
  }

  onStatus(fn) {
    this.statusFns.add(fn);
    fn(this.statusSnapshot());
    return () => this.statusFns.delete(fn);
  }

  pendingCount() {
    return this.pending.length;
  }

  pendingMessageIDs() {
    const ids = new Set();
    for (const m of this.pending) {
      if ((m.name === "createMessage" || m.name === "deleteMessage") && m.args && m.args.id) {
        ids.add(m.args.id);
      }
    }
    return ids;
  }

  holdSync(hold) {
    this.hold = !!hold;
    if (!this.hold) this.scheduleSync();
  }

  setConnected(online) {
    this.forceOffline = !online;
    clearTimeout(this.retryTimer);
    if (!online) {
      this.pokeAbort?.abort();
      this.emit("offline");
      return;
    }
    this.failStreak = 0;
    this.connectPoke();
    this.scheduleSync();
  }

  close() {
    this.closed = true;
    clearTimeout(this.retryTimer);
    clearTimeout(this.syncTimer);
    clearInterval(this.pullTimer);
    this.pokeAbort?.abort();
    this.subs.clear();
    this.statusFns.clear();
    if (!this.readySettled) {
      this.readySettled = true;
      this.rejectReady(new Error("closed"));
    }
  }

  scheduleSync() {
    if (this.closed || this.forceOffline || this.hold) return;
    if (this.pushDelay > 0) {
      clearTimeout(this.syncTimer);
      this.syncTimer = setTimeout(() => {
        this.syncTimer = null;
        void this.sync();
      }, this.pushDelay);
      return;
    }
    if (this.syncQueued) return;
    this.syncQueued = true;
    queueMicrotask(() => {
      this.syncQueued = false;
      void this.sync();
    });
  }

  async sync() {
    if (this.closed || this.forceOffline) return;
    if (this.syncing) {
      this.syncAgain = true;
      return;
    }
    this.syncing = true;
    try {
      await this.push();
      await this.pull();
      this.failStreak = 0;
      this.lastError = "";
      this.emit("online");
      if (!this.readySettled) {
        this.readySettled = true;
        this.resolveReady();
      }
    } catch (err) {
      this.failStreak++;
      this.lastError = err && err.message ? err.message : String(err);
      this.emit("offline");
      if (!err || !err.permanent) {
        const delay = Math.min(
          this.retryMaxMs,
          this.retryBaseMs * 2 ** Math.min(this.failStreak, 6),
        );
        clearTimeout(this.retryTimer);
        this.retryTimer = setTimeout(() => void this.sync(), delay);
      }
    } finally {
      this.syncing = false;
      if (this.syncAgain && !this.closed && !this.forceOffline) {
        this.syncAgain = false;
        void this.sync();
      }
    }
  }

  async push() {
    if (this.pending.length === 0) return;
    const mutations = this.pending.map((m) => ({
      clientID: m.clientID,
      id: m.id,
      name: m.name,
      args: m.args,
      timestamp: m.timestamp,
    }));
    const res = await fetch(this.pushURL, {
      method: "POST",
      headers: this.headers(),
      body: JSON.stringify({
        pushVersion: 1,
        clientGroupID: this.clientGroupID,
        profileID: this.profileID,
        schemaVersion: this.schemaVersion,
        mutations,
      }),
      signal: AbortSignal.timeout(20_000),
    });
    const text = await res.text();
    if (!res.ok) throw new Error(`push ${res.status}`);
    if (text) {
      let body;
      try {
        body = JSON.parse(text);
      } catch {
        body = null;
      }
      if (body && body.error === "VersionNotSupported") {
        const err = new Error("VersionNotSupported");
        err.permanent = true;
        throw err;
      }
    }
  }

  async pull() {
    const res = await fetch(this.pullURL, {
      method: "POST",
      headers: this.headers(),
      body: JSON.stringify({
        pullVersion: 1,
        clientGroupID: this.clientGroupID,
        cookie: this.cookie,
        profileID: this.profileID,
        schemaVersion: this.schemaVersion,
      }),
      signal: AbortSignal.timeout(20_000),
    });
    if (!res.ok) throw new Error(`pull ${res.status}`);
    const body = await res.json();
    await this.applyPull(body);
  }

  async applyPull(body) {
    if (body.error) {
      const err = new Error(body.error);
      if (body.error === "VersionNotSupported") err.permanent = true;
      throw err;
    }
    if (
      this.cookie &&
      body.cookie &&
      typeof body.cookie.order === "number" &&
      typeof this.cookie.order === "number" &&
      body.cookie.order < this.cookie.order
    ) {
      return;
    }
    const base = new Map(this.base);
    for (const op of body.patch || []) {
      if (op.op === "clear") base.clear();
      else if (op.op === "put") base.set(op.key, op.value);
      else if (op.op === "del") base.delete(op.key);
    }
    const confirmed = (body.lastMutationIDChanges || {})[this.clientID];
    if (typeof confirmed === "number") {
      this.pending = this.pending.filter((m) => m.id > confirmed);
    }
    this.base = base;
    if (body.cookie !== undefined) this.cookie = body.cookie;
    await this.persist();
    await this.notify();
  }

  connectPoke() {
    this.pokeGen += 1;
    const gen = this.pokeGen;
    this.pokeAbort?.abort();
    const ctrl = new AbortController();
    this.pokeAbort = ctrl;
    void this.readPoke(ctrl, gen);
  }

  async readPoke(ctrl, gen) {
    let backoff = 300;
    while (!this.closed && !this.forceOffline && this.pokeGen === gen) {
      try {
        const res = await fetch(this.pokeURL, {
          headers: { ...this.headers(), accept: "text/event-stream" },
          signal: ctrl.signal,
        });
        if (!res.ok || !res.body) throw new Error(`poke ${res.status}`);
        backoff = 300;
        await readSSE(res.body, (block) => {
          if (isPoke(block)) this.scheduleSync();
        });
        if (ctrl.signal.aborted || this.pokeGen !== gen) return;
      } catch (err) {
        if (this.closed || this.forceOffline || ctrl.signal.aborted || this.pokeGen !== gen) return;
        this.lastError = err && err.message ? err.message : "poke failed";
        this.emit("offline");
      }
      await sleep(backoff);
      backoff = Math.min(3000, backoff * 2);
    }
  }

  headers() {
    const headers = {
      "content-type": "application/json",
      "x-replicache-requestid": `${this.clientID.slice(0, 8)}-${++this.req}`,
    };
    if (this.getAuth) {
      const auth = this.getAuth();
      if (auth) headers.authorization = auth.startsWith("Bearer ") ? auth : `Bearer ${auth}`;
    }
    return headers;
  }

  async materialize() {
    const map = new Map(this.base);
    const tx = writeTx(map);
    for (const m of this.pending) {
      const fn = this.mutators[m.name];
      if (!fn) continue;
      try {
        await fn(tx, m.args);
      } catch {
        // A mutator that throws locally must not wedge the view. The server
        // still confirms or rejects the mutation on pull.
      }
    }
    return map;
  }

  async notify() {
    const map = await this.materialize();
    for (const sub of this.subs) {
      try {
        const result = await sub.query(readTx(map));
        const sig = JSON.stringify(result);
        if (sig !== sub.sig) {
          sub.sig = sig;
          sub.onData(result);
        }
      } catch (err) {
        sub.onError?.(err);
      }
    }
  }

  async persist() {
    this.persistQueued = true;
    if (this.persisting) return;
    this.persisting = true;
    try {
      while (this.persistQueued) {
        this.persistQueued = false;
        const snap = structuredClone(this.snapshot());
        await this.storage.save(snap);
      }
    } finally {
      this.persisting = false;
    }
  }

  snapshot() {
    return {
      clientID: this.clientID,
      clientGroupID: this.clientGroupID,
      profileID: this.profileID,
      nextMutationID: this.nextMutationID,
      cookie: this.cookie,
      pending: this.pending,
      base: [...this.base.entries()],
    };
  }

  statusSnapshot() {
    return {
      state: this.state,
      pending: this.pending.length,
      detail: this.lastError || "",
    };
  }

  emit(state) {
    this.state = state;
    const snap = this.statusSnapshot();
    const sig = JSON.stringify(snap);
    if (sig === this.statusSig) return;
    this.statusSig = sig;
    for (const fn of this.statusFns) fn(snap);
  }
}

function readTx(map) {
  return {
    async get(key) {
      if (!map.has(key)) return undefined;
      return structuredClone(map.get(key));
    },
    async has(key) {
      return map.has(key);
    },
    async scan(prefix) {
      const out = [];
      for (const [key, value] of map) {
        if (key.startsWith(prefix)) out.push({ key, value: structuredClone(value) });
      }
      out.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
      return out;
    },
  };
}

function writeTx(map) {
  const read = readTx(map);
  return {
    ...read,
    async set(key, value) {
      map.set(key, structuredClone(value));
    },
    async del(key) {
      map.delete(key);
    },
  };
}

async function readSSE(body, onBlock) {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buf = "";
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    buf += decoder.decode(value, { stream: true });
    let idx;
    while ((idx = buf.indexOf("\n\n")) >= 0) {
      const block = buf.slice(0, idx).replace(/\r\n/g, "\n");
      buf = buf.slice(idx + 2);
      onBlock(block);
    }
  }
}

function isPoke(block) {
  let event = "message";
  let hasData = false;
  for (const line of block.split("\n")) {
    if (!line || line.startsWith(":")) continue;
    if (line.startsWith("event:")) event = line.slice(6).trim();
    else if (line.startsWith("data:")) hasData = true;
  }
  return hasData && event === "poke";
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
