// pbsync client: zero dependencies, ES module, browsers and Node 22+.
//
//   const client = connect({ url: "ws://host/sync", token, onStatus })
//   const unsubscribe = client.subscribe("inbox", { workspace }, ({ data, error, ready }) => ...)
//   await client.call("messages.send", { conversation, text })  // effects are already in data
//   client.setToken(token)  // a renewed login, before the old token expires
//   const room = client.presence("conversation", { conversation }, { typing: false }, (members, err) => ...)
//
// One store per query. The server sends row-level changes; the nested result
// is rebuilt locally: Many children as arrays sorted by (order field, id),
// One children as an object or null. The result is frozen and shares structure
// with the one before it: a row is the same object until it or something
// beneath it changes, an array the same until its elements or their order do.

export function connect(opts) {
  return new Client(opts);
}

const BACKOFF_MIN = 250;
const BACKOFF_MAX = 10000;
const STABLE = 5000; // a connection that has lasted this long was a good one: the next wait starts at BACKOFF_MIN again
const MAX_MESSAGE = 1 << 20; // bytes of one message, for a server whose hello names no limit of its own

export class Client {
  constructor({ url, token, onStatus, WebSocket: WS } = {}) {
    this.url = url;
    this.token = token;
    this.onStatus = onStatus || (() => {});
    this.WS = WS || globalThis.WebSocket;
    this.subs = new Map(); // client sub id -> sub
    this.calls = new Map(); // call id -> pending call (kept until acknowledged)
    this.rooms = new Map(); // client join id -> presence room
    this.seq = null; // log position of the last applied frame
    this.user = null;
    this.build = null;
    this.status = "connecting";
    this.error = null; // {code, message} of the auth error that stopped the client
    this.watchers = new Set(); // watchStatus functions
    this.nextSub = 1;
    this.nextRoom = 1;
    this.attempt = 0;
    this.max = MAX_MESSAGE;
    this.closed = false;
    this.stopped = null; // why calls are refused once closed: {code, message}
    this.ws = null;
    this.open();
  }

  setStatus(status, info = {}) {
    this.status = status;
    this.report(info);
  }

  report(info) {
    this.onStatus(this.status, info);
    for (const fn of [...this.watchers]) fn(this.status, info);
  }

  // watchStatus adds a function that is called like onStatus. Returns the
  // function that removes it.
  watchStatus(fn) {
    this.watchers.add(fn);
    return () => this.watchers.delete(fn);
  }

  open() {
    if (this.closed) return;
    const ws = new this.WS(this.url);
    this.ws = ws;
    this.ready = false;
    ws.onopen = () => this.sendAuth();
    ws.onmessage = (ev) => this.closed || this.receive(JSON.parse(ev.data));
    ws.onclose = () => {
      if (this.ws !== ws) return;
      this.ws = null;
      this.ready = false;
      clearTimeout(this.stable);
      if (this.closed) return;
      const delay = Math.min(BACKOFF_MAX, BACKOFF_MIN * 2 ** this.attempt++) * (0.75 + Math.random() / 2);
      this.setStatus("reconnecting", { delay });
      this.timer = setTimeout(() => this.open(), delay);
    };
    ws.onerror = () => {}; // onclose follows
  }

  sendAuth() {
    this.sentToken = this.token;
    this.ws.send(JSON.stringify({ t: "auth", token: this.token }));
  }

  // setToken replaces the token with a newer one of the same user. The server
  // closes the connection when the token it has expires, so call this in time;
  // subscriptions and rooms go on undisturbed. After an auth error the client
  // has stopped: connect again with a new one.
  setToken(token) {
    this.token = token;
    if (this.ready) this.sendAuth();
  }

  // send returns false for a message that is too large: the server closes a
  // connection that sends one, and what is sent again after every reconnect
  // would close each new one too. Such a message never leaves; its call,
  // query or room ends with the error "too_large".
  send(msg) {
    if (!this.ready) return true; // it goes out after the next hello, and is measured then
    const text = JSON.stringify(msg);
    if (tooLarge(text, this.max)) return false;
    this.ws.send(text);
    return true;
  }

  tooLarge() {
    return { code: "too_large", message: `larger than the ${this.max} bytes that the server takes in one message` };
  }

  receive(m) {
    switch (m.t) {
      case "hello": {
        const buildChanged = this.build !== null && this.build !== m.build;
        this.user = m.user;
        this.build = m.build;
        this.ready = true;
        if (m.max > 0) this.max = m.max;
        // Not at once: a connection that says hello and is closed again, time
        // after time, is tried more and more slowly, like one that does not open.
        clearTimeout(this.stable);
        this.stable = setTimeout(() => { this.attempt = 0; }, STABLE);
        this.stable.unref?.();
        if (this.token !== this.sentToken) this.sendAuth(); // setToken while connecting
        this.setStatus("open", { user: m.user, build: m.build, buildChanged });
        for (const [id, s] of this.subs) this.sendSub(id, s);
        for (const [id, c] of this.calls) this.sendCall(id, c);
        for (const [id, r] of this.rooms) this.sendJoin(id, r);
        break;
      }
      case "sync":
        this.applyFrame(m);
        break;
      case "presence":
        this.applyPresence(m);
        break;
      case "err":
        if (m.code === "auth") {
          this.error = { code: m.code, message: m.message };
          this.stop("error", this.error, this.error);
        } else {
          this.report({ error: m });
        }
        break;
    }
  }

  sendSub(id, s) {
    const msg = { t: "sub", id, q: s.name, args: s.args };
    // resume only queries whose store is current to this.seq
    if (s.ready && this.seq !== null) msg.since = this.seq;
    if (this.send(msg)) return;
    // ends as a refusal by the server would end it: in a later turn, with the data cleared
    queueMicrotask(() => {
      if (this.subs.get(id) !== s) return;
      this.subs.delete(id);
      Object.assign(s, { levels: null, shape: null, data: null, ready: false, ended: true, error: this.tooLarge() });
      s.notify();
    });
  }

  applyFrame(f) {
    const touched = new Set();
    for (const e of f.subs || []) {
      const s = this.subs.get(e.id);
      if (!s) continue;
      touched.add(s);
      if (e.error) {
        // refused or revoked: the query ends and its data is cleared
        s.levels = null;
        s.shape = null;
        s.data = null;
        s.error = e.error;
        s.ready = false;
        s.ended = true;
        this.subs.delete(e.id);
        continue;
      }
      // entries this frame removes: a row that comes back keeps its object
      let gone = null;
      if (e.reset) {
        if (JSON.stringify(s.shape) === JSON.stringify(e.shape)) gone = s.levels;
        s.shape = e.shape;
        s.levels = e.shape.map(() => new Map());
      }
      if (!s.levels) continue;
      gone ??= s.levels.map(() => new Map());
      for (const c of e.ch) applyChange(s.levels, gone, c);
      s.ready = true;
      s.error = null;
    }
    this.seq = f.seq;
    for (const s of touched) {
      try {
        s.notify();
      } catch (e) {
        // the app's error, reported as uncaught; the rest of the frame still counts
        queueMicrotask(() => { throw e; });
      }
    }
    for (const a of f.acks || []) {
      const c = this.calls.get(a.id);
      if (!c) continue;
      this.calls.delete(a.id);
      if (a.error) {
        c.reject(callError(a.error));
      } else {
        c.resolve(a.result);
      }
    }
  }

  // subscribe starts a named query; onChange({data, error, ready}) runs after
  // every frame that touched it. data is frozen: copy an array before sorting
  // it. Returns the unsubscribe function.
  subscribe(name, args, onChange) {
    const id = "s" + this.nextSub++;
    const s = {
      name, args: args || {}, levels: null, shape: null, data: null, ready: false, error: null, ended: false,
      notify: () => {
        if (s.levels) s.data = build(s.shape, s.levels, s.data);
        onChange({ data: s.data, error: s.error, ready: s.ready });
      },
    };
    this.subs.set(id, s);
    this.sendSub(id, s);
    return () => {
      if (this.subs.get(id) === s) {
        this.subs.delete(id);
        this.send({ t: "unsub", id });
      }
    };
  }

  // call runs a method. The promise resolves after the frame carrying the
  // acknowledgement (and the call's effects) has been applied. Unacknowledged
  // calls are resent with the same id after a reconnect; the server runs each id once.
  // It rejects with the method's error, or when the client stops (code "closed"
  // or "auth") before the answer: whether the method ran is then unknown. A call
  // that is too large for one message is not sent and rejects with "too_large".
  call(name, args) {
    if (this.stopped) return Promise.reject(callError(this.stopped));
    const id = uuid();
    return new Promise((resolve, reject) => {
      const c = { name, args: args || {}, resolve, reject };
      this.calls.set(id, c);
      this.sendCall(id, c);
    });
  }

  sendCall(id, c) {
    if (this.send({ t: "call", id, m: c.name, args: c.args })) return;
    this.calls.delete(id);
    c.reject(callError(this.tooLarge()));
  }

  // presence joins a room and shows who else is in it. onChange(members, err)
  // runs after every message from the server; members is a Map: member id ->
  // {user, info, state, self}. The server does not echo the own state, so set()
  // updates the own entry directly (without calling onChange). After a reconnect
  // the room is joined again with the last state. An error ends the room.
  presence(name, args, initialState, onChange) {
    const id = "p" + this.nextRoom++;
    const live = () => this.rooms.get(id) === room;
    const room = {
      name, args: args || {}, state: initialState ?? null, members: new Map(), self: null,
      notify: (err) => onChange && onChange(room.members, err),
      set: (state) => {
        if (!live()) return;
        room.state = state ?? null;
        const me = room.members.get(room.self);
        if (me) me.state = room.state;
        if (!this.send({ t: "pset", id, state: room.state })) this.refuseRoom(id, room);
      },
      leave: () => {
        if (!live()) return;
        this.rooms.delete(id);
        this.send({ t: "pleave", id });
      },
    };
    this.rooms.set(id, room);
    this.sendJoin(id, room);
    return room;
  }

  sendJoin(id, r) {
    if (!this.send({ t: "pjoin", id, p: r.name, args: r.args, state: r.state })) this.refuseRoom(id, r);
  }

  // refuseRoom ends a room whose message is too large, as the server's error would.
  refuseRoom(id, r) {
    queueMicrotask(() => {
      if (this.rooms.get(id) === r) this.applyPresence({ id, err: this.tooLarge() });
    });
  }

  applyPresence(m) {
    const r = this.rooms.get(m.id);
    if (!r) return;
    if (m.err) {
      this.rooms.delete(m.id);
      r.members = new Map();
      r.self = null;
    }
    if (m.full) {
      r.self = m.self;
      r.members = new Map();
      for (const [id, user, info, state] of m.full) {
        const self = id === m.self;
        // the own state may have been set again since the join was sent
        r.members.set(id, { user, info, state: self ? r.state : state, self });
      }
    }
    for (const c of m.ch || []) {
      if (c[0] === "j") r.members.set(c[1], { user: c[2], info: c[3], state: c[4], self: false });
      else if (c[0] === "s") {
        const member = r.members.get(c[1]);
        if (member) member.state = c[2];
      }
      else if (c[0] === "l") r.members.delete(c[1]);
    }
    r.notify(m.err);
  }

  close() {
    this.stop("closed", { code: "closed", message: "the client is closed" });
  }

  // stop ends the connection for good and settles what still waits for an answer.
  stop(status, error, info) {
    this.closed = true;
    this.ready = false;
    this.stopped = error;
    clearTimeout(this.timer);
    clearTimeout(this.stable);
    if (this.ws) this.ws.close();
    const calls = [...this.calls.values()];
    this.calls.clear();
    for (const c of calls) c.reject(callError(error));
    this.setStatus(status, info);
  }
}

function callError({ code, message }) {
  return Object.assign(new Error(message), { code });
}

// The limit counts bytes of UTF-8: at least one for every UTF-16 unit of the text, at most three.
function tooLarge(text, max) {
  return text.length > max || (text.length * 3 > max && new TextEncoder().encode(text).length > max);
}

// An entry is {parent, row, from, out}: row holds the fields as the server sent
// them, out the object given to subscribers, built when row was from.
function applyChange(levels, gone, c) {
  const store = levels[c[1]];
  const id = c[2];
  switch (c[0]) {
    case "a": {
      const e = store.get(id) || gone[c[1]].get(id);
      store.set(id, { ...e, parent: c[3], row: keepRow(e, { id, ...c[4] }) });
      break;
    }
    case "c": {
      const e = store.get(id);
      if (e) e.row = keepRow(e, { id, ...c[3] });
      break;
    }
    case "d":
      if (store.has(id)) gone[c[1]].set(id, store.get(id));
      store.delete(id);
      break;
  }
}

// keepRow returns the entry's present row if the new one has the same values.
function keepRow(e, row) {
  if (!e) return row;
  const keys = Object.keys(row);
  const same = keys.length === Object.keys(e.row).length &&
    keys.every((k) => row[k] === e.row[k] || JSON.stringify(row[k]) === JSON.stringify(e.row[k]));
  return same ? e.row : row;
}

// build makes the nested result from the per-level stores. It keeps every object
// and array of the previous result (the entries' out, and prev) that still holds.
function build(shape, levels, prev) {
  const children = shape.map(() => []);
  shape.forEach((l, i) => {
    if (i > 0) children[l.parent].push(i);
  });
  const sorted = (i, entries) => {
    const cmp = comparator(shape[i]);
    return entries.sort((a, b) => cmp(a.row, b.row));
  };
  // Many levels: group entries by parent, sorted
  const groups = shape.map((l, i) => {
    if (l.kind !== "many") return null;
    const g = new Map();
    for (const e of levels[i].values()) {
      if (!g.has(e.parent)) g.set(e.parent, []);
      g.get(e.parent).push(e);
    }
    for (const entries of g.values()) sorted(i, entries);
    return g;
  });
  const node = (i, e) => {
    let same = e.from === e.row;
    const nested = {};
    for (const ci of children[i]) {
      const { kind, name, via } = shape[ci];
      const before = e.out?.[name];
      if (kind === "many") {
        nested[name] = list(ci, groups[ci].get(e.row.id) || [], before);
      } else {
        const t = levels[ci].get(e.row[via]);
        nested[name] = t ? node(ci, t) : null;
      }
      if (nested[name] !== before) same = false;
    }
    if (!same) {
      e.out = Object.freeze({ ...e.row, ...nested });
      e.from = e.row;
    }
    return e.out;
  };
  const list = (i, entries, before) => {
    const rows = entries.map((e) => node(i, e));
    const same = before?.length === rows.length && rows.every((r, k) => r === before[k]);
    return same ? before : Object.freeze(rows);
  };
  return list(0, sorted(0, [...levels[0].values()]), prev);
}

// Ordering matches the server: (order field, id), both in the level's
// direction; null < numbers (booleans as 0/1) < text; text by code point.
export function comparator(l) {
  const dir = l.desc ? -1 : 1;
  return (a, b) => {
    let c = l.order ? cmpValue(a[l.order], b[l.order]) : 0;
    if (c === 0) c = cmpText(a.id, b.id);
    return c * dir;
  };
}

function cls(v) {
  if (v === null || v === undefined) return 0;
  if (typeof v === "number" || typeof v === "boolean") return 1;
  return 2;
}

function cmpValue(a, b) {
  const ca = cls(a), cb = cls(b);
  if (ca !== cb) return ca - cb;
  if (ca === 1) return Number(a) - Number(b) < 0 ? -1 : Number(a) > Number(b) ? 1 : 0;
  if (ca === 2) return cmpText(String(a), String(b));
  return 0;
}

// cmpText compares by Unicode code point, which equals SQLite's byte order on UTF-8.
function cmpText(a, b) {
  if (a === b) return 0;
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) {
    const x = a.codePointAt(i), y = b.codePointAt(i);
    if (x !== y) return x < y ? -1 : 1;
    if (x > 0xffff) i++;
  }
  return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
}

function uuid() {
  if (globalThis.crypto && globalThis.crypto.randomUUID) return globalThis.crypto.randomUUID();
  let s = "";
  for (let i = 0; i < 32; i++) s += Math.floor(Math.random() * 16).toString(16);
  return `${s.slice(0, 8)}-${s.slice(8, 12)}-4${s.slice(13, 16)}-a${s.slice(17, 20)}-${s.slice(20)}`;
}
