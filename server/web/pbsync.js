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
// One children as an object or null.

export function connect(opts) {
  return new Client(opts);
}

const BACKOFF_MIN = 250;
const BACKOFF_MAX = 10000;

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
    this.nextSub = 1;
    this.nextRoom = 1;
    this.attempt = 0;
    this.closed = false;
    this.ws = null;
    this.open();
  }

  setStatus(status, info = {}) {
    this.status = status;
    this.onStatus(status, info);
  }

  open() {
    if (this.closed) return;
    const ws = new this.WS(this.url);
    this.ws = ws;
    this.ready = false;
    ws.onopen = () => this.sendAuth();
    ws.onmessage = (ev) => this.receive(JSON.parse(ev.data));
    ws.onclose = () => {
      if (this.ws !== ws) return;
      this.ws = null;
      this.ready = false;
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

  send(msg) {
    if (this.ready) this.ws.send(JSON.stringify(msg));
  }

  receive(m) {
    switch (m.t) {
      case "hello": {
        const buildChanged = this.build !== null && this.build !== m.build;
        this.user = m.user;
        this.build = m.build;
        this.ready = true;
        this.attempt = 0;
        if (this.token !== this.sentToken) this.sendAuth(); // setToken while connecting
        this.setStatus("open", { user: m.user, build: m.build, buildChanged });
        for (const [id, s] of this.subs) this.sendSub(id, s);
        for (const [id, c] of this.calls) this.send({ t: "call", id, m: c.name, args: c.args });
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
          this.closed = true;
          this.setStatus("error", { code: m.code, message: m.message });
          this.ws && this.ws.close();
        } else {
          this.onStatus(this.status, { error: m });
        }
        break;
    }
  }

  sendSub(id, s) {
    const msg = { t: "sub", id, q: s.name, args: s.args };
    // resume only queries whose store is current to this.seq
    if (s.ready && this.seq !== null) msg.since = this.seq;
    this.send(msg);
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
        s.error = e.error;
        s.ready = false;
        s.ended = true;
        this.subs.delete(e.id);
        continue;
      }
      if (e.reset) {
        s.shape = e.shape;
        s.levels = e.shape.map(() => new Map());
      }
      if (!s.levels) continue;
      for (const c of e.ch) applyChange(s.levels, c);
      s.ready = true;
      s.error = null;
    }
    this.seq = f.seq;
    for (const s of touched) s.notify();
    for (const a of f.acks || []) {
      const c = this.calls.get(a.id);
      if (!c) continue;
      this.calls.delete(a.id);
      if (a.error) {
        const err = new Error(a.error.message);
        err.code = a.error.code;
        c.reject(err);
      } else {
        c.resolve(a.result);
      }
    }
  }

  // subscribe starts a named query; onChange({data, error, ready}) runs after
  // every frame that touched it. Returns the unsubscribe function.
  subscribe(name, args, onChange) {
    const id = "s" + this.nextSub++;
    const s = {
      name, args: args || {}, levels: null, shape: null, ready: false, error: null, ended: false,
      notify: () => onChange({ data: s.levels ? build(s.shape, s.levels) : null, error: s.error, ready: s.ready }),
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
  call(name, args) {
    const id = uuid();
    return new Promise((resolve, reject) => {
      this.calls.set(id, { name, args: args || {}, resolve, reject });
      this.send({ t: "call", id, m: name, args: args || {} });
    });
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
        this.send({ t: "pset", id, state: room.state });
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
    this.send({ t: "pjoin", id, p: r.name, args: r.args, state: r.state });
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
    this.closed = true;
    clearTimeout(this.timer);
    if (this.ws) this.ws.close();
    this.setStatus("closed");
  }
}

function applyChange(levels, c) {
  const store = levels[c[1]];
  switch (c[0]) {
    case "a":
      store.set(c[2], { parent: c[3], row: { id: c[2], ...c[4] } });
      break;
    case "c": {
      const e = store.get(c[2]);
      if (e) e.row = { id: c[2], ...c[3] };
      break;
    }
    case "d":
      store.delete(c[2]);
      break;
  }
}

// build rebuilds the nested result from the per-level stores.
export function build(shape, levels) {
  const children = shape.map(() => []);
  shape.forEach((l, i) => {
    if (i > 0) children[l.parent].push(i);
  });
  // Many levels: group rows by parent, sorted
  const groups = shape.map((l, i) => {
    if (l.kind !== "many") return null;
    const g = new Map();
    for (const e of levels[i].values()) {
      if (!g.has(e.parent)) g.set(e.parent, []);
      g.get(e.parent).push(e.row);
    }
    for (const rows of g.values()) rows.sort(comparator(l));
    return g;
  });
  const node = (i, r) => {
    const out = { ...r };
    for (const ci of children[i]) {
      const c = shape[ci];
      if (c.kind === "many") {
        out[c.name] = (groups[ci].get(r.id) || []).map((x) => node(ci, x));
      } else {
        const t = levels[ci].get(r[c.via]);
        out[c.name] = t ? node(ci, t.row) : null;
      }
    }
    return out;
  };
  const roots = [...levels[0].values()].map((e) => e.row).sort(comparator(shape[0]));
  return roots.map((r) => node(0, r));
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
