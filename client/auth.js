// Login for pbsync: zero dependencies, ES module, browsers and Node 22+.
//
//   const auth = createAuth({ url: "https://host" })   // url "" = the page's own origin
//   await auth.login("user@example.com", password)
//   const client = connect({ url: "wss://host/sync", token: auth.state.token })
//   const detach = auth.attach(client)  // renewed tokens go to the client; its auth error logs out
//   auth.subscribe(() => render(auth.state))  // {user, token, error, pending, session}
//   auth.logout()
//
// The token is renewed at half of its life. The time of the renewal is stored with
// it, so that a user who comes back every day stays logged in.

export function createAuth(opts) {
  return new Auth(opts);
}

const RETRY_MIN = 2000;
const RETRY_MAX = 60000;
const TIMER_MAX = 2 ** 31 - 1; // setTimeout takes no more

const OUT = { user: null, token: null, renewAt: 0 };

export class Auth {
  constructor({ url = "", collection = "users", storage = browserStorage(), storageKey = "pbsync.auth", fetch, clock } = {}) {
    this.url = url.replace(/\/+$/, "");
    this.collection = collection;
    this.storage = storage;
    this.storageKey = storageKey;
    this.fetch = fetch || ((...a) => globalThis.fetch(...a));
    this.clock = clock || {
      now: () => Date.now(),
      setTimeout: (fn, ms) => setTimeout(fn, ms),
      clearTimeout: (t) => clearTimeout(t),
    };
    this.listeners = new Set();
    this.attempt = 0; // failed renewals in a row
    this.epoch = 0; // answers to requests of an earlier epoch are ignored
    this.state = Object.freeze({ ...OUT, ...this.load(), error: null, pending: false, session: 1 });
    this.schedule();
    // another tab logged in, logged out or renewed the token
    this.onStorage = (ev) => {
      if (ev.key !== null && ev.key !== this.storageKey) return;
      const saved = this.load();
      if (saved?.token === this.state.token || (!saved && !this.state.user)) return;
      this.epoch++;
      this.adopt(saved || OUT, { error: null, pending: false });
    };
    if (storage && storage === browserStorage()) globalThis.addEventListener?.("storage", this.onStorage);
  }

  // subscribe calls fn after every change of state. Returns the function that ends it.
  subscribe(fn) {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  // login resolves to the user's record. It rejects with a code: "refused" (wrong
  // identity or password), "unavailable" (no usable answer), "cancelled" (another
  // login or a logout came in between). state.error has the first two as well.
  login(identity, password) {
    const epoch = ++this.epoch;
    this.set({ error: null, pending: true });
    const p = this.request("auth-with-password", { identity, password }).then(
      (body) => {
        if (epoch !== this.epoch) throw fail("cancelled", "the login was cancelled");
        this.accept(body, { error: null, pending: false });
        return this.state.user;
      },
      (err) => {
        if (epoch !== this.epoch) throw fail("cancelled", "the login was cancelled");
        this.set({ error: plain(err), pending: false });
        this.schedule(); // who was logged in still is
        throw err;
      },
    );
    p.catch(() => {}); // state.error reports it too: no "unhandled rejection" for ignoring p
    return p;
  }

  // logout forgets the login. reason, a {code, message}, becomes state.error.
  // (PocketBase tokens are not kept on the server: nothing is sent.)
  logout(reason = null) {
    this.epoch++;
    this.adopt(OUT, { error: reason && plain(reason), pending: false });
    this.save();
  }

  // refresh renews the token now. A refusal logs the user out; when the server
  // cannot be reached, it is tried again. Resolves when there was an answer or none.
  async refresh() {
    const { token, pending } = this.state;
    if (!token || pending) return; // a login under way schedules the next one
    const epoch = ++this.epoch;
    this.clock.clearTimeout(this.timer);
    try {
      const body = await this.request("auth-refresh", undefined, token);
      if (epoch === this.epoch) this.accept(body, { error: null });
    } catch (err) {
      if (epoch !== this.epoch) return;
      if (err.code === "refused") return this.logout({ code: "auth", message: "the login has ended: " + err.message });
      this.schedule(Math.min(RETRY_MAX, RETRY_MIN * 2 ** this.attempt++));
    }
  }

  // attach ties a client to this login: it gets renewed tokens, and its auth
  // error logs the user out. Returns the function that unties it.
  attach(client) {
    const { session } = this.state;
    const ended = () => this.state.session === session && this.logout(client.error);
    if (client.error) ended();
    const stop = [
      this.subscribe(() => {
        const { token } = this.state;
        if (token && this.state.session === session && token !== client.token) client.setToken(token);
      }),
      client.watchStatus((status) => status === "error" && ended()),
    ];
    return () => stop.forEach((fn) => fn());
  }

  // close stops the renewal and listening to other tabs; the login stays stored.
  close() {
    this.epoch++;
    this.clock.clearTimeout(this.timer);
    this.listeners.clear();
    globalThis.removeEventListener?.("storage", this.onStorage);
  }

  // --- internal ---

  set(change) {
    this.state = Object.freeze({ ...this.state, ...change });
    for (const fn of [...this.listeners]) fn(this.state);
  }

  // accept takes the server's answer to a login or a renewal.
  accept({ token, record }, change) {
    const now = this.clock.now();
    const life = expiry(token) - now;
    // a fresh token that seems to have expired: the local clock is wrong
    this.adopt({ token, user: record, renewAt: now + (life > 0 ? life / 2 : RETRY_MAX) }, change);
    this.save();
  }

  // adopt makes a stored or new login the current one.
  adopt({ token, user, renewAt }, change) {
    const same = user && user.id === this.state.user?.id;
    this.attempt = 0;
    this.set({ token, user, renewAt, ...change, session: this.state.session + (same ? 0 : 1) });
    this.schedule();
  }

  schedule(delay = this.state.renewAt - this.clock.now()) {
    this.clock.clearTimeout(this.timer);
    if (!this.state.token || delay === Infinity) return;
    const wait = Math.min(TIMER_MAX, Math.max(0, delay));
    this.timer = this.clock.setTimeout(() => (wait < delay ? this.schedule() : this.refresh()), wait);
    this.timer?.unref?.(); // Node: do not keep the process running
  }

  async request(action, body, token) {
    let res, data;
    try {
      res = await this.fetch(`${this.url}/api/collections/${encodeURIComponent(this.collection)}/${action}`, {
        method: "POST",
        headers: { ...(body && { "content-type": "application/json" }), ...(token && { authorization: token }) },
        body: body && JSON.stringify(body),
      });
      data = await res.json().catch(() => null);
    } catch (e) {
      throw fail("unavailable", "the server cannot be reached");
    }
    if (res.ok && data?.token && data.record) return data;
    const refused = res.status >= 400 && res.status < 500 && res.status !== 408 && res.status !== 429;
    throw fail(refused ? "refused" : "unavailable", data?.message || `the server answered with status ${res.status}`);
  }

  load() {
    try {
      const saved = JSON.parse(this.storage.getItem(this.storageKey));
      if (saved?.token && saved.user?.id && expiry(saved.token) > this.clock.now()) {
        return { token: saved.token, user: saved.user, renewAt: Number(saved.renewAt) || 0 };
      }
    } catch {} // no storage, or not ours
    return null;
  }

  save() {
    const { token, user, renewAt } = this.state;
    try {
      if (token) this.storage.setItem(this.storageKey, JSON.stringify({ token, user, renewAt }));
      else this.storage.removeItem(this.storageKey);
    } catch {} // no storage, or full: the login lasts as long as the page
  }
}

function browserStorage() {
  try {
    return (typeof document === "object" && globalThis.localStorage) || null;
  } catch {
    return null; // access denied by the browser
  }
}

// expiry reads a token's exp in milliseconds; Infinity if it has none.
function expiry(token) {
  try {
    const payload = token.split(".")[1].replace(/-/g, "+").replace(/_/g, "/");
    return JSON.parse(atob(payload)).exp * 1000 || Infinity;
  } catch {
    return Infinity;
  }
}

const plain = ({ code, message }) => ({ code, message });
const fail = (code, message) => Object.assign(new Error(message), { code });
