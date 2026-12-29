// React hooks for pbsync (React 18 and 19): ES module, no build step, no JSX.
//
//   export const { useQuery, useMethod, usePresence, useStatus } = createHooks()
//
//   <PbsyncProvider client={client}>   an existing client
//   <AuthProvider auth={auth}>         a client that follows a login (see auth.js)

import {
  createContext, createElement, useCallback, useContext, useEffect, useLayoutEffect, useMemo, useRef, useState,
  useSyncExternalStore,
} from "react";
import { connect } from "./pbsync.js";

const ClientContext = createContext(undefined); // null: nobody is logged in
const AuthContext = createContext(undefined);

// PbsyncProvider makes a client available to the hooks below it. The app
// creates and closes the client.
export function PbsyncProvider({ client, children }) {
  return createElement(ClientContext.Provider, { value: client }, children);
}

const useBrowserLayoutEffect = typeof document === "undefined" ? useEffect : useLayoutEffect;

// AuthProvider connects while somebody is logged in: it creates the client,
// passes renewed tokens on, logs out on the client's auth error, and closes the
// client on logout. User and client always change in the same render.
export function AuthProvider({ auth, url, options, children }) {
  const [now, setNow] = useState(null); // {state, client}, once connected to auth
  const latest = useRef(options);
  useBrowserLayoutEffect(() => {
    latest.current = options;
  });
  useBrowserLayoutEffect(() => {
    let session = null, client = null, detach = null;
    const end = () => {
      detach?.();
      client?.close();
      detach = client = null;
    };
    const update = () => {
      const { state } = auth;
      if (state.session !== session) {
        session = state.session;
        end();
        if (state.user) {
          client = connect({ ...latest.current, url: url || socketURL(auth.url), token: state.token });
          detach = auth.attach(client);
        }
      }
      setNow({ state, client });
    };
    const stop = auth.subscribe(update);
    update();
    return () => {
      stop();
      end();
    };
  }, [auth, url]);

  const state = now ? now.state : auth.state;
  const value = useMemo(() => {
    const { user, error, pending } = state;
    return {
      user, error, pending,
      login: (identity, password) => auth.login(identity, password),
      logout: () => auth.logout(),
    };
  }, [auth, state]);
  // The first render of a stored login has no client yet. The effect above adds
  // it before the browser paints.
  if (!now && state.user) return null;
  return createElement(AuthContext.Provider, { value },
    createElement(ClientContext.Provider, { value: now ? now.client : null }, children));
}

function socketURL(base) {
  return (base || globalThis.location.origin).replace(/^http/, "ws") + "/sync";
}

export function useAuth() {
  const value = useContext(AuthContext);
  if (!value) throw new Error("pbsync: useAuth needs an <AuthProvider> above it");
  return value;
}

function useClient() {
  const client = useContext(ClientContext);
  if (client === undefined) throw new Error("pbsync: the hooks need a <PbsyncProvider> or an <AuthProvider> above them");
  return client;
}

// createHooks returns the hooks; its type parameter is the generated Schema.
// grace: how long a query stays subscribed after its last component unmounted.
export function createHooks({ grace = 1000 } = {}) {
  // useQuery subscribes to a named query: {data, ready, error}. args null: skip.
  function useQuery(name, args) {
    const queries = storeOf(useClient())?.queries;
    const key = args === null ? null : keyOf(name, args);
    const active = queries && key !== null;
    const subscribe = useCallback((fn) => (active ? queries.subscribe(key, fn, grace) : noop), [queries, key, active]);
    return useSyncExternalStore(subscribe, () => (active ? queries.get(key) : LOADING), () => LOADING);
  }

  // useMethod returns send(...args), a promise of the result, with
  // send.pending, send.error, send.reset() and send.run. send is a new function
  // whenever pending or error change; send.run is the same call with a stable
  // identity, for effects (an effect that depends on send would run again
  // because of its own call).
  function useMethod(name) {
    const client = useClient();
    const own = useRef(null);
    own.current ??= { calls: 0, error: null, mounted: true };
    const [state, setState] = useState(READY);
    const publish = useCallback(() => {
      const { calls, error, mounted } = own.current;
      if (mounted) setState((s) => (s.pending === calls > 0 && s.error === error ? s : { pending: calls > 0, error }));
    }, []);
    useEffect(() => {
      own.current.mounted = true;
      publish();
      return () => {
        own.current.mounted = false;
      };
    }, [publish]);
    const run = useCallback((args) => {
      const o = own.current;
      o.calls++;
      o.error = null;
      publish();
      const settle = (error) => {
        o.calls--;
        if (error) o.error = error;
        publish();
      };
      const p = (client ? client.call(name, args) : Promise.reject(loggedOut())).then(
        (result) => (settle(), result),
        (error) => {
          settle(error);
          throw error;
        },
      );
      p.catch(noop); // send.error reports it too: no "unhandled rejection" for ignoring p
      return p;
    }, [client, name, publish]);
    const reset = useCallback(() => {
      own.current.error = null;
      publish();
    }, [publish]);
    return useMemo(() => Object.assign((args) => run(args), { ...state, run, reset }), [state, run, reset]);
  }

  // usePresence joins a room while mounted: {members, ready, error, set}.
  // args null: skip. initial is the own state on joining, until the first set().
  function usePresence(name, args, initial) {
    const client = useClient();
    const key = args === null || !client ? null : keyOf(name, args);
    const room = useMemo(() => (key === null ? NOROOM : joinRoom(client, key, initial)), [client, key]);
    const state = useSyncExternalStore(room.subscribe, room.get, () => JOINING);
    return useMemo(() => ({ ...state, set: room.set }), [state, room]);
  }

  // useStatus: {status, user, error, buildChanged} of the connection.
  function useStatus() {
    const status = storeOf(useClient())?.status || NOSTATUS;
    return useSyncExternalStore(status.subscribe, status.get, () => CLOSED);
  }

  return { useQuery, useMethod, usePresence, useStatus, useClient };
}

const noop = () => {};
const READY = Object.freeze({ pending: false, error: null });
const LOADING = Object.freeze({ data: null, ready: false, error: null });
const JOINING = Object.freeze({ members: Object.freeze([]), ready: false, error: null });
const CLOSED = Object.freeze({ status: "closed", user: null, error: null, buildChanged: false });
const NOROOM = { subscribe: () => noop, get: () => JOINING, set: noop };
const NOSTATUS = { subscribe: () => noop, get: () => CLOSED };
const loggedOut = () => Object.assign(new Error("not logged in"), { code: "closed" });

// keyOf is the same for equal args, whatever the order of their fields.
function keyOf(name, args) {
  return JSON.stringify([name, args || {}], (_, v) =>
    v && typeof v === "object" && !Array.isArray(v) ? Object.fromEntries(Object.entries(v).sort(([a], [b]) => (a < b ? -1 : 1))) : v);
}

// One store per client, shared by every component that uses the client.
const stores = new WeakMap();
function storeOf(client) {
  if (!client) return null;
  let s = stores.get(client);
  if (!s) stores.set(client, (s = { queries: new Queries(client), status: statusOf(client) }));
  return s;
}

// Queries shares one subscription per query and args between components.
class Queries {
  constructor(client) {
    this.client = client;
    this.entries = new Map(); // key -> {state, listeners, stop, timer}
  }

  get(key) {
    return this.entries.get(key)?.state || LOADING;
  }

  subscribe(key, fn, grace) {
    let e = this.entries.get(key);
    if (!e) {
      e = { state: LOADING, listeners: new Set(), stop: null, timer: null };
      this.entries.set(key, e);
      const [name, args] = JSON.parse(key);
      e.stop = this.client.subscribe(name, args, (s) => this.update(key, e, s));
    }
    clearTimeout(e.timer);
    const listener = () => fn();
    e.listeners.add(listener);
    return () => {
      e.listeners.delete(listener);
      if (e.listeners.size) return;
      // a query that ended with an error is not kept: the next mount asks again
      if (e.state.error) return this.drop(key, e);
      e.timer = setTimeout(() => this.drop(key, e), grace);
      e.timer.unref?.();
    };
  }

  update(key, e, { data, ready, error }) {
    if (data === e.state.data && ready === e.state.ready && error === e.state.error) return;
    e.state = Object.freeze({ data, ready, error });
    if (error && !e.listeners.size) return this.drop(key, e);
    for (const fn of [...e.listeners]) fn();
  }

  drop(key, e) {
    clearTimeout(e.timer);
    if (this.entries.get(key) === e) this.entries.delete(key);
    e.stop();
  }
}

function statusOf(client) {
  const listeners = new Set();
  let buildChanged = false;
  const read = () => Object.freeze({ status: client.status, user: client.user, error: client.error, buildChanged });
  let state = read();
  client.watchStatus((_, info) => {
    buildChanged ||= !!info.buildChanged;
    state = read();
    for (const fn of [...listeners]) fn();
  });
  return {
    get: () => state,
    subscribe(fn) {
      listeners.add(fn);
      return () => listeners.delete(fn);
    },
  };
}

// joinRoom is one component's membership: joined by subscribe, left by its end.
function joinRoom(client, key, own) {
  const [name, args] = JSON.parse(key);
  let room = null;
  let state = JOINING;
  let changed = noop;
  const refresh = (error = null) => {
    const before = new Map(state.members.map((m) => [m.id, m]));
    const members = [...room.members].map(([id, m]) => {
      const b = before.get(id);
      return b && b.user === m.user && b.info === m.info && b.state === m.state ? b : Object.freeze({ id, ...m });
    });
    state = Object.freeze({ members: Object.freeze(members), ready: room.self !== null, error });
    changed();
  };
  return {
    get: () => state,
    subscribe(fn) {
      changed = fn;
      const joined = client.presence(name, args, own, (_, error) => room === joined && refresh(error));
      room = joined;
      return () => {
        changed = noop;
        room = null;
        state = JOINING;
        joined.leave();
      };
    },
    set(next) {
      if (JSON.stringify(next) === JSON.stringify(own)) return;
      own = next;
      if (!room || state.error) return; // used when joining
      room.set(next);
      if (state.ready) refresh();
    },
  };
}
