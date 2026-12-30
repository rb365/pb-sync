// Types of pbsync.js. The type parameter S is the Schema interface that the
// server's generator writes; without it everything works, loosely typed.

/** What a generated `Schema` looks like. */
export interface AnySchema {
  queries: Record<string, { args: any; row: any }>;
  methods: Record<string, { args: any; result: any }>;
  presence: Record<string, { args: any; info: any; state: any }>;
}

export type QueryName<S extends AnySchema> = keyof S["queries"] & string;
export type MethodName<S extends AnySchema> = keyof S["methods"] & string;
export type PresenceName<S extends AnySchema> = keyof S["presence"] & string;

export type QueryArgs<S extends AnySchema, Q extends QueryName<S>> = S["queries"][Q]["args"];
/** One element of a query's data. */
export type QueryRow<S extends AnySchema, Q extends QueryName<S>> = S["queries"][Q]["row"];
export type MethodArgs<S extends AnySchema, M extends MethodName<S>> = S["methods"][M]["args"];
export type MethodResult<S extends AnySchema, M extends MethodName<S>> = S["methods"][M]["result"];

/** The argument list of a call: args may be left out when none are required. */
export type ArgsParam<A> = {} extends A ? [args?: A] : [args: A];

/** `code` is for programs ("forbidden", "bad_args", "auth", ...), `message` for people. */
export interface PbsyncError {
  code: string;
  message: string;
}

/** The state of a query. `if (error) ...; if (!ready) ...;` leaves `data: Row[]`. */
export type QueryState<Row> =
  | { data: null; ready: false; error: null }
  /** Frozen: copy the array (`[...data]`) before sorting it. */
  | { data: Row[]; ready: true; error: null }
  | { data: null; ready: false; error: PbsyncError };

export interface Member<Info = any, State = any> {
  /** The member's user id. */
  user: string;
  info: Info;
  state: State;
  /** This is the client's own membership. */
  self: boolean;
}

export interface Room<Info = any, State = any> {
  /** By member id. Changed in place. */
  readonly members: Map<string, Member<Info, State>>;
  /** The own member id; null until joined. */
  readonly self: string | null;
  /** Replaces the own state. Does not run onChange. */
  set(state: State): void;
  leave(): void;
}

/**
 * - `connecting`: before the first answer of the server
 * - `open`
 * - `reconnecting`: the connection was lost, a new attempt follows by itself
 * - `error`: the login was refused or has ended; the client has stopped
 * - `closed`: after `close()`
 */
export type Status = "connecting" | "open" | "reconnecting" | "error" | "closed";

export interface StatusInfo {
  /** open: the user's id */
  user?: string;
  /** open: the server's build id */
  build?: string;
  /** open: the server is another build than before the reconnect */
  buildChanged?: boolean;
  /** reconnecting: milliseconds until the next attempt */
  delay?: number;
  /** error */
  code?: string;
  message?: string;
  /** A protocol error reported by the server; the status has not changed. */
  error?: PbsyncError;
}

export type StatusListener = (status: Status, info: StatusInfo) => void;

export interface ClientOptions {
  /** ws:// or wss:// address of the server's /sync */
  url: string;
  /** A PocketBase auth token. */
  token: string;
  onStatus?: StatusListener;
  /** Defaults to the global WebSocket. */
  WebSocket?: new (url: string) => any;
}

export class Client<S extends AnySchema = AnySchema> {
  constructor(options: ClientOptions);

  readonly status: Status;
  /** The user's id, once connected. */
  readonly user: string | null;
  /** The server's build id, once connected. */
  readonly build: string | null;
  /** The auth error that stopped the client. */
  readonly error: PbsyncError | null;

  /**
   * Starts a named query. `onChange` runs after every frame that touched it.
   * Returns the unsubscribe function.
   */
  subscribe<Q extends QueryName<S>>(
    name: Q,
    args: {} extends QueryArgs<S, Q> ? QueryArgs<S, Q> | null | undefined : QueryArgs<S, Q>,
    onChange: (state: QueryState<QueryRow<S, Q>>) => void,
  ): () => void;

  /**
   * Runs a method. When the promise resolves, the call's effects are already in
   * the data of all subscriptions. Rejects with an Error that has a `code`:
   * the method's, "closed" or "auth" when the client stops first, or "too_large"
   * for a call that is larger than one message may be (it is not sent).
   */
  call<M extends MethodName<S>>(name: M, ...args: ArgsParam<MethodArgs<S, M>>): Promise<MethodResult<S, M>>;

  /** Joins a room. `onChange` runs after every message from the server. */
  presence<P extends PresenceName<S>>(
    name: P,
    args: S["presence"][P]["args"],
    initialState?: S["presence"][P]["state"] | null,
    onChange?: (
      members: Map<string, Member<S["presence"][P]["info"], S["presence"][P]["state"]>>,
      error?: PbsyncError,
    ) => void,
  ): Room<S["presence"][P]["info"], S["presence"][P]["state"]>;

  /** Replaces the token with a newer one of the same user, on the open socket. */
  setToken(token: string): void;

  /** Adds a function that is called like `onStatus`. Returns the function that removes it. */
  watchStatus(fn: StatusListener): () => void;

  /** Stops the client. Calls without an answer reject with code "closed". */
  close(): void;
}

export function connect<S extends AnySchema = AnySchema>(options: ClientOptions): Client<S>;
