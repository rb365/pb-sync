// Types of react.js.
import type { ReactElement, ReactNode } from "react";
import type { Auth, AuthUser } from "./auth.js";
import type {
  AnySchema, ArgsParam, Client, ClientOptions, Member, MethodArgs, MethodName, MethodResult, PbsyncError, PresenceName,
  QueryArgs, QueryName, QueryRow, QueryState, Status,
} from "./pbsync.js";

export interface PbsyncProviderProps {
  /** Created and closed by the app. null: nobody is logged in. */
  client: Client<any> | null;
  children?: ReactNode;
}
export function PbsyncProvider(props: PbsyncProviderProps): ReactElement | null;

export interface AuthProviderProps {
  auth: Auth<any>;
  /** The socket's address; default: the address of `auth` with ws(s):// and /sync. */
  url?: string;
  /** Further options for the client; read whenever it connects. */
  options?: Omit<ClientOptions, "url" | "token">;
  children?: ReactNode;
}
/** Connects while somebody is logged in, and provides the client and `useAuth`. */
export function AuthProvider(props: AuthProviderProps): ReactElement | null;

export interface UseAuth<User = AuthUser> {
  user: User | null;
  /** Why the last login failed, or why the user was logged out. */
  error: PbsyncError | null;
  /** A login is waiting for the server's answer. */
  pending: boolean;
  login(identity: string, password: string): Promise<User>;
  logout(): void;
}
export function useAuth<User = AuthUser>(): UseAuth<User>;

/** A new function whenever `pending` or `error` change. */
export interface Send<Args, Result> {
  /** Resolves when the call's effects are in the data. `error` has a failure too, so the promise may be ignored. */
  (...args: ArgsParam<Args>): Promise<Result>;
  /** The same call as a function that stays the same: for effects and their dependencies. */
  readonly run: (...args: ArgsParam<Args>) => Promise<Result>;
  /** At least one call of this hook has no answer yet. */
  readonly pending: boolean;
  /** The last failure, until the next call or `reset()`. */
  readonly error: PbsyncError | null;
  readonly reset: () => void;
}

export interface PresentMember<Info, State> extends Readonly<Member<Info, State>> {
  /** The member id: one per joined component, so a user can appear more than once. */
  readonly id: string;
}

export interface PresenceState<Info, State> {
  /** Everyone in the room including oneself (`self`). */
  members: ReadonlyArray<PresentMember<Info, State>>;
  /** The room has been joined. */
  ready: boolean;
  /** The join was refused or has ended. */
  error: PbsyncError | null;
  /** Replaces the own state. Setting an equal state sends nothing. */
  set: (state: State) => void;
}

export interface StatusState {
  /** "closed" also when nobody is logged in. */
  status: Status;
  /** The user's id, once connected. */
  user: string | null;
  /** The auth error that stopped the client. */
  error: PbsyncError | null;
  /** The server was rebuilt since the page connected: a reason to reload. */
  buildChanged: boolean;
}

export interface Hooks<S extends AnySchema> {
  /** args null: no subscription. Args are compared by value. */
  useQuery<Q extends QueryName<S>>(
    name: Q,
    ...args: {} extends QueryArgs<S, Q> ? [args?: QueryArgs<S, Q> | null] : [args: QueryArgs<S, Q> | null]
  ): QueryState<QueryRow<S, Q>>;

  useMethod<M extends MethodName<S>>(name: M): Send<MethodArgs<S, M>, MethodResult<S, M>>;

  /** args null: no room. `initial` is the own state on joining. */
  usePresence<P extends PresenceName<S>>(
    name: P,
    args: S["presence"][P]["args"] | null,
    initial: S["presence"][P]["state"],
  ): PresenceState<S["presence"][P]["info"], S["presence"][P]["state"]>;

  useStatus(): StatusState;

  /** The client itself; null when nobody is logged in. */
  useClient(): Client<S> | null;
}

export interface HooksOptions {
  /** How long a query stays subscribed after its last component unmounted, in ms. Default 1000. */
  grace?: number;
}

export function createHooks<S extends AnySchema = AnySchema>(options?: HooksOptions): Hooks<S>;
