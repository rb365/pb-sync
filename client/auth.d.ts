// Types of auth.js.
import type { Client, PbsyncError } from "./pbsync.js";

/** A PocketBase user record, as the login returns it. */
export interface AuthUser {
  id: string;
  [field: string]: any;
}

/** Where the login is kept. localStorage and sessionStorage fit. */
export interface AuthStorage {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
}

export interface AuthOptions {
  /** The server's address; "" (the default) is the page's own origin. */
  url?: string;
  /** The auth collection; default "users". Superusers cannot use the socket. */
  collection?: string;
  /** Default: localStorage in browsers, else nothing is kept. null: keep nothing. */
  storage?: AuthStorage | null;
  storageKey?: string;
  /** For tests. */
  fetch?: (url: string, init: { method: string; headers: Record<string, string>; body?: string }) => Promise<any>;
  /** For tests. */
  clock?: {
    now(): number;
    setTimeout(fn: () => void, ms: number): any;
    clearTimeout(timer: any): void;
  };
}

export type AuthState<User = AuthUser> = (
  | { readonly user: User; readonly token: string }
  | { readonly user: null; readonly token: null }
) & {
  /** Why the last login failed, or why the user was logged out. */
  readonly error: PbsyncError | null;
  /** A login is waiting for the server's answer. */
  readonly pending: boolean;
  /** Changes with every login and logout, not when the token is renewed. */
  readonly session: number;
  /** When the token will be renewed (milliseconds since 1970). */
  readonly renewAt: number;
};

export class Auth<User = AuthUser> {
  constructor(options?: AuthOptions);
  readonly url: string;
  /** Immutable; replaced on every change. */
  readonly state: AuthState<User>;

  /** Calls fn after every change of `state`. Returns the function that ends it. */
  subscribe(fn: (state: AuthState<User>) => void): () => void;

  /**
   * Logs in with a password. Rejects with an Error whose code is "refused",
   * "unavailable" or "cancelled" (another login or a logout came in between).
   */
  login(identity: string, password: string): Promise<User>;

  /** Forgets the login. `reason` becomes `state.error`. */
  logout(reason?: PbsyncError | null): void;

  /** Renews the token now. This happens by itself at half of the token's life. */
  refresh(): Promise<void>;

  /**
   * Passes renewed tokens to a client, and logs out when the client reports an
   * auth error. Returns the function that ends this.
   */
  attach(client: Client<any>): () => void;

  /** Stops the renewal; the login stays stored. */
  close(): void;
}

export function createAuth<User = AuthUser>(options?: AuthOptions): Auth<User>;
