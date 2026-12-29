// Accounts as in PocketBase: bcrypt passwords and HS256 tokens signed with the
// user's tokenKey + a secret, so that a new tokenKey ends all of a user's sessions.
import { createHmac, timingSafeEqual } from "node:crypto";
import { chmodSync, existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { collectionId, ident, type Collection } from "./collections";
import { newTokenKey } from "./context";
import type { Db } from "./db";
import { AppError } from "./errors";

/** What a connection's token proved. */
export interface Login {
  coll: string;
  user: string;
  key: string;
  /** ms; 0: the token does not expire. */
  exp: number;
  /** The loop's position before the user's record was read. */
  pos: number;
}

export const TOKEN_LIFE = 5 * 24 * 3600; // seconds, as PocketBase's default
export const BAD_TOKEN = "invalid or expired token";
export const EXPIRED = "the token has expired";
export const REVOKED = "the token is no longer valid";

/** The secret all tokens are signed with; made at the first start. */
export function loadSecret(dir: string): string {
  const file = join(dir, "token_secret");
  if (!existsSync(file)) {
    writeFileSync(file, newTokenKey(), { mode: 0o600, flag: "wx" });
    chmodSync(file, 0o600);
  }
  const secret = readFileSync(file, "utf8").trim();
  if (secret.length < 32) throw new Error(file + " does not hold a secret");
  return secret;
}

const b64 = (o: unknown) => Buffer.from(JSON.stringify(o)).toString("base64url");
const HEADER = b64({ alg: "HS256", typ: "JWT" });

interface Claims { id: string; collectionId: string; type: string; refreshable?: boolean; exp?: number }

export class Accounts {
  private byId: Map<string, Collection>;

  constructor(private db: Db, collections: readonly Collection<any>[], private secret: string) {
    this.byId = new Map(collections.filter((c) => c.auth).map((c) => [collectionId(c), c]));
  }

  private sign(body: string, tokenKey: string): Buffer {
    return createHmac("sha256", tokenKey + this.secret).update(body).digest();
  }

  /** life: seconds; 0: does not expire. */
  token(table: Collection<any>, user: string, tokenKey: string, life = TOKEN_LIFE): string {
    const claims: Claims = { collectionId: collectionId(table), id: user, refreshable: true, type: "auth" };
    if (life) claims.exp = Math.floor(Date.now() / 1000) + life;
    const body = HEADER + "." + b64(claims);
    return body + "." + this.sign(body, tokenKey).toString("base64url");
  }

  /** Checks a token; throws an auth error. */
  login(token: unknown, pos: number): Login {
    const bad = new AppError("auth", BAD_TOKEN);
    if (typeof token !== "string") throw bad;
    const parts = token.split(".");
    if (parts.length !== 3) throw bad;
    let head: { alg?: string }, claims: Claims;
    try {
      head = JSON.parse(Buffer.from(parts[0]!, "base64url").toString());
      claims = JSON.parse(Buffer.from(parts[1]!, "base64url").toString());
    } catch {
      throw bad;
    }
    const table = this.byId.get(claims?.collectionId);
    if (head?.alg !== "HS256" || claims?.type !== "auth" || typeof claims.id !== "string" || !table) throw bad;
    if (claims.exp !== undefined && !(typeof claims.exp === "number" && claims.exp * 1000 > Date.now())) throw bad;
    const key = this.tokenKey(table.name, claims.id);
    if (!key) throw bad;
    const want = this.sign(parts[0] + "." + parts[1], key), got = Buffer.from(parts[2]!, "base64url");
    if (got.length !== want.length || !timingSafeEqual(got, want)) throw bad;
    return { coll: table.name, user: claims.id, key, exp: (claims.exp ?? 0) * 1000, pos };
  }

  tokenKey(table: string, user: string): string | undefined {
    return this.db.rows(`SELECT tokenKey FROM ${ident(table)} WHERE id = ?`, user)[0]?.[0] as string | undefined;
  }

  private async withPassword(table: Collection<any>, body: any) {
    const { identity, password } = body ?? {};
    if (typeof identity !== "string" || typeof password !== "string" || !identity || !password) return null;
    const row = this.db.get(`SELECT id, password, tokenKey FROM ${ident(table.name)} WHERE email = ? LIMIT 1`, identity) as
      { id: string; password: string; tokenKey: string } | null;
    // Without such a user a password is checked all the same: the time must not tell which emails exist.
    const hash = row?.password || this.db.get(`SELECT password FROM ${ident(table.name)} LIMIT 1`)?.password as string | undefined;
    const ok = hash ? await Bun.password.verify(password, hash).catch(() => false) : false; // runs on Bun's thread pool
    return row && row.password && ok ? row : null;
  }

  private answer(table: Collection<any>, id: string, tokenKey: string) {
    const fields = table.visible;
    const v = this.db.rows(`SELECT ${fields.map(ident).join()} FROM ${ident(table.name)} WHERE id = ?`, id)[0];
    if (!v) return refused(400, "Failed to authenticate.");
    const record: Record<string, unknown> = { collectionId: collectionId(table), collectionName: table.name };
    const decode = (table.constructor as typeof Collection).decode;
    fields.forEach((f, i) => (record[f] = decode(table.render.get(f)!, v[i])));
    return Response.json({ record, token: this.token(table, id, tokenKey) });
  }

  /** POST /api/collections/<name>/auth-with-password and /auth-refresh. */
  async handle(req: Request, collection: string, action: string): Promise<Response> {
    const table = this.byId.get(collectionId({ name: collection }));
    if (!table) return refused(404, "Missing or invalid auth collection context.");
    if (action === "auth-with-password") {
      const user = await this.withPassword(table, await req.json().catch(() => null));
      return user ? this.answer(table, user.id, user.tokenKey) : refused(400, "Failed to authenticate.");
    }
    try {
      const l = this.login((req.headers.get("authorization") ?? "").replace(/^Bearer /i, ""), 0);
      if (l.coll === collection) return this.answer(table, l.user, l.key);
    } catch (e) {
      if (!(e instanceof AppError)) throw e;
    }
    return refused(401, "The request requires valid record authorization token.");
  }
}

export const refused = (status: number, message: string) => Response.json({ data: {}, message, status }, { status });
