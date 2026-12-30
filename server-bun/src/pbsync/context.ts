// What queries and methods get as their first argument.
import { Collection, dateString, ident, newId, type Fields, type RecordOf } from "./collections";
import type { Db } from "./db";
import { AppError } from "./errors";
import type { Row } from "./plan";

const roleSql = new Map<string, string>();

export function hasRole(db: Db, rolesTable: string | undefined, user: string, scope: string, roles: string[]): boolean {
  if (!rolesTable) throw new Error("hasRole: the app has no roles collection");
  if (user === "" || roles.length === 0) return false;
  const k = rolesTable + roles.length;
  let sql = roleSql.get(k);
  if (!sql) roleSql.set(k, (sql = `SELECT 1 FROM ${ident(rolesTable)} WHERE user = ? AND scope = ? AND role IN (${roles.map(() => "?").join()}) LIMIT 1`));
  return db.rows(sql, user, scope, ...roles).length > 0;
}

/** A value read with QueryCtx.field, and what it was: its JSON, or undefined without such a row. */
export interface Lookup { key: string; value: string | undefined }

export interface Tracker {
  /** Has the loop watch a field for changes from now on. */
  track(table: string, field: string): void;
}

/** For queries and presence functions. All reads come from one snapshot. */
export class QueryCtx {
  readonly lookups: Lookup[] = [];

  constructor(readonly user: string, private db: Db, private roles: string | undefined, private tables: Map<string, Collection>, private tracker: Tracker) {}

  /** Whether the user has one of the roles on the scope. When the user's roles change, the function runs again. */
  hasRole(scope: string, ...roles: string[]): boolean {
    return hasRole(this.db, this.roles, this.user, scope, roles);
  }

  /**
   * Reads one field of a record; undefined when there is no such record. The
   * function runs again when the value changes: use it for what decides about access.
   */
  field<F extends Fields, K extends keyof RecordOf<F> & string>(table: Collection<F>, id: string, field: K): RecordOf<F>[K] | undefined {
    const render = table.render.get(field);
    if (render === undefined || this.tables.get(table.name) !== (table as unknown)) throw new Error(`field: ${table.name}.${field} is not a visible field of the app`);
    this.tracker.track(table.name, field);
    const { value, json } = lookUp(this.db, table, id, field);
    this.lookups.push({ key: lookupKey(table.name, id, field), value: json });
    return value as RecordOf<F>[K] | undefined;
  }

  /** The first row of a query. NOT tracked: the function does not run again when the result changes. */
  queryRow<T = Row>(sql: string, ...args: (string | number | boolean | null)[]): T | null {
    return this.db.get(sql, ...args) as T | null;
  }
}

/** What QueryCtx.field reads, and its JSON; both undefined without such a row. */
export function lookUp(db: Db, table: Collection<any>, id: string, field: string): { value: unknown; json: string | undefined } {
  const row = db.rows(`SELECT ${ident(field)} FROM ${ident(table.name)} WHERE id = ?`, id)[0];
  if (!row) return { value: undefined, json: undefined };
  const value = Collection.decode(table.render.get(field)!, row[0]);
  return { value, json: JSON.stringify(value) };
}

export const lookupKey = (table: string, id: string, field: string) => `${table}|${field}|${id}`;

/** What may be given when a record is written: any field but none is required; autodate fields are filled in. */
type Input<F extends Fields> = Partial<RecordOf<F>>;
type Match<F extends Fields> = Partial<RecordOf<F>>;
type Plain = string | number | boolean | null;

/** For methods. Everything written through it commits or rolls back with the call. */
export class MethodCtx {
  private done = false;

  constructor(readonly user: string, readonly callId: string, private database: Db, private roles: string | undefined, private tables: Map<string, Collection>) {}

  /** A method that kept its context cannot write after its transaction. */
  close() {
    this.done = true;
  }
  private get db(): Db {
    if (this.done) throw new Error("the method has ended: its context cannot be used any more");
    return this.database;
  }

  hasRole(scope: string, ...roles: string[]): boolean {
    return hasRole(this.db, this.roles, this.user, scope, roles);
  }

  /** A record by its id, or null. */
  get<F extends Fields>(table: Collection<F>, id: string): RecordOf<F> | null {
    return this.select(table, " WHERE id = ?", [id])[0] ?? null;
  }
  /** The first record whose fields have these values, or null. */
  first<F extends Fields>(table: Collection<F>, match: Match<F>): RecordOf<F> | null {
    return this.find(table, match, " LIMIT 1")[0] ?? null;
  }
  all<F extends Fields>(table: Collection<F>, match: Match<F> = {}): RecordOf<F>[] {
    return this.find(table, match, "");
  }

  private find<F extends Fields>(table: Collection<F>, match: Match<F>, tail: string): RecordOf<F>[] {
    const keys = Object.keys(match);
    for (const k of keys) this.checkField(table, k);
    const where = keys.length ? " WHERE " + keys.map((k) => ident(k) + " = ?").join(" AND ") : "";
    return this.select(table, where + tail, keys.map((k) => (match as Record<string, Plain>)[k]!));
  }

  private select<F extends Fields>(table: Collection<F>, tail: string, args: Plain[]): RecordOf<F>[] {
    const fields = table.visible;
    const rows = this.db.rows(`SELECT ${fields.map(ident).join()} FROM ${ident(table.name)}${tail}`, ...args);
    return rows.map((v) => {
      const r: Row = {};
      for (let i = 0; i < fields.length; i++) r[fields[i]!] = Collection.decode(table.render.get(fields[i]!)!, v[i]);
      return r as RecordOf<F>;
    });
  }

  /** Creates a record, checked like PocketBase's Save, and returns its id. */
  insert<F extends Fields>(table: Collection<F>, values: Input<F>): string {
    const v: Record<string, unknown> = { ...values };
    v.id ??= newId();
    for (const [k, fd] of Object.entries(table.fields)) if (fd.opts.autodate?.onCreate && v[k] === undefined) v[k] = dateString();
    const keys = Object.keys(v);
    const args = keys.map((k) => this.encode(table, k, v[k]));
    this.db.run(`INSERT INTO ${ident(table.name)} (${keys.map(ident).join()}) VALUES (${keys.map(() => "?").join()})`, ...args);
    return v.id as string;
  }

  /** Changes fields of a record; false when there is no such record. */
  update<F extends Fields>(table: Collection<F>, id: string, values: Input<F>): boolean {
    const v: Record<string, unknown> = { ...values };
    for (const [k, fd] of Object.entries(table.fields)) if (fd.opts.autodate?.onUpdate && v[k] === undefined) v[k] = dateString();
    const keys = Object.keys(v);
    if (keys.length === 0) return this.get(table, id) !== null;
    const args = keys.map((k) => this.encode(table, k, v[k]));
    return this.db.run(`UPDATE ${ident(table.name)} SET ${keys.map((k) => ident(k) + " = ?").join()} WHERE id = ?`, ...args, id).changes > 0;
  }

  delete<F extends Fields>(table: Collection<F>, id: string): boolean {
    return this.db.run(`DELETE FROM ${ident(table.name)} WHERE id = ?`, id).changes > 0;
  }

  /** Any SQL, in the method's transaction. The change log sees its effects like any other. */
  sql<T = Row>(sql: string, ...args: Plain[]): T[] {
    return this.db.all(sql, ...args) as T[];
  }

  /**
   * Sets a new password and ends all of the user's sessions, this one included.
   * Hashing holds up the whole server for its duration (about 50 ms), because a method cannot wait.
   */
  setPassword(table: Collection<any>, id: string, password: string) {
    if (!table.auth) throw new Error(`${table.name} is not an auth collection`);
    if (password.length < 8 || new TextEncoder().encode(password).length > 71) throw new AppError("invalid", "the password must have 8 to 71 bytes");
    const hash = Bun.password.hashSync(password, { algorithm: "bcrypt", cost: 10 });
    this.db.run(`UPDATE ${ident(table.name)} SET password = ?, tokenKey = ?, updated = ? WHERE id = ?`, hash, newTokenKey(), dateString(), id);
  }

  private checkField(table: Collection<any>, field: string) {
    if (!table.render.has(field) || this.tables.get(table.name) !== table) throw new Error(`${table.name}.${field} is not a visible field of the app`);
  }

  /** Checks a value and returns what is stored. */
  private encode(table: Collection<any>, field: string, v: unknown): Plain {
    this.checkField(table, field);
    const invalid = (why: string) => new AppError("invalid", `${table.name}.${field}: ${why}`);
    if (field === "id") {
      if (typeof v !== "string" || !/^[a-z0-9]{1,100}$/.test(v)) throw invalid("bad id");
      return v;
    }
    const { opts, type } = table.fields[field]!;
    if (type === "json" || type === "list") {
      if (type === "list") {
        if (!Array.isArray(v)) throw invalid("must be a list");
        for (const x of v) this.checkValue(table, field, x, invalid);
      }
      return v === undefined ? null : JSON.stringify(v);
    }
    if (type === "bool") {
      if (typeof v !== "boolean") throw invalid("must be a boolean");
      return v ? 1 : 0;
    }
    if (type === "number") {
      if (typeof v !== "number" || !Number.isFinite(v)) throw invalid("must be a number");
      return v;
    }
    if (typeof v !== "string") throw invalid("must be a string");
    if (opts.max && v.length > opts.max && [...v].length > opts.max) throw invalid(`must be no more than ${opts.max} character(s)`);
    if (v !== "") this.checkValue(table, field, v, invalid);
    return v;
  }

  private checkValue(table: Collection<any>, field: string, v: unknown, invalid: (why: string) => AppError) {
    const { values, target } = table.fields[field]!.opts;
    if (values && !values.includes(v as string)) throw invalid("not one of the allowed values");
    if (target && (typeof v !== "string" || this.db.rows(`SELECT 1 FROM ${ident(target())} WHERE id = ?`, v).length === 0)) {
      throw invalid("no such related record");
    }
  }
}

const keyAlphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
/** A secret in PocketBase's form: 50 letters and digits from a secure source. */
export function newTokenKey(): string {
  let s = "";
  while (s.length < 50) for (const b of crypto.getRandomValues(new Uint8Array(64))) if (b < 248 && s.length < 50) s += keyAlphabet[b % 62];
  return s;
}
