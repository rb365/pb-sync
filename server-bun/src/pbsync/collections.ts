// Collections defined in code. The tables, columns and indexes are the ones
// PocketBase would create, so that data written for it fits.

/** How a column is rendered as JSON: as it is, 0/1 as a boolean, or text that holds JSON. */
export const enum Render { Plain, Bool, Json }

export interface Autodate { onCreate?: boolean; onUpdate?: boolean }

/** Column definitions, as PocketBase writes them. */
const DDL = {
  text: "TEXT DEFAULT '' NOT NULL",
  number: "NUMERIC DEFAULT 0 NOT NULL",
  bool: "BOOLEAN DEFAULT FALSE NOT NULL",
  json: "JSON DEFAULT NULL",
  list: "JSON DEFAULT '[]' NOT NULL",
};

export interface FieldOptions {
  /** Never sent to clients nor written to the change log. */
  hidden?: boolean;
  values?: readonly string[];
  /** Name of the collection a relation points to. */
  target?: () => string;
  autodate?: Autodate;
  max?: number;
}

/** T is the type of the value; Opt: it may be left out when a record is created. */
export class Field<T> {
  declare readonly _type: T;
  constructor(readonly type: keyof typeof DDL, readonly opts: FieldOptions = {}) {}
  hidden(): HiddenField<T> {
    return new HiddenField<T>(this.type, { ...this.opts, hidden: true });
  }
  get ddl() {
    return DDL[this.type];
  }
  get render() {
    return this.type === "bool" ? Render.Bool : this.type === "json" || this.type === "list" ? Render.Json : Render.Plain;
  }
}
export class HiddenField<T> extends Field<T> {
  declare readonly _hidden: true;
}

export const f = {
  text: (o: { max?: number } = {}) => new Field<string>("text", { max: o.max || 5000 }),
  number: () => new Field<number>("number"),
  bool: () => new Field<boolean>("bool"),
  json: <T = unknown>() => new Field<T | null>("json"),
  /** A date as PocketBase stores it: "2026-01-02 15:04:05.000Z", "" when unset. */
  date: () => new Field<string>("text"),
  /** Set by the server when a record is created and / or updated. */
  autodate: (o: Autodate) => new Field<string>("text", { autodate: o }),
  /** One of the values, or "" when unset. */
  select: <const V extends readonly string[]>(...values: V) => new Field<V[number] | "">("text", { values }),
  selects: <const V extends readonly string[]>(...values: V) => new Field<V[number][]>("list", { values }),
  /** The id of a record of another collection, "" when unset. */
  relation: (target: { name: string } | (() => { name: string })) =>
    new Field<string>("text", { target: () => (typeof target === "function" ? target() : target).name }),
  relations: (target: { name: string } | (() => { name: string })) =>
    new Field<string[]>("list", { target: () => (typeof target === "function" ? target() : target).name }),
};

export type Fields = Record<string, Field<any>>;
type ValueOf<F> = F extends Field<infer T> ? T : never;
type Flat<T> = { [K in keyof T]: T[K] } & {};
/** A record with every field that is not hidden. */
export type RecordOf<F extends Fields> = Flat<{ id: string } & { -readonly [K in keyof F as F[K] extends HiddenField<any> ? never : K]: ValueOf<F[K]> }>;

export interface CollectionOptions {
  /** Index name -> columns. */
  indexes?: Record<string, readonly string[]>;
  auth?: boolean;
}

export class Collection<F extends Fields = Fields> {
  declare readonly _record: RecordOf<F>;
  readonly auth: boolean;
  /** Visible fields, id first, the others by name: the order of the change log. */
  readonly visible: string[];
  readonly render = new Map<string, Render>();

  constructor(readonly name: string, readonly fields: F, readonly options: CollectionOptions = {}) {
    if (!/^[a-zA-Z][a-zA-Z0-9_]*$/.test(name)) throw new Error(`bad collection name ${name}`);
    this.auth = options.auth ?? false;
    this.render.set("id", Render.Plain);
    for (const [k, fd] of Object.entries(fields)) if (!fd.opts.hidden) this.render.set(k, fd.render);
    this.visible = ["id", ...[...this.render.keys()].filter((k) => k !== "id").sort()];
  }

  ddl(): string[] {
    const cols: Record<string, string> = { id: "TEXT PRIMARY KEY DEFAULT ('r'||lower(hex(randomblob(7)))) NOT NULL" };
    for (const [k, fd] of Object.entries(this.fields)) cols[k] = fd.ddl;
    const out = [`CREATE TABLE IF NOT EXISTS \`${this.name}\` (${Object.keys(cols).sort().map((k) => `\`${k}\` ${cols[k]}`).join(", ")})`];
    if (this.auth) {
      const id = collectionId(this);
      out.push(`CREATE UNIQUE INDEX IF NOT EXISTS \`idx_tokenKey_${id}\` ON \`${this.name}\` (\`tokenKey\`)`,
        `CREATE UNIQUE INDEX IF NOT EXISTS \`idx_email_${id}\` ON \`${this.name}\` (\`email\`) WHERE \`email\` != ''`);
    }
    for (const [name, columns] of Object.entries(this.options.indexes ?? {})) {
      out.push(`CREATE INDEX IF NOT EXISTS \`${name}\` ON \`${this.name}\` (${columns.map((c) => "`" + c + "`").join(", ")})`);
    }
    return out;
  }

  /** One column inside json_object(); triggers use it with the aliases NEW and OLD. */
  private expr(alias: string, field: string): string {
    const col = `${alias}.${ident(field)}`;
    switch (this.render.get(field)) {
      case Render.Bool: return `json(CASE WHEN ${col} THEN 'true' ELSE 'false' END)`;
      case Render.Json: return `json(COALESCE(NULLIF(${col}, ''), 'null'))`;
    }
    return col;
  }

  /** The triggers that append every change of the table to _changes, in the writer's transaction. */
  triggers(): string[] {
    const obj = (alias: string) => `json_object(${this.visible.map((k) => `'${k}', ${this.expr(alias, k)}`).join(", ")})`;
    const ins = `INSERT INTO _changes (tbl, rid, old, new) VALUES ('${this.name}', `;
    const trigger = (op: string, event: string, values: string) =>
      `CREATE TRIGGER ${ident(TRIGGER_PREFIX + this.name + "_" + op)} AFTER ${event} ON ${ident(this.name)} BEGIN ${ins}${values}); END`;
    return [
      trigger("ins", "INSERT", `NEW.id, NULL, ${obj("NEW")}`),
      trigger("upd", "UPDATE", `NEW.id, ${obj("OLD")}, ${obj("NEW")}`),
      trigger("del", "DELETE", `OLD.id, ${obj("OLD")}, NULL`),
    ];
  }

  /** A column value read directly, as the change log would have it. */
  static decode(render: Render, v: unknown): unknown {
    if (render === Render.Bool) return !!v;
    if (render === Render.Json) return v === null || v === "" ? null : JSON.parse(v as string);
    return v;
  }
}

export function collection<const F extends Fields>(name: string, fields: F, options?: Omit<CollectionOptions, "auth">): Collection<F> {
  return new Collection(name, fields, options);
}

/** A collection whose records can log in with email and password. */
export function authCollection<const F extends Fields>(name: string, fields: F, options?: Omit<CollectionOptions, "auth">) {
  return new Collection(name, {
    ...fields,
    email: f.text(), // whether others may see it is up to the queries
    emailVisibility: f.bool(),
    verified: f.bool(),
    password: f.text().hidden(),
    tokenKey: f.text().hidden(),
    created: f.autodate({ onCreate: true }),
    updated: f.autodate({ onCreate: true, onUpdate: true }),
  }, { ...options, auth: true });
}

/** PocketBase's id of an auth collection; part of the tokens. */
export const collectionId = (c: { name: string }) => `_pb_${c.name}_auth_`;

export const TRIGGER_PREFIX = "_pbsync_";
export const ident = (s: string) => `"${s.replaceAll('"', '""')}"`;

const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789";
/** A record id in PocketBase's form: 15 characters of a-z0-9. */
export function newId(): string {
  let s = "";
  for (let i = 0; i < 15; i++) s += alphabet[(Math.random() * 36) | 0];
  return s;
}

let lastMs = 0, lastDate = "";
/** The time in PocketBase's format. */
export function dateString(ms = Date.now()): string {
  if (ms !== lastMs) {
    lastMs = ms;
    lastDate = new Date(ms).toISOString().replace("T", " ");
  }
  return lastDate;
}
