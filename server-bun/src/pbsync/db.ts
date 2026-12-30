import { Database, type Statement } from "bun:sqlite";
import { TRIGGER_PREFIX, ident, type Collection } from "./collections";

type Value = string | number | boolean | null;

/** A connection with its prepared statements. The SQL texts come from code, so their number is bounded. */
export class Db {
  readonly raw: Database;
  private stmts = new Map<string, Statement>();

  /** cache: MB of pages it may keep. */
  constructor(file: string, readonly readonly: boolean, cache = 32) {
    this.raw = new Database(file, { create: !readonly, readwrite: true });
    // PocketBase's settings; readers get query_only.
    for (const p of readonly
      ? ["busy_timeout = 10000", "query_only = 1", `cache_size = -${cache}000`]
      : ["busy_timeout = 10000", "journal_mode = WAL", "journal_size_limit = 200000000", "synchronous = NORMAL",
        "foreign_keys = ON", "temp_store = MEMORY", `cache_size = -${cache}000`]) this.raw.run("PRAGMA " + p);
  }

  private prepare(sql: string): Statement {
    let s = this.stmts.get(sql);
    if (!s) {
      if (this.stmts.size >= 2000) { // SQL built from data
        for (const old of this.stmts.values()) old.finalize();
        this.stmts.clear();
      }
      s = this.raw.prepare(sql);
      this.stmts.set(sql, s);
    }
    return s;
  }

  /** All rows, as arrays. */
  rows(sql: string, ...args: Value[]): unknown[][] {
    return this.prepare(sql).values(...args) as unknown[][];
  }
  /** The first row as an object, or null. */
  get(sql: string, ...args: Value[]): Record<string, unknown> | null {
    return this.prepare(sql).get(...args) as Record<string, unknown> | null;
  }
  all(sql: string, ...args: Value[]): Record<string, unknown>[] {
    return this.prepare(sql).all(...args) as Record<string, unknown>[];
  }
  run(sql: string, ...args: Value[]): { changes: number; lastInsertRowid: number | bigint } {
    return this.prepare(sql).run(...args);
  }

  close() {
    for (const s of this.stmts.values()) s.finalize();
    this.stmts.clear();
    this.raw.close();
  }
}

export function createTables(db: Db, collections: Iterable<Collection>, views: Record<string, string> = {}) {
  db.raw.transaction(() => {
    for (const c of collections) for (const sql of c.ddl()) db.raw.run(sql);
    for (const [name, sql] of Object.entries(views)) db.raw.run(`CREATE VIEW IF NOT EXISTS \`${name}\` AS SELECT * FROM (${sql})`);
  }).immediate();
}

export function dropTriggers(db: Db) {
  const names = db.raw.query(`SELECT name FROM sqlite_master WHERE type = 'trigger' AND substr(name, 1, ${TRIGGER_PREFIX.length}) = '${TRIGGER_PREFIX}'`).values();
  for (const [name] of names) db.raw.run(`DROP TRIGGER IF EXISTS ${ident(name as string)}`);
}

/** Creates the change log, the table of calls, and the triggers that fill the log. */
export function installTriggers(db: Db, collections: Iterable<Collection>) {
  db.raw.transaction(() => {
    db.raw.run(`CREATE TABLE IF NOT EXISTS _changes (
      seq INTEGER PRIMARY KEY AUTOINCREMENT, tbl TEXT NOT NULL, rid TEXT NOT NULL, old TEXT, new TEXT)`);
    db.raw.run(`CREATE TABLE IF NOT EXISTS _calls (
      id TEXT PRIMARY KEY, user TEXT NOT NULL, result TEXT NOT NULL, seq INTEGER NOT NULL, created INTEGER NOT NULL)`);
    db.raw.run("CREATE INDEX IF NOT EXISTS _calls_created ON _calls (created)");
    dropTriggers(db);
    for (const c of collections) for (const sql of c.triggers()) db.raw.run(sql);
  }).immediate();
}
