// A validated query tree. The static part (tables, fields, links, SQL) is a
// Shape, made once and shared by all subscriptions that differ only in the
// values of their conditions. A Plan is a Shape with values.
import { ident, Render, type Collection } from "./collections";
import type { CondValue, Kind, Node } from "./query";

export type Row = Record<string, unknown>;

/** How log entries of a table find subscriptions: the key is prefix + a value. */
export interface Route {
  prefix: string;
  table: string;
  /** root: a condition on field; all: every entry; many: field is the link to the parent; one: the row's id. */
  kind: "root" | "all" | "many" | "one";
  field: string;
}
const route = (table: string, kind: Route["kind"], field = ""): Route => ({ prefix: `${table}|${kind}|${field}|`, table, kind, field });

export class Level {
  ones: Level[] = []; // child levels of kind one; Held.out follows this order
  manys: Level[] = [];
  send: string[] = []; // fields sent, sorted, without id
  sendKeys: string[] = []; // `"name":` for each
  where: { field: string; not: boolean }[] = [];
  /** many: with the parent's id; one: with the target's id. Not used on the root. */
  readonly route: Route;
  // columns read, in the order of the SQL below: id, then the sent and compared fields
  private cols: { name: string; render: Render }[] = [];
  sqlRoot = "";
  sqlParent = "";
  sqlParents = "";
  sqlById = "";
  sqlByIds = "";

  constructor(
    readonly idx: number, readonly parent: Level | null, readonly slot: number, readonly kind: Kind, readonly name: string,
    readonly table: Collection, readonly via: string, readonly order: string, readonly desc: boolean, readonly limit: number,
  ) {
    this.route = kind === "one" ? route(table.name, "one") : route(table.name, "many", via);
  }

  finish(fields: Set<string>) {
    fields.delete("id");
    this.send = [...fields].sort();
    this.sendKeys = this.send.map((k, i) => (i ? "," : "{") + JSON.stringify(k) + ":");
    this.cols = this.send.map((name) => ({ name, render: this.table.render.get(name)! }));
    const tbl = ident(this.table.name);
    const via = "t." + ident(this.via);
    const cols = this.send.map((k) => ", t." + ident(k)).join("");
    const where = this.where.map((c) => ` AND t.${ident(c.field)} ${c.not ? "!=" : "="} ?`).join("");
    const dir = this.desc ? " DESC" : "";
    const order = " ORDER BY " + (this.order ? `t.${ident(this.order)}${dir}, ` : "") + "t.id" + dir;
    const limit = this.limit ? " LIMIT " + this.limit : "";
    if (this.kind === "root") {
      this.sqlRoot = `SELECT t.id, ''${cols} FROM ${tbl} t WHERE 1${where}${order}${limit}`;
    } else if (this.kind === "many") {
      this.sqlParent = `SELECT t.id, ${via}${cols} FROM ${tbl} t WHERE ${via} = ?${where}${order}${limit}`;
      // One index seek per parent: a correlated LIMIT subquery, with CROSS JOIN to
      // keep json_each as the outer loop. (row_number() scans every row of every parent.)
      this.sqlParents = this.limit
        ? `SELECT t.id, ${via}${cols} FROM json_each(?) p CROSS JOIN ${tbl} t WHERE t.id IN (SELECT t.id FROM ${tbl} t WHERE ${via} = p.value${where}${order}${limit})`
        : `SELECT t.id, ${via}${cols} FROM ${tbl} t WHERE ${via} IN (SELECT value FROM json_each(?))${where}`;
    } else {
      this.sqlById = `SELECT t.id, ''${cols} FROM ${tbl} t WHERE t.id = ?${where}`;
      this.sqlByIds = `SELECT t.id, ''${cols} FROM ${tbl} t WHERE t.id IN (SELECT value FROM json_each(?))${where}`;
    }
  }

  /** Makes a row of what one of the statements above returned. */
  row(values: unknown[]): Row {
    const r: Row = { id: values[0] };
    const cols = this.cols;
    for (let i = 0; i < cols.length; i++) {
      const c = cols[i]!, v = values[i + 2];
      r[c.name] = c.render === Render.Plain ? v : (this.table.constructor as typeof Collection).decode(c.render, v);
    }
    return r;
  }

  /** The JSON clients get for a row. */
  project(r: Row): string {
    const send = this.send, keys = this.sendKeys;
    if (send.length === 0) return "{}";
    let s = "";
    for (let i = 0; i < send.length; i++) s += keys[i]! + (JSON.stringify(r[send[i]!]) ?? "null");
    return s + "}";
  }

  matches(r: Row, values: readonly CondValue[]): boolean {
    const w = this.where;
    for (let i = 0; i < w.length; i++) if ((r[w[i]!.field] === values[i]) === w[i]!.not) return false;
    return true;
  }
}

/** A text field's value; "" when missing or not text. */
export const str = (r: Row, field: string): string => {
  const v = r[field];
  return typeof v === "string" ? v : "";
};

export class Shape {
  readonly levels: Level[] = [];
  readonly json: string; // the "shape" of a reset
  /** Index of the root's condition that routes entries; -1: every entry of the table. */
  readonly rootCond: number;
  readonly rootRoute: Route;

  constructor(readonly id: number, root: Node, conds: Cond[][], values: CondValue[][]) {
    this.add(root, null, -1, conds);
    this.json = JSON.stringify(this.levels.map((l) => ({
      name: l.name, kind: l.kind, parent: l.parent ? l.parent.idx : -1, via: l.via || undefined,
      order: l.order || undefined, desc: l.desc || undefined, limit: l.limit || undefined,
    })));
    const l = this.levels[0]!;
    // Prefer id, else the first "=" on a string.
    const usable = (i: number) => !l.where[i]!.not && typeof values[0]![i] === "string";
    const all = l.where.map((_, i) => i).filter(usable);
    this.rootCond = all.find((i) => l.where[i]!.field === "id") ?? all[0] ?? -1;
    this.rootRoute = this.rootCond < 0 ? route(l.table.name, "all") : route(l.table.name, "root", l.where[this.rootCond]!.field);
  }

  private add(n: Node, parent: Level | null, slot: number, conds: Cond[][]) {
    const bad = (msg: string) => { throw new PlanError(`${n.name}: ${msg}`); };
    const check = (field: string, what: string, plain = false) => {
      const render = n.table.render.get(field);
      if (render === undefined) bad(`unknown ${what} field ${n.table.name}.${field}`);
      if (plain && render !== Render.Plain) bad(`${what} field ${field} must be a single relation`);
      return render;
    };
    if (!Number.isInteger(n.limit) || n.limit < 0) bad("bad limit");
    if (n.kind === "one" && (n.limit || n.order)) bad("a one() level has no order or limit");
    const l = new Level(this.levels.length, parent, slot, n.kind, n.name, n.table, n.via, n.order, n.desc, n.limit);
    this.levels.push(l);
    l.where = conds[l.idx]!.map(({ field, not }) => ({ field, not }));
    const fields = new Set<string>();
    for (const k of n.fields) {
      check(k, "selected");
      fields.add(k);
    }
    for (const c of n.where) if (check(c.field, "where") === Render.Json) bad(`cannot filter on JSON field ${c.field}`);
    if (n.order) {
      if (check(n.order, "order") === Render.Json) bad(`cannot order by JSON field ${n.order}`);
      fields.add(n.order); // the client sorts by it
    }
    if (n.kind === "many") check(n.via, "via", true);
    for (const c of n.children) {
      if (c.kind !== "one") continue;
      check(c.via, "link", true);
      fields.add(c.via); // the client follows the link
    }
    l.finish(fields);
    for (const c of n.children) {
      const child = this.add(c, l, c.kind === "one" ? l.ones.length : -1, conds);
      (c.kind === "one" ? l.ones : l.manys).push(child);
    }
    return l;
  }
}

type Cond = Node["where"][number];
/** A tree the application must not build. */
export class PlanError extends Error {}

export class Plan {
  constructor(
    readonly shape: Shape,
    /** Per level the condition values, in the order of Level.where. */
    readonly values: CondValue[][],
    /** Canonical form: subscriptions with equal keys are shared. */
    readonly key: string,
    readonly root: Node,
  ) {}

  /** The names of the collections it reads. */
  tables(): string[] {
    return [...new Set(this.shape.levels.map((l) => l.table.name))];
  }

  /** The routing key of the root level is shape.rootRoute's prefix + this. */
  rootId(): string {
    const i = this.shape.rootCond;
    return i < 0 ? "" : (this.values[0]![i] as string);
  }
}

const byText = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);

export class Planner {
  private shapes = new Map<string, Shape>();
  private nextId = 1;

  constructor(private tables: Map<string, Collection>) {}

  plan(root: Node): Plan {
    const conds: Cond[][] = [], values: CondValue[][] = [];
    const key = this.walk(root, conds, values);
    let shape = this.shapes.get(key);
    if (!shape) {
      if (this.shapes.size >= 1000) this.shapes.clear(); // a limit or field list made from arguments
      shape = new Shape(this.nextId++, root, conds, values);
      this.shapes.set(key, shape);
    }
    return new Plan(shape, values, shape.id + JSON.stringify(values), root);
  }

  /** Describes everything but the condition values, and collects those in canonical order. */
  private walk(n: Node, conds: Cond[][], values: CondValue[][]): string {
    if (this.tables.get(n.table.name) !== n.table) throw new PlanError(`${n.name}: collection ${n.table.name} is not part of the app`);
    let where = n.where;
    if (where.length > 1) {
      const text = (c: Cond) => JSON.stringify([c.field, c.not, c.value]);
      where = [...where].sort((a, b) => byText(text(a), text(b)));
    }
    let s = `${JSON.stringify([n.name, n.table.name, n.kind, n.via, n.fields, n.order, n.desc, n.limit])}`;
    const vs: CondValue[] = [];
    for (const c of where) {
      const type = typeof c.value;
      if (type !== "string" && type !== "boolean" && !(type === "number" && Number.isFinite(c.value))) {
        throw new PlanError(`${n.name}: unsupported value for the condition on ${c.field}`);
      }
      s += `${c.field} ${c.not ? "!=" : "="} ${type};`; // the type decides about routing
      vs.push(c.value);
    }
    conds.push(where as Cond[]);
    values.push(vs);
    for (const c of n.children) s += "(" + this.walk(c, conds, values) + ")";
    return s;
  }
}
