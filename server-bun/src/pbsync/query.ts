// The declarative query tree and its builder. A builder never changes: each
// step returns a new one, so that a part can be a constant used in many queries.
import type { Collection, Fields, RecordOf } from "./collections";

export type Kind = "root" | "many" | "one";
export type CondValue = string | number | boolean;
export interface Cond { field: string; not: boolean; value: CondValue }

/** One level of the tree. */
export interface Node {
  readonly name: string;
  readonly table: Collection;
  readonly kind: Kind;
  /** many: the field of this table that holds the parent's id; one: the parent's field that holds this id. */
  readonly via: string;
  readonly fields: readonly string[];
  readonly where: readonly Cond[];
  readonly order: string;
  readonly desc: boolean;
  /** many: per parent; 0: no limit. */
  readonly limit: number;
  readonly children: readonly Node[];
}

/** A tree that can be sent to another thread: collections by name. */
export type PackedNode = Omit<Node, "table" | "children"> & { table: string; children: PackedNode[] };

export const packNode = (n: Node): PackedNode => ({ ...n, table: n.table.name, children: n.children.map(packNode) });
export const unpackNode = (n: PackedNode, tables: Map<string, Collection>): Node =>
  ({ ...n, table: tables.get(n.table)!, children: n.children.map((c) => unpackNode(c, tables)) });

type Flat<T> = { [K in keyof T]: T[K] } & {};
type StringKeys<Rec> = { [K in keyof Rec]: Rec[K] extends string ? K : never }[keyof Rec] & string;
/** Fields that hold one value, not JSON. */
type PlainKeys<Rec> = { [K in keyof Rec]: Rec[K] extends CondValue ? K : never }[keyof Rec] & string;

/** Rec: a record of the table; Row: what clients get. */
export class Query<Rec extends { id: string }, Row> {
  declare readonly _row: Row;
  constructor(readonly node: Node) {}

  private with<R2 = Row>(patch: Partial<Node>): Query<Rec, R2> {
    return new Query<Rec, R2>({ ...this.node, ...patch });
  }

  /** Adds fields sent to clients (id is always sent). */
  fields<K extends keyof Rec & string>(...fields: K[]): Query<Rec, Flat<Row & Pick<Rec, K>>> {
    return this.with({ fields: [...this.node.fields, ...fields] });
  }

  where<K extends PlainKeys<Rec>>(field: K, value: Rec[K] & CondValue): Query<Rec, Row> {
    return this.with({ where: [...this.node.where, { field, not: false, value }] });
  }

  whereNot<K extends PlainKeys<Rec>>(field: K, value: Rec[K] & CondValue): Query<Rec, Row> {
    return this.with({ where: [...this.node.where, { field, not: true, value }] });
  }

  /** Rows are sorted by (field, id). The field is sent, because the client sorts by it. */
  order<K extends PlainKeys<Rec>>(field: K): Query<Rec, Flat<Row & Pick<Rec, K>>> {
    return this.with({ order: field, desc: false });
  }

  orderDesc<K extends PlainKeys<Rec>>(field: K): Query<Rec, Flat<Row & Pick<Rec, K>>> {
    return this.with({ order: field, desc: true });
  }

  limit(limit: number): Query<Rec, Row> {
    return this.with({ limit });
  }

  /** The rows of `child` whose field `via` holds this row's id, as an array. */
  many<N extends string, CRec extends { id: string }, CRow>(
    name: N, via: StringKeys<CRec>, child: Query<CRec, CRow>,
  ): Query<Rec, Flat<Omit<Row, N> & { [K in N]: CRow[] }>> {
    return this.with({ children: [...this.node.children, { ...child.node, name, via, kind: "many" }] });
  }

  /** The row whose id this row's field `via` holds, or null. The field is sent, unless `name` takes its place. */
  one<N extends string, V extends StringKeys<Rec>, CRec extends { id: string }, CRow>(
    name: N, via: V, child: Query<CRec, CRow>,
  ): Query<Rec, Flat<Omit<Row & Pick<Rec, V>, N> & { [K in N]: CRow | null }>> {
    return this.with({ children: [...this.node.children, { ...child.node, name, via, kind: "one" }] });
  }
}

export function from<F extends Fields>(table: Collection<F>): Query<RecordOf<F>, { id: string }> {
  return new Query({
    name: table.name, table: table as unknown as Collection, kind: "root", via: "",
    fields: [], where: [], order: "", desc: false, limit: 0, children: [],
  });
}
