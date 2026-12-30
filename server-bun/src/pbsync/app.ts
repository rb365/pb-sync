// What an application is made of, and the types clients derive from it.
import { parser, type Infer, type Shape } from "./args";
import type { Collection } from "./collections";
import type { ActionCtx } from "./actions";
import type { MethodCtx, QueryCtx } from "./context";
import type { Query } from "./query";

type Flat<T> = { [K in keyof T]: T[K] } & {};
/** A value after JSON.stringify and JSON.parse, as far as it matters here. */
type Json<T> = T extends void ? null : T extends Date ? string : T extends object ? { [K in keyof T]: Json<T[K]> } : T;
/** Refuses async functions: a method runs inside one transaction, which cannot wait for anything. */
type Sync<R> = R extends PromiseLike<any> ? never : R;

export interface QueryDef<Args = any, Row = any> {
  kind: "query";
  _args?: Args;
  _row?: Row;
  run(ctx: QueryCtx, raw: unknown): Query<any, any>;
}
export interface MethodDef<Args = any, Result = any> {
  kind: "method";
  _args?: Args;
  _result?: Result;
  /** Checks the arguments; throws bad_args. */
  parse(raw: unknown): Args;
  run(ctx: MethodCtx, args: Args): unknown;
}
export interface ActionDef<Args = any, Result = any> {
  kind: "action";
  _args?: Args;
  _result?: Result;
  parse(raw: unknown): Args;
  run(ctx: ActionCtx, args: Args): unknown;
}
export interface PresenceDef<Args = any, Info = any, State = any> {
  kind: "presence";
  _args?: Args;
  _info?: Info;
  _state?: State;
  run(ctx: QueryCtx, raw: unknown): { key: string; info: Info };
  /** Checks a member's state; throws bad_state. */
  parseState(raw: unknown): unknown;
}

const argsParser = <S extends Shape>(shape: S) => parser(shape, "bad_args", "argument", "the arguments");

/** A named query: checks access and returns the tree of what the user may see. */
export function query<const S extends Shape, Q extends Query<any, any>>(
  args: S, fn: (ctx: QueryCtx, args: Infer<S>) => Q,
): QueryDef<Infer<S>, Q["_row"]> {
  const parse = argsParser(args);
  return { kind: "query", run: (ctx, raw) => fn(ctx, parse(raw)) };
}

/** A method: a plain function that runs in one transaction. What it throws rolls everything back. */
export function method<const S extends Shape, R>(
  args: S, fn: (ctx: MethodCtx, args: Infer<S>) => Sync<R>,
): MethodDef<Infer<S>, Json<R>> {
  return { kind: "method", parse: argsParser(args), run: fn as (ctx: MethodCtx, args: Infer<S>) => unknown };
}

/**
 * Work that waits for something outside, such as a payment service or an email: may be
 * async, runs outside any transaction, and writes by calling methods. It is not exactly
 * once: if the server ends meanwhile, it runs again when the client asks again.
 */
export function action<const S extends Shape, R>(
  args: S, fn: (ctx: ActionCtx, args: Infer<S>) => R,
): ActionDef<Infer<S>, Json<Awaited<R>>> {
  return { kind: "action", parse: argsParser(args), run: fn as (ctx: ActionCtx, args: Infer<S>) => unknown };
}

/** Who is in a room: checks access, names the room and what the others see about the member. */
export function presence<const S extends Shape, const St extends Shape, I>(
  def: { args: S; state: St; join: (ctx: QueryCtx, args: Infer<S>) => { key: string; info: I } },
): PresenceDef<Infer<S>, Json<I>, Infer<St>> {
  const parse = argsParser(def.args);
  return {
    kind: "presence",
    run: (ctx, raw) => def.join(ctx, parse(raw)) as { key: string; info: any },
    parseState: parser(def.state, "bad_state", "state", "the state"),
  };
}


export interface AppDef {
  collections: readonly Collection<any>[];
  /** The collection hasRole() reads: user, role, scope. */
  roles?: Collection<any>;
  /** Read-only SQL views, created if missing. */
  views?: Record<string, string>;
  queries: Record<string, QueryDef>;
  methods: Record<string, MethodDef>;
  /** Clients call them like methods, so no name may be in both. */
  actions?: Record<string, ActionDef>;
  presence?: Record<string, PresenceDef>;
}

export function defineApp<const A extends AppDef>(app: A): A {
  return app;
}

/** Actions are among the methods for clients. */
type ActionsOf<A> = A extends Record<string, ActionDef>
  ? { -readonly [K in keyof A]: A[K] extends ActionDef<infer Args, infer R> ? { args: Args; result: R } : never }
  : unknown;

/** The interface the client is typed with: createHooks<SchemaOf<typeof app>>(). */
export type SchemaOf<A extends AppDef> = {
  queries: { -readonly [K in keyof A["queries"]]: A["queries"][K] extends QueryDef<infer Args, infer Row> ? { args: Args; row: Flat<Row> } : never };
  methods: { -readonly [K in keyof A["methods"]]: A["methods"][K] extends MethodDef<infer Args, infer R> ? { args: Args; result: R } : never } & ActionsOf<A["actions"]>;
  presence: A["presence"] extends Record<string, PresenceDef>
    ? { -readonly [K in keyof A["presence"]]: A["presence"][K] extends PresenceDef<infer Args, infer I, infer S> ? { args: Args; info: I; state: S } : never }
    : {};
};
