// Argument validators in the style of Meteor's check(). Each one is also the
// static type of the argument: Infer<typeof shape>. The messages match the Go server's.
import { AppError } from "./errors";

/** Where and why a value does not fit. */
export class ArgError extends Error {
  constructor(readonly path: string, readonly reason: string) {
    super(reason);
  }
}

export class Type<T> {
  declare readonly _type: T;
  readonly optional: boolean = false;
  /** Returns the checked value (objects and arrays are copies) or throws an ArgError. */
  constructor(readonly parse: (v: unknown, path: string) => T) {}
}

export class Optional<T> extends Type<T | undefined> {
  override readonly optional = true as const;
}

export type Shape = Record<string, Type<any>>;
type OptionalKeys<S extends Shape> = { [K in keyof S]: S[K] extends Optional<any> ? K : never }[keyof S];
type Flat<T> = { [K in keyof T]: T[K] } & {};
type TypeOf<V> = V extends Optional<infer T> ? T : V extends Type<infer T> ? T : never;
/** The static type of a shape: `Infer<{ a: Type<string>, b: Optional<boolean> }>` is `{ a: string; b?: boolean }`. */
export type Infer<S extends Shape> = keyof S extends never ? Record<string, never>
  : Flat<{ [K in Exclude<keyof S, OptionalKeys<S>>]: TypeOf<S[K]> } & { [K in OptionalKeys<S>]?: TypeOf<S[K]> }>;

function kindOf(v: unknown): string {
  if (v === null) return "null";
  if (Array.isArray(v)) return "an array";
  switch (typeof v) {
    case "string": return "a string";
    case "boolean": return "a boolean";
    case "number": return "a number";
  }
  return "an object";
}

function want(v: unknown, path: string, what: string): never {
  throw new ArgError(path, v === null || v === undefined ? "must not be null" : `must be ${what}, not ${kindOf(v)}`);
}

const string = new Type<string>((v, path) => (typeof v === "string" ? v : want(v, path, "a string")));
const boolean = new Type<boolean>((v, path) => (typeof v === "boolean" ? v : want(v, path, "a boolean")));
const number = new Type<number>((v, path) => {
  if (typeof v !== "number") want(v, path, "a number");
  if (!Number.isFinite(v)) throw new ArgError(path, "is out of range"); // 1e999
  return v as number;
});
const integer = new Type<number>((v, path) => {
  if (typeof v !== "number") want(v, path, "an integer");
  if (!Number.isInteger(v)) throw new ArgError(path, Number.isFinite(v) ? "must be an integer" : "is out of range");
  if (!Number.isSafeInteger(v)) throw new ArgError(path, "is out of range");
  return v as number;
});
const any = new Type<unknown>((v, path) => (v === null || v === undefined ? want(v, path, "") : v));

const join = (path: string, key: string) => (path === "" ? key : path + "." + key);

function isObject(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function parseShape(shape: Map<string, Type<any>>, v: Record<string, unknown>, path: string): any {
  const keys = Object.keys(v);
  let known = 0;
  for (const k of keys) if (shape.has(k)) known++;
  if (known < keys.length) { // before "is required", which a misspelled key would cause as well
    throw new ArgError(join(path, keys.sort().find((k) => !shape.has(k))!), "is not known");
  }
  const out: Record<string, unknown> = {};
  for (const [k, type] of shape) {
    const x = Object.hasOwn(v, k) ? v[k] : undefined;
    if (type.optional && (x === undefined || x === null)) continue;
    const p = join(path, k);
    if (x === undefined) throw new ArgError(p, "is required");
    out[k] = type.parse(x, p);
  }
  return out;
}

export const t = {
  string: () => string,
  boolean: () => boolean,
  number: () => number,
  integer: () => integer,
  /** Any JSON value but null. */
  any: () => any,
  enum<const V extends readonly string[]>(...values: V): Type<V[number]> {
    const quoted = values.map((v) => JSON.stringify(v));
    const msg = "must be " + (quoted.length > 1 ? quoted.slice(0, -1).join(", ") + " or " + quoted.at(-1) : quoted[0]);
    return new Type<V[number]>((v, path) => {
      if (typeof v !== "string") want(v, path, "a string");
      if (!values.includes(v as string)) throw new ArgError(path, msg);
      return v as V[number];
    });
  },
  /** The argument may be missing or null; the function sees undefined. */
  optional<T>(type: Type<T>): Optional<T> {
    return new Optional<T>(type.parse);
  },
  array<T>(type: Type<T>): Type<T[]> {
    return new Type<T[]>((v, path) => (Array.isArray(v) ? v.map((x, i) => type.parse(x, `${path}[${i}]`)) : want(v, path, "an array")));
  },
  record<T>(type: Type<T>): Type<Record<string, T>> {
    return new Type<Record<string, T>>((v, path) => {
      if (!isObject(v)) want(v, path, "an object");
      return Object.fromEntries(Object.entries(v as object).map(([k, x]) => [k, type.parse(x, join(path, k))]));
    });
  },
  object<const S extends Shape>(shape: S): Type<Infer<S>> {
    const m = new Map(Object.entries(shape));
    return new Type<Infer<S>>((v, path) => (isObject(v) ? parseShape(m, v, path) : want(v, path, "an object")));
  },
};

/** Checks a whole argument object; missing or null counts as {}. */
export function parser<S extends Shape>(shape: S, code: string, what: string, whole: string): (raw: unknown) => Infer<S> {
  const m = new Map(Object.entries(shape));
  return (raw) => {
    raw ??= {};
    if (!isObject(raw)) throw new AppError(code, `${whole} must be an object, not ${kindOf(raw)}`);
    try {
      return parseShape(m, raw, "");
    } catch (e) {
      if (!(e instanceof ArgError)) throw e;
      const p = e.path.length > 100 ? e.path.slice(0, 100) + "..." : e.path; // a key the client made up
      throw new AppError(code, `${what} ${JSON.stringify(p)} ${e.reason}`);
    }
  };
}
