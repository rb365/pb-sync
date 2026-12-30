// Checked by tsc only: what is inferred for the demo, compared with what the Go
// server generates (server/testdata/demo.gen.ts).
import type { Client, QueryRow } from "../../client/pbsync.js";
import type { Schema as Go } from "../../server/testdata/demo.gen";
import type { Schema as Bun } from "../src/demo/app";
import type { benchApp } from "../src/demo/bench";
import type { SchemaOf } from "../src/pbsync";

type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
type Same<A, B> = Equal<{ [K in keyof A]: A[K] }, { [K in keyof B]: B[K] }>;
type Deep<T> = T extends object ? { [K in keyof T]: Deep<T[K]> } : T;
const yes = <T extends true>(_: T) => {};
const no = <T extends false>(_: T) => {};

// The same names, rows, results, presence.
yes<Equal<keyof Bun["queries"], keyof Go["queries"]>>(true);
yes<Equal<Deep<Bun["methods"]>, Deep<Go["methods"]>>>(true);
yes<Equal<Deep<Bun["presence"]>, Deep<Go["presence"]>>>(true);
yes<Equal<Deep<Bun["queries"]["conversation"]>, Deep<Go["queries"]["conversation"]>>>(true);
yes<Equal<Deep<QueryRow<Bun, "inbox">>, Deep<QueryRow<Go, "inbox">>>>(true);

// The one difference: status is a union here, any string there.
no<Same<Bun["queries"]["inbox"]["args"], Go["queries"]["inbox"]["args"]>>(false);
yes<Equal<Bun["queries"]["inbox"]["args"]["status"], "open" | "closed" | undefined>>(true);
yes<Bun["queries"]["inbox"]["args"] extends Go["queries"]["inbox"]["args"] ? true : false>(true);

export async function use(c: Client<Bun>) {
  c.subscribe("inbox", { workspace: "w", status: "open" }, ({ data }) => data?.map((r) => r.messages[0]?.author?.name.trim()));
  const { id } = await c.call("messages.send", { conversation: "c", text: "t" });
  id.trim();
  // @ts-expect-error: not a status
  c.subscribe("inbox", { workspace: "w", status: "x" }, () => {});
  // @ts-expect-error: text is missing
  c.call("messages.send", { conversation: "c" });
  // @ts-expect-error: no such method
  c.call("messages.sent", {});
}

// Actions are called like methods.
type Bench = SchemaOf<typeof benchApp>;
yes<Equal<Deep<Bench["methods"]["bench.sleepAction"]>, { args: { ms: number }; result: { id: string } }>>(true);
yes<Equal<Bench["methods"]["bench.sleepAction"]["args"], Bench["methods"]["bench.sleep"]["args"]>>(true);
export const wait = (c: Client<Bench>) => c.call("bench.sleepAction", { ms: 1 }).then(({ id }) => id.trim());
// @ts-expect-error: ms is missing
export const wrong = (c: Client<Bench>) => c.call("bench.sleepAction", {});
