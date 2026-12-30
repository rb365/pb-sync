// The bench app's queries and methods. server/benchapp_test.go asserts the same of the Go server.
import { afterAll, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { benchApp, seedBench } from "../src/demo/bench";
import { seed } from "../src/demo/seed";
import { cleanUpAfterEach, start, uid, until, watch, WS1 } from "./helpers";

cleanUpAfterEach();
const dirs: string[] = [];
afterAll(() => dirs.forEach((d) => rmSync(d, { recursive: true, force: true })));

const code = (p: Promise<unknown>) => p.then(() => "none", (e) => e.code as string);

for (const groupCommit of [0, 32]) {
  test(`the bench app, group commit ${groupCommit}`, async () => {
    const dir = mkdtempSync(join(process.env.PBSYNC_TMP ?? tmpdir(), "pbsync-bun-"));
    dirs.push(dir);
    seed(dir, 3, 2, 1);
    seedBench(dir, 3, 700);
    const s = await start(benchApp, { dir, engine: { verify: true, groupCommit } });
    s.db.run("DELETE FROM roles WHERE user = ?", uid(3));
    const a = s.client(1), b = s.client(2), outsider = s.client(3);
    const list = watch(b, "items.list", { workspace: WS1 }), top = watch(b, "items.list", { workspace: WS1, limit: 2 });
    const big = watch(b, "items.list", { workspace: "wsbig0000000001" }), slow = watch(b, "bench.slowList", { workspace: WS1, ms: 5 });
    await until("data", () => [list, top, big, slow].every((w) => w.state.ready));
    expect([list, top, big, slow].map((w) => w.state.data.length)).toEqual([3, 2, 700, 3]);

    const { id } = (await a.call("items.add", { workspace: WS1, text: "new" })) as { id: string };
    await until("the new item", () => list.state.data.length === 4);
    expect(list.state.data[3]).toMatchObject({ id, text: "new", pos: 4, done: false, note: "" });
    const note = "n".repeat(300_000);
    expect(await a.call("items.update", { id, done: true, note, pos: 0.5 })).toEqual({ id });
    await until("the change", () => list.state.data[0].note === note && top.state.data[0].id === id);
    expect(list.state.data[0]).toMatchObject({ id, text: "new", done: true, pos: 0.5 });
    expect(await a.call("items.remove", { id })).toEqual({ id });
    await until("the removal", () => list.state.data.length === 3 && top.state.data.length === 2);

    const states = list.states.length;
    expect(await a.call("items.bulkAdd", { workspace: WS1, n: 250 })).toEqual({ count: 250 });
    await until("all rows", () => list.state.data.length === 253);
    expect(list.states.length).toBe(states + 1);

    for (const m of ["bench.burn", "bench.sleep"]) {
      const start = performance.now();
      await a.call(m, { ms: 60 });
      expect(performance.now() - start).toBeGreaterThan(55);
    }

    expect(await code(outsider.call("items.add", { workspace: WS1, text: "x" }))).toBe("forbidden");
    expect(await code(outsider.call("items.update", { id: "i00000000000001", text: "x" }))).toBe("forbidden");
    expect(await code(outsider.call("items.remove", { id: "i00000000000001" }))).toBe("forbidden");
    expect(await code(outsider.call("items.bulkAdd", { workspace: WS1, n: 1 }))).toBe("forbidden");
    expect(await code(a.call("items.update", { id: "nope", text: "x" }))).toBe("not_found");
    expect(await code(a.call("items.bulkAdd", { workspace: WS1, n: 0 }))).toBe("bad_args");
    expect(await code(a.call("bench.burn", { ms: -1 }))).toBe("bad_args");
    const refused = watch(outsider, "items.list", { workspace: WS1 });
    await until("the refusal", () => refused.state.error);
    expect(refused.state.error.code).toBe("forbidden");
  });
}

test("without the flag there is no trace of the bench app", async () => {
  const s = await start();
  expect(s.db.rows("SELECT name FROM sqlite_master WHERE name = 'items'")).toEqual([]);
  expect(await code(s.client(1).call("bench.burn", { ms: 1 }))).toBe("not_found");
});
