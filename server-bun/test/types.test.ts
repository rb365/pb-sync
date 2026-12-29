// The example app must compile with the types inferred from the demo server in
// place of those the Go server generates.
import { expect, test } from "bun:test";
import { cpSync, existsSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";

const root = join(import.meta.dir, "..", "..");
const example = join(root, "examples", "react-helpdesk");
const tsc = join(root, "server-bun", "node_modules", ".bin", "tsc");
const demo = join(root, "server-bun", "src", "demo", "app");

function check(edit?: (dir: string) => void): string {
  // inside server-bun, so that the server's sources find their own types
  const dir = mkdtempSync(join(import.meta.dir, "tmp-example-"));
  try {
    cpSync(join(example, "src"), join(dir, "src"), { recursive: true });
    symlinkSync(join(example, "node_modules"), join(dir, "node_modules"));
    writeFileSync(join(dir, "src", "pbsync.gen.ts"), `export type { Schema } from ${JSON.stringify(demo)};\n`);
    const config = JSON.parse(readFileSync(join(example, "tsconfig.json"), "utf8").replace(/\/\/.*$/gm, ""));
    config.compilerOptions.skipLibCheck = true;
    config.compilerOptions.types.push("bun"); // the server's sources need them
    writeFileSync(join(dir, "tsconfig.json"), JSON.stringify(config));
    edit?.(dir);
    const r = Bun.spawnSync([tsc, "-p", dir]);
    return r.stdout.toString();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test.skipIf(!existsSync(join(example, "node_modules")))("examples/react-helpdesk compiles with the inferred types", () => {
  expect(check()).toBe("");
  // and the types are not any
  expect(check((dir) => {
    const f = join(dir, "src", "Inbox.tsx");
    writeFileSync(f, readFileSync(f, "utf8") + `
import type { Schema } from "./pbsync.gen";
export const wrong: Schema["queries"]["inbox"]["args"] = { workspace: "w", status: "x" };
`);
  })).toContain("TS2322");
}, 60_000);
