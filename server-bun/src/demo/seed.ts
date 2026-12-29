// The deterministic data set of PLAN.md "Schema and seed", written as server/schema.go does.
import { dateString, dropTriggers, newTokenKey, openDatabase } from "../pbsync";
import { app } from "./app";

const WORKSPACE = "ws0000000000001";
const id = (prefix: string, n: number) => prefix + String(n).padStart(14, "0");

export function seed(dir: string, agents: number, convs: number, msgs: number, now = Date.now()) {
  const start = performance.now();
  const db = openDatabase(app, dir);
  const hash = Bun.password.hashSync("benchpass123", { algorithm: "bcrypt", cost: 10 });
  const nconv = convs + Math.floor(convs / 4), total = nconv * msgs;
  const created = dateString(now - (total + 3600) * 1000);
  db.raw.transaction(() => {
    dropTriggers(db);
    for (const table of ["roles", "messages", "conversations", "workspaces", "users"]) db.run(`DELETE FROM ${table}`);
    for (const table of ["_changes", "_calls"]) {
      if (db.get("SELECT 1 FROM sqlite_master WHERE name = ?", table)) db.run(`DELETE FROM ${table}`);
    }
    db.run("INSERT INTO workspaces (id, name) VALUES (?, 'Workspace 1')", WORKSPACE);
    let role = 0;
    for (let i = 1; i <= agents; i++) {
      db.run(`INSERT INTO users (id, email, emailVisibility, verified, password, tokenKey, name, avatar, created, updated)
        VALUES (?, ?, 0, 1, ?, ?, ?, '', ?, ?)`,
        id("u", i), `agent${String(i).padStart(4, "0")}@bench.test`, hash, newTokenKey(), `Agent ${i}`, created, created);
      for (const r of i === 1 ? ["agent", "admin"] : ["agent"]) { // admin: so that the demo can grant and revoke
        db.run("INSERT INTO roles (id, user, role, scope) VALUES (?, ?, ?, ?)", id("r", ++role), id("u", i), r, WORKSPACE);
      }
    }
    for (let j = 1; j <= nconv; j++) {
      db.run("INSERT INTO conversations (id, workspace, subject, status, customer, created, updated) VALUES (?, ?, ?, ?, ?, ?, ?)",
        id("c", j), WORKSPACE, `Conversation ${j}`, j > convs ? "closed" : "open", id("u", 1), created, created);
    }
    // round robin over the conversations: ids and times increase together, 1 s apart, the last one now
    let k = 0;
    for (let m = 1; m <= msgs; m++) {
      for (let j = 1; j <= nconv; j++) {
        k++;
        db.run("INSERT INTO messages (id, conversation, author, text, internal, created) VALUES (?, ?, ?, ?, 0, ?)",
          id("m", k), id("c", j), id("u", ((k - 1) % agents) + 1), `Message ${m} of conversation ${j}`, dateString(now - (total - k) * 1000));
      }
    }
  }).immediate();
  db.run("ANALYZE");
  db.close();
  console.log(`seeded ${agents} agents, ${nconv} conversations (${convs} open), ${total} messages in ${Math.round(performance.now() - start)}ms`);
}
