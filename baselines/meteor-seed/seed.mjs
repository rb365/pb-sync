// Seeds the Meteor baseline's Mongo with the same data as `server seed` (PLAN.md,
// "Schema and seed"). Usage:
//   node seed.mjs --mongo mongodb://127.0.0.1:27117/meteor --agents 500 --conversations 200 --messages 100 [--init-rs]
// With --init-rs it first initiates a single-node replica set (rs0) on that mongod
// and waits for it to become primary, so the Meteor server can tail the oplog.
import { createHash } from 'node:crypto';
import { MongoClient } from 'mongodb';
import bcrypt from 'bcryptjs';

const args = Object.fromEntries(
  process.argv.slice(2).reduce((acc, a, i, all) => {
    if (a.startsWith('--')) acc.push([a.slice(2), all[i + 1] && !all[i + 1].startsWith('--') ? all[i + 1] : true]);
    return acc;
  }, []),
);
const mongoUrl = args.mongo || 'mongodb://127.0.0.1:27117/meteor';
const A = Number(args.agents ?? 500);
const C = Number(args.conversations ?? 200);
const M = Number(args.messages ?? 100);
const PASSWORD = 'benchpass123';
const WS = 'ws0000000000001';

const pad = (n, w) => String(n).padStart(w, '0');
const userId = (n) => 'u' + pad(n, 14);
const convId = (n) => 'c' + pad(n, 14);
const msgId = (n) => 'm' + pad(n, 14);

async function initReplicaSet() {
  const u = new URL(mongoUrl);
  const admin = new MongoClient(`mongodb://${u.host}/?directConnection=true`);
  await admin.connect();
  try {
    await admin.db('admin').command({ replSetInitiate: { _id: 'rs0', members: [{ _id: 0, host: u.host }] } });
  } catch (e) {
    if (!/already initialized/i.test(e.message)) throw e;
  }
  for (let i = 0; i < 300; i++) {
    const hello = await admin.db('admin').command({ hello: 1 });
    if (hello.isWritablePrimary) break;
    await new Promise((r) => setTimeout(r, 100));
  }
  await admin.close();
}

async function main() {
  if (args['init-rs']) await initReplicaSet();
  const client = new MongoClient(mongoUrl);
  await client.connect();
  const db = client.db();
  await db.dropDatabase();

  // Meteor's accounts-password bcrypts the hex SHA-256 digest of the password with
  // 10 rounds (Accounts._bcryptRounds default). Hash once, reuse for every user.
  const digest = createHash('sha256').update(PASSWORD).digest('hex');
  const hash = bcrypt.hashSync(digest, 10);
  const now = Date.now();

  await db.collection('workspaces').insertOne({ _id: WS, name: 'Workspace 1' });

  const users = [];
  const assignments = [];
  for (let n = 1; n <= A; n++) {
    users.push({
      _id: userId(n),
      createdAt: new Date(now),
      emails: [{ address: `agent${pad(n, 4)}@bench.test`, verified: true }],
      services: { password: { bcrypt: hash } },
      name: `Agent ${n}`,
    });
    assignments.push({
      _id: 'ra' + pad(n, 13),
      user: { _id: userId(n) },
      role: { _id: 'agent' },
      scope: WS,
      inheritedRoles: [{ _id: 'agent' }],
    });
    if (n === 1) {
      // server seed: agent 1 also has role admin on the workspace
      assignments.push({
        _id: 'ra' + pad(0, 13),
        user: { _id: userId(1) },
        role: { _id: 'admin' },
        scope: WS,
        inheritedRoles: [{ _id: 'admin' }],
      });
    }
  }
  await db.collection('users').insertMany(users);
  await db.collection('roles').insertMany([
    { _id: 'agent', children: [] },
    { _id: 'admin', children: [] },
    { _id: 'customer', children: [] },
  ]);
  await db.collection('role-assignment').insertMany(assignments);

  // Same layout as `server seed` (server/schema.go): conversations c%014d (the first
  // C open, then C/4 closed), created/updated before every message; messages are
  // written round robin over the conversations, ids and created times increasing
  // together 1 s apart with the last one at "now"; authors rotate over the agents.
  const totalConvs = C + Math.floor(C / 4);
  const totalMsgs = totalConvs * M;
  const convCreated = new Date(now - (totalMsgs + 3600) * 1000);
  const convs = [];
  for (let n = 1; n <= totalConvs; n++) {
    convs.push({
      _id: convId(n),
      workspace: WS,
      subject: `Conversation ${n}`,
      status: n <= C ? 'open' : 'closed',
      customer: userId(1),
      created: convCreated,
      updated: convCreated,
    });
  }
  let batch = [];
  let k = 0;
  for (let m = 0; m < M; m++) {
    for (let j = 1; j <= totalConvs; j++) {
      k++;
      batch.push({
        _id: msgId(k),
        conversation: convId(j),
        author: userId(((k - 1) % A) + 1),
        text: `Message ${m + 1} of conversation ${j}`,
        internal: false,
        created: new Date(now - (totalMsgs - k) * 1000),
      });
      // Denormalized latest message (used only by the meteor-flat publications;
      // the publish-composite ones list their fields explicitly and omit it).
      const { conversation, ...last } = batch[batch.length - 1];
      convs[j - 1].lastMessage = last;
      if (batch.length === 5000) {
        await db.collection('messages').insertMany(batch);
        batch = [];
      }
    }
  }
  if (batch.length) await db.collection('messages').insertMany(batch);
  await db.collection('conversations').insertMany(convs);

  // Indexes from PLAN.md; Meteor/accounts create their own on startup as well.
  await db.collection('messages').createIndex({ conversation: 1, created: -1, _id: -1 });
  await db.collection('conversations').createIndex({ workspace: 1, status: 1 });
  await db.collection('users').createIndex({ 'emails.address': 1 }, { unique: true, sparse: true });
  await db.collection('users').createIndex({ 'services.resume.loginTokens.hashedToken': 1 }, { unique: true, sparse: true });

  console.log(`seeded agents=${A} conversations=${C}+${totalConvs - C} messages=${totalMsgs}`);
  await client.close();
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
