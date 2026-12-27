// Meteor equivalent of the pbsync demo (PLAN.md): two publications that mirror the
// named queries `inbox` and `conversation`, and the `messages.send` method.
import { Meteor } from 'meteor/meteor';
import { check, Match } from 'meteor/check';
import { Random } from 'meteor/random';
import { Accounts } from 'meteor/accounts-base';
import { Roles } from 'meteor/roles';
import { MongoInternals } from 'meteor/mongo';
import { publishComposite } from 'meteor/reywood:publish-composite';
import { Conversations, Messages } from '/imports/collections';

// Accounts adds a default DDP rate limit on login (5 per 10 s per connection).
// PocketBase and pbsync run without rate limits in the benchmark, so remove it.
Accounts.removeDefaultRateLimit();

const AGENT_ROLES = ['agent', 'admin'];
// Same fields as the pbsync queries in server/main.go. Messages also carry
// `conversation` (pbsync sends the parent id with every add instead).
const INBOX_CONVERSATION_FIELDS = { subject: 1, status: 1, customer: 1, updated: 1 };
const CONVERSATION_FIELDS = { subject: 1, status: 1, customer: 1, workspace: 1, updated: 1 };
const MESSAGE_FIELDS = { conversation: 1, text: 1, author: 1, internal: 1, created: 1 };
const AUTHOR_FIELDS = { name: 1 };

const forbidden = () => new Meteor.Error('forbidden', 'not allowed');

function authorChild() {
  return {
    find(message) {
      return Meteor.users.find({ _id: message.author }, { fields: AUTHOR_FIELDS });
    },
  };
}

// query `inbox {workspace}`: open conversations of the workspace, each with its latest
// message and that message's author. Requires role agent or admin on the workspace.
publishComposite('inbox', async function inbox(workspace) {
  check(workspace, String);
  if (!this.userId || !(await Roles.userIsInRoleAsync(this.userId, AGENT_ROLES, workspace))) {
    throw forbidden();
  }
  return {
    find() {
      return Conversations.find({ workspace, status: 'open' }, { fields: INBOX_CONVERSATION_FIELDS });
    },
    children: [
      {
        find(conversation) {
          return Messages.find(
            { conversation: conversation._id },
            { sort: { created: -1, _id: -1 }, limit: 1, fields: MESSAGE_FIELDS },
          );
        },
        children: [authorChild()],
      },
    ],
  };
});

// query `conversation {conversation}`: the conversation, its latest 50 messages, each
// with author. Agents/admins of its workspace see everything; a user with role
// `customer` on the conversation sees only internal = false.
publishComposite('conversation', async function conversation(conversationId) {
  check(conversationId, String);
  if (!this.userId) throw forbidden();
  const conv = await Conversations.findOneAsync(conversationId, { fields: { workspace: 1 } });
  if (!conv) throw forbidden();
  let messageFilter = { conversation: conversationId };
  if (!(await Roles.userIsInRoleAsync(this.userId, AGENT_ROLES, conv.workspace))) {
    if (!(await Roles.userIsInRoleAsync(this.userId, ['customer'], conversationId))) {
      throw forbidden();
    }
    messageFilter = { conversation: conversationId, internal: false };
  }
  return {
    find() {
      return Conversations.find({ _id: conversationId }, { fields: CONVERSATION_FIELDS });
    },
    children: [
      {
        find(c) {
          return Messages.find(
            { ...messageFilter, conversation: c._id },
            { sort: { created: -1, _id: -1 }, limit: 50, fields: MESSAGE_FIELDS },
          );
        },
        children: [authorChild()],
      },
    ],
  };
});

// Access check shared by messages.send and messages.sendFlat. Returns `internal`.
async function checkSend(userId, args) {
  check(args, { conversation: String, text: String, internal: Match.Optional(Boolean) });
  if (!userId) throw forbidden();
  if (args.text === '') throw new Meteor.Error('bad_request', 'empty text');
  const conv = await Conversations.findOneAsync(args.conversation, { fields: { workspace: 1 } });
  if (!conv) throw forbidden();
  const internal = !!args.internal;
  if (!(await Roles.userIsInRoleAsync(userId, AGENT_ROLES, conv.workspace))) {
    if (!(await Roles.userIsInRoleAsync(userId, ['customer'], args.conversation))) {
      throw forbidden();
    }
    if (internal) throw forbidden();
  }
  return internal;
}

Meteor.methods({
  // method `messages.send {conversation, text, internal}`
  async 'messages.send'(args) {
    const internal = await checkSend(this.userId, args);
    const id = Random.id(15);
    await Messages.insertAsync({
      _id: id,
      conversation: args.conversation,
      author: this.userId,
      text: args.text,
      internal,
      created: new Date(),
    });
    return { id };
  },

  // `meteor-flat` variant: same checks; inserts the message and denormalizes it
  // into conversations.lastMessage (two writes). The update only moves
  // lastMessage forward in time.
  async 'messages.sendFlat'(args) {
    const internal = await checkSend(this.userId, args);
    const message = {
      _id: Random.id(15),
      conversation: args.conversation,
      author: this.userId,
      text: args.text,
      internal,
      created: new Date(),
    };
    await Messages.insertAsync(message);
    const { conversation, ...last } = message;
    await Conversations.updateAsync(
      { _id: conversation, $or: [{ lastMessage: { $exists: false } }, { 'lastMessage.created': { $lte: message.created } }] },
      { $set: { lastMessage: last } },
    );
    return { id: message._id };
  },
});

// ---- `meteor-flat`: Meteor as usually tuned, plain cursors and denormalization ----

const INBOX_FLAT_FIELDS = { ...INBOX_CONVERSATION_FIELDS, lastMessage: 1 };

// inboxFlat(workspace): open conversations of the workspace with lastMessage.
Meteor.publish('inboxFlat', async function inboxFlat(workspace) {
  check(workspace, String);
  if (!this.userId || !(await Roles.userIsInRoleAsync(this.userId, AGENT_ROLES, workspace))) {
    throw forbidden();
  }
  return Conversations.find({ workspace, status: 'open' }, { fields: INBOX_FLAT_FIELDS });
});

// conversationFlat(conversationId): the conversation and its latest 50 messages.
Meteor.publish('conversationFlat', async function conversationFlat(conversationId) {
  check(conversationId, String);
  if (!this.userId) throw forbidden();
  const conv = await Conversations.findOneAsync(conversationId, { fields: { workspace: 1 } });
  if (!conv) throw forbidden();
  let filter = { conversation: conversationId };
  if (!(await Roles.userIsInRoleAsync(this.userId, AGENT_ROLES, conv.workspace))) {
    if (!(await Roles.userIsInRoleAsync(this.userId, ['customer'], conversationId))) {
      throw forbidden();
    }
    filter = { conversation: conversationId, internal: false };
  }
  return [
    Conversations.find({ _id: conversationId }, { fields: CONVERSATION_FIELDS }),
    Messages.find(filter, { sort: { created: -1, _id: -1 }, limit: 50, fields: MESSAGE_FIELDS }),
  ];
});

// directory(workspace): names of the users holding a role on the workspace, so the
// client resolves message authors locally. The user set is computed when the
// subscription starts (role changes need a resubscribe); names stay reactive.
Meteor.publish('directory', async function directory(workspace) {
  check(workspace, String);
  if (!this.userId || !(await Roles.userIsInRoleAsync(this.userId, AGENT_ROLES, workspace))) {
    throw forbidden();
  }
  const rows = await Meteor.roleAssignment.find({ scope: workspace }, { fields: { 'user._id': 1 } }).fetchAsync();
  const ids = [...new Set(rows.map((r) => r.user._id))].sort();
  return Meteor.users.find({ _id: { $in: ids } }, { fields: AUTHOR_FIELDS });
});

Meteor.startup(() => {
  const mongo = MongoInternals.defaultRemoteCollectionDriver().mongo;
  console.log(`[bench] meteor ${Meteor.release} NODE_ENV=${process.env.NODE_ENV} ` +
    `oplog=${mongo._oplogHandle ? 'on' : 'off'} pid=${process.pid}`);
  // Debug only (off in benchmark runs): log the mongo-livedata facts, which count
  // observe drivers by kind (oplog vs polling) and observe multiplexers.
  if (process.env.BENCH_FACTS) {
    Meteor.setInterval(() => {
      const facts = Package['facts-base']?.Facts?._factsByPackage || {};
      console.log('[facts] ' + JSON.stringify({ mongo: facts['mongo-livedata'], livedata: facts.livedata }));
    }, Number(process.env.BENCH_FACTS) || 5000);
  }
});
