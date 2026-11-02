import {
  createBuilder,
  createSchema,
  defineMutatorWithType,
  defineMutators,
  defineQueries,
  defineQuery,
  number,
  relationships,
  string,
  table,
} from '@rocicorp/zero'

// Names here are the wire names. The Go registry in internal/chat plans the
// same queries and re-runs the same mutators. The client does not send an AST
// for these; the server maps name + args itself.

const author = table('author')
  .columns({
    id: string(),
    name: string(),
  })
  .primaryKey('id')

const channel = table('channel')
  .columns({
    id: string(),
    name: string(),
  })
  .primaryKey('id')

const message = table('message')
  .columns({
    id: string(),
    channelID: string(),
    authorID: string(),
    body: string(),
    createdAt: number(),
  })
  .primaryKey('id')

const messageRelationships = relationships(message, ({ one }) => ({
  author: one({
    sourceField: ['authorID'],
    destField: ['id'],
    destSchema: author,
  }),
}))

export const schema = createSchema({
  tables: [author, channel, message],
  relationships: [messageRelationships],
})

const zql = createBuilder(schema)
const defineAppMutator = defineMutatorWithType<typeof schema>()

export const queries = defineQueries({
  channel: {
    list: defineQuery(() => zql.channel.orderBy('name', 'asc')),
  },
  message: {
    byChannel: defineQuery(({ args }: { args: { channelID: string } }) =>
      zql.message
        .where('channelID', '=', args.channelID)
        .related('author')
        .orderBy('createdAt', 'desc')
        .limit(120),
    ),
  },
  author: {
    all: defineQuery(() => zql.author),
  },
})

export const mutators = defineMutators({
  author: {
    ensure: defineAppMutator<{ id: string; name: string }>(async ({ tx, args }) => {
      await tx.mutate.author.upsert(args)
    }),
  },
  channel: {
    create: defineAppMutator<{ id: string; name: string }>(async ({ tx, args }) => {
      await tx.mutate.channel.insert(args)
    }),
  },
  message: {
    send: defineAppMutator<{
      id: string
      channelID: string
      authorID: string
      body: string
      createdAt: number
    }>(async ({ tx, args }) => {
      await tx.mutate.message.insert(args)
    }),
  },
})
