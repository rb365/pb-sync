import { spawn, type ChildProcess } from 'node:child_process'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { randomUUID } from 'node:crypto'
import { fileURLToPath } from 'node:url'
import { i, id, init, tx } from '@instantdb/core'

const PORT = 18641
const repo = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const bin = process.env.INSTANT_PB_BIN || path.join(repo, 'instant-pb')

const schema = i.schema({
  entities: {
    channels: i.entity({
      name: i.string().unique().indexed(),
    }),
    profiles: i.entity({
      name: i.string(),
    }),
    messages: i.entity({
      body: i.string(),
      createdAt: i.number().indexed(),
    }),
  },
  links: {
    messageChannel: {
      forward: { on: 'messages', has: 'one', label: 'channel' },
      reverse: { on: 'channels', has: 'many', label: 'messages' },
    },
    messageAuthor: {
      forward: { on: 'messages', has: 'one', label: 'author' },
      reverse: { on: 'profiles', has: 'many', label: 'messages' },
    },
  },
})

type QueryData = {
  messages?: Array<{
    id: string
    body: string
    createdAt: number
    author?: { id: string; name?: string }
  }>
}

const logs: string[] = []
let child: ChildProcess | null = null
let dataDir = ''

function client(appId: string, key: string) {
  return init({
    appId,
    schema,
    apiURI: `http://127.0.0.1:${PORT}`,
    websocketURI: `ws://127.0.0.1:${PORT}/runtime/session`,
    devtool: false,
    __extraDedupeKey: key,
  } as never)
}

async function sleep(ms: number) {
  await new Promise((resolve) => setTimeout(resolve, ms))
}

async function until(label: string, ms: number, pred: () => boolean, detail?: () => unknown) {
  const start = Date.now()
  while (Date.now() - start < ms) {
    if (pred()) return
    await sleep(40)
  }
  const extra = detail ? `\n${JSON.stringify(detail(), null, 2)}` : ''
  throw new Error(`timed out waiting for ${label}${extra}`)
}

async function waitHealth() {
  const start = Date.now()
  let last = ''
  while (Date.now() - start < 30_000) {
    try {
      const res = await fetch(`http://127.0.0.1:${PORT}/_instant/health`)
      if (res.ok) return
      last = `status ${res.status}`
    } catch (err) {
      last = err instanceof Error ? err.message : String(err)
    }
    await sleep(40)
  }
  throw new Error(`server did not become healthy (${last})\n${logs.join('')}`)
}

async function post(pathname: string, body: unknown) {
  const res = await fetch(`http://127.0.0.1:${PORT}${pathname}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  })
  const text = await res.text()
  if (!res.ok) throw new Error(`${pathname} ${res.status} ${text}`)
  return text
}

function messagesOf(data: QueryData | null) {
  return data?.messages ?? []
}

async function main() {
  dataDir = await mkdtemp(path.join(tmpdir(), 'instant-pb-e2e-'))
  child = spawn(bin, ['serve', '--http', `127.0.0.1:${PORT}`, '--dir', dataDir], {
    env: { ...process.env, INSTANT_PB_DEBUG: '1' },
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  const record = (chunk: Buffer) => {
    logs.push(chunk.toString())
    if (logs.length > 80) logs.shift()
  }
  child.stdout?.on('data', record)
  child.stderr?.on('data', record)
  child.on('exit', (code) => {
    logs.push(`\nserver exit ${code}\n`)
  })

  await waitHealth()
  console.log('e2e: server healthy')

  const appId = randomUUID()
  const db1 = client(appId, 'writer')
  const db2 = client(appId, 'reader')

  const room: { data: QueryData | null; error: string } = { data: null, error: '' }
  const limited: { data: QueryData | null } = { data: null }

  const channelId = id()
  const profileId = id()
  const first = id()
  const second = id()
  const third = id()
  const liveId = id()
  const missedId = id()

  db2.subscribeQuery(
    {
      messages: {
        $: { where: { channel: channelId }, order: { createdAt: 'desc' } },
        author: {},
      },
    },
    (resp: { data?: QueryData; error?: { message?: string } }) => {
      if (resp.error) room.error = resp.error.message || 'query error'
      if (resp.data) room.data = resp.data
    },
  )

  await until('both sessions', 15_000, () => {
    const a = (db1 as { _reactor: { _sessionId?: string } })._reactor._sessionId
    const b = (db2 as { _reactor: { _sessionId?: string } })._reactor._sessionId
    return Boolean(a && b)
  })
  console.log('e2e: both clients authenticated')

  await db1.transact([
    tx.channels[channelId].update({ name: 'general' }),
    tx.profiles[profileId].update({ name: 'ada' }),
    tx.messages[first].update({ body: 'oldest', createdAt: 10 }),
    tx.messages[first].link({ author: profileId, channel: channelId }),
    tx.messages[second].update({ body: 'middle', createdAt: 20 }),
    tx.messages[second].link({ author: profileId, channel: channelId }),
    tx.messages[third].update({ body: 'newest', createdAt: 30 }),
    tx.messages[third].link({ author: profileId, channel: channelId }),
  ])
  console.log('e2e: writer transaction acked')

  await until(
    'reader sees three messages',
    15_000,
    () => {
      const rows = messagesOf(room.data)
      return rows.length === 3 && rows.every((row) => row.author?.name === 'ada')
    },
    () => room,
  )
  const ordered = messagesOf(room.data).map((row) => row.createdAt)
  if (ordered[0] !== 30 || ordered[2] !== 10) {
    throw new Error(`expected createdAt desc, got ${ordered.join(',')}`)
  }
  console.log('e2e: nested author, where, and order ok')

  db2.subscribeQuery(
    {
      messages: {
        $: {
          where: { channel: channelId },
          order: { createdAt: 'desc' },
          limit: 2,
        },
      },
    },
    (resp: { data?: QueryData }) => {
      if (resp.data) limited.data = resp.data
    },
  )
  await until('limit 2', 10_000, () => {
    const rows = messagesOf(limited.data)
    return rows.length === 2 && rows.some((row) => row.id === third) && !rows.some((row) => row.id === first)
  })
  console.log('e2e: limit excludes the oldest message')

  await db1.transact([
    tx.messages[liveId].update({ body: 'live-update', createdAt: 40 }),
    tx.messages[liveId].link({ author: profileId, channel: channelId }),
  ])
  await until('live update', 10_000, () => messagesOf(room.data).some((row) => row.id === liveId))
  console.log('e2e: second client received the live update')

  const readerSession = (db2 as { _reactor: { _sessionId?: string } })._reactor._sessionId
  await post('/_instant/debug/gate', { 'app-id': appId, accept: false })
  await post('/_instant/debug/close', { 'session-id': readerSession })
  await sleep(400)
  await db1.transact([
    tx.messages[missedId].update({ body: 'missed-note', createdAt: 50 }),
    tx.messages[missedId].link({ author: profileId, channel: channelId }),
  ])
  await post('/_instant/debug/gate', { 'app-id': appId, accept: true })
  await until('reconnect catch-up', 25_000, () => messagesOf(room.data).some((row) => row.id === missedId))
  console.log('e2e: reader caught up after reconnect')
  console.log('e2e: ok')
}

main()
  .catch((err) => {
    console.error(err)
    if (logs.length) console.error(logs.join(''))
    process.exitCode = 1
  })
  .finally(async () => {
    child?.kill('SIGTERM')
    if (dataDir) await rm(dataDir, { recursive: true, force: true }).catch(() => {})
    process.exit(process.exitCode ?? 0)
  })
