// Two stock @rocicorp/zero clients against the PocketBase sync server.
// Subscribe, write, live propagation, drop the socket, send while it is down, reconnect, converge.
import { spawn } from 'node:child_process'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { messageId, mutators, openZero, queries, stateName, waitState, watch } from './zero-client.mjs'

const port = Number(process.env.RELAY_PORT ?? 47223)
const bin = process.env.RELAY_BIN ?? join(process.cwd(), 'bin/relay')
const base = `http://127.0.0.1:${port}`

const dir = await mkdtemp(join(tmpdir(), 'relay-e2e-'))
const child = spawn(bin, ['serve', '--http', `127.0.0.1:${port}`, '--dir', dir], {
  stdio: ['ignore', 'pipe', 'pipe'],
})
let log = ''
const take = (chunk) => {
  log += chunk.toString()
  if (log.length > 80_000) log = log.slice(-40_000)
}
child.stdout.on('data', take)
child.stderr.on('data', take)

const zeros = []
let failed = false
try {
  await waitForHealth()
  await run()
  console.log('e2e ok')
} catch (error) {
  failed = true
  console.error(error)
  console.error('--- server log ---')
  console.error(log)
  process.exitCode = 1
} finally {
  for (const zero of zeros) {
    try {
      await zero.close()
    } catch {
      // already closed
    }
  }
  child.kill('SIGTERM')
  await new Promise((resolve) => child.once('exit', resolve))
  await rm(dir, { recursive: true, force: true })
  if (failed) process.exit(1)
}

async function waitForHealth() {
  const deadline = Date.now() + 15000
  let last = ''
  while (Date.now() < deadline) {
    if (child.exitCode != null) throw new Error(`server exited ${child.exitCode}\n${log}`)
    try {
      const response = await fetch(`${base}/healthz`)
      if (response.ok) return
      last = `${response.status}`
    } catch (error) {
      last = error instanceof Error ? error.message : String(error)
    }
    await sleep(50)
  }
  throw new Error(`healthz never came up (${last})\n${log}`)
}

async function run() {
  const a = openZero({ cacheURL: base, userID: 'clienta', storageKey: 'e2e-a' })
  const b = openZero({ cacheURL: base, userID: 'clientb', storageKey: 'e2e-b' })
  zeros.push(a, b)

  const viewA = watch(a, queries.message.byChannel({ channelID: 'general' }))
  const viewB = watch(b, queries.message.byChannel({ channelID: 'general' }))
  const channelsA = watch(a, queries.channel.list())

  await channelsA.wait((rows, type) => type === 'complete' && rows.some((row) => row.id === 'general'))
  await viewA.wait((rows, type) => type === 'complete' && rows.some((row) => row.id === 'seed00000000001'))
  await viewB.wait((rows, type) => type === 'complete' && rows.some((row) => row.id === 'seed00000000001'))

  const first = {
    id: messageId(),
    channelID: 'general',
    authorID: 'clienta',
    body: 'live from client A',
    createdAt: Date.now(),
  }
  await a.mutate(mutators.author.ensure({ id: 'clienta', name: 'Client A' })).client
  const optimistic = await a.mutate(mutators.message.send(first)).client
  if (optimistic.type !== 'success') throw new Error(`local send failed ${JSON.stringify(optimistic)}`)
  if (!viewA.data.some((row) => row.id === first.id)) {
    throw new Error('optimistic row missing on the sender after the client mutator')
  }
  await viewB.wait((rows, type) => type === 'complete' && rows.some((row) => row.id === first.id))
  console.log('live propagation ok')

  const paused = await fetch(`${base}/api/pause-sockets`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ ms: 2500 }),
  })
  if (!paused.ok) throw new Error(`pause failed ${paused.status}`)
  await waitState(a, ['connecting', 'disconnected'], 5000)
  const second = {
    id: messageId(),
    channelID: 'general',
    authorID: 'clienta',
    body: 'queued while the socket was down',
    createdAt: Date.now(),
  }
  const queued = await a.mutate(mutators.message.send(second)).client
  if (queued.type !== 'success') throw new Error(`offline local send failed ${JSON.stringify(queued)}`)
  if (!viewA.data.some((row) => row.id === second.id)) {
    throw new Error('offline optimistic row missing on the sender')
  }
  if (stateName(a) === 'connected') {
    throw new Error('sender reconnected before the offline note was queued')
  }
  console.log(`after offline send, sender state=${stateName(a)}`)

  await waitState(a, ['connected'], 20000)
  await waitState(b, ['connected'], 20000)
  await viewB.wait((rows, type) => type === 'complete' && rows.some((row) => row.id === second.id && row.body === second.body), 20000)
  await viewA.wait((rows, type) => type === 'complete' && rows.some((row) => row.id === second.id && row.body === second.body), 20000)
  console.log('reconnect converge ok')

  viewA.destroy()
  viewB.destroy()
  channelsA.destroy()
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}
