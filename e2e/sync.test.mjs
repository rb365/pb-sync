import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import path from 'node:path'
import { test, before, after } from 'node:test'
import { fileURLToPath } from 'node:url'

import { HocuspocusProvider } from '@hocuspocus/provider'
import * as Y from 'yjs'
import { WebsocketProvider } from 'y-websocket'

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const port = 8742
const base = `http://127.0.0.1:${port}`
const wsBase = `ws://127.0.0.1:${port}`

let child
let dataDir

before(async () => {
  dataDir = await mkdtemp(path.join(tmpdir(), 'sable-e2e-'))
  child = spawn(
    path.join(root, 'sable'),
    ['serve', '--http', `127.0.0.1:${port}`, '--dir', dataDir],
    { stdio: ['ignore', 'pipe', 'pipe'] },
  )
  child.stdout.on('data', () => {})
  child.stderr.on('data', () => {})
  const deadline = Date.now() + 15000
  let last = ''
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${base}/api/health`)
      if (res.ok) return
      last = `status ${res.status}`
    } catch (err) {
      last = String(err)
    }
    await delay(50)
  }
  throw new Error(`server did not start: ${last}`)
})

after(async () => {
  if (child) {
    child.kill('SIGTERM')
    await new Promise((resolve) => child.on('exit', resolve))
  }
  if (dataDir) await rm(dataDir, { recursive: true, force: true })
})

test('two y-websocket clients propagate, drop, and converge', async () => {
  const a = openY('chat/general')
  const b = openY('chat/general')
  try {
    await Promise.all([a.synced, b.synced])
    a.messages.push([{ id: 'm1', author: 'Ada', text: 'hello', ts: 1 }])
    await waitFor(() => b.messages.length === 1 && b.messages.get(0).text === 'hello')

    b.provider.disconnect()
    a.messages.push([{ id: 'm2', author: 'Ada', text: 'while you were gone', ts: 2 }])
    b.messages.push([{ id: 'm3', author: 'Bea', text: 'offline note', ts: 3 }])
    b.provider.connect()
    await b.waitSynced()
    await waitFor(() => a.messages.length === 3 && b.messages.length === 3)

    const left = a.messages.toJSON().map((m) => m.id).sort()
    const right = b.messages.toJSON().map((m) => m.id).sort()
    assert.deepEqual(left, right)
    assert.deepEqual(left, ['m1', 'm2', 'm3'])

    a.text.insert(0, 'wiki')
    await waitFor(() => b.text.toString() === 'wiki')
  } finally {
    a.destroy()
    b.destroy()
  }
})

test('compacted snapshot reloads in a fresh client', async () => {
  const room = 'chat/burst'
  const a = openY(room)
  try {
    await a.synced
    for (let i = 0; i < 40; i++) {
      a.messages.push([{ id: `b${i}`, author: 'Ada', text: `line ${i}`, ts: i }])
    }
    await waitFor(async () => {
      const stats = await storage(room)
      return stats.updates > 0 && stats.updates <= 4 && stats.bytes > 0
    })
  } finally {
    a.destroy()
  }

  const fresh = openY(room)
  try {
    await fresh.synced
    await waitFor(() => fresh.messages.length === 40)
    assert.equal(fresh.messages.get(39).text, 'line 39')
  } finally {
    fresh.destroy()
  }
})

test('pocketbase auth denies, then allows, a private room', async () => {
  const owner = await signup('ada@sable.test')
  const stranger = await signup('cy@sable.test')
  const created = await fetch(`${base}/api/collections/documents/records`, {
    method: 'POST',
    headers: {
      'content-type': 'application/json',
      authorization: owner.token,
    },
    body: JSON.stringify({
      name: 'chat/secret',
      public: false,
      owner: owner.record.id,
      writers: [owner.record.id],
      readers: [],
    }),
  })
  if (!created.ok) {
    throw new Error(`create document ${created.status} ${await created.text()}`)
  }

  const denied = openY('chat/secret')
  try {
    const closed = await Promise.race([
      denied.closed.then((event) => ({ event })),
      denied.synced.then(() => ({ synced: true })),
      delay(4000).then(() => ({ timeout: true })),
    ])
    assert.equal(closed.synced, undefined)
    assert.equal(closed.timeout, undefined)
    assert.ok(closed.event.code >= 4400 && closed.event.code < 4500)
  } finally {
    denied.destroy()
  }

  const refused = openY('chat/secret', { token: stranger.token })
  try {
    const closed = await Promise.race([
      refused.closed.then((event) => ({ event })),
      refused.synced.then(() => ({ synced: true })),
      delay(4000).then(() => ({ timeout: true })),
    ])
    assert.equal(closed.synced, undefined)
    assert.equal(closed.event.code, 4403)
  } finally {
    refused.destroy()
  }

  const allowed = openY('chat/secret', { token: owner.token })
  const readerDoc = await fetch(`${base}/api/collections/documents/records`, {
    headers: { authorization: owner.token },
  })
  assert.equal(readerDoc.ok, true)

  const peer = openY('chat/secret', { token: owner.token })
  try {
    await Promise.all([allowed.synced, peer.synced])
    allowed.messages.push([{ id: 's1', author: 'Ada', text: 'private', ts: 1 }])
    await waitFor(() => peer.messages.length === 1 && peer.messages.get(0).text === 'private')
  } finally {
    allowed.destroy()
    peer.destroy()
  }
})

test('hocuspocus providers sync a text document', async () => {
  const aDoc = new Y.Doc()
  const bDoc = new Y.Doc()
  const a = new HocuspocusProvider({
    url: `${wsBase}/hocuspocus`,
    name: 'wiki/hocus',
    document: aDoc,
    token: null,
  })
  const b = new HocuspocusProvider({
    url: `${wsBase}/hocuspocus`,
    name: 'wiki/hocus',
    document: bDoc,
    token: null,
  })
  try {
    await Promise.all([waitHocus(a), waitHocus(b)])
    aDoc.getText('body').insert(0, 'shared page')
    await waitFor(() => bDoc.getText('body').toString() === 'shared page')
    bDoc.getText('body').insert(bDoc.getText('body').length, '!')
    await waitFor(() => aDoc.getText('body').toString() === 'shared page!')
  } finally {
    a.destroy()
    b.destroy()
  }
})

function openY(room, params = {}) {
  const doc = new Y.Doc()
  let resolveSynced
  let resolveClosed
  const synced = new Promise((resolve) => {
    resolveSynced = resolve
  })
  const closed = new Promise((resolve) => {
    resolveClosed = resolve
  })
  const provider = new WebsocketProvider(`${wsBase}/yjs`, room, doc, {
    connect: true,
    disableBc: true,
    params,
    maxBackoffTime: 2000,
  })
  provider.on('sync', (state) => {
    if (state) resolveSynced()
  })
  provider.on('closed', (event) => resolveClosed(event))
  const messages = doc.getArray('messages')
  const text = doc.getText('body')
  return {
    doc,
    provider,
    messages,
    text,
    synced,
    closed,
    waitSynced() {
      if (provider.synced) return Promise.resolve()
      return synced
    },
    destroy() {
      provider.destroy()
      doc.destroy()
    },
  }
}

function waitHocus(provider) {
  if (provider.synced) return Promise.resolve()
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('hocuspocus sync timeout')), 5000)
    provider.on('synced', () => {
      clearTimeout(timer)
      resolve()
    })
  })
}

async function signup(email) {
  const password = 'correct-horse-battery'
  const created = await fetch(`${base}/api/collections/users/records`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ email, password, passwordConfirm: password }),
  })
  if (!created.ok) throw new Error(`signup ${email} ${created.status} ${await created.text()}`)
  const authed = await fetch(`${base}/api/collections/users/auth-with-password`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ identity: email, password }),
  })
  if (!authed.ok) throw new Error(`auth ${email} ${authed.status} ${await authed.text()}`)
  return authed.json()
}

async function storage(doc) {
  const res = await fetch(`${base}/api/yjs/storage?doc=${encodeURIComponent(doc)}`)
  if (!res.ok) throw new Error(await res.text())
  return res.json()
}

async function waitFor(pred) {
  const deadline = Date.now() + 5000
  let last
  while (Date.now() < deadline) {
    try {
      const value = await pred()
      if (value) return
    } catch (err) {
      last = err
    }
    await delay(20)
  }
  throw new Error(`condition not met${last ? `: ${last}` : ''}`)
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}
