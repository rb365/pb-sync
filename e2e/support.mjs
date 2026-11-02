import { spawn } from 'node:child_process'
import { mkdtemp, rm } from 'node:fs/promises'
import net from 'node:net'
import { tmpdir } from 'node:os'
import path from 'node:path'
import simpleDDP from 'simpleddp'
import WS from 'ws'

const ALPHABET = 'abcdefghijklmnopqrstuvwxyz0123456789'

export function randomId() {
  const bytes = new Uint8Array(15)
  crypto.getRandomValues(bytes)
  let id = ''
  for (const byte of bytes) id += ALPHABET[byte % ALPHABET.length]
  return id
}

// simpleddp-core expects a browser WebSocket. The ws package delivers
// message data as a Buffer, which EJSON.parse rejects.
export class BrowserSocket {
  constructor(url) {
    this.raw = new WS(url)
    this.raw.on('open', () => this.onopen?.())
    this.raw.on('close', () => this.onclose?.())
    this.raw.on('error', () => this.onerror?.())
    this.raw.on('message', (data) => {
      const text = typeof data === 'string' ? data : data.toString()
      this.onmessage?.({ data: text })
    })
  }

  send(data) {
    this.raw.send(data)
  }

  close() {
    this.raw.close()
  }
}

export function freePort() {
  return new Promise((resolve, reject) => {
    const server = net.createServer()
    server.once('error', reject)
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address()
      server.close(() => resolve(port))
    })
  })
}

async function waitHealth(base, child, logs, timeoutMs) {
  const deadline = Date.now() + timeoutMs
  let last = ''
  while (Date.now() < deadline) {
    if (child.exitCode != null) break
    try {
      const res = await fetch(`${base}/api/health`)
      if (res.ok) return
      last = `${res.status} ${await res.text()}`
    } catch (err) {
      last = String(err)
    }
    await new Promise((resolve) => setTimeout(resolve, 40))
  }
  throw new Error(`server did not become healthy: ${last}\n${logs()}`)
}

function launch(bin, port, dir, seed) {
  const env = { ...process.env }
  if (seed) env.DDP_SEED = '1'
  else delete env.DDP_SEED
  const child = spawn(bin, ['serve', '--http', `127.0.0.1:${port}`, '--dir', dir], {
    env,
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let logs = ''
  child.stdout.on('data', (chunk) => {
    logs += chunk
  })
  child.stderr.on('data', (chunk) => {
    logs += chunk
  })
  return {
    child,
    logs: () => logs,
  }
}

async function stopChild(child) {
  if (!child || child.exitCode != null) return
  child.kill('SIGTERM')
  await new Promise((resolve) => {
    const timer = setTimeout(() => {
      child.kill('SIGKILL')
      resolve()
    }, 3000)
    child.once('exit', () => {
      clearTimeout(timer)
      resolve()
    })
  })
}

export async function startServer(bin, { seed = false, timeoutMs = 20000 } = {}) {
  const dir = await mkdtemp(path.join(tmpdir(), 'pocket-ddp-'))
  const port = await freePort()
  let proc = launch(bin, port, dir, seed)
  const base = `http://127.0.0.1:${port}`
  await waitHealth(base, proc.child, proc.logs, timeoutMs)
  return {
    base,
    port,
    dir,
    logs: () => proc.logs(),
    pid: () => proc.child.pid,
    async pause() {
      await stopChild(proc.child)
    },
    async resume() {
      proc = launch(bin, port, dir, seed)
      await waitHealth(base, proc.child, proc.logs, timeoutMs)
    },
    async stop() {
      await stopChild(proc.child)
      await rm(dir, { recursive: true, force: true })
    },
  }
}

export function openClient(base, { reconnectInterval = 400 } = {}) {
  return new simpleDDP({
    endpoint: `${base.replace(/^http/, 'ws')}/websocket`,
    SocketConstructor: BrowserSocket,
    autoReconnect: true,
    reconnectInterval,
  })
}

export function untilEvent(server, event, timeoutMs = 8000) {
  if (event === 'connected' && server.connected) return Promise.resolve()
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      listener.stop()
      reject(new Error(`timed out waiting for ${event}`))
    }, timeoutMs)
    const listener = server.on(event, (message) => {
      clearTimeout(timer)
      listener.stop()
      resolve(message)
    })
  })
}

export function waitForDoc(server, collection, id, timeoutMs = 8000) {
  const found = () => server.collection(collection).fetch().find((doc) => doc.id === id)
  const existing = found()
  if (existing) return Promise.resolve(existing)
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      changes.stop()
      reject(new Error(`timed out waiting for ${collection}/${id}`))
    }, timeoutMs)
    const changes = server.collection(collection).onChange(() => {
      const doc = found()
      if (!doc) return
      clearTimeout(timer)
      changes.stop()
      resolve(doc)
    })
  })
}

export async function ready(server, sub, timeoutMs = 8000) {
  let timer
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`subscription ${sub.pubname} was not ready`)), timeoutMs)
  })
  try {
    await Promise.race([sub.ready(), timeout])
  } finally {
    clearTimeout(timer)
  }
}
