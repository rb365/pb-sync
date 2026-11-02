// Sable bench. Stock y-websocket 3.1 + Yjs 13 against the PocketBase binary.
//
// Methodology (one process, one fresh data dir, port 8743):
//   cold start  — spawn to the first HTTP 200 from GET /api/health.
//                 Fresh includes PocketBase's own migrations. Restart is
//                 five more starts on that same directory; we report min,
//                 median, and max.
//   idle RSS    — VmRSS of that restarted process with no clients, sampled
//                 two seconds after /api/health.
//   latency     — 40 warmup Y.Array pushes (so the first compaction has
//                 already run), then 200 more, one at a time. The clock
//                 starts at the local push and stops when the other
//                 client's Y.Array observe sees that id. Nearest-rank
//                 percentile: index ceil(p*n)-1 on the sorted sample.
//   burst       — 1,000 pushes in a tight loop (each push is its own Yjs
//                 transaction). Throughput is 1000 / seconds until the
//                 other client's array length catches up. "encode" is how
//                 long the sender's loop itself took.
//   initial load — seed 5,000 messages into one document, wait until a
//                 probe client has all of them, then time a fresh client's
//                 sync. Yjs cannot ask
//                 for the newest 120 of that document; the client receives
//                 the whole thing. The split figure is the same protocol
//                 against one 120-message document, after the 5,000
//                 messages have also been written as 42 documents of 120
//                 (5,040). That is the cost of loading the newest page if
//                 the app splits the log itself.
//   catch-up    — two clients sync, one disconnects, the other commits 500
//                 messages, a probe confirms the server has them, then the
//                 offline client reconnects. The room stays in memory
//                 (idle eviction is two minutes). Time is reconnect to
//                 local length.
//
// Writes bench/last.json. Does not print a stable table; docs/RESULTS.md
// is filled from that file.

import { spawn } from 'node:child_process'
import { mkdir, mkdtemp, rm, stat, writeFile } from 'node:fs/promises'
import { readFileSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { performance } from 'node:perf_hooks'
import { fileURLToPath } from 'node:url'

import * as Y from 'yjs'
import { WebsocketProvider } from 'y-websocket'

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const bin = path.join(root, 'sable')
const port = 8743
const base = `http://127.0.0.1:${port}`
const wsBase = `ws://127.0.0.1:${port}/yjs`

const result = {
  startedAt: new Date().toISOString(),
  hardware: hardware(),
  binary: {},
  coldStart: {},
  idle: {},
  latency: {},
  burst: {},
  initialLoad: {},
  catchup: {},
}

let child
let childLog = ''

try {
  result.binary = await binarySize()
  const dir = await mkdtemp(path.join(os.tmpdir(), 'sable-bench-'))
  result.dataDir = dir
  try {
    const fresh = await boot(dir)
    result.coldStart.freshMs = round(fresh.ms)
    await stopChild()

    const restarts = []
    for (let i = 0; i < 5; i++) {
      const again = await boot(dir)
      restarts.push(again.ms)
      if (i < 4) await stopChild()
    }
    restarts.sort((a, b) => a - b)
    result.coldStart.restartMs = restarts.map(round)
    result.coldStart.restartMinMs = round(restarts[0])
    result.coldStart.restartMedianMs = round(median(restarts))
    result.coldStart.restartMaxMs = round(restarts[restarts.length - 1])

    await delay(2000)
    result.idle = rss(child.pid)
    result.idle.note = 'VmRSS with no websocket clients, 2s after /api/health on a restarted data dir'

    await latency()
    await burst()
    await initialLoad()
    await catchup()
  } finally {
    await stopChild()
    await rm(dir, { recursive: true, force: true })
  }
  result.ok = true
} catch (err) {
  result.ok = false
  result.error = String(err && err.stack ? err.stack : err)
  result.serverLog = childLog.slice(-4000)
  console.error(result.error)
  if (result.serverLog) console.error(result.serverLog)
} finally {
  await stopChild()
  const out = path.join(root, 'bench', 'last.json')
  await mkdir(path.dirname(out), { recursive: true })
  await writeFile(out, JSON.stringify(result, null, 2) + '\n')
  console.log(JSON.stringify(result, null, 2))
  if (!result.ok) process.exit(1)
}

function hardware() {
  const cpuinfo = readFileSync('/proc/cpuinfo', 'utf8')
  const model = cpuinfo.match(/model name\s*:\s*(.*)/)?.[1] ?? os.cpus()[0]?.model ?? ''
  const meminfo = readFileSync('/proc/meminfo', 'utf8')
  const memTotalKiB = Number(meminfo.match(/MemTotal:\s+(\d+)/)?.[1] ?? 0)
  let balloonKiB = null
  try {
    const vmstat = readFileSync('/proc/vmstat', 'utf8')
    const inflate = Number(vmstat.match(/balloon_inflate\s+(\d+)/)?.[1] ?? 0)
    const deflate = Number(vmstat.match(/balloon_deflate\s+(\d+)/)?.[1] ?? 0)
    balloonKiB = (inflate - deflate) * 4
  } catch {
    balloonKiB = null
  }
  return {
    uname: `${os.type()} ${os.release()} ${os.arch()}`,
    cpuModel: model.trim(),
    cpus: os.cpus().length,
    memTotalMiB: Math.round(memTotalKiB / 1024),
    balloonKiB,
    go: process.env.GO_VERSION || '',
    node: process.version,
  }
}

async function binarySize() {
  const file = await stat(bin)
  const ui = await dirBytes(path.join(root, 'pb_public'))
  return {
    bytes: file.size,
    uiBytes: ui,
    path: 'sable',
    build: 'CGO_ENABLED=0 go build -o sable .',
  }
}

async function dirBytes(dir) {
  let total = 0
  const { readdir } = await import('node:fs/promises')
  const entries = await readdir(dir, { withFileTypes: true })
  for (const entry of entries) {
    const full = path.join(dir, entry.name)
    if (entry.isDirectory()) total += await dirBytes(full)
    else total += (await stat(full)).size
  }
  return total
}

function boot(dir) {
  const t0 = performance.now()
  childLog = ''
  child = spawn(bin, ['serve', '--http', `127.0.0.1:${port}`, '--dir', dir], {
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  const take = (buf) => {
    childLog += buf.toString()
    if (childLog.length > 12000) childLog = childLog.slice(-8000)
  }
  child.stdout.on('data', take)
  child.stderr.on('data', take)
  child.on('exit', (code) => {
    if (code) childLog += `\nexit ${code}\n`
  })
  return waitHealth(t0)
}

async function waitHealth(t0) {
  const deadline = performance.now() + 20000
  let last = ''
  while (performance.now() < deadline) {
    if (child.exitCode !== null) break
    try {
      const res = await fetch(`${base}/api/health`)
      if (res.ok) return { ms: performance.now() - t0 }
      last = `status ${res.status}`
    } catch (err) {
      last = String(err.cause || err.message || err)
    }
    await delay(5)
  }
  throw new Error(`server did not answer /api/health: ${last}\n${childLog}`)
}

async function stopChild() {
  if (!child || child.exitCode !== null) return
  const proc = child
  proc.kill('SIGTERM')
  await Promise.race([
    new Promise((resolve) => proc.once('exit', resolve)),
    delay(5000).then(() => {
      if (proc.exitCode === null) proc.kill('SIGKILL')
    }),
  ])
  child = null
}

function rss(pid) {
  const status = readFileSync(`/proc/${pid}/status`, 'utf8')
  const grab = (key) => {
    const match = status.match(new RegExp(`^${key}:\\s+(\\d+)`, 'm'))
    return match ? Number(match[1]) : null
  }
  return {
    pid,
    vmRssKiB: grab('VmRSS'),
    vmHwmKiB: grab('VmHWM'),
    vmSizeKiB: grab('VmSize'),
    threads: grab('Threads'),
  }
}

function openRoom(room) {
  const doc = new Y.Doc()
  let markSynced
  const synced = new Promise((resolve) => {
    markSynced = resolve
  })
  const provider = new WebsocketProvider(wsBase, room, doc, {
    connect: true,
    disableBc: true,
    maxBackoffTime: 1000,
  })
  provider.on('sync', (state) => {
    if (state) markSynced()
  })
  const messages = doc.getArray('messages')
  return {
    doc,
    provider,
    messages,
    synced,
    destroy() {
      provider.destroy()
      doc.destroy()
    },
  }
}

function waitLength(array, n, ms = 60000) {
  return new Promise((resolve, reject) => {
    let settled = false
    const finish = (err) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      array.unobserve(obs)
      if (err) reject(err)
      else resolve()
    }
    const obs = () => {
      if (array.length >= n) finish()
    }
    const timer = setTimeout(() => finish(new Error(`length ${array.length} < ${n}`)), ms)
    array.observe(obs)
    if (array.length >= n) finish()
  })
}

function waitId(array, id, ms = 10000) {
  const has = () => {
    const n = array.length
    for (let i = n - 1; i >= 0 && i >= n - 8; i--) {
      if (array.get(i)?.id === id) return true
    }
    return false
  }
  return new Promise((resolve, reject) => {
    let settled = false
    const finish = (err) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      array.unobserve(obs)
      if (err) reject(err)
      else resolve()
    }
    const obs = () => {
      if (has()) finish()
    }
    const timer = setTimeout(() => finish(new Error(`missing ${id}`)), ms)
    array.observe(obs)
    if (has()) finish()
  })
}

function push(array, id, i) {
  array.push([{ id, author: 'bench', text: `message ${i} — the quick brown fox`, ts: i }])
}

async function latency() {
  const a = openRoom('bench/latency')
  const b = openRoom('bench/latency')
  try {
    await Promise.all([a.synced, b.synced])
    for (let i = 0; i < 40; i++) {
      const id = `warm-${i}`
      const pending = waitId(b.messages, id)
      push(a.messages, id, i)
      await pending
    }
    const samples = []
    for (let i = 0; i < 200; i++) {
      const id = `lat-${i}`
      const pending = waitId(b.messages, id)
      const t0 = performance.now()
      push(a.messages, id, i)
      await pending
      samples.push(performance.now() - t0)
    }
    samples.sort((x, y) => x - y)
    const sum = samples.reduce((acc, n) => acc + n, 0)
    result.latency = {
      n: samples.length,
      warmup: 40,
      p50Ms: round(quantile(samples, 0.5)),
      p95Ms: round(quantile(samples, 0.95)),
      minMs: round(samples[0]),
      maxMs: round(samples[samples.length - 1]),
      meanMs: round(sum / samples.length),
    }
  } finally {
    a.destroy()
    b.destroy()
  }
}

async function burst() {
  const a = openRoom('bench/burst')
  const b = openRoom('bench/burst')
  try {
    await Promise.all([a.synced, b.synced])
    const pending = waitLength(b.messages, 1000, 60000)
    const t0 = performance.now()
    for (let i = 0; i < 1000; i++) push(a.messages, `burst-${i}`, i)
    const encodeMs = performance.now() - t0
    await pending
    const e2eMs = performance.now() - t0
    result.burst = {
      messages: 1000,
      encodeMs: round(encodeMs),
      e2eMs: round(e2eMs),
      perSecond: round(1000 / (e2eMs / 1000)),
    }
  } finally {
    a.destroy()
    b.destroy()
  }
}

async function initialLoad() {
  const whole = await seed('bench/history', 5000)
  const wholeStorage = await waitCompact('bench/history')
  const t0 = performance.now()
  const loader = openRoom('bench/history')
  try {
    await waitLength(loader.messages, 5000, 60000)
    result.initialLoad.wholeDoc = {
      messages: 5000,
      syncMs: round(performance.now() - t0),
      seedMs: round(whole.seedMs),
      storage: wholeStorage,
    }
  } finally {
    loader.destroy()
  }

  const chunkSeedStart = performance.now()
  for (let c = 0; c < 41; c++) {
    const name = `bench/chunk/${String(c).padStart(2, '0')}`
    await seed(name, 120)
  }
  const latest = 'bench/chunk/41'
  await seed(latest, 120)
  const seedMs = performance.now() - chunkSeedStart
  const t1 = performance.now()
  const page = openRoom(latest)
  let newestSyncMs
  try {
    await waitLength(page.messages, 120, 30000)
    newestSyncMs = performance.now() - t1
  } finally {
    page.destroy()
  }
  const names = []
  for (let c = 0; c < 42; c++) names.push(`bench/chunk/${String(c).padStart(2, '0')}`)
  let settled = await sumStorage(names)
  for (let i = 0; i < 20 && settled.updates > 42 * 4; i++) {
    await delay(200)
    settled = await sumStorage(names)
  }
  result.initialLoad.splitDoc = {
    chunks: 42,
    perChunk: 120,
    totalMessages: 5040,
    newestSyncMs: round(newestSyncMs),
    seedMs: round(seedMs),
    latestStorage: await storage(latest),
    allChunks: settled,
  }
}

async function sumStorage(names) {
  let bytes = 0
  let updates = 0
  for (const name of names) {
    const stored = await storage(name)
    bytes += stored.bytes
    updates += stored.updates
  }
  return { bytes, updates }
}

async function seed(room, n) {
  const writer = openRoom(room)
  try {
    await writer.synced
    const t0 = performance.now()
    for (let i = 0; i < n; i++) {
      push(writer.messages, `s${i}`, i)
      if (i > 0 && i % 200 === 0) await delay(0)
    }
    const probe = openRoom(room)
    try {
      await waitLength(probe.messages, n, 120000)
      const ws = writer.provider.ws
      if (!ws || ws.readyState !== 1 || ws.bufferedAmount !== 0) {
        result.initialLoad.writerSocket = ws
          ? `ready=${ws.readyState} buffered=${ws.bufferedAmount}`
          : 'closed after the probe caught up'
      }
    } finally {
      probe.destroy()
    }
    return { seedMs: performance.now() - t0 }
  } finally {
    writer.destroy()
  }
}

async function catchup() {
  const room = 'bench/catchup'
  const a = openRoom(room)
  const b = openRoom(room)
  try {
    await Promise.all([a.synced, b.synced])
    const first = waitId(b.messages, 'base')
    push(a.messages, 'base', 0)
    await first
    b.provider.disconnect()
    await delay(50)
    for (let i = 0; i < 500; i++) push(a.messages, `miss-${i}`, i + 1)
    const probe = openRoom(room)
    try {
      await waitLength(probe.messages, 501, 60000)
    } finally {
      probe.destroy()
    }
    const stored = await waitCompact(room)
    const t0 = performance.now()
    b.provider.connect()
    await waitLength(b.messages, 501, 30000)
    result.catchup = {
      missed: 500,
      syncMs: round(performance.now() - t0),
      storage: stored,
    }
  } finally {
    a.destroy()
    b.destroy()
  }
}

async function storage(doc) {
  const res = await fetch(`${base}/api/yjs/storage?doc=${encodeURIComponent(doc)}`)
  if (!res.ok) throw new Error(await res.text())
  return res.json()
}

async function waitCompact(doc) {
  let last = await storage(doc)
  for (let i = 0; i < 40; i++) {
    if (last.updates <= 32) return last
    await delay(250)
    last = await storage(doc)
  }
  return last
}

function quantile(sorted, p) {
  const idx = Math.ceil(p * sorted.length) - 1
  return sorted[Math.max(0, Math.min(sorted.length - 1, idx))]
}

function median(values) {
  const mid = Math.floor(values.length / 2)
  if (values.length % 2) return values[mid]
  return (values[mid - 1] + values[mid]) / 2
}

function round(n) {
  return Math.round(n * 100) / 100
}

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}
