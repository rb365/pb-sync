import { spawn, execFile } from 'node:child_process'
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { readFileSync, statSync } from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { promisify } from 'node:util'
import { fileURLToPath } from 'node:url'
import {
  freePort,
  openClient,
  randomId,
  ready,
  startServer,
  untilEvent,
  waitForDoc,
} from '../e2e/support.mjs'

const execFileAsync = promisify(execFile)
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const bin = path.join(root, 'pocket-ddp')

function quantile(values, p) {
  const xs = [...values].sort((a, b) => a - b)
  const idx = Math.min(xs.length - 1, Math.max(0, Math.ceil(p * xs.length) - 1))
  return xs[idx]
}

function median(values) {
  return quantile(values, 0.5)
}

function round(n) {
  return Math.round(n * 100) / 100
}

function rssKb(pid) {
  const text = readFileSync(`/proc/${pid}/status`, 'utf8')
  const match = text.match(/VmRSS:\s+(\d+)\s+kB/)
  if (!match) throw new Error('VmRSS missing')
  return Number(match[1])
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

async function coldSample(binary) {
  const dir = await mkdtemp(path.join(os.tmpdir(), 'pocket-ddp-cold-'))
  const port = await freePort()
  const child = spawn(binary, ['serve', '--http', `127.0.0.1:${port}`, '--dir', dir], {
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let logs = ''
  child.stdout.on('data', (chunk) => {
    logs += chunk
  })
  child.stderr.on('data', (chunk) => {
    logs += chunk
  })
  const started = performance.now()
  const deadline = Date.now() + 20000
  let ok = false
  let last = ''
  try {
    while (Date.now() < deadline) {
      if (child.exitCode != null) break
      try {
        const res = await fetch(`http://127.0.0.1:${port}/api/health`)
        if (res.ok) {
          ok = true
          break
        }
        last = `${res.status}`
      } catch (err) {
        last = String(err)
      }
      await new Promise((resolve) => setTimeout(resolve, 20))
    }
    if (!ok) throw new Error(`cold start failed: ${last}\n${logs}`)
    return performance.now() - started
  } finally {
    await stopChild(child)
    await rm(dir, { recursive: true, force: true })
  }
}

async function makeChannel(client, name) {
  const id = randomId()
  const result = await client.call('createChannel', { id, name })
  if (result?.id !== id) throw new Error(`createChannel failed: ${JSON.stringify(result)}`)
  return id
}

async function main() {
  console.log('building')
  await execFileAsync('go', ['build', '-o', bin, '.'], {
    cwd: root,
    env: { ...process.env, CGO_ENABLED: '0' },
  })
  const binaryBytes = statSync(bin).size

  console.log('cold start')
  const cold = []
  for (let i = 0; i < 5; i++) {
    const ms = await coldSample(bin)
    cold.push(ms)
    console.log(`  cold ${i + 1}: ${round(ms)} ms`)
  }

  console.log('idle rss')
  const srv = await startServer(bin, { seed: true })
  await new Promise((resolve) => setTimeout(resolve, 1000))
  const idleRss = rssKb(srv.pid())
  console.log(`  rss ${idleRss} kB`)

  const writer = openClient(srv.base, { reconnectInterval: 200 })
  const reader = openClient(srv.base, { reconnectInterval: 200 })
  try {
    await untilEvent(writer, 'connected')
    await untilEvent(reader, 'connected')

    console.log('seeding 5000')
    const loadChannel = await makeChannel(writer, 'Load')
    const seeded = await writer.call('seedMessages', { channelId: loadChannel, count: 5000, prefix: 'fixture' })
    if (seeded?.inserted !== 5000) throw new Error(`seed failed ${JSON.stringify(seeded)}`)

    console.log('initial load')
    const loads = []
    for (let i = 0; i < 5; i++) {
      const loader = openClient(srv.base)
      await untilEvent(loader, 'connected')
      const started = performance.now()
      const sub = loader.subscribe('messages', loadChannel, 120)
      await ready(loader, sub)
      const ms = performance.now() - started
      const docs = loader.collection('messages').fetch().filter((doc) => doc.channelId === loadChannel)
      if (docs.length !== 120) throw new Error(`expected 120 messages, got ${docs.length}`)
      const bodies = new Set(docs.map((doc) => doc.body))
      if (!bodies.has('fixture 4999')) throw new Error('newest message missing from the window')
      if (bodies.has('fixture 0')) throw new Error('oldest message leaked into the newest 120')
      loads.push(ms)
      await loader.disconnect()
      console.log(`  load ${i + 1}: ${round(ms)} ms`)
    }

    console.log('latency')
    const latencyChannel = await makeChannel(writer, 'Latency')
    const writerLatency = writer.subscribe('messages', latencyChannel, 300)
    const readerLatency = reader.subscribe('messages', latencyChannel, 300)
    await ready(writer, writerLatency)
    await ready(reader, readerLatency)
    const latency = []
    for (let i = 0; i < 200; i++) {
      const id = randomId()
      const seen = waitForDoc(reader, 'messages', id, 20000)
      const started = performance.now()
      const call = writer.call('sendMessage', {
        id,
        channelId: latencyChannel,
        author: 'wire',
        body: `latency ${i}`,
      })
      await seen
      latency.push(performance.now() - started)
      await call
    }
    console.log(`  p50 ${round(median(latency))} ms  p95 ${round(quantile(latency, 0.95))} ms`)

    console.log('burst')
    const burstChannel = await makeChannel(writer, 'Burst')
    const writerBurst = writer.subscribe('messages', burstChannel, 1200)
    const readerBurst = reader.subscribe('messages', burstChannel, 1200)
    await ready(writer, writerBurst)
    await ready(reader, readerBurst)
    const ids = Array.from({ length: 1000 }, () => randomId())
    const wanted = new Set(ids)
    let seen = 0
    const allSeen = new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        changes.stop()
        reject(new Error(`burst delivered ${seen}/1000`))
      }, 120000)
      const changes = reader.on('added', (message) => {
        if (message.collection !== 'messages' || !wanted.has(message.id)) return
        seen += 1
        if (seen === 1000) {
          clearTimeout(timer)
          changes.stop()
          resolve()
        }
      })
    })
    const burstStarted = performance.now()
    const calls = Promise.all(
      ids.map((id, index) =>
        writer.call('sendMessage', {
          id,
          channelId: burstChannel,
          author: 'wire',
          body: `burst ${index}`,
        }),
      ),
    )
    await Promise.all([calls, allSeen])
    const burstMs = performance.now() - burstStarted
    console.log(`  burst ${round(burstMs)} ms`)

    console.log('catch-up')
    const catchups = []
    for (let i = 0; i < 3; i++) {
      const channelId = await makeChannel(writer, `Catch-up ${i + 1}`)
      const catcher = openClient(srv.base, { reconnectInterval: 60000 })
      await untilEvent(catcher, 'connected')
      const sub = catcher.subscribe('messages', channelId, 500)
      await ready(catcher, sub)
      await catcher.disconnect()
      const missed = await writer.call('seedMessages', {
        channelId,
        count: 500,
        prefix: `missed${i}`,
      })
      if (missed?.inserted !== 500) throw new Error(`catch-up seed failed ${JSON.stringify(missed)}`)
      const started = performance.now()
      const up = untilEvent(catcher, 'connected', 15000)
      await catcher.connect()
      await up
      const deadline = Date.now() + 20000
      let count = 0
      while (Date.now() < deadline) {
        count = catcher.collection('messages').fetch().filter((doc) => doc.channelId === channelId).length
        if (count >= 500 && sub.isReady()) break
        await new Promise((resolve) => setTimeout(resolve, 20))
      }
      if (count < 500 || !sub.isReady()) throw new Error(`catch-up saw ${count}, ready=${sub.isReady()}`)
      const ms = performance.now() - started
      catchups.push(ms)
      await catcher.disconnect()
      console.log(`  catch-up ${i + 1}: ${round(ms)} ms`)
    }

    const cpu = os.cpus()[0]?.model ?? 'unknown'
    const memKb = Number(readFileSync('/proc/meminfo', 'utf8').match(/MemTotal:\s+(\d+)/)?.[1] ?? 0)
    let goVersion = ''
    try {
      const { stdout } = await execFileAsync('go', ['version'])
      goVersion = stdout.trim()
    } catch {
      goVersion = 'unknown'
    }

    const result = {
      binaryBytes,
      idleRssKb: idleRss,
      coldMs: cold,
      coldMedianMs: median(cold),
      latencyMs: latency,
      latencyP50: median(latency),
      latencyP95: quantile(latency, 0.95),
      burstMs,
      burstPerSec: 1000 / (burstMs / 1000),
      loadMs: loads,
      loadMedianMs: median(loads),
      catchupMs: catchups,
      catchupMedianMs: median(catchups),
      cpu,
      cores: os.cpus().length,
      memKb,
      platform: `${os.type()} ${os.release()} ${os.arch()}`,
      goVersion,
    }

    await mkdir(path.join(root, 'docs'), { recursive: true })
    await writeFile(path.join(root, 'bench', 'last-run.json'), JSON.stringify(result, null, 2))
    await writeFile(path.join(root, 'docs', 'RESULTS.md'), render(result))
    console.log('wrote docs/RESULTS.md')
  } finally {
    await writer.disconnect().catch(() => {})
    await reader.disconnect().catch(() => {})
    await srv.stop()
  }
}

function render(r) {
  const mib = (bytes) => round(bytes / (1024 * 1024))
  return `# Meteor DDP on PocketBase — results

Measured on this machine with \`node bench/run.mjs\` after \`CGO_ENABLED=0 go build -o pocket-ddp .\`.
The bench process is the only client of a fresh data directory. \`DDP_SEED=1\` enables the \`seedMessages\` method used to insert fixtures. Nothing else was running the workload.

| | |
| --- | --- |
| Machine | ${r.cpu} |
| Cores | ${r.cores} |
| Memory | ${round(r.memKb / 1024)} MiB |
| OS | ${r.platform} |
| Go | ${r.goVersion} |
| Node | ${process.version} |

| Measurement | Result |
| --- | --- |
| Binary size (\`pocket-ddp\`, \`-s\`/\`-w\` not used) | ${r.binaryBytes} bytes (${mib(r.binaryBytes)} MiB) |
| Idle RSS, 1s after first healthy response, no sockets | ${r.idleRssKb} kB (${mib(r.idleRssKb * 1024)} MiB) |
| Cold start to first \`/api/health\` 200, median of 5 | ${round(r.coldMedianMs)} ms |
| Write → second client, 200 sequential sends, p50 | ${round(r.latencyP50)} ms |
| Write → second client, 200 sequential sends, p95 | ${round(r.latencyP95)} ms |
| 1,000-message burst, both clients subscribed, until the second client has all 1,000 | ${round(r.burstMs)} ms (${round(r.burstPerSec)} msg/s) |
| Initial load, newest 120 of 5,000, median of 5 | ${round(r.loadMedianMs)} ms |
| Reconnect catch-up of 500 missed messages, median of 3 | ${round(r.catchupMedianMs)} ms |

Cold start samples (ms): ${r.coldMs.map(round).join(', ')}.

Initial load samples (ms): ${r.loadMs.map(round).join(', ')}.

Catch-up samples (ms): ${r.catchupMs.map(round).join(', ')}.

Latency samples are nearest-rank percentiles over 200 round trips. Each sample starts just before \`sendMessage\` and stops when the other client's collection emits the new document. The call is awaited before the next send, so the numbers are one-in-flight, not a pipelined queue. The burst does the opposite: 1,000 \`sendMessage\` calls are issued together and the clock stops when the second client has observed all 1,000 \`added\` messages and every method result has returned.

Initial load subscribes with limit 120 and checks that \`fixture 4999\` is present and \`fixture 0\` is not. Catch-up subscribes with limit 500, disconnects, inserts 500 rows, reconnects, and stops when that subscription is ready and all 500 documents are in the local collection. Idle RSS is \`VmRSS\` from \`/proc/<pid>/status\`.
`
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
