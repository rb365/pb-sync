// Measures the single relay binary. Writes docs/RESULTS.md.
import { spawn } from 'node:child_process'
import { mkdtemp, readFile, rm, stat } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { messageId, mutators, openZero, queries, stateName, waitState, watch } from '../e2e/zero-client.mjs'

const port = Number(process.env.RELAY_PORT ?? 47222)
const bin = process.env.RELAY_BIN ?? join(process.cwd(), 'bin/relay')
const base = `http://127.0.0.1:${port}`
const outPath = join(process.cwd(), 'docs/RESULTS.md')

const hardware = await collectHardware()
const binaryBytes = (await stat(bin)).size

const dir = await mkdtemp(join(tmpdir(), 'relay-bench-'))
const started = performance.now()
const child = spawn(bin, ['serve', '--http', `127.0.0.1:${port}`, '--dir', dir], {
  stdio: ['ignore', 'pipe', 'pipe'],
})
let log = ''
child.stdout.on('data', (chunk) => {
  log += chunk.toString()
})
child.stderr.on('data', (chunk) => {
  log += chunk.toString()
})

/** @type {import('@rocicorp/zero').Zero[]} */
const zeros = []
try {
  await waitHealth()
  const coldMs = performance.now() - started
  await sleep(1000)
  const rss = await readRss(child.pid)

  const latency = await measureLatency()
  const burst = await measureBurst()
  const initial = await measureInitial()
  const catchup = await measureCatchup()

  const md = render({
    hardware,
    binaryBytes,
    coldMs,
    rss,
    latency,
    burst,
    initial,
    catchup,
  })
  const { writeFile } = await import('node:fs/promises')
  await writeFile(outPath, md)
  console.log(md)
} catch (error) {
  console.error(error)
  console.error(log.slice(-8000))
  process.exitCode = 1
} finally {
  for (const zero of zeros) {
    try {
      await zero.close()
    } catch {
      // closed
    }
  }
  child.kill('SIGTERM')
  await new Promise((resolve) => child.once('exit', resolve))
  await rm(dir, { recursive: true, force: true })
}

async function waitHealth() {
  const deadline = Date.now() + 20000
  while (Date.now() < deadline) {
    if (child.exitCode != null) throw new Error(`server exited early\n${log}`)
    try {
      const response = await fetch(`${base}/healthz`)
      if (response.ok) return
    } catch {
      // not up yet
    }
    await sleep(20)
  }
  throw new Error(`cold start timed out\n${log}`)
}

async function measureLatency() {
  const a = openZero({ cacheURL: base, userID: 'benchlatencya', storageKey: 'lat-a' })
  const b = openZero({ cacheURL: base, userID: 'benchlatencyb', storageKey: 'lat-b' })
  zeros.push(a, b)
  const viewB = watch(b, queries.message.byChannel({ channelID: 'general' }))
  await viewB.wait((rows, type) => type === 'complete' && rows.length > 0)
  await a.mutate(mutators.author.ensure({ id: 'benchlatencya', name: 'Bench' })).server
  const samples = []
  for (let i = 0; i < 200; i++) {
    const id = messageId()
    const body = `latency ${i} ${id}`
    const t0 = performance.now()
    const pending = a.mutate(
      mutators.message.send({
        id,
        channelID: 'general',
        authorID: 'benchlatencya',
        body,
        createdAt: Date.now(),
      }),
    )
    await pending.client
    await viewB.wait((rows) => rows.some((row) => row.id === id), 10000)
    samples.push(performance.now() - t0)
  }
  samples.sort((x, y) => x - y)
  viewB.destroy()
  return { p50: samples[Math.floor(samples.length * 0.5)], p95: samples[Math.floor(samples.length * 0.95)] }
}

async function measureBurst() {
  const a = openZero({ cacheURL: base, userID: 'benchbursta', storageKey: 'burst-a' })
  const b = openZero({ cacheURL: base, userID: 'benchburstb', storageKey: 'burst-b' })
  zeros.push(a, b)
  const viewB = watch(b, queries.message.byChannel({ channelID: 'general' }))
  await viewB.wait((rows, type) => type === 'complete')
  await a.mutate(mutators.author.ensure({ id: 'benchbursta', name: 'Burst' })).server
  const ids = []
  const t0 = performance.now()
  const handles = []
  for (let i = 0; i < 1000; i++) {
    const id = messageId()
    ids.push(id)
    handles.push(
      a.mutate(
        mutators.message.send({
          id,
          channelID: 'general',
          authorID: 'benchbursta',
          body: `burst ${i}`,
          createdAt: Date.now() + i,
        }),
      ),
    )
  }
  await Promise.all(handles.map((handle) => handle.client))
  const localMs = performance.now() - t0
  const servers = await Promise.all(handles.map((handle) => handle.server))
  const failed = servers.find((result) => result.type !== 'success')
  if (failed) throw new Error(`burst mutation failed ${JSON.stringify(failed)}`)
  await viewB.wait((rows) => rows.some((row) => row.id === ids[ids.length - 1]), 60000)
  const totalMs = performance.now() - t0
  viewB.destroy()
  return {
    localMs,
    convergeMs: totalMs,
    perSec: 1000 / (totalMs / 1000),
  }
}

async function measureInitial() {
  await resetStats()
  const seedStarted = performance.now()
  const seeded = await seed({ messages: 5000, channelID: 'bench', authorID: 'benchbot', separate: false })
  const seedMs = performance.now() - seedStarted
  await resetStats()
  const t0 = performance.now()
  const reader = openZero({ cacheURL: base, userID: 'benchload', storageKey: 'load' })
  zeros.push(reader)
  const view = watch(reader, queries.message.byChannel({ channelID: 'bench' }))
  const rows = await view.wait((data, type) => type === 'complete' && data.length === 120, 30000)
  const loadMs = performance.now() - t0
  const stats = await getStats()
  const newest = Math.max(...rows.map((row) => row.createdAt))
  const oldest = Math.min(...rows.map((row) => row.createdAt))
  view.destroy()
  return { seedMs, loadMs, rows: rows.length, newest, oldest, stats, seeded }
}

async function measureCatchup() {
  const reader = openZero({ cacheURL: base, userID: 'benchcatch', storageKey: 'catch' })
  zeros.push(reader)
  const view = watch(reader, queries.message.byChannel({ channelID: 'bench' }))
  const before = await view.wait((data, type) => type === 'complete' && data.length === 120, 30000)
  const previousNewest = Math.max(...before.map((row) => row.createdAt))
  const paused = await fetch(`${base}/api/pause-sockets`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ ms: 60000 }),
  })
  if (!paused.ok) throw new Error(`pause failed ${paused.status}`)
  await waitState(reader, ['connecting', 'disconnected'], 5000)
  const seedStarted = performance.now()
  await seed({ messages: 500, channelID: 'bench', authorID: 'benchbot', separate: true })
  const seedMs = performance.now() - seedStarted
  await fetch(`${base}/api/resume-sockets`, { method: 'POST' })
  await resetStats()
  const t0 = performance.now()
  await waitState(reader, ['connected'], 20000)
  const connectedMs = performance.now() - t0
  await view.wait(
    (data, type) => type === 'complete' && data.length === 120 && Math.max(...data.map((row) => row.createdAt)) > previousNewest,
    30000,
  )
  const catchMs = performance.now() - t0
  const stats = await getStats()
  view.destroy()
  return { seedMs, connectedMs, catchMs, stats, state: stateName(reader) }
}

async function seed(body) {
  const response = await fetch(`${base}/api/bench/seed`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  })
  const json = await response.json()
  if (!response.ok) throw new Error(`seed failed ${response.status} ${JSON.stringify(json)}`)
  return json
}

async function resetStats() {
  await fetch(`${base}/api/bench/stats/reset`, { method: 'POST' })
}

async function getStats() {
  const response = await fetch(`${base}/api/bench/stats`)
  return response.json()
}

async function readRss(pid) {
  const text = await readFile(`/proc/${pid}/status`, 'utf8')
  const line = text.split('\n').find((row) => row.startsWith('VmRSS:'))
  const kb = Number(line?.split(/\s+/)[1] ?? 0)
  return kb
}

async function collectHardware() {
  const [os, cpuinfo, meminfo, nproc] = await Promise.all([
    readFile('/proc/sys/kernel/osrelease', 'utf8').catch(() => ''),
    readFile('/proc/cpuinfo', 'utf8').catch(() => ''),
    readFile('/proc/meminfo', 'utf8').catch(() => ''),
    readFile('/proc/cpuinfo', 'utf8').catch(() => ''),
  ])
  const model = cpuinfo.match(/model name\s*:\s*(.*)/)?.[1] ?? 'unknown'
  const cores = (nproc.match(/processor\s*:/g) ?? []).length
  const mem = meminfo.match(/MemTotal:\s+(\d+)/)?.[1] ?? '0'
  const uname = (await exec('uname -srm')).trim()
  return {
    uname,
    kernel: os.trim(),
    cpu: model.trim(),
    cores,
    memKiB: Number(mem),
  }
}

function exec(command) {
  return new Promise((resolve) => {
    const child = spawn('sh', ['-c', command], { stdio: ['ignore', 'pipe', 'ignore'] })
    let out = ''
    child.stdout.on('data', (chunk) => {
      out += chunk.toString()
    })
    child.on('exit', () => resolve(out))
  })
}

function render(result) {
  const mb = (result.binaryBytes / (1024 * 1024)).toFixed(2)
  const rssMb = (result.rss / 1024).toFixed(1)
  const memGb = (result.hardware.memKiB / 1024 / 1024).toFixed(1)
  return `# Results

Hardware: \`${result.hardware.uname}\`, ${result.hardware.cores} cores, ${result.hardware.cpu}, ${memGb} GiB RAM.
Client: \`@rocicorp/zero@1.11.3\` (sync protocol 53). Server: one \`relay\` process, SQLite, no Postgres and no zero-cache.

| Metric | Result |
| --- | --- |
| Binary size | ${mb} MiB (${result.binaryBytes} bytes) |
| Idle RSS | ${rssMb} MiB (${result.rss} KiB), 1s after first /healthz |
| Cold start to first /healthz | ${result.coldMs.toFixed(1)} ms |
| Write to second client, 200 sends | p50 ${result.latency.p50.toFixed(1)} ms, p95 ${result.latency.p95.toFixed(1)} ms |
| 1,000-message burst | ${result.burst.perSec.toFixed(1)} msg/s until the second client saw the newest note (${result.burst.convergeMs.toFixed(0)} ms, local mutators ${result.burst.localMs.toFixed(0)} ms) |
| Initial load, newest 120 of 5,000 | ${result.initial.loadMs.toFixed(1)} ms, ${result.initial.rows} rows, max poke rows ${result.initial.stats.maxRows} (seed ${result.initial.seedMs.toFixed(0)} ms) |
| Reconnect catch-up after 500 missed | ${result.catchup.catchMs.toFixed(1)} ms from reconnect window to a complete newest-120, max poke rows ${result.catchup.stats.maxRows} (seed while sockets were dropped ${result.catchup.seedMs.toFixed(0)} ms) |

The channel query is \`orderBy createdAt desc limit 120\`. A burst of 1,000 and a catch-up of 500 therefore converge on a new window of 120, not on every missed row. \`max poke rows\` is the largest \`rowsPatch\` the server wrote during that phase. It should stay near 120 on the initial load (messages plus the author and channel rows the other queries ask for) and near 240 on catch-up (deletes for rows that fell out of the window, plus the new rows). A full-table poke would be thousands of rows.

Seed of the 5,000 messages was one replica version (\`separate: false\`). The 500 missed messages were one version each (\`separate: true\`).
`
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}
