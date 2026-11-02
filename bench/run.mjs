// Measures the PocketBase Electric shape server. Writes bench/results.json.
//
//   node bench/run.mjs
//
// The default `go build` binary (unstripped) is what the timings use.
// A stripped binary is built only to record its size.

import { spawn, execFileSync } from 'node:child_process'
import { mkdtemp, rm, writeFile, readFile, stat } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join, dirname } from 'node:path'
import { performance } from 'node:perf_hooks'
import { fileURLToPath } from 'node:url'

import { Shape, ShapeStream } from '@electric-sql/client'

const root = dirname(dirname(fileURLToPath(import.meta.url)))
const goBin = process.env.POCKET_ELECTRIC_BIN
const port = Number(process.env.POCKET_ELECTRIC_PORT ?? 18297)
const base = `http://127.0.0.1:${port}`
const author = 'filamentauthor1'
const historyChannel = 'benchhistory0001'
const latencyChannel = 'benchlatency0001'
const burstChannel = 'benchburst000001'
const catchupChannel = 'benchcatchup0001'
const unstrippedPath = '/tmp/pocket-electric-bench'
const strippedPath = '/tmp/pocket-electric-stripped'

const log = (...args) => console.error(new Date().toISOString(), ...args)

function goEnv() {
  const home = process.env.HOME ?? ''
  return { ...process.env, PATH: `${home}/sdk/go/bin:${process.env.PATH ?? ''}` }
}

function sh(cmd) {
  return execFileSync('bash', ['-lc', cmd], { encoding: 'utf8' }).trim()
}

function percentile(samples, p) {
  const sorted = [...samples].sort((a, b) => a - b)
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))
  return sorted[idx]
}

function median(samples) {
  return percentile(samples, 50)
}

function pbAt(ms) {
  const iso = new Date(ms).toISOString()
  return `${iso.slice(0, 10)} ${iso.slice(11, 23)}Z`
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

async function readRss(pid) {
  const text = await readFile(`/proc/${pid}/status`, 'utf8')
  const rss = text.match(/^VmRSS:\s+(\d+)\s+kB/m)
  const hwm = text.match(/^VmHWM:\s+(\d+)\s+kB/m)
  return {
    rssKb: rss ? Number(rss[1]) : null,
    hwmKb: hwm ? Number(hwm[1]) : null,
  }
}

function startServer(binary, dir) {
  const child = spawn(binary, ['serve', `--http=127.0.0.1:${port}`, `--dir=${dir}`], {
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let text = ''
  const onData = (chunk) => {
    text += chunk
    if (text.length > 80_000) text = text.slice(-40_000)
  }
  child.stdout.on('data', onData)
  child.stderr.on('data', onData)
  child.log = () => text
  return child
}

async function stopServer(child) {
  if (!child || child.exitCode !== null || child.signalCode !== null) return
  child.kill('SIGKILL')
  await Promise.race([
    new Promise((resolve) => child.once('exit', resolve)),
    sleep(3000),
  ])
}

async function waitHealth(child) {
  const deadline = Date.now() + 15000
  let last = 'not started'
  while (Date.now() < deadline) {
    if (child.exitCode !== null) {
      throw new Error(`server exited ${child.exitCode}: ${child.log()}`)
    }
    try {
      const res = await fetch(`${base}/api/health`)
      if (res.ok) return
      last = `status ${res.status}`
    } catch (err) {
      last = err instanceof Error ? err.message : String(err)
    }
    await sleep(20)
  }
  throw new Error(`server did not become healthy: ${last}\n${child.log()}`)
}

async function postRecord(collection, body) {
  let last = ''
  for (let attempt = 0; attempt < 6; attempt++) {
    const res = await fetch(`${base}/api/collections/${collection}/records`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(body),
    })
    if (res.ok) return
    last = `${res.status} ${await res.text()}`
    if (attempt < 5 && /locked|busy|SQLITE_BUSY/i.test(last)) {
      await sleep(25 * (attempt + 1))
      continue
    }
    throw new Error(`${collection} ${last}`)
  }
  throw new Error(`${collection} ${last}`)
}

async function pool(count, limit, worker) {
  let cursor = 0
  async function run() {
    for (;;) {
      const index = cursor++
      if (index >= count) return
      await worker(index)
    }
  }
  await Promise.all(Array.from({ length: limit }, () => run()))
}

function openShape(channel, extra = {}) {
  const controller = new AbortController()
  const stream = new ShapeStream({
    url: `${base}/v1/shape`,
    signal: controller.signal,
    params: {
      table: 'messages',
      where: 'channel = $1',
      params: { '1': channel },
    },
    ...extra,
  })
  return { controller, stream, shape: new Shape(stream) }
}

function untilIds(shape, ids, ms) {
  const want = new Set(ids)
  const done = (rows) => {
    if (rows.length < want.size) return false
    let seen = 0
    for (const row of rows) {
      if (want.has(row.id)) seen++
    }
    return seen === want.size
  }
  if (done(shape.currentRows)) return Promise.resolve()
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      stop()
      let seen = 0
      for (const row of shape.currentRows) if (want.has(row.id)) seen++
      reject(new Error(`timed out with ${seen}/${want.size} rows; error=${shape.error}`))
    }, ms)
    const stop = shape.subscribe(({ rows }) => {
      if (done(rows)) {
        clearTimeout(timer)
        stop()
        resolve()
      }
    })
  })
}

async function ensureChannel(id, name) {
  await postRecord('channels', { id, name, topic: 'bench' })
}

async function insertMessage(channel, index, stampBase) {
  const id = crypto.randomUUID()
  await postRecord('messages', {
    id,
    body: `bench ${index}`,
    channel,
    author,
    created: pbAt(stampBase + index),
  })
  return id
}

async function buildBinaries() {
  if (goBin) {
    log('using existing binary', goBin)
    const info = await stat(goBin)
    return { binary: goBin, unstrippedBytes: info.size, strippedBytes: null, built: false }
  }
  log('go build (default)')
  execFileSync('go', ['build', '-o', unstrippedPath, '.'], { cwd: root, env: goEnv(), stdio: 'inherit' })
  log('go build -ldflags -s -w')
  execFileSync('go', ['build', '-ldflags', '-s -w', '-o', strippedPath, '.'], {
    cwd: root,
    env: goEnv(),
    stdio: 'inherit',
  })
  const unstripped = await stat(unstrippedPath)
  const stripped = await stat(strippedPath)
  return {
    binary: unstrippedPath,
    unstrippedBytes: unstripped.size,
    strippedBytes: stripped.size,
    built: true,
  }
}

async function coldStarts(binary) {
  const samples = []
  for (let i = 0; i < 5; i++) {
    const dir = await mkdtemp(join(tmpdir(), 'pocket-electric-cold-'))
    const child = startServer(binary, dir)
    const t0 = performance.now()
    try {
      await waitHealth(child)
      const ms = performance.now() - t0
      await sleep(1000)
      const rss = await readRss(child.pid)
      samples.push({ ms, rssKb: rss.rssKb, hwmKb: rss.hwmKb })
      log('cold', i, ms.toFixed(1), 'ms', 'rss', rss.rssKb, 'kB')
    } finally {
      await stopServer(child)
      await rm(dir, { recursive: true, force: true })
    }
  }
  return samples
}

function hardware() {
  let balloonPages = null
  try {
    const vm = sh('grep -E "^(balloon_inflate|balloon_deflate) " /proc/vmstat')
    const inflate = Number(vm.match(/balloon_inflate\s+(\d+)/)?.[1] ?? 0)
    const deflate = Number(vm.match(/balloon_deflate\s+(\d+)/)?.[1] ?? 0)
    balloonPages = inflate - deflate
  } catch {
    balloonPages = null
  }
  return {
    uname: sh('uname -srm'),
    cpu: sh("grep -m1 'model name' /proc/cpuinfo | cut -d: -f2").trim(),
    nproc: Number(sh('nproc')),
    memTotalKb: Number(sh("grep MemTotal /proc/meminfo | awk '{print $2}'")),
    memAvailableKb: Number(sh("grep MemAvailable /proc/meminfo | awk '{print $2}'")),
    balloonKiB: balloonPages === null ? null : balloonPages * 4,
    go: sh('export PATH="$HOME/sdk/go/bin:$PATH"; go version'),
    node: process.version,
  }
}

async function main() {
  const built = await buildBinaries()
  const hw = hardware()
  const cold = await coldStarts(built.binary)

  const dir = await mkdtemp(join(tmpdir(), 'pocket-electric-bench-'))
  const server = startServer(built.binary, dir)
  const controllers = []
  try {
    await waitHealth(server)
    log('seeding 5000 history rows before any message shape exists')
    await ensureChannel(historyChannel, 'History')
    const seedT0 = performance.now()
    await pool(5000, 32, (index) => insertMessage(historyChannel, index, Date.parse('2026-01-01T00:00:00.000Z')))
    const seedMs = performance.now() - seedT0
    log('seeded 5000 in', seedMs.toFixed(0), 'ms')

    const loadT0 = performance.now()
    const history = openShape(historyChannel, { log: 'changes_only' })
    controllers.push(history.controller)
    await history.shape.rows
    const snap = await history.stream.requestSnapshot({ orderBy: 'created DESC', limit: 120 })
    const initialLoadMs = performance.now() - loadT0
    if (snap.data.length !== 120) {
      throw new Error(`expected 120 snapshot rows, got ${snap.data.length}`)
    }
    const newest = snap.data[0]?.value?.created
    const oldestInPage = snap.data[119]?.value?.created
    log('initial load', initialLoadMs.toFixed(1), 'ms', newest, oldestInPage)

    await ensureChannel(latencyChannel, 'Latency')
    const writer = openShape(latencyChannel)
    const reader = openShape(latencyChannel)
    controllers.push(writer.controller, reader.controller)
    await writer.shape.rows
    await reader.shape.rows
    const latency = []
    for (let i = 0; i < 200; i++) {
      const id = crypto.randomUUID()
      const t0 = performance.now()
      await postRecord('messages', {
        id,
        body: `latency ${i}`,
        channel: latencyChannel,
        author,
        created: pbAt(Date.parse('2026-06-01T00:00:00.000Z') + i),
      })
      await untilIds(reader.shape, [id], 10000)
      latency.push(performance.now() - t0)
    }
    log('latency p50', percentile(latency, 50).toFixed(2), 'p95', percentile(latency, 95).toFixed(2))

    await ensureChannel(burstChannel, 'Burst')
    const burstSub = openShape(burstChannel)
    controllers.push(burstSub.controller)
    await burstSub.shape.rows
    const burstIds = Array.from({ length: 1000 }, () => crypto.randomUUID())
    const burstT0 = performance.now()
    const insertsDone = pool(1000, 32, (index) =>
      postRecord('messages', {
        id: burstIds[index],
        body: `burst ${index}`,
        channel: burstChannel,
        author,
        created: pbAt(Date.parse('2026-07-01T00:00:00.000Z') + index),
      }),
    ).then(() => performance.now() - burstT0)
    let burstSyncMs
    try {
      await untilIds(burstSub.shape, burstIds, 60000)
      burstSyncMs = performance.now() - burstT0
    } catch (err) {
      await insertsDone.catch(() => {})
      throw err
    }
    const burstInsertMs = await insertsDone
    log('burst sync', burstSyncMs.toFixed(0), 'ms inserts', burstInsertMs.toFixed(0), 'ms')

    await ensureChannel(catchupChannel, 'Catch-up')
    const catchSub = openShape(catchupChannel)
    controllers.push(catchSub.controller)
    await catchSub.shape.rows
    const resumeFrom = { offset: catchSub.shape.lastOffset, handle: catchSub.shape.handle }
    catchSub.controller.abort()
    const missed = []
    const missT0 = performance.now()
    await pool(500, 32, async (index) => {
      const id = crypto.randomUUID()
      missed.push(id)
      await postRecord('messages', {
        id,
        body: `missed ${index}`,
        channel: catchupChannel,
        author,
        created: pbAt(Date.parse('2026-08-01T00:00:00.000Z') + index),
      })
    })
    const missInsertMs = performance.now() - missT0
    const resumeT0 = performance.now()
    const resumed = openShape(catchupChannel, resumeFrom)
    controllers.push(resumed.controller)
    await resumed.shape.rows
    await untilIds(resumed.shape, missed, 20000)
    const catchupMs = performance.now() - resumeT0
    log('catch-up', catchupMs.toFixed(1), 'ms after', missInsertMs.toFixed(0), 'ms of writes')

    await sleep(1000)
    const after = await readRss(server.pid)

    const result = {
      measuredAt: new Date().toISOString(),
      client: '@electric-sql/client@1.5.28',
      hardware: hw,
      binary: {
        unstrippedBytes: built.unstrippedBytes,
        strippedBytes: built.strippedBytes,
        timedBinary: 'default go build (unstripped)',
      },
      coldStartMs: cold.map((sample) => sample.ms),
      coldStartMedianMs: median(cold.map((sample) => sample.ms)),
      idleRssKb: cold.map((sample) => sample.rssKb),
      idleRssMedianKb: median(cold.map((sample) => sample.rssKb)),
      idleHwmKb: cold.map((sample) => sample.hwmKb),
      rssAfterBenchKb: after.rssKb,
      historySeedMs: seedMs,
      initialLoadMs,
      initialLoadRows: snap.data.length,
      initialLoadNewest: newest,
      initialLoadOldestInPage: oldestInPage,
      initialLoadNote:
        'log=changes_only shape, then requestSnapshot orderBy created DESC limit 120. The 5000 rows were inserted before that shape existed, so the log was not a 5000-row snapshot.',
      latencyMs: {
        n: latency.length,
        min: Math.min(...latency),
        p50: percentile(latency, 50),
        p95: percentile(latency, 95),
        max: Math.max(...latency),
        method: 'nearest-rank, inclusive of the POST and the time until the second Shape sees the id. All 200 samples.',
      },
      burst: {
        rows: 1000,
        concurrency: 32,
        syncMs: burstSyncMs,
        insertMs: burstInsertMs,
        rowsPerSec: 1000 / (burstSyncMs / 1000),
        note: 'rows/s is 1000 divided by the time from the first POST until the subscriber shape contains every id. insertMs is when every POST has returned.',
      },
      catchup: {
        missed: 500,
        insertMs: missInsertMs,
        resumeMs: catchupMs,
        offset: resumeFrom.offset,
        note: 'resumeMs starts when the second ShapeStream is constructed with the saved handle and offset, and ends when that shape contains all 500 ids. Chunk size is 5000, so this is one response.',
      },
    }
    await writeFile(join(root, 'bench', 'results.json'), JSON.stringify(result, null, 2) + '\n')
    console.log(JSON.stringify(result, null, 2))
  } catch (err) {
    console.error(server.log())
    throw err
  } finally {
    for (const controller of controllers) controller.abort()
    await stopServer(server)
    await rm(dir, { recursive: true, force: true })
  }
}

main()
  .then(() => process.exit(0))
  .catch((err) => {
    console.error(err)
    process.exit(1)
  })
