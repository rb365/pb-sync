import assert from 'node:assert/strict'
import { spawn } from 'node:child_process'
import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'

import { Shape, ShapeStream } from '@electric-sql/client'

const binary = process.env.POCKET_ELECTRIC_BIN ?? '/tmp/pocket-electric'
const port = Number(process.env.POCKET_ELECTRIC_PORT ?? 18197)
const base = `http://127.0.0.1:${port}`
const lobby = 'filamentlobby01'
const author = 'filamentauthor1'

function pbNow(date = new Date()) {
  const iso = date.toISOString()
  return `${iso.slice(0, 10)} ${iso.slice(11, 23)}Z`
}

function startServer(dir) {
  const child = spawn(binary, ['serve', `--http=127.0.0.1:${port}`, `--dir=${dir}`], {
    stdio: ['ignore', 'pipe', 'pipe'],
  })
  let log = ''
  child.stdout.on('data', (chunk) => {
    log += chunk
  })
  child.stderr.on('data', (chunk) => {
    log += chunk
  })
  child.log = () => log
  return child
}

async function stopServer(child) {
  if (!child || child.exitCode !== null || child.signalCode !== null) return
  child.kill('SIGKILL')
  await Promise.race([
    new Promise((resolve) => child.once('exit', resolve)),
    new Promise((resolve) => setTimeout(resolve, 3000)),
  ])
}

async function waitHealth() {
  const deadline = Date.now() + 8000
  let last = 'not started'
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${base}/api/health`)
      if (res.ok) return
      last = `status ${res.status}`
    } catch (err) {
      last = err instanceof Error ? err.message : String(err)
    }
    await new Promise((resolve) => setTimeout(resolve, 50))
  }
  throw new Error(`server did not become healthy: ${last}`)
}

function openShape(extra = {}) {
  const controller = new AbortController()
  const stream = new ShapeStream({
    url: `${base}/v1/shape`,
    signal: controller.signal,
    params: {
      table: 'messages',
      where: 'channel = $1',
      params: { '1': lobby },
    },
    ...extra,
  })
  return { controller, stream, shape: new Shape(stream) }
}

function until(shape, predicate, ms = 5000) {
  if (predicate(shape.currentRows)) return Promise.resolve(shape.currentRows)
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      stop()
      reject(
        new Error(
          `timed out waiting for rows: ${shape.currentRows.map((row) => row.id).join(',')} connected=${shape.isConnected()} error=${shape.error}`,
        ),
      )
    }, ms)
    const stop = shape.subscribe(({ rows }) => {
      if (predicate(rows)) {
        clearTimeout(timer)
        stop()
        resolve(rows)
      }
    })
  })
}

async function postMessage(body) {
  const id = crypto.randomUUID()
  const res = await fetch(`${base}/api/collections/messages/records`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      id,
      body,
      channel: lobby,
      author,
      created: pbNow(),
    }),
  })
  if (!res.ok) {
    throw new Error(await res.text())
  }
  return id
}

test('two clients subscribe, propagate, drop, resume, and converge', { timeout: 45_000 }, async () => {
  const dir = await mkdtemp(join(tmpdir(), 'pocket-electric-e2e-'))
  let server = startServer(dir)
  try {
    await waitHealth()

    const a = openShape()
    const b = openShape()
    await a.shape.rows
    await b.shape.rows
    assert.equal(a.shape.currentRows.length, 2)
    assert.equal(b.shape.currentRows.length, 2)

    const first = await postMessage('from the test')
    await until(a.shape, (rows) => rows.some((row) => row.id === first))
    await until(b.shape, (rows) => rows.some((row) => row.id === first))

    const remembered = b.shape.currentRows.map((row) => row.id)
    const resume = { offset: b.shape.lastOffset, handle: b.shape.handle }
    assert.ok(resume.handle)
    assert.notEqual(resume.offset, '-1')
    b.controller.abort()

    const second = await postMessage('while the other tab is gone')
    await until(a.shape, (rows) => rows.some((row) => row.id === second))
    assert.equal(b.shape.currentRows.some((row) => row.id === second), false)

    await stopServer(server)
    await assert.rejects(postMessage('offline'), /fetch failed|ECONNREFUSED|network/i)

    server = startServer(dir)
    await waitHealth()

    // A new stream only receives the log after the saved offset. The stock
    // client does not persist rows, so the caller merges that delta onto the
    // rows it already had. That merged set is what "resume and converge" means.
    const resumed = openShape(resume)
    await resumed.shape.rows
    const merged = new Set([...remembered, ...resumed.shape.currentRows.map((row) => row.id)])
    assert.ok(merged.has(first))
    assert.ok(merged.has(second))
    assert.deepEqual(
      [...merged].sort(),
      a.shape.currentRows.map((row) => row.id).sort(),
    )

    const third = await postMessage('after the server came back')
    await until(a.shape, (rows) => rows.some((row) => row.id === third), 20_000)
    await until(resumed.shape, (rows) => rows.some((row) => row.id === third))
    const again = openShape()
    await until(again.shape, (rows) => rows.some((row) => row.id === third))
    assert.equal(again.shape.currentRows.length, a.shape.currentRows.length)

    resumed.controller.abort()
    again.controller.abort()
    a.controller.abort()
  } catch (err) {
    console.error(server?.log?.())
    throw err
  } finally {
    await stopServer(server)
    await rm(dir, { recursive: true, force: true })
  }
})
