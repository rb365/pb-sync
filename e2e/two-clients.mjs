import assert from 'node:assert/strict'
import { execFile } from 'node:child_process'
import path from 'node:path'
import { test } from 'node:test'
import { promisify } from 'node:util'
import { fileURLToPath } from 'node:url'
import { openClient, randomId, ready, startServer, untilEvent, waitForDoc } from './support.mjs'

const execFileAsync = promisify(execFile)
const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..')
const bin = path.join(root, 'pocket-ddp')

test('two simpleddp clients subscribe, propagate, drop, and converge', { timeout: 120000 }, async (t) => {
  await execFileAsync('go', ['build', '-o', bin, '.'], {
    cwd: root,
    env: { ...process.env, CGO_ENABLED: '0' },
  })
  const srv = await startServer(bin)
  t.after(() => srv.stop())

  const ada = openClient(srv.base)
  const bea = openClient(srv.base)
  t.after(async () => {
    await ada.disconnect()
    await bea.disconnect()
  })
  await untilEvent(ada, 'connected')
  await untilEvent(bea, 'connected')

  const adaChannels = ada.subscribe('channels')
  const beaChannels = bea.subscribe('channels')
  await ready(ada, adaChannels)
  await ready(bea, beaChannels)

  const channelId = randomId()
  const created = await ada.call('createChannel', { id: channelId, name: 'Wire test' })
  assert.equal(created.id, channelId)
  assert.equal(created.name, 'Wire test')
  const seenChannel = await waitForDoc(bea, 'channels', channelId)
  assert.equal(seenChannel.name, 'Wire test')

  const adaNotes = ada.subscribe('messages', channelId, 50)
  const beaNotes = bea.subscribe('messages', channelId, 50)
  await ready(ada, adaNotes)
  await ready(bea, beaNotes)

  const firstId = randomId()
  const firstBody = 'Hold the hed.'
  const incoming = waitForDoc(bea, 'messages', firstId)
  const result = await ada.call('sendMessage', {
    id: firstId,
    channelId,
    author: 'Ada',
    body: firstBody,
  })
  assert.equal(result.id, firstId)
  assert.equal(result.body, firstBody)
  const local = ada.collection('messages').fetch().find((doc) => doc.id === firstId)
  assert.ok(local, 'added should be applied before the method result resolves')
  assert.equal(local.body, firstBody)
  assert.equal((await incoming).author, 'Ada')

  const dropped = untilEvent(ada, 'disconnected')
  ada.ddpConnection.socket.close()
  await dropped
  assert.equal(ada.connected, false)

  const missedId = randomId()
  await bea.call('sendMessage', {
    id: missedId,
    channelId,
    author: 'Bea',
    body: 'Second take, while Ada is dark.',
  })

  const offlineId = randomId()
  const offline = ada.call('sendMessage', {
    id: offlineId,
    channelId,
    author: 'Ada',
    body: 'Filed from the spike.',
  })

  await untilEvent(ada, 'connected', 8000)
  const missed = await waitForDoc(ada, 'messages', missedId)
  assert.equal(missed.body, 'Second take, while Ada is dark.')
  const filed = await offline
  assert.equal(filed.id, offlineId)
  const onBea = await waitForDoc(bea, 'messages', offlineId)
  assert.equal(onBea.body, 'Filed from the spike.')
  const restoredFirst = await waitForDoc(ada, 'messages', firstId)
  assert.equal(restoredFirst.body, firstBody)

  const adaDown = untilEvent(ada, 'disconnected')
  const beaDown = untilEvent(bea, 'disconnected')
  await srv.pause()
  await adaDown
  await beaDown
  const duringOutage = randomId()
  const queued = ada.call('sendMessage', {
    id: duringOutage,
    channelId,
    author: 'Ada',
    body: 'Server is down. Keep this.',
  })
  await srv.resume()
  await untilEvent(ada, 'connected', 8000)
  await untilEvent(bea, 'connected', 8000)
  const restored = await queued
  assert.equal(restored.id, duringOutage)
  const converged = await waitForDoc(bea, 'messages', duringOutage, 8000)
  assert.equal(converged.body, 'Server is down. Keep this.')
  assert.ok(await waitForDoc(ada, 'messages', firstId, 8000))
  assert.ok(await waitForDoc(bea, 'messages', offlineId, 8000))
})
