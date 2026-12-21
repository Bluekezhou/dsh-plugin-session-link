import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { runInNewContext } from 'node:vm'

const source = readFileSync(new URL('../client.js', import.meta.url), 'utf8')
const settle = () => new Promise(resolve => setImmediate(resolve))
function client(t) {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const module = { exports: {} }
  const sandbox = { module, setTimeout, clearTimeout }
  runInNewContext(source, sandbox)
  const document = sandbox.document = new EventTarget()
  const window = sandbox.window = new EventTarget()
  document.visibilityState = 'visible'
  document.hasFocus = () => true
  const visibility = state => {
    document.visibilityState = state
    document.dispatchEvent(new Event('visibilitychange'))
  }
  return { ...module.exports, sandbox, visibility, window, document }
}

test('archive RPC keeps legacy settings, validates adaptive protection and uses only first turn/end seq', async t => {
  const { call, archiveArgs, resultSeq } = client(t)
  const rpc = { async call(channel, path, { args }) {
    assert.equal(channel, '/api')
    assert.equal(path, 'sessionLink/setArchiveDelay')
    return { ok: true, value: { available: true, ...args } }
  } }
  for (const minutes of [-1, 0, 5, 30, 60, 180, 360, 720, 1440, 4320, 10080]) {
    const args = archiveArgs(minutes, 'all')
    assert.deepEqual({ ...args }, { minutes })
    assert.deepEqual({ ...await call(rpc, 'setArchiveDelay', args) }, { minutes, available: true })
  }
  assert.equal(archiveArgs(-2).protection, 'latest')
  for (const protection of ['latest', 'all', 'off']) {
    assert.equal((await call(rpc, 'setArchiveDelay', archiveArgs(-2, protection))).protection, protection)
  }
  for (const args of [{ minutes: -2 }, { minutes: -2, protection: true }, { minutes: 61 }]) {
    await assert.rejects(call(rpc, 'setArchiveDelay', args))
  }
  assert.equal(resultSeq({ seq: 9, turn: { turn: 1, end: { seq: 13 } } }), 13)
  assert.equal(resultSeq({ seq: 9, turn: { turn: 1 } }), null)
  assert.equal(resultSeq({ seq: 9, turn: { turn: 2, end: { seq: 13 } } }), null)
})

test('ordinary sessions do not poll; a completed run starts a heartbeat independent of tail visibility', async t => {
  const { watchView, visibility } = client(t)
  const actions = []
  let tracked = false, read = false, unread
  const rpc = { async call(channel, path, { args }) {
    actions.push(args.action)
    assert.equal(path, 'sessionLink/archiveView')
    assert.equal(args.sessionId, 's')
    assert.equal(args.seq, -1)
    return { ok: true, value: { tracked, read } }
  } }
  const start = () => watchView(rpc, 's', value => { unread = value })
  const stop = start()
  await settle()
  t.mock.timers.tick(120_000)
  visibility('hidden'); visibility('visible'); stop()
  assert.deepEqual(actions, ['view'])
  tracked = true
  const dispose = start()
  await settle()
  assert.equal(unread, true)
  read = true
  t.mock.timers.tick(60_000)
  await settle()
  assert.equal(unread, false)
  visibility('hidden')
  t.mock.timers.tick(120_000)
  visibility('visible')
  await settle()
  dispose()
  t.mock.timers.tick(120_000)
  assert.deepEqual(actions, ['view', 'view', 'view', 'leave', 'view', 'leave'])
})

test('transient first probe failure retries, permission denial does not', async t => {
  const { watchView } = client(t)
  let count = 0
  const stop = watchView({ async call() {
    if (++count === 1) throw new Error('offline')
    return { ok: false, error: { code: 'remote-access/denied' } }
  } }, 's', () => {})
  await settle()
  t.mock.timers.tick(1000); await settle()
  t.mock.timers.tick(120000); await settle()
  assert.equal(count, 2)
  stop()
})

test('a late reply cannot resume a closed session or leave a lease active', async t => {
  const { watchView } = client(t)
  const actions = []
  const rpc = { async call(channel, path, { args }) {
    actions.push(args.action)
    return { ok: true, value: { tracked: true, read: false } }
  } }
  const states = []
  watchView(rpc, 's', value => states.push(value))()
  await settle()
  t.mock.timers.tick(120_000)
  assert.deepEqual(states, [false])
  assert.deepEqual(actions, ['view', 'leave'])
})

test('reading requires two uninterrupted seconds of visible, focused tail and cleans up on unmount', t => {
  const { watchResult, visibility, document, window, sandbox } = client(t)
  let intersect, disconnected = false, reads = 0
  sandbox.IntersectionObserver = class {
    constructor(notify) { intersect = ratio => notify([{ isIntersecting: ratio > 0, intersectionRatio: ratio }]) }
    observe() {}
    takeRecords() { return [] }
    disconnect() { disconnected = true }
  }
  const dispose = watchResult({}, () => reads++)
  const tick = ms => t.mock.timers.tick(ms)
  tick(5000)
  intersect(1); tick(1900); intersect(0); tick(5000)
  intersect(1); tick(1900); visibility('hidden'); tick(5000)
  visibility('visible'); tick(1900)
  document.hasFocus = () => false
  window.dispatchEvent(new Event('blur')); tick(5000)
  document.hasFocus = () => true
  window.dispatchEvent(new Event('focus')); tick(1999)
  assert.equal(reads, 0)
  tick(1)
  assert.equal(reads, 1)
  intersect(1); tick(500); dispose(); intersect(1); tick(5000)
  assert.equal(disconnected, true)
  assert.equal(reads, 1)
})
