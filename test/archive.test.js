import test from 'node:test'
import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setImmediate } from 'node:timers/promises'
import SessionLink from '../index.js'
import { autoArchive } from '../auto-archive.mjs'

function setup(t) {
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const dir = mkdtempSync(join(tmpdir(), 'link-archive-'))
  t.after(() => rmSync(dir, { recursive: true }))
  const session = { id: 's', header: {} }
  const agent = { session, status: 'idle', inbox: { nextStep: [], nextTurn: [] } }
  const task = { id: 'job', target: { kind: 'new' }, involvedSessionIds: [], lastDelivery: { messageId: 'm', targetSessionId: 's' } }
  const tasks = [task], archived = [], hooks = {}
  const schedule = { catalog: async () => tasks }
  const ctx = {
    effect: fn => { hooks.dispose = fn() }, on: (name, fn) => { hooks[name] = fn },
    agents: { get: () => agent }, get: key => key === 'schedule' && schedule,
    workspaceRegistry: { archivedSessionIds: [], archiveSession: (...args) => archived.push(args) },
  }
  const mount = () => autoArchive(ctx, dir, s => !s.header.origin)
  const policy = mount()
  const emit = (type, data) => hooks['session/event'](session, { type, data })
  function start(kind = 'schedule') {
    emit('turn/start', { turn: 1 })
    emit('user/message', { source: { kind: 'auto-memory' } })
    emit('user/message', { id: 'm', source: { kind } })
    emit('user/message', { source: { kind: 'runtime-context' } })
  }
  const end = (kind = 'completed') => emit('turn/end', { turn: 1, reason: { kind } })
  const tick = async ms => { t.mock.timers.tick(ms); await setImmediate() }
  return { session, agent, task, tasks, archived, hooks, ctx, mount, policy, emit, start, end, tick, schedule }
}

test('owner grant is off by default, persists and archives only after the selected delay', async t => {
  const h = setup(t)
  assert.equal(h.policy.state().minutes, -1)
  h.start(); h.end(); await h.tick(0)
  const owner = Object.assign(Object.create(SessionLink.prototype), { archivePolicy: h.policy })
  Object.defineProperty(owner, 'ctx', { value: { invocation: { peer: { principal: { kind: 'guest' } } } } })
  await assert.rejects(owner.setArchiveDelay(0), /owner/)
  await assert.rejects(owner.archiveState(), /owner/)
  owner.ctx.invocation.peer.principal.kind = 'owner'
  await assert.rejects(owner.setArchiveDelay('0'), /Invalid/)
  await owner.setArchiveDelay(5)
  assert.equal(h.mount().state().minutes, 5)
  h.start(); h.end(); await h.tick(299999)
  assert.deepEqual(h.archived, [])
  await h.tick(1)
  assert.deepEqual(h.archived, [['s', {}]])
})

test('immediate mode rechecks a receipt committed after admission', async t => {
  const h = setup(t)
  h.policy.set(0); h.tasks.pop(); h.start(); await setImmediate()
  h.tasks.push(h.task); h.end(); await h.tick(0)
  assert.deepEqual(h.archived, [['s', {}]])
})

for (const [name, change] of Object.entries({
  reused: h => { h.task.target = { kind: 'session', sessionId: 's' } },
  once: h => { h.task.target = { kind: 'new_once', sessionId: 's' } },
  retargeted: h => h.task.involvedSessionIds.push('s'),
  mismatch: h => { h.task.lastDelivery.messageId = 'other' },
  manual: h => h.emit('user/message', { source: { kind: 'user' } }),
  failure: h => h.emit('tool/result', { message: { isError: true } }),
  error: h => h.end('error'), blocked: h => h.end('blocked'), aborted: h => h.end('aborted'),
  busy: h => { h.agent.status = 'running' }, queued: h => h.agent.inbox.nextTurn.push({}),
  followup: h => h.emit('turn/start', { turn: 2 }), disabled: h => h.policy.set(-1),
  disposed: h => h.hooks.dispose(), bound: h => h.tasks.push({ target: { kind: 'session', sessionId: 's' } }),
  'async cancellation': h => { h.schedule.catalog = async () => { h.policy.set(-1); return h.tasks } },
})) test(`keeps session: ${name}`, async t => {
  const h = setup(t)
  h.policy.set(0)
  if (['reused', 'once', 'retargeted', 'mismatch'].includes(name)) change(h)
  h.start()
  if (['error', 'blocked', 'aborted', 'manual', 'failure'].includes(name)) change(h)
  if (!['error', 'blocked', 'aborted'].includes(name)) h.end()
  if (!['error', 'blocked', 'aborted', 'manual', 'failure'].includes(name)) change(h)
  await h.tick(0)
  assert.deepEqual(h.archived, [])
})
