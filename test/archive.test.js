import test from 'node:test'
import assert from 'node:assert/strict'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setImmediate } from 'node:timers/promises'
import SessionLink from '../index.js'
import { adaptive, autoArchive, retention } from '../auto-archive.mjs'

function setup(t) {
  t.mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 1_800_000_000_000 })
  const dir = mkdtempSync(join(tmpdir(), 'link-archive-'))
  t.after(() => rmSync(dir, { recursive: true }))
  const events = []
  const session = { id: 's', header: { id: 's' }, get seq() { return events.length }, readEvents: async () => events.slice() }
  const agent = { session, status: 'idle', inbox: { nextStep: [], nextTurn: [] } }
  const task = { id: 'job', target: { kind: 'new' }, involvedSessionIds: [], lastDelivery: { messageId: 'm', targetSessionId: 's' } }
  const tasks = [task], archived = [], hooks = {}
  const schedule = { catalog: async () => tasks }
  const sessionData = { open: async (id, options) => {
    assert.equal(id, 's'); assert.deepEqual(options, { mode: 'read' })
    return { ...session, inheritedEventCount: 0, persistedEventCount: events.length }
  } }
  const ctx = {
    inject: (_, fn) => fn(),
    effect: fn => { hooks.dispose = fn() }, on: (name, fn) => { hooks[name] = fn },
    agents: { get: () => agent }, get: key => ({ schedule, sessionData })[key],
    workspaceRegistry: { archivedSessionIds: [], archiveSession: (...args) => archived.push(args) },
  }
  const mount = () => autoArchive(ctx, dir, s => !s.header.origin)
  const policy = mount()
  const emit = (type, data) => {
    const event = { type, data, time: Date.now(), seq: events.length }
    events.push(event)
    hooks['session/event'](session, event)
  }
  function start(kind = 'schedule') {
    emit('turn/start', { turn: 1 })
    emit('user/message', { source: { kind: 'auto-memory' } })
    emit('user/message', { id: 'm', source: { kind } })
    emit('user/message', { source: { kind: 'runtime-context' } })
  }
  const end = (kind = 'completed') => emit('turn/end', { turn: 1, reason: { kind } })
  const tick = async ms => { t.mock.timers.tick(ms); await setImmediate() }
  return { dir, events, sessionData, session, agent, task, tasks, archived, hooks, ctx, mount, policy, emit, start, end, tick, schedule }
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
  h.events.length = 0 // start a fresh session, not a replay of the disabled turn
  h.start(); h.end(); await h.tick(299999)
  assert.deepEqual(h.archived, [])
  await h.tick(1)
  assert.deepEqual(h.archived, [['s', {}]])
})

function skippedDream(h, { gate = 'no-change', queued = true, step = false, end = 'blocked', messageId = 'm' } = {}) {
  const msg = { id: 'm', source: { kind: 'schedule' } }
  if (queued) h.emit('agent/inbox/spliced', { target: 'next-turn', start: 0, inserted: [msg] })
  h.emit('turn/start', { turn: 1 })
  if (queued) h.emit('agent/inbox/spliced', { target: 'next-turn', start: 0, removedCount: 1, inserted: [] })
  if (step) h.emit('step/start', { turn: 1, step: 1 })
  h.emit('user/message', { id: 'notice', source: { kind: 'auto-memory', form: 'dream-skip', gate, scheduleMessageId: messageId } })
  h.end(end)
}

test('no-change Dream binds the original schedule receipt and survives reload', async t => {
  const h = setup(t)
  h.policy.set(30)
  skippedDream(h)
  await h.tick(1)
  h.hooks.dispose()
  const policy = h.mount()
  await h.tick(1_799_998)
  assert.equal(policy.describe('s').state, 'scheduled')
  await h.tick(1)
  assert.deepEqual(h.archived, [['s', {}]])
  assert.equal(policy.describe('s').state, 'archived')
})

for (const options of [{ gate: 'budget' }, { gate: 'retry-later' }, { queued: false }, { messageId: 'other' },
  { step: true }, { end: 'interrupted' }, { end: 'completed' }, { followup: true }, { missingReceipt: true }, { pinned: true }]) {
  test(`do not archive unsafe Dream skip ${JSON.stringify(options)}`, async t => {
    const h = setup(t)
    h.policy.set(0)
    if (options.missingReceipt) h.task.lastDelivery = undefined
    if (options.pinned) h.ctx.workspaceRegistry.pinnedSessionIds = ['s']
    skippedDream(h, options)
    if (options.followup) h.emit('user/message', { source: { kind: 'user' } })
    await h.tick(0)
    assert.deepEqual(h.archived, [])
  })
}

async function waiting(t) {
  const h = setup(t)
  h.policy.set(5)
  const msg = { id: 'm', source: { kind: 'schedule' } }
  h.emit('agent/inbox/spliced', { target: 'next-turn', start: 0, inserted: [msg] })
  h.emit('turn/start', { turn: 1 })
  h.emit('agent/inbox/spliced', { target: 'next-turn', start: 0, removedCount: 1, inserted: [] })
  h.emit('user/message', msg)
  assert.equal(h.policy.describe('s').state, 'running')
  h.end()
  await h.tick(60_000)
  h.hooks.dispose()
  return h
}

test('restore a known plan only, at its original deadline, and never repeat after restoration', async t => {
  const h = await waiting(t)
  const policy = h.mount()
  const endedAt = new Date(Date.now() - 60_000).toISOString()
  assert.deepEqual(policy.describe('s'), { enabled: true, delayMinutes: 5, state: 'scheduled', scheduleId: 'job',
    endedAt, dueAt: new Date(Date.now() + 240_000).toISOString(), updatedAt: endedAt })
  assert.equal(policy.describe('unknown').state, 'untracked')
  await h.tick(239_999)
  assert.deepEqual(h.archived, [])
  await h.tick(1)
  assert.deepEqual(h.archived, [['s', {}]])
  h.hooks.dispose()
  assert.equal(h.mount().describe('s').state, 'archived')
  await h.tick(300_000)
  assert.equal(h.archived.length, 1)
})

test('overdue cold plan waits for service activation, rechecks delivery history and never wakes an agent', async t => {
  const h = await waiting(t)
  await h.tick(300_000)
  let ready
  h.ctx.inject = (deps, fn) => { assert.deepEqual(deps, ['schedule', 'sessionData']); ready = fn }
  h.ctx.agents.get = () => undefined
  const previous = h.task.lastDelivery
  h.task.lastDelivery = { messageId: 'later', targetSessionId: 'other' }
  h.schedule.history = async args => {
    assert.deepEqual(args, { id: 'job', limit: 100 })
    return { records: [previous] }
  }
  const policy = h.mount()
  await h.tick(1000)
  assert.equal(policy.describe('s').state, 'scheduled')
  ready(); await h.tick(0)
  assert.deepEqual(h.archived, [['s', {}]])
  assert.equal(policy.describe('s').state, 'archived')
})

for (const [reason, change] of Object.entries({
  new_turn: h => h.events.push({ type: 'turn/start', data: { turn: 2 } }),
  user_followup: h => h.events.push({ type: 'user/message', data: { source: { kind: 'session-link' } } }),
  message_queued: h => h.events.push({ type: 'agent/inbox/spliced', data: { target: 'next-turn', start: 0, inserted: [{}] } }),
  pending_inbox: h => h.events.push({ type: 'agent/inbox/spliced', data: { target: 'next-step', start: 0, inserted: [{ source: { kind: 'user-approval' } }] } }),
  missing_turn_end: h => h.events.pop(),
  turn_mismatch: h => { h.events.at(-1).time++ },
  tool_error: h => h.events.push({ type: 'tool/result', data: { message: { isError: true } } }),
  invalid_session: h => { h.session.header.isSeeded = true },
  already_archived: h => h.ctx.workspaceRegistry.archivedSessionIds.push('s'),
  pinned: h => { h.ctx.workspaceRegistry.pinnedSessionIds = ['s'] },
  target_changed: h => { h.task.target = { kind: 'session', sessionId: 'other' } },
  receipt_missing: h => { h.task.lastDelivery = undefined; h.schedule.history = async () => ({ records: [] }) },
  agent_changed: h => { h.schedule.catalog = async () => { h.ctx.agents.get = () => h.agent; return h.tasks } },
})) test(`cold recovery skips: ${reason}`, async t => {
  const h = await waiting(t)
  h.ctx.agents.get = () => undefined
  change(h)
  const policy = h.mount()
  await h.tick(240_000)
  assert.deepEqual(h.archived, [])
  assert.equal(policy.describe('s').state, 'skipped')
  assert.equal(policy.describe('s').reason, reason)
})

test('disabling then restoring the same delay does not revive old plans', async t => {
  const h = await waiting(t)
  const policy = h.mount()
  policy.set(-1)
  assert.equal(policy.describe('s').enabled, false)
  policy.set(5)
  h.hooks.dispose()
  assert.equal(h.mount().describe('s').reason, 'disabled')
  await h.tick(300_000)
  assert.deepEqual(h.archived, [])
})

test('manual archive and restore cancels the timer even if session is live again', async t => {
  const h = await waiting(t)
  const policy = h.mount()
  h.hooks['workspace/session-archived']({ sessionId: 's' })
  await h.tick(300_000)
  assert.equal(policy.describe('s').reason, 'already_archived')
  assert.deepEqual(h.archived, [])
})

test('a failed archive is diagnosable, but never silently retried', async t => {
  const h = await waiting(t)
  h.ctx.workspaceRegistry.archiveSession = async () => { throw new Error('private detail') }
  h.mount(); await h.tick(240_000); h.hooks.dispose()
  const row = h.mount().describe('s')
  assert.equal(row.state, 'failed')
  assert.equal(row.reason, 'archive_error')
  assert.doesNotMatch(JSON.stringify(row), /private detail/)
})

test('reload during a pending check leaves the old instance unable to archive', async t => {
  const h = await waiting(t)
  let resume
  h.schedule.catalog = () => new Promise(resolve => { resume = () => resolve(h.tasks) })
  h.mount(); await h.tick(240_000)
  h.hooks.dispose()
  h.schedule.catalog = async () => h.tasks
  const policy = h.mount()
  resume(); await h.tick(0)
  assert.deepEqual(h.archived, [['s', {}]])
  assert.equal(policy.describe('s').state, 'archived')
})

test('a missing read snapshot fails closed without inspecting unrelated sessions', async t => {
  const h = await waiting(t)
  h.ctx.agents.get = () => undefined
  h.sessionData.open = async () => { throw new Error('session unavailable') }
  const policy = h.mount()
  await h.tick(240_000)
  assert.deepEqual(h.archived, [])
  assert.equal(policy.describe('s').reason, 'verification_error')
})

test('old grant without plans does not scan or backfill completed sessions', async t => {
  const h = await waiting(t)
  writeFileSync(join(h.dir, 'scheduled-archive.json'), JSON.stringify({ version: 1, minutes: 5 }))
  let scanned = false
  h.session.readEvents = () => { scanned = true; return h.events }
  const policy = h.mount()
  await h.tick(300_000)
  assert.equal(policy.describe('s').state, 'untracked')
  assert.equal(scanned, false)
  assert.deepEqual(h.archived, [])
})

test('immediate mode rechecks a receipt committed after admission', async t => {
  const h = setup(t)
  h.policy.set(0); h.tasks.pop(); h.start(); await setImmediate()
  h.tasks.push(h.task); h.end(); await h.tick(0)
  assert.deepEqual(h.archived, [['s', {}]])
})

test('adaptive windows use actual occurrence gaps, bounded fallbacks and one-shot rules', () => {
  assert.deepEqual(retention({ kind: 'every', everySeconds: 600 }), [10, 60])
  assert.deepEqual(retention({ kind: 'every', everySeconds: 3600 }), [30, 360])
  assert.deepEqual(retention({ kind: 'daily' }), [720, 1440])
  assert.deepEqual(retention({ kind: 'weekly' }), [5040, 10080])
  assert.deepEqual(retention({ kind: 'rrule', rrule: 'RRULE:FREQ=MONTHLY' }), [10080, 20160])
  assert.deepEqual(retention({ kind: 'rrule', rrule: 'RRULE:FREQ=DAILY;COUNT=1' }), [1440, 10080])
  assert.deepEqual(retention({ kind: 'cron', lastDelivery: { scheduledAt: '2026-12-21T10:00Z' }, scheduledAt: '2026-12-21T16:00Z' }), [180, 1440])
})

test('long fixed delays verify older pages of receipts', async t => {
  const h = setup(t)
  h.policy.set(10080); h.start(); h.end(); await h.tick(0)
  const first = h.task.lastDelivery
  h.task.lastDelivery = { messageId: 'later', targetSessionId: 'other' }
  h.schedule.history = async ({ before }) => before === 'older' ? { records: [first] } : { records: [], nextBefore: 'older' }
  await h.tick(10080 * min)
  assert.equal(h.archived.length, 1)
})

const min = 60000
async function daily(t, mode) {
  const h = setup(t)
  h.task.kind = 'daily'
  h.policy.set(adaptive, mode)
  h.start(); h.end(); await h.tick(0)
  return h
}

test('unread daily result survives restart, expires at 24h, and rejects stale reads', async t => {
  const h = await daily(t)
  assert.equal(h.policy.view('s', -1, 'read').tracked, false)
  assert.equal(h.policy.view('s', h.events.length, 'read').tracked, false)
  await h.tick(720 * min)
  h.hooks.dispose()
  const p = h.mount()
  assert.equal(p.state().protection, 'latest')
  assert.equal(p.describe('s').delayMinutes, 720)
  await h.tick(720 * min - 1)
  assert.deepEqual(h.archived, [])
  await h.tick(1)
  assert.deepEqual(h.archived, [['s', {}]])
})

test('owner read persists; ongoing foreground holds and leaving grants five minutes', async t => {
  const h = await daily(t)
  const owner = Object.assign(Object.create(SessionLink.prototype), { archivePolicy: h.policy })
  Object.defineProperty(owner, 'ctx', { value: { invocation: { peer: { principal: { kind: 'guest' } } } } })
  await assert.rejects(owner.archiveView('s', 4, 'read'), /owner/)
  owner.ctx.invocation.peer.principal.kind = 'owner'
  await assert.rejects(owner.setArchiveDelay(adaptive, 'invalid'), /Invalid/)
  await h.tick(800 * min)
  assert.deepEqual(await owner.archiveView('s', -1, 'view'), { tracked: true, read: false })
  assert.equal((await owner.archiveView('s', h.events.at(-1).seq, 'read')).read, true)
  h.hooks.dispose()
  const p = h.mount()
  assert.equal(p.describe('s').readAt, new Date(Date.now()).toISOString())
  await h.tick(4 * min)
  assert.equal(p.view('s', -1, 'view').read, true)
  await h.tick(2 * min)
  p.view('s', -1, 'leave')
  await h.tick(5 * min - 1)
  assert.deepEqual(h.archived, [])
  await h.tick(1)
  assert.equal(h.archived.length, 1)
})

for (const mode of ['latest', 'all', 'off']) test(`new successful run, protection=${mode}`, async t => {
  const h = await daily(t, mode)
  const first = h.task.lastDelivery
  h.schedule.history = async () => ({ records: [first] })
  await h.tick(600 * min)
  const other = { id: 'other', header: { id: 'other' } }
  h.task.lastDelivery = { targetSessionId: 'other', messageId: 'second' }
  for (const [seq, event] of h.events.entries()) {
    const data = event.data.id === 'm' ? { ...event.data, id: 'second' } : event.data
    h.hooks['session/event'](other, { ...event, seq, data, time: Date.now() })
  }
  await h.tick(0)
  await h.tick(120 * min - 1)
  assert.deepEqual(h.archived, [])
  await h.tick(1)
  assert.equal(h.archived.length, mode === 'all' ? 0 : 1)
  assert.equal(h.policy.describe('other').state, 'scheduled')
})

test('foreground lease invalidates an archive already checking the receipt', async t => {
  const h = await daily(t, 'off')
  let resume
  h.schedule.catalog = () => new Promise(resolve => { resume = () => resolve(h.tasks) })
  await h.tick(720 * min)
  h.policy.view('s', -1, 'view')
  resume(); await h.tick(0)
  assert.deepEqual(h.archived, [])
  h.policy.set(-1)
  await h.tick(5 * min)
  assert.equal(h.policy.describe('s').reason, 'disabled')
})

// Message order of a real first turn in which the Host injects the skill catalog and time.
for (const kind of ['skill-catalog', 'time-context', 'agent-instructions', 'runtime-context', 'auto-memory'])
  test(`archives despite the injected ${kind} message`, async t => {
    const h = setup(t)
    h.policy.set(0)
    h.start()
    h.emit('user/message', { id: kind, source: { kind, form: 'snapshot' } })
    h.emit('tool/result', { message: { isError: false } })
    h.end()
    await h.tick(0)
    assert.deepEqual(h.archived, [['s', {}]])
  })

test('approval-policy notice queued and consumed during cleanup preserves the 30-minute delay', async t => {
  const h = setup(t)
  h.policy.set(30)
  h.start()
  const notice = { id: 'notice', source: { kind: 'user-approval' } }
  h.emit('agent/inbox/spliced', { target: 'next-step', start: 0, inserted: [notice] })
  h.emit('agent/inbox/spliced', { target: 'next-step', start: 0, removedCount: 1, inserted: [] })
  h.emit('user/message', notice)
  h.end()
  await h.tick(1_799_999)
  assert.deepEqual(h.archived, [])
  await h.tick(1)
  assert.deepEqual(h.archived, [['s', {}]])
})

for (const [name, change] of Object.entries({
  'mixed inbox': h => h.emit('agent/inbox/spliced', { inserted: [{ source: { kind: 'user-approval' } }, { source: { kind: 'user' } }] }),
  'unknown inbox source': h => h.emit('agent/inbox/spliced', { inserted: [{}] }),
  reused: h => { h.task.target = { kind: 'session', sessionId: 's' } },
  once: h => { h.task.target = { kind: 'new_once', sessionId: 's' } },
  retargeted: h => h.task.involvedSessionIds.push('s'),
  mismatch: h => { h.task.lastDelivery.messageId = 'other' },
  manual: h => h.emit('user/message', { source: { kind: 'user' } }),
  'other message source': h => h.emit('user/message', { id: 'x', source: { kind: 'session-link' } }),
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
