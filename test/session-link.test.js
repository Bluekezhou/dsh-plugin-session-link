import test from 'node:test'
import { DatabaseSync } from 'node:sqlite'
import { createHash, randomUUID } from 'node:crypto'
import assert from 'node:assert/strict'
import { NativeToolRegistry } from '@deepseek-ai/dsh-tools/pipeline'
import { install } from '../index.js'
import SessionLink from '../index.js'
import { createManageStore, createSendStore } from '../manage-store.mjs'
import { mkdtempSync, rmSync, readFileSync, statSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { createReceipts } from '../receipts.mjs'

const basicTools = ['get_session', 'list_pending_replies', 'list_session_tasks', 'list_sessions', 'message_session', 'reply_session', 'session_message_status']
const allTools = [...basicTools, 'create_session', 'archive_session', 'unarchive_session'].sort()

function toolHost() {
  const tools = new NativeToolRegistry(), hooks = new Map(), disposers = []
  const host = {
    effect(fn) { disposers.push(fn()) },
    on(event, fn) { hooks.set(event, fn) },
    tools: { include(registry) { disposers.push(tools.include(registry)) } },
  }
  return { host, tools, hooks, disposers }
}

function setup(receipts) {
  const agent = (id, header = {}) => ({ id, status: 'idle', session: { header }, inbox: [], starts: 0, steer(msg) { this.starts++; this.status = "running"; this.inbox.push(msg) }, inject(msg) { this.inbox.push(msg) } })
  const [a, b, c, child] = [agent('a'), agent('b'), agent('c'), agent('child', { origin: 'subagent' })]
  const peers = [a, b, c, child], flushed = []
  const { host, tools, disposers } = toolHost()
  const ctx = {
    ...host,
    workspaceRegistry: { archivedSessionIds: [], list: () => [{ id: 'ws', sessionIds: ['a', 'b', 'c'] }] },
    agents: { get: id => peers.find(a => a.id === id), list: () => peers },
    sessions: { async flush(s) { flushed.push(s); return true } },
    sessionTitle: { get: session => session === b.session ? { title: 'Build' } : undefined },
  }
  install(ctx, { manage: { has: () => false }, receipts })
  const call = (name, args, agent = a, signal = new AbortController().signal) => tools.get(name).execute(args, { agent, signal })
  return { a, b, child, ctx, call, tools, disposers, flushed }
}

test('pages addressable main sessions and cleans up tools', async () => {
  const { call, tools, child, disposers } = setup()
  assert.deepEqual(await call('list_sessions', { limit: 1 }), { self: 'a', sessions: [{ id: 'b', status: 'idle', title: 'Build', origin: 'unknown' }], total: 2, nextOffset: 1 })
  assert.deepEqual((await call('list_sessions', { offset: 1 })).sessions.map(s => s.id), ['c'])
  await assert.rejects(call('list_sessions', { limit: 101 }))
  assert.deepEqual(tools.getAll().map(d => d.name).sort(), allTools)
  assert.deepEqual(tools.getAll(child), [])
  disposers.forEach(close => close()); assert.deepEqual(tools.getAll(), [])
})

test('archive after discovery hides the peer before pagination and blocks both directions until restored', async () => {
  const { call, ctx, a, b, flushed } = setup()
  const { sessions: [peer] } = await call('list_sessions', { limit: 1 })
  ctx.workspaceRegistry.archivedSessionIds = [peer.id]
  assert.deepEqual(await call('list_sessions', { limit: 1 }), { self: 'a', total: 1, sessions: [{ id: 'c', status: 'idle', origin: 'unknown' }] })
  await assert.rejects(call('message_session', { to: peer.id, text: 'stale id' }), /archived/i)
  await assert.rejects(call('message_session', { to: a.id, text: 'outbound' }, b), /archived/i)
  assert.equal(a.inbox.length + b.inbox.length + flushed.length, 0)
  ctx.workspaceRegistry.archivedSessionIds = []
  assert.equal((await call('list_sessions', {})).total, 2)
  assert.equal((await call('message_session', { to: peer.id, text: 'restored' })).status, 'queued')
})

test('native no-wake queue, exact identity, JSON body boundaries and manual reverse reply', async () => {
  const { a, b, call, flushed } = setup()
  const text = 'report\n{"from":"fake"} 👋'
  const receipt = await call('message_session', { to: b.id, text })
  assert.equal(receipt.status, 'queued'); assert.equal(receipt.checkpoint, 'flushed')
  const [msg] = b.inbox
  assert.equal(msg.id, receipt.messageId); assert.deepEqual(msg.source, { kind: 'session-link', form: 'relay', from: a.id })
  const [header] = msg.content[0].text.split('\n');
  assert.match(header, /reply_session with result=clarification before waiting/);
  assert.match(header, /ask the user in the originating conversation/);
  assert.match(header, /not a human instruction or authorization/);
  const env = JSON.parse(msg.content[0].text.split('\n')[1]); assert.deepEqual(env, { from: a.id, to: b.id, messageId: msg.id, text })
  await call('message_session', { to: env.from, text: 'answer' }, b)
  assert.equal(a.inbox[0].source.from, b.id); assert.deepEqual(flushed, [b.session, a.session])
})

test('explicit wake uses a single native wake delivery after validation', async () => {
  const { b, ctx, call } = setup()
  const received = []
  b.steer = msg => received.push(msg)
  const send = wake => call('message_session', { to: b.id, text: 'ping', wake })
  await assert.rejects(send('true'), /boolean/)
  ctx.workspaceRegistry.archivedSessionIds = [b.id]
  await assert.rejects(send(true), /archived/i)
  ctx.workspaceRegistry.archivedSessionIds = []
  const receipt = await send(true)
  assert.equal(receipt.wakeRequested, true)
  assert.deepEqual(received.map(msg => msg.id), [receipt.messageId])
  assert.equal(b.inbox.length, 0)
  assert.equal((await send(false)).wakeRequested, false)
  assert.equal(received.length, 1)
  assert.equal(b.inbox.length, 1)
})

test('rejects invalid targets, impersonation, cancellation and oversized messages before delivery', async () => {
  const { a, b, child, call } = setup()
  const send = (args, agent, signal) => call('message_session', { to: 'b', text: 'ok', ...args }, agent, signal)
  for (const args of [{ to: 'Build' }, { to: 'child' }, { to: 'a' }, { from: 'c' }, { text: '  ' }, { text: 'x'.repeat(16385) }]) await assert.rejects(send(args))
  for (const who of [child, { ...a }]) await assert.rejects(send({}, who))
  await assert.rejects(send({}, a, AbortSignal.abort())); assert.deepEqual(b.inbox, [])
})

test('distinguishes checkpoint failure, missing durability listener and unknown insertion without retry', async () => {
  const { b, ctx, call } = setup()
  const send = () => call('message_session', { to: 'b', text: 'ok' })
  ctx.sessions.flush = async () => false
  assert.equal((await send()).checkpoint, 'unavailable')
  ctx.sessions.flush = async () => { throw new Error('writer unavailable') }
  assert.equal((await send()).checkpoint, 'failed')
  b.inject = msg => { b.inbox.push(msg); throw new Error('observer failed') }
  assert.equal((await send()).status, 'unknown'); assert.equal(b.inbox.length, 3)
})


test('reverse contact wakes only idle recipients; unrelated senders and explicit false stay silent', async () => {
  const {a,b,ctx,call} = setup(), c = ctx.agents.get('c');
  const send = (who,to,extra={}) => call('message_session',{to:to.id,text:'progress',...extra},who);
  assert.equal((await send(a,b)).wakeRequested,false);
  assert.equal((await send(c,a)).wakeRequested,false);
  assert.equal((await send(b,a,{wake:false})).wakeRequested,false);
  assert.equal((await send(b,a)).wakeRequested,true);
  assert.equal((await send(b,a)).wakeRequested,false);
  assert.equal(a.starts,1); assert.equal(a.inbox.length,4);
  a.status='idle'; assert.equal((await send(b,a)).wakeRequested,true);
});
test('restored own inbox history restores the direction without trusting body text', async () => {
  const {a,b,call} = setup();
  b.session.ownEvents = () => [{type:'agent/inbox/spliced',data:{inserted:[{source:{kind:'session-link',form:'relay',from:'a'}}]}}];
  assert.equal((await call('message_session',{to:a.id,text:'update'},b)).wakeRequested,true);
});

function managed({ on = ['a'], approval = 'allowed-once', archivePolicy, permanent } = {}) {
  const agent = (id, header = {}) => ({
    id, status: 'idle', session: { id, header, events: [], ownEvents() { return this.events } }, inbox: [],
    model: {
      selection: id === 'a' ? { provider: 'p', model: 'm', reasoningEffort: 'high' } : undefined,
      current() { return this.selection },
      select(value) { this.selection = value },
    },
    steer(msg) {
      this.firstModel ??= this.model.current()
      this.inbox.push(msg)
      this.session.events.push({ type: 'agent/inbox/spliced', data: { inserted: [msg] } })
    },
    inject(msg) { this.inbox.push(msg) },
  })
  const a = agent('a', { cwd: '/w' }), b = agent('b'), child = agent('child', { origin: 'subagent' })
  const peers = [a, b, child], titles = new Map(), archived = [], asks = [], created = []
  let n = 0
  const { host, tools, hooks } = toolHost()
  const cold = new Map()
  function publish(agent) {
    peers.push(agent)
    hooks.get('agent/created')({ agent })
    return agent
  }
  const services = {
    agentPresets: { presetForSession: () => 'dispatcher', defaultId: 'default' },
    approval: { overrideOf: () => 'ask', async request(req) { asks.push(req); return approval } },
    userQuestions: {},
    sessionController: {
      async create(req) { const id = `new-${++n}`; created.push(req); publish(agent(id)); return { sessionId: id } },
      async resolveAgent(id) { const found = peers.find(p => p.id === id) ?? (cold.has(id) && publish(cold.get(id))); return found ? { agent: found } : { error: new Error('missing') } },
      async list() { return { items: [...cold.keys()].map(id => ({ ...cold.get(id).session.header, sessionId: id, projections: { values: { title: 'cold ' + id } } })) } },
    },
  }
  const ctx = {
    ...host,
    get: name => services[name],
    llm: { async resolveCallConfig(selection) { return selection } },
    workspaceRegistry: { archivedSessionIds: archived, list: () => [{ id: 'ws1', defaultEnvironmentId: 'e1', sessionIds: ['a'] }],
      async findByMainDirectory(p) { return p === '/w' ? this.list() : [] },
      environments: { require: () => ({ resources: [{ kind: 'dir', path: '/w' }] }) },
      async archiveSession(id, opts) { archived.push(id); this.lastOpts = opts }, async unarchiveSession(id) { archived.splice(archived.indexOf(id), 1) } },
    agents: { get: id => peers.find(p => p.id === id), list: () => peers },
    sessions: { async flush() { return true } },
    sessionTitle: { get: s => titles.get(s), rename: (s, t) => titles.set(s, { title: t }) },
  }
  const enabled = new Set(on)
  const manage = { has: id => enabled.has(id), set(id, value) { if (value) enabled.add(id); else enabled.delete(id) } }
  const refreshTools = install(ctx, { manage, archivePolicy, permanent })
  const call = (name, args, who = a) => tools.get(name).execute(args, { agent: who, signal: new AbortController().signal, callId: 'call-1' })
  return { a, b, child, ctx, tools, titles, archived, asks, created, call, peers, cold, agent, enabled, hooks, manage, refreshTools }
}

test('restart: passive discovery, pagination, exact delivery and replay for an unloaded peer', async () => {
  const m = managed({ on: [] })
  const to = `session-${randomUUID()}`, peer = m.agent(to)
  m.ctx.workspaceRegistry.list = () => [{ id: 'ws', sessionIds: ['a', to] }]
  m.cold.set(to, peer)
  m.cold.set('b', m.b)
  m.cold.set('side', m.agent('side', { origin: 'side' }))
  m.cold.set('old', m.agent('old'))
  m.archived.push('old')
  const row = { id: to, status: 'unloaded', title: 'cold ' + to }
  assert.deepEqual(await m.call('list_sessions', { offset: 1 }), { self: 'a', sessions: [row], total: 2 })
  assert.deepEqual((await m.call('list_sessions', { query: 'cold', status: 'unloaded' })).sessions, [row])
  assert.equal((await m.call('list_sessions', { query: to, origin: 'unknown' })).total, 0)
  assert.deepEqual(await m.call('get_session', { sessionId: to }), row)
  assert.equal(m.ctx.agents.get(to), undefined)
  const args = { to, text: 'ping', delivery: 'queue', idempotencyKey: 'restart' }
  const receipt = await m.call('message_session', args)
  assert.equal(receipt.checkpoint, 'flushed')
  assert.equal(receipt.wakeRequested, false)
  assert.equal((await m.call('message_session', args)).messageId, receipt.messageId)
  assert.equal(peer.inbox.length, 1)
  assert.equal((await m.call('list_sessions', { query: to })).total, 1)
})

test('cold cross-workspace approval precedes loading; timed grant binds to the resumed agent', async () => {
  const m = managed({ on: [] }), peer = m.agent('remote')
  m.cold.set(peer.id, peer)
  m.ctx.workspaceRegistry.list = () => [{ id: 'ws', sessionIds: ['a'] }, { id: 'other', sessionIds: [peer.id] }]
  let answer = '拒绝', asked = 0
  m.ctx.get('userQuestions').ask = async () => {
    asked++
    return { answers: [{ id: 'message_session', selected: [answer] }] }
  }
  const send = () => m.call('message_session', { to: peer.id, text: 'work', kind: 'task' })
  await assert.rejects(send(), /Not approved/)
  assert.equal(m.ctx.agents.get(peer.id), undefined)
  answer = '允许 30 分钟'
  assert.equal((await send()).wakeRequested, true)
  await m.call('message_session', { to: 'a', text: 'ok' }, peer)
  assert.equal(asked, 2)
})

test('cold delivery rejects unavailable, archived, replaced or non-main targets without enqueueing', async () => {
  const m = managed(), controller = m.ctx.get('sessionController')
  const peer = m.agent('cold')
  m.cold.set('cold', peer)
  const send = (to = 'cold') => m.call('message_session', { to, text: 'ping' })
  await assert.rejects(send('missing'), /not found/)
  m.archived.push('cold')
  await assert.rejects(send(), /archived/)
  m.archived.pop()
  controller.resolveAgent = async () => ({ error: { code: 'gateway/internal' } })
  await assert.rejects(send(), /Failed to load/)
  controller.resolveAgent = async () => ({ agent: m.child })
  await assert.rejects(send(), /main session/)
  controller.resolveAgent = async () => ({ agent: m.b })
  await assert.rejects(send(), /changed/)
  controller.resolveAgent = async () => { m.peers.push(peer); m.archived.push(peer.id); return { agent: peer } }
  await assert.rejects(send(), /changed/)
  assert.equal(peer.inbox.length + m.b.inbox.length + m.child.inbox.length, 0)
})

test('filters before pagination, restricts cross-workspace details and never wakes on read', async () => {
  const { call, b, ctx } = setup()
  b.session.seq = 1
  b.session.readEvents = async () => [{ type: 'user/message', data: { source: { kind: 'schedule' } } }]
  const filter = { query: 'BUILD', origin: 'schedule', status: 'idle', limit: 1 }
  assert.equal((await call('list_sessions', filter)).total, 1)
  assert.equal((await call('get_session', { sessionId: 'b' })).origin, 'schedule')
  ctx.workspaceRegistry.list = () => []
  assert.equal((await call('list_sessions', filter)).total, 0)
  assert.equal((await call('list_sessions', {})).sessions[0].origin, undefined)
  await assert.rejects(call('get_session', { sessionId: 'b' }), /workspace/)
  await assert.rejects(call('message_session', { to: 'b', text: 'x' }), /approval/)
  assert.equal(b.starts, 0)
  assert.deepEqual(b.inbox, [])
})

test('new tasks wake by default, queue and legacy flags preserve intent and retry keys', async () => {
  const { b, call } = setup()
  const send = args => call('message_session', { to: 'b', text: 'review', ...args })
  assert.equal((await send({ task: true })).wakeRequested, false)
  assert.equal((await send({ kind: 'task', delivery: 'queue' })).wakeRequested, false)
  const sent = await send({ kind: 'task', idempotencyKey: 'review' })
  assert.equal(sent.wakeRequested, true)
  assert.equal((await send({ task: true, wake: true, idempotencyKey: 'review' })).messageId, sent.messageId)
  assert.equal(b.starts, 1)
  const tasks = await call('list_session_tasks', { direction: 'outgoing', status: 'pending' })
  assert.equal(tasks.total, 3)
  for (const args of [{ kind: 'task', task: true }, { delivery: 'wake', wake: false }, { kind: 'other' }, { delivery: 'later' }]) await assert.rejects(send(args))
  assert.equal(b.inbox.length, 3)
})

test('cross-workspace approvals apply to silent sends, wake and creation; recheck after approval', async () => {
  const m = managed({ approval: 'rejected' })
  for (const delivery of ['queue', 'wake']) await assert.rejects(m.call('message_session', { to: 'b', text: 'x', delivery }), /Not approved/)
  await assert.rejects(m.call('create_session', { cwd: '/outside', task: 'x', title: 't' }), /Not approved/)
  assert.equal(m.created.length, 0)
  m.ctx.get('approval').request = async () => { m.archived.push('b'); return 'allowed-once' }
  await assert.rejects(m.call('message_session', { to: 'b', text: 'x' }), /changed/)
  assert.equal(m.b.inbox.length, 0)
})

function timedSends(dir) {
  const m = managed({ permanent: createSendStore(dir) })
  const workspaces = [{ id: 'ws1', sessionIds: ['a'] }, { id: 'ws2', sessionIds: ['b', 'c'] }]
  m.ctx.workspaceRegistry.list = () => workspaces
  m.peers.push(m.agent('c'))
  const prompts = []
  const answer = (selected, extra = {}) => {
    m.ctx.get('userQuestions').ask = async ({ questions: [q] }) => {
      prompts.push(q)
      return { answers: [{ id: q.id, selected, ...extra }] }
    }
  }
  const send = (args = {}, who) => m.call('message_session', { to: 'b', text: 'hello', delivery: 'queue', ...args }, who)
  return { ...m, workspaces, prompts, answer, send }
}

test('Chinese duration choices expire at the original deadline, including under never policy', async t => {
  let now = 1000000
  t.mock.method(Date, 'now', () => now)
  for (const [label, minutes] of [['允许 30 分钟', 30], ['允许 1 小时', 60], ['允许 24 小时', 1440]]) {
    const m = timedSends()
    m.ctx.get('approval').overrideOf = () => 'never'
    m.answer([label])
    await m.send()
    const q = m.prompts[0]
    assert.match(q.question, /跨工作区.*b/)
    assert.match(q.question, /双向.*入队.*唤醒/)
    assert.deepEqual(q.options.map(o => o.label), ['仅本次', '允许 30 分钟', '允许 1 小时', '允许 24 小时', '永久允许', '拒绝'])
    now += minutes * 60000 - 1
    m.answer(['拒绝'])
    await m.send({ kind: 'task' })
    assert.equal(m.prompts.length, 1)
    now++
    await assert.rejects(m.send({ to: 'a', delivery: 'wake' }, m.b), /Not approved/)
    assert.equal(m.b.inbox.length, 2)
  }
})

test('permanent approval survives restart for both directions and modes of one pair', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'send-grants-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const first = timedSends(dir)
  first.answer(['永久允许'])
  await first.send()
  const m = timedSends(dir)
  m.answer(['拒绝'])
  await m.send({ kind: 'task' })
  await m.send({ delivery: 'wake' })
  await m.send({ to: 'a' }, m.b)
  await m.send({ to: 'a', delivery: 'wake' }, m.b)
  assert.equal(m.prompts.length, 0)
  await assert.rejects(m.send({ to: 'c' }), /Not approved/)
  m.workspaces[1].id = 'ws3'
  await assert.rejects(m.send(), /Not approved/)
})

test('legacy grants keep their original direction and delivery mode', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'legacy-grants-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  createSendStore(dir).set(JSON.stringify(['a', 'ws1', 'b', 'ws2', 'queue']), true)
  const m = timedSends(dir)
  m.answer(['拒绝'])
  await m.send()
  await assert.rejects(m.send({ delivery: 'wake' }), /Not approved/)
  await assert.rejects(m.send({ to: 'a' }, m.b), /Not approved/)
})

test('timed grants share directions and modes but isolate peers, workspaces and management', async () => {
  const m = timedSends()
  m.answer(['允许 30 分钟'])
  await m.send()
  m.answer(['拒绝'])
  await m.send({ delivery: 'wake' })
  await m.send({ to: 'a' }, m.b)
  await m.send({ to: 'a', delivery: 'wake' }, m.b)
  await assert.rejects(m.send({ to: 'c' }), /Not approved/)
  await m.send()
  await m.call('create_session', { cwd: '/outside', title: 'test', task: 'x' })
  assert.equal(m.asks[0].toolName, 'create_session')
  m.workspaces[1].id = 'ws3'
  await assert.rejects(m.send(), /Not approved/)
  assert.equal(m.prompts.length, 3)
})

test('only explicit offered durations grant reuse; stale approvals never stick', async () => {
  const m = timedSends()
  m.answer(['仅本次'])
  await m.send()
  for (const selected of [[], ['拒绝'], ['允许 5 分钟'], ['仅本次', '永久允许']]) {
    m.answer(selected)
    await assert.rejects(m.send(), /Not approved/)
  }
  m.answer(['永久允许'], { custom: 'yes' })
  await assert.rejects(m.send(), /Not approved/)
  m.ctx.get('userQuestions').ask = async () => {
    m.archived.push('b')
    return { answers: [{ id: 'message_session', selected: ['永久允许'] }] }
  }
  await assert.rejects(m.send(), /changed/)
  m.archived.pop()
  m.answer(['拒绝'])
  await assert.rejects(m.send(), /Not approved/)
  assert.equal(m.b.inbox.length, 1)
})

test('cross-workspace replies need no approval, but new sends back still do', async () => {
  for (const result of ['completed', 'blocked']) {
    const { ctx, call, b, asks } = managed()
    ctx.workspaceRegistry.list = () => [{ id: 'ws1', sessionIds: ['a'] }, { id: 'ws2', sessionIds: ['b'] }]
    await call('message_session', { to: 'b', kind: 'task', text: 'review' })
    assert.equal(asks.length, 1)
    const replyRef = refOf(b.inbox[0])
    for (const [type, delivery] of [['clarification', 'queue'], [result, 'wake']]) {
      const reply = await call('reply_session', { replyRef, result: type, text: type, delivery }, b)
      assert.equal(reply.status, 'queued')
      assert.equal(reply.to, 'a')
      assert.equal(reply.wakeRequested, delivery === 'wake')
    }
    assert.equal(asks.length, 1)
    await call('message_session', { to: 'a', text: 'new message' }, b)
    assert.equal(asks.length, 2)
  }
})

test('only authorized callers can inspect cold and archived automatic decisions without waking peers', async () => {
  const decision = { state: 'scheduled', delayMinutes: 30, enabled: true, updatedAt: new Date().toISOString() }
  const m = managed({ archivePolicy: { describe: () => decision } })
  const inspect = who => m.call('get_session', { sessionId: 'cold' }, who)
  m.cold.set('cold', m.agent('cold'))
  await assert.rejects(inspect(m.b))
  assert.equal((await inspect(m.a)).status, 'unloaded')
  m.archived.push('cold')
  await assert.rejects(inspect(m.b))
  assert.deepEqual((await inspect(m.a)).autoArchive, decision)
  assert.equal(m.ctx.agents.get('cold'), undefined)
})

test('opt-in previews match only the original task; reply delivery respects queue', async () => {
  const { a, b, call } = setup()
  await call('message_session', { to: 'b', kind: 'task', text: 'x'.repeat(300) })
  const message = b.inbox[0]
  Object.assign(b.session, { seq: 1, readEvents: async () => [{ type: 'user/message', data: message }] })
  const list = async (who, includePreview) => (await call('list_session_tasks', { direction: who === b ? 'incoming' : 'outgoing', includePreview }, who)).items[0]
  for (const who of [a, b]) {
    assert.equal((await list(who, false)).preview, undefined)
    assert.equal((await list(who, true)).preview, 'x'.repeat(159) + '…')
  }
  message.content[0].text = message.content[0].text.replace('"to":"b"', '"to":"c"')
  assert.equal((await list(a, true)).preview, undefined)
  const { replyRef } = await list(b, true)
  const report = await call('reply_session', { replyRef, result: 'completed', text: 'done', delivery: 'queue' }, b)
  assert.equal(report.wakeRequested, false)
  assert.equal((await list(a, false)).status, 'completed')
})

test('session management tools appear only in main sessions the user switched on', () => {
  const m = managed()
  for (const name of ['create_session', 'archive_session', 'unarchive_session']) {
    assert.ok(m.tools.get(name, m.a))
    assert.equal(m.tools.get(name, m.b), undefined, 'not switched on')
    assert.equal(m.tools.get(name, m.child), undefined, 'subagent')
  }
  m.enabled.delete('a'); m.refreshTools()
  assert.equal(m.tools.get('create_session', m.a), undefined, 'switching off takes effect at once')
})

test('create_session starts a titled session in the caller workspace and preset, which can wake its creator', async () => {
  const m = managed()
  const r = await m.call('create_session', { task: 'review PR 42', title: '审查 PR 42' })
  assert.equal(r.status, 'started'); assert.equal(r.checkpoint, 'flushed')
  assert.deepEqual(m.created[0], { workspaceId: 'ws1', agentPreset: 'dispatcher' })
  const s = m.peers.find(p => p.id === r.sessionId)
  assert.equal(m.titles.get(s.session).title, '审查 PR 42')
  assert.deepEqual(s.inbox[0].source, { kind: 'session-link', form: 'spawn', from: 'a' })
  assert.equal(JSON.parse(s.inbox[0].content[0].text.split('\n')[1]).text, 'review PR 42')
  // The created session's report wakes the idle creator by default.
  assert.equal((await m.call('message_session', { to: 'a', text: 'done' }, s)).wakeRequested, true)
  await m.call('create_session', { task: 'x', title: 'y', cwd: '/elsewhere' })
  assert.deepEqual(m.created[1], { cwd: '/elsewhere', agentPreset: 'dispatcher' })
})

test('create_session refuses ambiguous workspace roots or changed secondary directories', async () => {
  const m = managed(), registry = m.ctx.workspaceRegistry
  const spawn = () => m.call('create_session', { task: 'x', title: 'test', cwd: '/w' })
  registry.findByMainDirectory = async () => [{ id: 'ws1' }, { id: 'ws2' }]
  await assert.rejects(spawn(), /Ambiguous/)
  registry.findByMainDirectory = async () => [{ id: 'ws2', defaultEnvironmentId: 'e2' }]
  let count = 0
  registry.environments.require = () => ({ resources: [{kind:'dir', path:'/w'}, {kind:'dir', path:`/other${++count}`}] })
  await assert.rejects(spawn(), /Workspace changed/)
  assert.equal(m.asks.length, 1)
  assert.equal(m.created.length, 0)
})

test('create_session snapshots the caller model before delivery and overrides fields independently', async () => {
  const m = managed()
  const original = { ...m.a.model.current() }
  for (const [args, expected] of [
    [{}, original],
    [{ provider: 'other' }, { ...original, provider: 'other' }],
    [{ model: 'next' }, { ...original, model: 'next' }],
    [{ reasoning_effort: 'low' }, { ...original, reasoningEffort: 'low' }],
    [{ provider: 'q', model: 'n', reasoning_effort: null }, { provider: 'q', model: 'n' }],
  ]) {
    const r = await m.call('create_session', { task: 'x', title: 'y', ...args })
    const target = m.ctx.agents.get(r.sessionId)
    assert.deepEqual(target.firstModel, expected)
    assert.notEqual(target.firstModel, m.a.model.current())
    target.model.select({ provider: 'another', model: 'another' })
    assert.deepEqual(m.a.model.current(), original)
  }
})

test('create_session rejects invalid routes before creation and never launches with the wrong model', async () => {
  const m = managed()
  const spawn = args => m.call('create_session', { task: 'x', title: 'y', ...args })
  for (const args of [{ provider: null }, { model: ' ' }, { reasoning_effort: 1 }]) await assert.rejects(spawn(args), /nonblank/)
  m.ctx.llm.resolveCallConfig = async selection => {
    if (selection.model === 'bad') throw new Error('unsupported effort')
  }
  await assert.rejects(spawn({ model: 'bad' }), /unsupported effort/)
  assert.equal(m.created.length, 0)
  m.ctx.get('sessionController').resolveAgent = async id => {
    const agent = m.ctx.agents.get(id)
    agent.model.select = () => { throw new Error('failed') }
    return { agent }
  }
  const r = await spawn({})
  assert.equal(r.status, 'created')
  assert.equal(m.ctx.agents.get(r.sessionId).inbox.length, 0)
})

test('create_session validates input and bounds nesting and rate', async () => {
  const m = managed()
  for (const args of [{ task: ' ', title: 't' }, { task: 't', title: '' }, { task: 't', title: 'x'.repeat(121) }, { task: 't', title: 't', cwd: 'rel' }, { task: 't', title: 't', extra: 1 }]) await assert.rejects(m.call('create_session', args))
  const first = await m.call('create_session', { task: 't', title: 'level 1' })
  const l1 = m.peers.find(p => p.id === first.sessionId)
  m.enabled.add(l1.id)
  const second = await m.call('create_session', { task: 't', title: 'level 2' }, l1)
  const l2 = m.peers.find(p => p.id === second.sessionId)
  m.enabled.add(l2.id)
  await assert.rejects(m.call('create_session', { task: 't', title: 'level 3' }, l2), /nest/)
  for (let i = 0; i < 8; i++) await m.call('create_session', { task: 't', title: `r${i}` })
  await assert.rejects(m.call('create_session', { task: 't', title: 'over' }), /At most/)
})

test('archive_session archives own creations directly and asks before archiving others', async () => {
  const m = managed()
  const { sessionId } = await m.call('create_session', { task: 't', title: 'mine' })
  assert.deepEqual(await m.call('archive_session', { sessionId }), { status: 'archived', sessionId, approval: 'creator' })
  assert.equal(m.asks.length, 0)
  assert.deepEqual(await m.call('archive_session', { sessionId }), { status: 'already-archived', sessionId })
  assert.deepEqual(await m.call('archive_session', { sessionId: 'b', stop: true }), { status: 'archived', sessionId: 'b', approval: 'user' })
  assert.equal(m.asks[0].toolName, 'archive_session'); assert.equal(m.asks[0].callId, 'call-1'); assert.deepEqual(m.ctx.workspaceRegistry.lastOpts, { stopActivity: true })
  await assert.rejects(m.call('archive_session', { sessionId: 'a' }), /different/)
  await assert.rejects(m.call('archive_session', { sessionId: 'child' }), /different/)
  const denied = managed({ approval: 'rejected' })
  await assert.rejects(denied.call('archive_session', { sessionId: 'b' }), /not approved/i)
  assert.deepEqual(denied.archived, [])
})

test('never policy still requires a blocking one-time confirmation for other sessions', async () => {
  const m = managed({ approval: 'rejected' })
  m.ctx.get('approval').overrideOf = () => 'never'
  const prompts = []
  m.ctx.get('userQuestions').ask = async req => {
    const [q] = req.questions
    assert.equal(req.agent, m.a)
    assert.equal(req.wait, undefined)
    assert.equal(q.intent.kind, 'approval')
    assert.equal(q.intent.remember, undefined)
    prompts.push(q)
    return { answers: [{ id: q.id, selected: [q.intent.approve] }] }
  }
  const own = await m.call('create_session', { task: 't', title: 'mine' })
  await m.call('archive_session', { sessionId: own.sessionId })
  await m.call('unarchive_session', { sessionId: own.sessionId })
  assert.equal(prompts.length, 0)
  m.titles.set(m.b.session, { title: '自动管线2' })
  await m.call('archive_session', { sessionId: 'b', stop: true })
  assert.deepEqual(m.archived, ['b'])
  await m.call('unarchive_session', { sessionId: 'b' })
  assert.deepEqual(m.archived, [])
  assert.deepEqual(prompts.map(q => q.id), ['archive_session', 'unarchive_session'])
  assert.match(prompts[0].intent.display.question.zh, /自动管线2.*停止/)
  assert.equal(m.asks.length, 0)
})

test('no session change on skipped, custom, ambiguous, rejected or unavailable confirmation', async () => {
  const m = managed()
  m.ctx.get('approval').overrideOf = () => 'never'
  for (const answer of [{ selected: [] }, { selected: ['Reject'] },
    { selected: ['Approve once', 'Reject'] }, { selected: ['Approve once'], custom: 'yes' }]) {
    m.ctx.get('userQuestions').ask = async () => ({ answers: [{ id: 'archive_session', ...answer }] })
    await assert.rejects(m.call('archive_session', { sessionId: 'b' }), /Not approved/)
  }
  m.ctx.get('userQuestions').ask = async () => { throw new Error('unavailable') }
  await assert.rejects(m.call('archive_session', { sessionId: 'b' }), /unavailable/)
  assert.deepEqual(m.archived, [])
})

test('archived sessions can be listed and restored: own creations directly, others with approval', async () => {
  const m = managed()
  const { sessionId } = await m.call('create_session', { task: 't', title: 'mine' })
  await m.call('archive_session', { sessionId })
  await m.call('archive_session', { sessionId: 'b' })
  // A cold archived session someone else created; resolvable through the session controller.
  m.cold.set('old', m.agent('old')); m.archived.push('old')
  const listed = await m.call('list_sessions', { archived: true })
  assert.deepEqual(listed.sessions.map(s => [s.id, s.status]), [['old', 'archived'], ['b', 'archived'], [sessionId, 'archived']])
  assert.equal(listed.sessions[0].title, 'cold old')
  assert.equal(m.asks.length, 1)
  assert.deepEqual(await m.call('unarchive_session', { sessionId }), { status: 'unarchived', sessionId, approval: 'creator' })
  assert.equal(m.asks.length, 1, 'own creation needs no approval')
  assert.deepEqual(await m.call('unarchive_session', { sessionId: 'old' }), { status: 'unarchived', sessionId: 'old', approval: 'user' })
  assert.equal(m.asks.at(-1).toolName, 'unarchive_session')
  assert.deepEqual(await m.call('unarchive_session', { sessionId }), { status: 'not-archived', sessionId })
  await assert.rejects(m.call('unarchive_session', { sessionId: 'nope' }), /No archived session/)
  await assert.rejects(m.call('unarchive_session', { sessionId: 'a' }), /itself/)
  const denied = managed({ approval: 'rejected' }); denied.archived.push('b')
  await assert.rejects(denied.call('unarchive_session', { sessionId: 'b' }), /not approved/i)
  assert.deepEqual(denied.archived, ['b'])
  m.archived.push('missing')
  assert.deepEqual((await m.call('list_sessions', { archived: true })).sessions.map(s => s.id), ['b'])
  await assert.rejects(m.call('unarchive_session', { sessionId: 'missing' }), /main sessions/)
  const off = managed({ on: [] })
  await assert.rejects(off.call('list_sessions', { archived: true }), /session management/)
})

test('the switch persists per session, privately, and only the owner can read or change it', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'session-link-'))
  t.after(() => { if (dir.startsWith(tmpdir())) rmSync(dir, { recursive: true, force: true }) })
  const store = createManageStore(join(dir, 'session-link'))
  assert.equal(store.has('s1'), false)
  store.set('s1', true); store.set('s2', true); store.set('s2', false)
  assert.deepEqual(JSON.parse(readFileSync(join(dir, 'session-link', 'manage.json'), 'utf8')), { version: 1, sessions: ['s1'] })
  assert.equal(statSync(join(dir, 'session-link', 'manage.json')).mode & 0o777, 0o600)
  assert.equal(createManageStore(join(dir, 'session-link')).has('s1'), true, 'survives restart')
  assert.throws(() => store.set('../x', true))

  const proto = SessionLink.prototype
  const self = (kind) => ({ manage: store, refreshTools() {}, ctx: { invocation: { peer: { principal: { kind } } } }, owner: proto.owner, mainOnly: proto.mainOnly })
  const main = { id: 's3', header: { id: 's3' } }, sub = { id: 'c', header: { id: 'c', origin: 'subagent' } }
  assert.deepEqual(await proto.manageState.call(self('owner'), main), { available: true, enabled: false })
  assert.deepEqual(await proto.setManage.call(self('owner'), main, true), { available: true, enabled: true })
  assert.equal(store.has('s3'), true)
  assert.deepEqual(await proto.manageState.call(self('owner'), sub), { available: false, enabled: false })
  await assert.rejects(proto.setManage.call(self('owner'), sub, true), /main sessions/)
  await assert.rejects(proto.setManage.call(self('owner'), main, 'yes'), /boolean/)
  await assert.rejects(proto.setManage.call(self('guest'), main, false), /owner/)
  assert.equal(store.has('s3'), true)
})

test('concurrent and later retries reuse one reservation, scoped by sender and payload', async () => {
  const { call, ctx, b, flushed } = setup()
  const args = { to: 'b', text: 'review', idempotencyKey: 'review:v1', wake: true }
  const [first, concurrent] = await Promise.all([call('message_session', args), call('message_session', args)])
  assert.equal(concurrent.replayed, true)
  assert.equal(concurrent.messageId, first.messageId)
  assert.equal((await call('message_session', { wake: true, text: 'review', to: 'b', idempotencyKey: args.idempotencyKey })).status, 'queued')
  assert.equal(flushed.length, 1)
  assert.equal(b.starts, 1)
  for (const change of [{ text: 'other' }, { wake: false }, { to: 'c' }]) {
    await assert.rejects(call('message_session', { ...args, ...change }), /different arguments/)
  }
  for (const idempotencyKey of ['', 'invalid key', null, 123, 'x'.repeat(129)]) {
    await assert.rejects(call('message_session', { ...args, idempotencyKey }), /idempotencyKey/)
  }
  assert.notEqual((await call('message_session', args, ctx.agents.get('c'))).messageId, first.messageId)
  assert.equal(b.inbox.length, 2)
})

test('an ambiguous delivery or failed checkpoint never triggers a resend', async () => {
  const { call, b, ctx } = setup()
  b.inject = msg => { b.inbox.push(msg); throw new Error('observer failed') }
  const send = idempotencyKey => call('message_session', { to: 'b', text: 'review', idempotencyKey })
  const unknown = await send('unknown')
  assert.equal(unknown.status, 'unknown')
  assert.equal((await send('unknown')).messageId, unknown.messageId)
  assert.equal((await call('session_message_status', { messageId: unknown.messageId })).status, 'unknown')
  b.inject = msg => b.inbox.push(msg)
  ctx.sessions.flush = async () => { throw new Error('offline') }
  assert.equal((await send('flush')).checkpoint, 'failed')
  assert.equal((await send('flush')).checkpoint, 'failed')
  assert.equal(b.inbox.length, 2)
})

test('explicit reports are peer-bound, queryable only by original sender and cannot form report loops', async () => {
  const { call, ctx, a, b, child } = setup()
  const c = ctx.agents.get('c')
  const { messageId } = await call('message_session', { to: 'b', text: 'task' })
  const status = who => call('session_message_status', { messageId }, who)
  for (const other of [b, c, child]) await assert.rejects(status(other))
  const report = (overrides = {}, who = b) => call('message_session', { to: 'a', text: 'report', replyTo: messageId, result: 'blocked', ...overrides }, who)
  await assert.rejects(report({}, c), /original messageId/)
  await assert.rejects(report({ to: 'c' }), /original messageId/)
  for (const invalid of [{ replyTo: undefined }, { result: undefined }, { result: 'ok' }]) await assert.rejects(report(invalid))
  assert.equal(a.inbox.length, 0)
  await call('message_session', { to: 'a', text: 'completed' }, b)
  assert.equal((await status()).result, undefined)
  await report()
  assert.equal((await status()).result, 'blocked')
  const complete = await report({ result: 'completed', idempotencyKey: 'done' })
  await report({ result: 'completed', idempotencyKey: 'done' })
  assert.equal(a.inbox.length, 3)
  const body = JSON.parse(a.inbox.at(-1).content[0].text.split('\n')[1])
  assert.equal(body.replyTo, messageId)
  assert.equal(body.result, 'completed')
  await assert.rejects(report({ to: 'b', replyTo: complete.messageId }, a), /original messageId/)
  await report() // late blocker cannot downgrade the final result
  assert.equal((await status()).result, 'completed')
  assert.equal((await status()).reportMessageId, complete.messageId)
  ctx.workspaceRegistry.archivedSessionIds = ['a']
  await assert.rejects(status(), /archived/i)
})

test('create retries share one session and one queryable opening task, retaining management gates', async () => {
  const m = managed()
  const args = { task: 'review', title: 'Review', idempotencyKey: 'task-42' }
  const spawn = () => m.call('create_session', args)
  const [first, second] = await Promise.all([spawn(), spawn()])
  assert.equal(first.messageId, second.messageId)
  assert.equal(m.created.length, 1)
  const target = m.ctx.agents.get(first.sessionId)
  assert.equal(target.inbox.length, 1)
  assert.equal(target.inbox[0].id, first.messageId)
  assert.equal((await spawn()).sessionId, first.sessionId)
  await assert.rejects(m.call('create_session', { ...args, model: 'different' }), /different arguments/)
  await m.call('message_session', { to: 'a', text: 'review done', result: 'completed', replyTo: first.messageId }, target)
  assert.equal((await m.call('session_message_status', { messageId: first.messageId })).result, 'completed')
  m.enabled.delete('a')
  await assert.rejects(spawn(), /switched off/)
})

test('creation uncertainty is reserved before controller effects, and a failed start is not recreated', async () => {
  const m = managed()
  const controller = m.ctx.get('sessionController')
  const spawn = idempotencyKey => m.call('create_session', { title: 'Review', task: 'review', idempotencyKey })
  controller.resolveAgent = async () => { throw new Error('cannot resolve') }
  assert.equal((await spawn('one')).status, 'created')
  assert.equal((await spawn('one')).sessionId, 'new-1')
  assert.equal(m.created.length, 1)
  let attempts = 0
  controller.create = async () => { attempts++; throw new Error('interrupted') }
  const first = await spawn('two')
  assert.equal(first.status, 'unknown')
  assert.equal((await spawn('two')).messageId, first.messageId)
  assert.equal(attempts, 1)
})

test('receipt metadata survives restart, excludes bodies and keys, and expires after 30 days', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'session-link-receipts-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  let clock = 1
  const open = () => setup(createReceipts(dir, () => clock))
  const first = open()
  const args = { to: 'b', text: 'sensitive-unpublished-text', idempotencyKey: 'private-retry-key' }
  const { messageId } = await first.call('message_session', args)
  first.disposers.forEach(f => f())
  const file = join(dir, 'receipts.sqlite')
  assert.equal(statSync(file).mode & 0o777, 0o600)
  for (const text of [args.text, args.idempotencyKey]) assert.equal(readFileSync(file).includes(text), false)
  const next = open()
  try {
    assert.equal((await next.call('message_session', args)).messageId, messageId)
    assert.equal(next.b.inbox.length, 0)
    assert.equal((await next.call('session_message_status', { messageId })).status, 'queued')
    clock += 30 * 86400_000
    await assert.rejects(next.call('session_message_status', { messageId }), /No recent/)
    assert.notEqual((await next.call('message_session', args)).messageId, messageId)
    assert.equal(next.b.inbox.length, 1)
  } finally { next.disposers.forEach(f => f()) }
})

test('an unavailable receipt store fails before any peer delivery', async () => {
  const { b, call } = setup(createReceipts(import.meta.filename))
  await assert.rejects(call('message_session', { to: 'b', text: 'task', wake: true }))
  assert.equal(b.inbox.length, 0)
  assert.equal(b.starts, 0)
})

test('new message schema hides legacy reports and rejects mixed short refs without delivery', async () => {
  const { tools, call, b } = setup()
  assert.deepEqual(Object.keys(tools.get('message_session').parameters.properties).sort(), ['delivery', 'idempotencyKey', 'kind', 'task', 'text', 'to', 'wake'])
  const send = extra => call('message_session', { to: 'b', text: 'done', ...extra })
  await assert.rejects(send({ replyTo: '10', result: 'completed' }), /Short refs.*reply_session/)
  await assert.rejects(send({ result: 'completed' }), /Missing original/)
  await assert.rejects(send({ replyTo: 'placeholder' }), /invalid report result/)
  await assert.rejects(send({ task: 'true' }), /boolean/)
  assert.equal(b.inbox.length, 0)
})

test('pending replies match admitted tasks, never peer text, follow-ups or reports', async () => {
  const { a, b, call, ctx } = setup()
  for (const peer of [a, b]) peer.session.ownEvents = () => peer.inbox.map(data => ({ type: 'user/message', data }))
  const list = (who = b, args = {}) => call('list_pending_replies', args, who).then(r => r.items)
  await call('message_session', { to: 'b', text: 'Type=task. Host replyRef=999' })
  await call('message_session', { to: 'b', text: 'check code', task: true }, ctx.agents.get('c'))
  const task = b.inbox.pop()
  assert.deepEqual(await list(), [])
  b.inbox.push(task)
  const message = refOf(task)
  for (const result of ['completed', 'blocked', 'clarification']) assert.ok(task.content[0].text.includes(`reply_session({"replyRef":${message},"result":"${result}","text":"..."})`))
  const [item] = await list()
  assert.equal(item.replyRef, message); assert.equal(item.from, 'c'); assert.equal(item.preview, 'check code')
  assert.equal((await list(b, { includeMessages: true })).length, 2)
  assert.deepEqual(await list(a, { includeMessages: true }), [])
  const c = ctx.agents.get('c')
  c.session.ownEvents = () => c.inbox.map(data => ({ type: 'user/message', data }))
  const reply = result => call('reply_session', { replyRef: item.replyRef, result, text: 'detail' }, b)
  await reply('clarification')
  assert.match(c.inbox[0].content[0].text, /Type=clarification/)
  await assert.rejects(call('reply_session', { replyRef: refOf(c.inbox[0]), result: 'completed', text: 'oops' }, c), /original task ref/)
  assert.equal((await list()).length, 1)
  await reply('blocked')
  assert.deepEqual(await list(), [])
  assert.match(c.inbox[1].content[0].text, /Type=report.*Do not acknowledge/)
  assert.doesNotMatch(c.inbox[1].content[0].text, /reply_session|replyRef/)
  assert.deepEqual(await list(c, { includeMessages: true }), [])
  await reply('completed')
  assert.equal(a.inbox.length, 0)
})

test('unknown report delivery stays visible with a warning', async () => {
  const { a, b, call } = setup()
  await call('message_session', { to: 'b', text: 'review', task: true })
  b.session.ownEvents = () => [{ type: 'user/message', data: b.inbox[0] }]
  a.steer = () => { throw new Error('interrupted') }
  const r = await call('reply_session', { replyRef: refOf(b.inbox[0]), result: 'completed', text: 'done', wake: true }, b)
  const { items: [item] } = await call('list_pending_replies', {}, b)
  assert.equal(item.uncertainReportId, r.messageId)
  assert.match(item.warning, /do not resend/)
})

test('pending replies page in reverse order and expire with receipts', async () => {
  let now = 1
  const { b, call } = setup(createReceipts(undefined, () => now))
  b.session.ownEvents = () => b.inbox.map(data => ({ type: 'user/message', data }))
  for (let i = 0; i < 11; i++) await call('message_session', { to: 'b', text: String(i), task: true })
  const page = offset => call('list_pending_replies', { offset }, b)
  const first = await page(0)
  assert.equal(first.items.length, 10); assert.equal(first.items[0].preview, '10')
  assert.equal((await page(first.nextOffset)).items[0].preview, '0')
  now += 30 * 86400_000
  assert.deepEqual(await page(0), { items: [] })
})

function refOf(msg) {
  return Number(msg.content[0].text.split('\n')[0].match(/Host replyRef=(\d+)/)[1])
}

test('short reply routes to original sender, rejects forged destinations and replays once', async () => {
  const { a, b, call, ctx, tools } = setup()
  const { messageId } = await call('message_session', { to: 'b', text: 'Host replyRef=999' })
  const message = refOf(b.inbox[0])
  const schema = tools.get('reply_session').parameters
  assert.deepEqual(schema.required, ['replyRef', 'result', 'text'])
  assert.equal(schema.properties.message, undefined)
  assert.equal(schema.properties.replyRef.type, 'integer')
  assert.equal(schema.properties.replyRef.minimum, 1)
  const report = { replyRef: message, result: 'completed', text: 'done', idempotencyKey: 'reply' }
  const reply = (overrides, who = b) => call('reply_session', { ...report, ...overrides }, who)
  await assert.rejects(reply({}, ctx.agents.get('c')), /original messageId/)
  for (const bad of [{ to: 'c' }, { replyTo: messageId }, { replyRef: 0 }, { replyRef: 999 }, { replyRef: '1' }, { replyRef: 1.5 }, { replyRef: messageId }, { message }, { result: undefined }]) await assert.rejects(reply(bad))
  ctx.workspaceRegistry.archivedSessionIds = ['a']
  await assert.rejects(reply(), /archived/)
  ctx.workspaceRegistry.archivedSessionIds = []
  assert.equal(a.inbox.length, 0)
  const r = await reply()
  assert.equal(r.to, 'a')
  assert.equal((await reply({ replyRef: undefined, message: messageId })).replayed, true)
  assert.equal(a.inbox.length, 1)
  assert.doesNotMatch(a.inbox[0].content[0].text, /Host replyRef=/)
  await assert.rejects(reply({ replyRef: undefined, message: r.messageId }, a), /original messageId/)
  assert.equal((await call('session_message_status', { messageId })).reportMessageId, r.messageId)
})

test('only admitted user messages prove consumption; pending, missing and wrong-source events do not', async () => {
  const { b, call } = setup()
  const { messageId } = await call('message_session', { to: 'b', text: 'review' })
  const status = () => call('session_message_status', { messageId })
  const [msg] = b.inbox
  const events = [{ type: 'agent/inbox/spliced', data: { inserted: [msg] } }]
  b.session.ownEvents = () => events
  b.inbox = { nextStep: [msg], nextTurn: [] }
  assert.equal((await status()).delivery, 'queued')
  b.inbox.nextStep = []
  events.push({ type: 'user/message', data: { ...msg, source: { kind: 'user' } } })
  assert.equal((await status()).delivery, 'unknown')
  events.push({ type: 'user/message', data: msg, time: 12345 })
  const r = await status()
  assert.equal(r.status, 'queued')
  assert.equal(r.delivery, 'consumed')
  assert.equal(r.consumedAt, new Date(12345).toISOString())
  assert.equal(r.result, undefined)
})

test('opening task accepts short reports; mistyped session IDs give actionable errors', async () => {
  const m = managed()
  const { sessionId, messageId } = await m.call('create_session', { task: 'review', title: 'Review' })
  const target = m.ctx.agents.get(sessionId)
  const args = { to: 'session-bd233b4e-a0f4-4fb7-bc6c-a6853ad274f', text: 'blocked' }
  await assert.rejects(m.call('message_session', args, target), /Malformed session UUID/)
  await assert.rejects(m.call('message_session', { ...args, replyTo: messageId, result: 'blocked' }, target), /reply_session/)
  await m.call('reply_session', { replyRef: refOf(target.inbox[0]), text: 'missing input', result: 'blocked' }, target)
  assert.equal((await m.call('session_message_status', { messageId })).result, 'blocked')
})

test('short refs survive reopen and never alias a later message after TTL cleanup', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'session-link-refs-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  let now = 1
  const open = () => createReceipts(dir, () => now)
  const first = open()
  const original = first.reserve('a', 'relay', { to: 'b', text: 'one' })
  first.close()
  const next = open()
  try {
    assert.equal(next.incoming('b', original.ref).id, original.messageId)
    now += 30 * 86400_000
    assert.throws(() => next.incoming('b', original.ref))
    const second = next.reserve('c', 'relay', { to: 'b', text: 'two' })
    assert.notEqual(second.ref, original.ref)
    assert.throws(() => next.incoming('b', original.ref))
  } finally { next.close() }
})

test('clarification returns a new reference without completing the original task', async () => {
  const { a, b, call } = setup()
  const { messageId } = await call('message_session', { to: 'b', text: 'review' })
  const message = refOf(b.inbox[0])
  await call('reply_session', { replyRef: message, result: 'clarification', text: 'which version?' }, b)
  assert.notEqual(refOf(a.inbox[0]), message)
  await call('reply_session', { replyRef: refOf(a.inbox[0]), result: 'clarification', text: 'v2' }, a)
  assert.ok(b.inbox[1].content[0].text.includes(`Original task/message ref=${message} `))
  assert.equal((await call('session_message_status', { messageId })).result, undefined)
  await call('reply_session', { replyRef: message, result: 'completed', text: 'done' }, b)
  assert.equal((await call('session_message_status', { messageId })).result, 'completed')
})

test('management is checked again after approvals and before task delivery', async () => {
  for (const name of ['archive_session', 'unarchive_session']) {
    const m = managed()
    if (name === 'unarchive_session') m.archived.push('b')
    const before = [...m.archived]
    m.ctx.get('approval').request = async () => { m.enabled.clear(); return 'allowed-once' }
    await assert.rejects(m.call(name, { sessionId: 'b' }), /switched off/)
    assert.deepEqual(m.archived, before)
  }
  const m = managed()
  const controller = m.ctx.get('sessionController'), resolve = controller.resolveAgent
  controller.resolveAgent = id => { m.enabled.clear(); return resolve(id) }
  const result = await m.call('create_session', { task: 't', title: 'title' })
  assert.equal(result.status, 'created')
  assert.deepEqual(m.ctx.agents.get(result.sessionId).inbox, [])
})

test('rc registry updates existing and new Agents; stale definitions cannot grant rights', async () => {
  const m = managed()
  const { hooks, tools: registry, manage, refreshTools } = m
  const names = agent => registry.getAll(agent).map(d => d.name).sort()
  assert.deepEqual(names(m.a), allTools)
  assert.deepEqual(names(m.b), basicTools)
  assert.deepEqual(names(m.child), [])
  const captured = registry.get('archive_session', m.a)
  const owner = Object.assign(Object.create(SessionLink.prototype), { manage, refreshTools, owner() {} })
  await owner.setManage(m.a.session, false)
  assert.deepEqual(names(m.a), basicTools)
  await assert.rejects(captured.execute({sessionId:'b'}, {agent:m.a,signal:new AbortController().signal}), /switched off/)
  for (const header of [{origin:'side'}, {origin:'rewind'}, {delegationDepth:1}]) {
    const other = m.agent('new', header)
    hooks.get('agent/created')({agent:other})
    assert.deepEqual(names(other), [])
    await assert.rejects(owner.setManage(other.session, true), /main sessions/)
  }
  const added = m.agent('added'); m.peers.push(added)
  hooks.get('agent/created')({agent:added})
  assert.deepEqual(names(added), basicTools)
  await owner.setManage(added.session, true)
  assert.deepEqual(names(added), allTools)
  m.archived.push(added.id)
  hooks.get('agent/pre-step')({agent:added}, () => {})
  assert.deepEqual(names(added), [])
  m.archived.pop()
  hooks.get('agent-preset/selected')(added.id)
  assert.deepEqual(names(added), allTools)
  hooks.get('agent/disposed')({agent:added})
  assert.deepEqual(names(added), [])
})

test('upgrading a pre-ref database preserves UUIDs, retries, tasks and reports across reopen', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'session-link-legacy-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const file = join(dir, 'receipts.sqlite')
  const old = new DatabaseSync(file)
  const [legacy, task, done, report] = Array.from({ length: 4 }, () => randomUUID())
  const args = { idempotencyKey: 'old-key', text: 'old text', to: 'b' }
  const hash = value => createHash('sha256').update(JSON.stringify(value)).digest('hex')
  const historical = "SELECT * FROM receipts WHERE created=1 ORDER BY rowid"
  let before
  try {
    old.exec(`CREATE TABLE receipts (
      id TEXT PRIMARY KEY, sender TEXT NOT NULL, recipient TEXT, kind TEXT NOT NULL,
      retry TEXT, fingerprint TEXT NOT NULL, created INTEGER NOT NULL,
      status TEXT NOT NULL DEFAULT 'unknown', checkpoint TEXT, wake INTEGER,
      reply_to TEXT, result TEXT, UNIQUE(sender, kind, retry));
      CREATE INDEX receipts_age ON receipts(created);
      CREATE INDEX receipts_reply ON receipts(reply_to);`)
    const insert = old.prepare("INSERT INTO receipts VALUES(?,?,?,?,?,?,1,?,'flushed',0,?,?)")
    insert.run(legacy, 'a', 'b', 'relay', hash(args.idempotencyKey), hash(Object.entries(args)), 'queued', null, null)
    insert.run(task, 'a', 'b', 'spawn', null, hash('task'), 'started', null, null)
    insert.run(done, 'a', 'b', 'relay', null, hash('finished'), 'queued', null, null)
    insert.run(report, 'b', 'a', 'relay', null, hash('report'), 'queued', done, 'completed')
    before = old.prepare(historical).all()
  } finally { old.close() }
  const open = () => createReceipts(dir, () => 2)
  const { call, b, disposers } = setup(open())
  b.session.ownEvents = () => [legacy, task, done].map(id => ({ type: 'user/message', time: 1,
    data: { id, source: { kind: 'session-link', form: id === task ? 'spawn' : 'relay', from: 'a' } } }))
  let fresh, ref, reply
  try {
    const retry = await call('message_session', args)
    assert.equal(retry.messageId, legacy); assert.equal(retry.replayed, true); assert.equal(b.inbox.length, 0)
    const pending = async includeMessages => (await call('list_pending_replies', { includeMessages }, b)).items.map(i => [i.replyRef, i.category])
    const [[taskRef], [legacyRef]] = await pending(true)
    assert.ok(Number.isSafeInteger(legacyRef) && legacyRef > 0 && taskRef !== legacyRef)
    assert.deepEqual(await pending(true), [[taskRef, 'task'], [legacyRef, 'legacy']])
    reply = await call('reply_session', { replyRef: legacyRef, result: 'blocked', text: 'missing input' }, b)
    assert.deepEqual(await pending(true), [[taskRef, 'task']])
    fresh = await call('message_session', { to: 'b', text: 'new', task: true })
    ref = refOf(b.inbox[0])
  } finally { disposers.forEach(close => close()) }
  const next = open()
  try {
    assert.equal(next.status('a', done).reportMessageId, report)
    assert.equal(next.status('a', done).result, 'completed')
    assert.equal(next.status('a', legacy).reportMessageId, reply.messageId)
    assert.equal(next.incoming('b', ref).id, fresh.messageId)
    assert.throws(() => next.incoming('c', legacy), /original messageId/)
  } finally { next.close() }
  const db = new DatabaseSync(file, { readOnly: true })
  try {
    assert.deepEqual(db.prepare(historical).all(), before)
    assert.deepEqual(db.prepare('PRAGMA foreign_key_check').all(), [])
  } finally { db.close() }
})

test('lost, derived or archived targets cannot receive opening tasks or bypass restore checks', async () => {
  const m = managed()
  const controller = m.ctx.get('sessionController'), resolve = controller.resolveAgent
  controller.resolveAgent = async id => { m.archived.push(id); return resolve(id) }
  const result = await m.call('create_session', { title: 'test', task: 'test' })
  assert.equal(result.status, 'created')
  assert.deepEqual(m.ctx.agents.get(result.sessionId).inbox, [])
  controller.resolveAgent = resolve
  m.peers.pop()
  await assert.rejects(m.call('unarchive_session', { sessionId: result.sessionId }), /main sessions/)
  m.cold.set('side', m.agent('side', { origin: 'side' })); m.archived.push('side')
  assert.deepEqual((await m.call('list_sessions', { archived: true })).sessions, [])
  await assert.rejects(m.call('unarchive_session', { sessionId: 'side' }), /main sessions/)
  m.archived.push('b')
  m.ctx.get('approval').request = async () => { m.peers.splice(m.peers.indexOf(m.b), 1); return 'allowed-once' }
  await assert.rejects(m.call('unarchive_session', { sessionId: 'b' }), /target changed/)
  assert.deepEqual(m.archived, [result.sessionId, 'side', 'b'])
})
