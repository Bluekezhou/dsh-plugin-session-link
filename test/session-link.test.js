import test from 'node:test'
import assert from 'node:assert/strict'
import { apply } from '../index.js'

function setup() {
  const agent = (id, header = {}) => ({ id, status: 'idle', session: { header }, inbox: [], starts: 0, steer(msg) { this.starts++; this.status = "running"; this.inbox.push(msg) }, inject(msg) { this.inbox.push(msg) } })
  const [a, b, c, child] = [agent('a'), agent('b'), agent('c'), agent('child', { origin: 'subagent' })]
  const peers = [a, b, c, child], tools = new Map(), disposers = [], flushed = []
  const ctx = {
    effect(fn) { disposers.push(fn()) },
    tools: { register(def, options) { tools.set(def.name, { ...def, ...options }); return () => tools.delete(def.name) } },
    workspaceRegistry: { archivedSessionIds: [] },
    agents: { get: id => peers.find(a => a.id === id), list: () => peers },
    sessions: { async flush(s) { flushed.push(s); return true } },
    sessionTitle: { get: session => session === b.session ? { title: 'Build' } : undefined },
  }
  apply(ctx)
  const call = (name, args, agent = a, signal = new AbortController().signal) => tools.get(name).execute(args, { agent, signal })
  return { a, b, child, ctx, call, tools, disposers, flushed }
}

test('pages addressable main sessions and cleans up tools', async () => {
  const { call, tools, child, disposers } = setup()
  assert.deepEqual(await call('list_sessions', { limit: 1 }), { self: 'a', sessions: [{ id: 'b', status: 'idle', title: 'Build' }], total: 2, nextOffset: 1 })
  assert.deepEqual((await call('list_sessions', { offset: 1 })).sessions.map(s => s.id), ['c'])
  await assert.rejects(call('list_sessions', { limit: 101 }))
  for (const tool of tools.values()) assert.equal(tool.when({ agent: child }), false)
  disposers.forEach(close => close()); assert.equal(tools.size, 0)
})

test('archive after discovery hides the peer before pagination and blocks both directions until restored', async () => {
  const { call, ctx, a, b, flushed } = setup()
  const { sessions: [peer] } = await call('list_sessions', { limit: 1 })
  ctx.workspaceRegistry.archivedSessionIds = [peer.id]
  assert.deepEqual(await call('list_sessions', { limit: 1 }), { self: 'a', total: 1, sessions: [{ id: 'c', status: 'idle' }] })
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
  assert.match(header, /message_session with to=from before waiting/);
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
