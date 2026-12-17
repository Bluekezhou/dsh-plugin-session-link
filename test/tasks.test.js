import test from 'node:test'
import assert from 'node:assert/strict'
import { createReceipts } from '../receipts.mjs'
import { listSessionTasks } from '../tasks.mjs'

function setup(t) {
  let now = 0
  const receipts = createReceipts(undefined, () => now)
  t.after(() => receipts.close())
  const agents = new Map()
  function agent(id) {
    if (agents.has(id)) return agents.get(id)
    const events = [], reads = []
    const value = {
      id, events, reads, inbox: { nextTurn: [], nextStep: [] },
      session: {
        get seq() { return events.length },
        async readEvents(from, to) { reads.push([from, to]); return events.slice(from, to) },
      },
    }
    agents.set(id, value)
    return value
  }
  function send(sender, to, options = {}, status = 'queued') {
    const spawn = options.title !== undefined
    const { messageId, ref } = receipts.reserve(sender, spawn ? 'spawn' : 'relay', spawn
      ? { task: 'private task', ...options } : { to, text: 'private text', task: !options.replyTo, ...options })
    receipts.finish({ messageId, status, ...(spawn && { sessionId: to }) })
    const data = { id: messageId, source: { kind: 'session-link', from: sender }, get content() { throw new Error('read private body') } }
    return { messageId, ref, data, admit() { agent(to).events.push({ type: 'user/message', data }) } }
  }
  function list(id, direction, filters = {}, lookup = peer => agents.get(peer)) {
    return listSessionTasks(receipts, agent(id), { direction, ...filters }, lookup)
  }
  return { agent, send, receipts, list, expire() { now += 30 * 86400_000 } }
}

test('only admitted incoming tasks are visible, before counts or pagination; no bodies or unrelated metadata', async t => {
  const { agent, send, list } = setup(t)
  const peer = agent('b')
  send('a', 'b').admit()
  peer.session.inheritedEventCount = 1
  const task = send('a', 'b')
  task.admit()
  send('a', 'b', { task: false }).admit()
  send('a', 'b', { task: false, clarificationOf: task.messageId }).admit()
  send('a', 'c').admit()
  send('c', 'b')
  const fake = send('a', 'b')
  fake.data.source.from = 'c'
  fake.admit()
  assert.deepEqual(await list('b', 'incoming', { limit: 1 }), { total: 1, items: [{
    messageId: task.messageId, sessionId: 'a', kind: 'relay', replyRef: task.ref,
    delivery: 'consumed', receiptStatus: 'queued', status: 'pending', createdAt: new Date(0).toISOString(),
  }] })
  assert.deepEqual(await list('b', 'incoming', { sessionId: 'c' }), { total: 0, items: [] })
  assert.deepEqual(await list('b', 'outgoing'), { total: 0, items: [] })
  assert.equal((await list('a', 'outgoing', { sessionId: 'b' })).total, 3)
})

test('create_session counts started tasks only; reports match legacy status and pending APIs', async t => {
  const { list, send, receipts, expire } = setup(t)
  send('a', 'c', { title: 'not started' }, 'created')
  send('a', 'd', { title: 'unknown start' }, 'unknown')
  const task = send('a', 'b', { title: 'private title' }, 'started')
  task.admit()
  const report = result => send('b', 'a', { replyTo: task.messageId, result })
  const outgoing = await list('a', 'outgoing')
  assert.deepEqual(outgoing, { total: 1, items: [{ messageId: task.messageId, sessionId: 'b',
    receiptStatus: 'started', delivery: 'consumed', createdAt: new Date(0).toISOString(), status: 'pending', kind: 'spawn' }] })
  assert.equal(receipts.pending('b', false).length, 1)
  const blocked = report('blocked')
  assert.equal((await list('b', 'incoming', { status: 'blocked' })).items[0].reportMessageId, blocked.messageId)
  assert.equal((await list('a', 'outgoing', { status: 'pending' })).total, 0)
  assert.equal(receipts.pending('b', false).length, 0)
  const completed = report('completed')
  report('blocked')
  assert.equal(receipts.status('a', task.messageId).reportMessageId, completed.messageId)
  for (const [id, direction] of [['a', 'outgoing'], ['b', 'incoming']]) {
    const result = await list(id, direction, { status: 'completed' })
    assert.equal(result.items[0].reportMessageId, completed.messageId)
    assert.equal((await list(id, direction, { status: 'blocked' })).total, 0)
  }
  assert.equal((await list('b', 'outgoing')).total, 0)
  expire()
  assert.equal((await list('a', 'outgoing')).total, 0)
  assert.equal((await list('b', 'incoming')).total, 0)
})

test('uncertain report remains pending and its identifier is visible only to the reporter', async t => {
  const { send, list } = setup(t)
  const task = send('a', 'b')
  task.admit()
  const report = send('b', 'a', { replyTo: task.messageId, result: 'completed' }, 'unknown')
  const inbound = await list('b', 'incoming', { status: 'pending' })
  assert.equal(inbound.items[0].uncertainReportId, report.messageId)
  const outbound = await list('a', 'outgoing', { status: 'pending' })
  assert.equal(outbound.total, 1)
  assert.ok(!('uncertainReportId' in outbound.items[0]))
})

test('outgoing checks only page peers once, respecting queues and bounded history reads', async t => {
  const { send, agent, list } = setup(t)
  const peer = agent('b')
  send('a', 'offline')
  peer.events.push(...Array(550).fill({ type: 'turn/start' }))
  send('a', 'b').admit()
  peer.inbox.nextStep.push(send('a', 'b').data)
  peer.inbox.nextTurn.push(send('a', 'b').data)
  const lookups = []
  const page = await list('a', 'outgoing', { limit: 3 }, id => { lookups.push(id); return agent(id) })
  assert.deepEqual(lookups, ['b'])
  assert.deepEqual(peer.reads, [[39, 551]])
  assert.equal(page.total, 4)
  assert.equal(page.nextOffset, 3)
  assert.deepEqual(page.items.map(item => item.delivery), ['queued', 'queued', 'consumed'])
  const last = await list('a', 'outgoing', { offset: page.nextOffset })
  assert.equal(last.items[0].delivery, 'unknown')
  assert.equal(last.nextOffset, undefined)
  peer.session.readEvents = async () => { throw new Error('unavailable') }
  assert.equal((await list('a', 'outgoing', { offset: 2 })).items[0].delivery, 'unknown')
})

test('invalid filters cannot bypass caller scope', async t => {
  const { list } = setup(t)
  for (const filters of [{ direction: 'all' }, { direction: undefined }, { sessionId: '' }, { sender: 'b' },
    { status: 'queued' }, { limit: 101 }, { limit: 0 }, { offset: -1 }, { offset: 0.5 }]) {
    await assert.rejects(list('a', 'incoming', filters))
  }
})
