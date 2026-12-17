import test from 'node:test'
import assert from 'node:assert/strict'
import { matchesSession, sessionDetails, sessionSummary } from '../query.mjs'

function fixture() {
  const events = [], reads = []
  const session = {
    header: { createdAt: 0, cwd: '/private' }, inheritedEventCount: 0,
    get seq() { return events.length },
    async readEvents(from, to) { reads.push([from, to]); return events.slice(from, to) },
  }
  const agent = { id: 'session-ABC', status: 'idle', session, inbox: { nextTurn: [{ content: 'private' }], nextStep: [] } }
  const emit = (type, data) => events.push({ type, data, time: events.length * 1000 })
  const input = kind => emit('user/message', { source: { kind }, content: 'private' })
  return { agent, session, reads, emit, input }
}

test('details expose counts and times, not messages, paths, error details or inherited events', async () => {
  const { agent, session, reads, emit, input } = fixture()
  input('user')
  session.inheritedEventCount = 1
  emit('turn/start', { turn: 2 })
  input('skill-catalog'); input('schedule'); input('user-approval')
  emit('tool/result', { turn: 2, message: { isError: true }, error: { reason: 'private' } })
  emit('turn/end', { turn: 2, reason: { kind: 'error', error: 'private' } })
  const summary = { id: agent.id, title: '清理', status: 'idle', origin: 'schedule', lastActivityAt: '1970-01-01T00:00:06.000Z', lastTurnResult: 'error' }
  assert.deepEqual(await sessionSummary(agent, '清理'), summary)
  const details = await sessionDetails(agent, '清理')
  assert.deepEqual(details, {
    ...summary, createdAt: '1970-01-01T00:00:00.000Z', inbox: { nextStep: 0, nextTurn: 1 },
    lastTurn: { turn: 2, startedAt: '1970-01-01T00:00:01.000Z', endedAt: summary.lastActivityAt, result: 'error', toolErrors: 1 },
  })
  agent.status = 'running'
  emit('turn/start', { turn: 3 }); input('user')
  const current = await sessionDetails(agent)
  assert.equal(current.origin, 'schedule')
  assert.equal(current.status, 'running')
  assert.equal(current.lastTurnResult, undefined)
  assert.deepEqual(current.lastTurn, { turn: 3, startedAt: '1970-01-01T00:00:07.000Z', toolErrors: 0 })
  assert.deepEqual(reads, [[1, 7], [7, 9]])
})

test('title and id search is case insensitive, filters combine and tolerate missing titles', async () => {
  const { agent, input } = fixture()
  input('session-link')
  const row = await sessionSummary(agent, 'Build'.repeat(50))
  assert.equal(row.title.length, 160)
  assert.ok(matchesSession(row, { query: ' BuILd ', status: 'idle', origin: 'session-link' }))
  assert.ok(matchesSession(await sessionSummary(agent), { query: 'abc' }))
  assert.equal(matchesSession(row, { query: 'abc', status: 'running' }), false)
  assert.equal(matchesSession(row, { query: 'abc', origin: 'user' }), false)
  assert.equal(matchesSession(await sessionSummary(agent), { query: 'missing' }), false)
})

test('empty, unavailable and unrecognized sources do not expose or invent metadata', async () => {
  const { agent, input, session, emit } = fixture()
  const base = { id: agent.id, status: 'idle', origin: 'unknown' }
  assert.deepEqual(await sessionSummary(agent), base)
  input('private-plugin'); input('user')
  emit('turn/end', { turn: 1, reason: { kind: '/private' } })
  const read = session.readEvents
  session.readEvents = async () => { throw new Error('/private') }
  assert.deepEqual(await sessionSummary(agent), base)
  session.readEvents = read
  assert.deepEqual(await sessionSummary(agent), { ...base, lastActivityAt: '1970-01-01T00:00:02.000Z', lastTurnResult: 'unknown' })
})
