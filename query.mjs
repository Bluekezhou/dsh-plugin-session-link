import { injected } from './auto-archive.mjs'

// Session logs are append-only. Cache only scalar metadata, never the event payloads.
const summaries = new WeakMap()
const results = new Set(['completed', 'aborted', 'blocked', 'error', 'max-tokens', 'interrupted', 'forked'])

function iso(time) {
  if (Number.isSafeInteger(time) && time >= 0 && time <= 8.64e15) return new Date(time).toISOString()
}

function apply(state, { type, time, data }) {
  const at = iso(time)
  if (at) state.lastActivityAt = at
  if (type === 'user/message' && !state.origin) {
    // The first admitted input is a hint, not proof of ownership or a schedule receipt.
    const kind = data.source?.kind
    if (!injected.includes(kind)) state.origin = ['schedule', 'session-link', 'user'].includes(kind) ? kind : 'unknown'
  } else if (type === 'turn/start') {
    state.lastTurn = { turn: data.turn, toolErrors: 0, ...(at && { startedAt: at }) }
  } else if (type === 'turn/end') {
    if (state.lastTurn?.turn !== data.turn) state.lastTurn = { turn: data.turn, toolErrors: 0 }
    const kind = data.reason?.kind
    state.lastTurn.result = results.has(kind) ? kind : 'unknown'
    if (at) state.lastTurn.endedAt = at
  } else if (type === 'tool/result' && state.lastTurn && !state.lastTurn.result &&
      data.turn === state.lastTurn.turn && (data.error || data.message?.isError)) {
    state.lastTurn.toolErrors++
  }
}

async function metadata(session) {
  const end = session.seq
  const prior = summaries.get(session)
  if (prior && prior.seq === end) return prior
  const state = prior && prior.seq < end
    ? { ...prior, lastTurn: prior.lastTurn && { ...prior.lastTurn } }
    : { seq: session.inheritedEventCount ?? 0 }
  if (!Number.isSafeInteger(end) || !session.readEvents) return state
  try {
    while (state.seq < end) {
      const next = Math.min(end, state.seq + 512)
      for (const event of await session.readEvents(state.seq, next)) apply(state, event)
      state.seq = next
    }
  } catch {
    // One unavailable session must not break the list or expose storage errors.
    return {}
  }
  if ((summaries.get(session)?.seq ?? 0) <= end) summaries.set(session, state)
  return state
}

function summary(agent, title, { origin = 'unknown', lastActivityAt, lastTurn }) {
  return {
    id: agent.id, status: agent.status, origin,
    ...(title && { title: title.slice(0, 160) }),
    ...(lastActivityAt && { lastActivityAt }),
    ...(lastTurn?.result && { lastTurnResult: lastTurn.result }),
  }
}

export async function sessionSummary(agent, title) {
  return summary(agent, title, await metadata(agent.session))
}

export async function sessionDetails(agent, title) {
  const state = await metadata(agent.session)
  const createdAt = iso(agent.session.header.createdAt)
  const inbox = agent.inbox
  return {
    ...summary(agent, title, state),
    ...(createdAt && { createdAt }),
    ...(state.lastTurn && { lastTurn: { ...state.lastTurn } }),
    ...(inbox?.nextStep && inbox.nextTurn && { inbox: { nextStep: inbox.nextStep.length, nextTurn: inbox.nextTurn.length } }),
  }
}

export function matchesSession(row, { query, status, origin } = {}) {
  const term = query?.trim().toLowerCase()
  return (!status || status === row.status) && (!origin || origin === row.origin) &&
    (!term || row.id.toLowerCase().includes(term) || (row.title ?? '').toLowerCase().includes(term))
}
