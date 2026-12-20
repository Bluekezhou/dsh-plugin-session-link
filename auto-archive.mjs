import { lstatSync, mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from 'node:fs'
import { randomUUID } from 'node:crypto'
import { join } from 'node:path'

export const delays = [-1, 0, 5, 30, 60]

// Host context and approval-policy notices are not follow-ups, even when queued.
export const injected = ['runtime-context', 'auto-memory', 'skill-catalog', 'time-context', 'agent-instructions', 'user-approval']
const isNonInjected = message => !injected.includes(message?.source?.kind)
const iso = time => new Date(time).toISOString()
const terminal = ['cancelled', 'failed', 'archived', 'skipped']
const matches = (delivery, plan) => delivery?.targetSessionId === plan.sessionId && delivery.messageId === plan.messageId

// Dream rejects the pre-step before the host admits the schedule message.
// Its no-change marker is the sole exception to normal turn completion.
function dreamDelivery(source) {
  if (source?.kind === 'auto-memory' && source.form === 'dream-skip' && source.gate === 'no-change' &&
      typeof source.scheduleMessageId === 'string') return source.scheduleMessageId
}
const expectedEnd = plan => plan.dreamSkip ? 'blocked' : 'completed'

function cancellation({ type, data }) {
  if (type === 'turn/start') return 'new_turn'
  if (type === 'user/message' && isNonInjected(data)) return 'user_followup'
  if (type === 'agent/inbox/spliced' && data.inserted.some(isNonInjected)) return 'message_queued'
  if (type === 'tool/result' && (data.error || data.message.isError)) return 'tool_error'
  if (type === 'assistant/message' && data.interrupted) return 'interrupted'
}

// Replay only a known plan's exact first turn. A cold snapshot has no Agent inbox;
// count both durable queues, including injected messages that have not drained.
function verify(events, plan) {
  let started = false, admitted = false, ended = false
  let queued = false
  const pending = { 'next-step': 0, 'next-turn': 0 }
  for (const event of events) {
    const { type, data } = event
    if (type === 'agent/inbox/spliced') {
      const { target, start, removedCount = 0, inserted } = data
      if (!Object.hasOwn(pending, target) || !Number.isSafeInteger(start) || start < 0 ||
          !Number.isSafeInteger(removedCount) || removedCount < 0 || start + removedCount > pending[target]) return 'invalid_inbox'
      pending[target] += inserted.length - removedCount
      if (!started && inserted.every(m => !isNonInjected(m) || (m.source?.kind === 'schedule' && m.id === plan.messageId))) {
        if (inserted.some(m => m.source?.kind === 'schedule' && m.id === plan.messageId)) queued = true
        continue
      }
    }
    if (type === 'turn/start' && !started && data.turn === 1) { started = true; continue }
    if (plan.dreamSkip && type === 'step/start') return 'unexpected_step'
    if (plan.dreamSkip && type === 'user/message' && data.source?.form === 'dream-skip') {
      if (!started || admitted || !queued || dreamDelivery(data.source) !== plan.messageId) return 'skip_mismatch'
      admitted = true
      continue
    }
    if (!plan.dreamSkip && type === 'user/message' && started && !admitted && data.source?.kind === 'schedule' && data.id === plan.messageId) {
      admitted = true
      continue
    }
    if (type === 'turn/end') {
      if (!admitted || ended || data.turn !== 1 || data.reason.kind !== expectedEnd(plan) ||
          event.seq !== plan.endSeq || event.time !== plan.endedAt) return 'turn_mismatch'
      ended = true
    }
    const reason = cancellation(event)
    if (reason) return reason
  }
  if (!ended) return 'missing_turn_end'
  if (pending['next-step'] || pending['next-turn']) return 'pending_inbox'
}

// Separate owner grant: never infer permission from a session's management tools.
export function autoArchive(ctx, dir, mainSession) {
  const file = join(dir, 'scheduled-archive.json')
  const records = new Map(), timers = new Map()
  let minutes = -1, runs = new WeakMap(), disposed = false
  const eligible = session => mainSession(session) && !session.header.parentSession && !session.header.isSeeded
  const active = plan => !disposed && records.get(plan.sessionId) === plan
  const warn = () => ctx.logger?.warn('Session link: automatic archive state unavailable; skipping unsafe operations')
  try {
    if (lstatSync(file).isFile()) {
      const saved = JSON.parse(readFileSync(file, 'utf8'))
      if (saved?.version === 1 && delays.includes(saved.minutes)) {
        minutes = saved.minutes
        for (const row of saved.records ?? []) {
          if (!row || typeof row.sessionId !== 'string' || !row.sessionId || records.has(row.sessionId) ||
              !Number.isSafeInteger(row.updatedAt) || !Number.isFinite(new Date(row.updatedAt).getTime())) continue
          if (row.state === 'scheduled') {
            if (minutes < 0 || typeof row.messageId !== 'string' || !row.messageId || !Number.isSafeInteger(row.endSeq) ||
                row.endSeq < 0 || !Number.isSafeInteger(row.endedAt) || row.endedAt < 0 || row.endedAt > Date.now() ||
                row.dueAt !== row.endedAt + minutes * 60_000) continue
          } else if (!terminal.includes(row.state)) continue
          records.set(row.sessionId, row)
        }
      }
    }
  } catch (e) {
    records.clear(); minutes = -1
    if (e.code !== 'ENOENT') warn()
  }

  // Commit grant and outstanding plans together: disabling and then re-enabling
  // the same delay must never revive a stale plan. Do not persist message text.
  function save(value = minutes, rows = [...records.values()]) {
    mkdirSync(dir, { recursive: true, mode: 0o700 })
    const tmp = join(dir, `.archive-${randomUUID()}.tmp`)
    const data = { version: 1, minutes: value, records: rows.filter(r => r.state !== 'running') }
    writeFileSync(tmp, JSON.stringify(data), { mode: 0o600, flag: 'wx' })
    try { renameSync(tmp, file) }
    catch (error) { try { unlinkSync(tmp) } catch {} throw error }
  }
  function clear(id) {
    clearTimeout(timers.get(id))
    timers.delete(id)
  }
  function reset() {
    runs = new WeakMap()
    for (const id of timers.keys()) clear(id)
  }
  ctx.effect(() => () => { disposed = true; reset() })
  const state = () => ({ minutes, available: !!ctx.get('schedule') })
  function describe(id) {
    const row = records.get(id)
    const info = { enabled: minutes >= 0, delayMinutes: minutes, state: row?.state ?? (minutes < 0 ? 'disabled' : 'untracked') }
    for (const key of ['endedAt', 'dueAt', 'updatedAt']) if (Number.isFinite(new Date(row?.[key]).getTime())) info[key] = iso(row[key])
    for (const key of ['reason', 'scheduleId']) if (typeof row?.[key] === 'string') info[key] = row[key]
    return info
  }
  function set(value) {
    if (!delays.includes(value)) throw new TypeError('Invalid archive delay')
    if (minutes === value) return state()
    const rows = [...records.values()].map(r => terminal.includes(r.state) ? r :
      { ...r, state: 'cancelled', reason: value < 0 ? 'disabled' : 'delay_changed', updatedAt: Date.now() })
    save(value, rows)
    reset()
    for (const row of rows) records.set(row.sessionId, row)
    minutes = value
    return state()
  }
  function store(row) {
    records.set(row.sessionId, row)
    // Bound diagnostic history independently of outstanding plans.
    const history = [...records.values()].filter(r => terminal.includes(r.state))
    if (history.length > 500) {
      history.sort((a, b) => a.updatedAt - b.updatedAt)
      for (const old of history.slice(0, -500)) records.delete(old.sessionId)
    }
    try { save(); return true }
    catch {
      warn()
      records.set(row.sessionId, { ...row, state: 'failed', reason: 'storage_error' })
      return false
    }
  }
  function finish(plan, state, reason) {
    if (!active(plan)) return
    clear(plan.sessionId)
    store({ ...plan, state, reason, updatedAt: Date.now() })
  }

  function receipt(tasks, plan) {
    return tasks.find(t => t.target.kind === 'new' && matches(t.lastDelivery, plan) && !t.involvedSessionIds.includes(plan.sessionId))?.id
  }
  function guard(id, agent) {
    if (ctx.workspaceRegistry.archivedSessionIds.includes(id)) return 'already_archived'
    if (ctx.workspaceRegistry.pinnedSessionIds?.includes(id)) return 'pinned'
    if (ctx.agents.get(id) !== agent) return 'agent_changed'
    if (agent) {
      if (agent.status !== 'idle') return 'busy'
      if (agent.inbox?.nextStep?.length !== 0 || agent.inbox?.nextTurn?.length !== 0) return 'pending_inbox'
    } else if (ctx.sessions?.get(id)) return 'session_transition'
  }
  async function archive(plan, binding) {
    const id = plan.sessionId
    const agent = ctx.agents.get(id)
    const skip = reason => finish(plan, 'skipped', reason)
    const unsafe = guard(id, agent)
    if (unsafe) return skip(unsafe)
    // The Web host restores agents lazily. Never wake a session to inspect it.
    const session = agent ? agent.session : await ctx.get('sessionData').open(id, { mode: 'read' })
    if (!eligible(session) || session.header.id !== id || (!agent && (session.inheritedEventCount !== 0 || session.persistedEventCount !== session.seq))) return skip('invalid_session')
    const seq = session.seq
    const reason = verify(await session.readEvents(), plan)
    if (reason) return skip(reason)
    if (!active(plan)) return
    const service = ctx.get('schedule')
    const bound = plan.scheduleId ?? await binding
    const tasks = await service.catalog()
    const scheduleId = bound ?? receipt(tasks, plan)
    const job = tasks.find(t => t.id === scheduleId)
    if (!job) return skip('receipt_missing')
    if (job.target.kind !== 'new' || job.involvedSessionIds.includes(id) || tasks.some(t => t.target.sessionId === id)) return skip('target_changed')
    if (!matches(job.lastDelivery, plan)) {
      const history = await service.history({ id: job.id, limit: 100 })
      if (!history.records?.some(r => matches(r, plan))) return skip('receipt_missing')
    }
    if (!active(plan)) return
    const changed = guard(id, agent)
    if (changed || session.seq !== seq || (agent && agent.session !== session)) return skip(changed ?? 'session_changed')
    // Claim durably before the asynchronous write so a crash/reload or manual
    // restoration cannot cause a second attempt. Never stop active work.
    const claim = { ...plan, scheduleId: job.id, updatedAt: Date.now(), state: 'failed', reason: 'archive_unconfirmed' }
    if (!store(claim)) return
    try {
      await ctx.workspaceRegistry.archiveSession(id, {})
      finish(claim, 'archived')
    } catch { finish(claim, 'failed', 'archive_error') }
  }
  function arm(plan, binding) {
    const id = plan.sessionId
    timers.set(id, setTimeout(() => {
      timers.delete(id)
      if (!active(plan)) return
      archive(plan, binding).catch(() => finish(plan, 'failed', 'verification_error'))
    }, Math.max(0, plan.dueAt - Date.now())))
  }
  // WorkspaceRegistry is a required service, but schedule/sessionData may not
  // have activated yet. Recover only persisted plans, never scan session history.
  const restored = [...records.values()].filter(r => r.state === 'scheduled')
  if (restored.length) ctx.inject(['schedule', 'sessionData'], () => {
    for (const row of restored) if (active(row) && !timers.has(row.sessionId)) arm(row)
  })
  ctx.on('workspace/session-archived', ({ sessionId }) => {
    const row = records.get(sessionId)
    if (row && !terminal.includes(row.state)) finish(row, 'skipped', 'already_archived')
  })
  ctx.on('agent/disposed', ({ agent }) => {
    runs.delete(agent.session)
    const row = records.get(agent.session.id)
    if (row?.state === 'running') finish(row, 'cancelled', 'agent_disposed')
  }, { global: true })
  ctx.on('session/event', (session, event) => {
    if (disposed || minutes < 0) return
    const { type, data } = event
    const id = session.id
    const row = records.get(id)
    if (row && !terminal.includes(row.state)) {
      const reason = cancellation(event)
      if (reason) { runs.delete(session); return finish(row, 'cancelled', reason) }
    }
    if (type === 'turn/start') {
      if (!row && data.turn === 1 && eligible(session)) runs.set(session, {})
      return
    }
    const run = runs.get(session)
    if (!run) return
    const skipId = !row && type === 'user/message' && dreamDelivery(data.source)
    if (type === 'user/message' && (skipId || isNonInjected(data))) {
      if (!skipId && (data.source?.kind !== 'schedule' || !data.id)) return runs.delete(session)
      const plan = { sessionId: id, messageId: skipId || data.id, state: 'running', updatedAt: Date.now() }
      if (skipId) plan.dreamSkip = true
      records.set(id, plan)
      // Admission can precede the scheduler's durable commit. Retry at expiry.
      run.binding = (async () => receipt(await ctx.get('schedule').catalog(), plan))().catch(() => undefined)
      run.binding.then(scheduleId => {
        if (!scheduleId || !active(plan)) return
        plan.scheduleId = scheduleId
        if (plan.state === 'scheduled') store(plan)
      })
    } else if (type === 'turn/end') {
      runs.delete(session)
      if (!run.binding || row?.state !== 'running') return
      if (data.reason.kind !== expectedEnd(row) || data.turn !== 1) return finish(row, 'cancelled', 'turn_not_completed')
      if (!Number.isSafeInteger(event.time) || !Number.isSafeInteger(event.seq)) return finish(row, 'skipped', 'invalid_turn_end')
      Object.assign(row, { state: 'scheduled', endedAt: event.time, endSeq: event.seq, dueAt: event.time + minutes * 60_000, updatedAt: Date.now() })
      if (store(row)) arm(row, run.binding)
    } else if (cancellation(event)) runs.delete(session)
  }, { global: true })
  return { state, set, describe }
}
