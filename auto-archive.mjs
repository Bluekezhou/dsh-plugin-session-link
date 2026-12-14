import { lstatSync, mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from 'node:fs'
import { randomUUID } from 'node:crypto'
import { join } from 'node:path'

export const delays = [-1, 0, 5, 30, 60]

// Separate owner grant: never infer permission from a session's management tools.
export function autoArchive(ctx, dir, mainSession) {
  const file = join(dir, 'scheduled-archive.json')
  let minutes = -1
  try {
    if (lstatSync(file).isFile()) {
      const saved = JSON.parse(readFileSync(file, 'utf8'))
      if (saved?.version === 1 && delays.includes(saved.minutes)) minutes = saved.minutes
    }
  } catch (e) {
    if (e.code !== 'ENOENT') ctx.logger.warn('Session link: cannot read auto-archive grant; disabled')
  }

  let runs = new WeakMap()
  const timers = new Set()
  function reset() {
    runs = new WeakMap()
    for (const timer of timers) clearTimeout(timer)
    timers.clear()
  }
  ctx.effect(() => reset)
  const state = () => ({ minutes, available: !!ctx.get('schedule') })
  function set(value) {
    if (!delays.includes(value)) throw new TypeError('Invalid archive delay')
    mkdirSync(dir, { recursive: true, mode: 0o700 })
    const tmp = join(dir, `.archive-${randomUUID()}.tmp`)
    writeFileSync(tmp, JSON.stringify({ version: 1, minutes: value }), { mode: 0o600, flag: 'wx' })
    try { renameSync(tmp, file) }
    catch (error) { try { unlinkSync(tmp) } catch {} throw error }
    if (minutes !== value) reset()
    minutes = value
    return state()
  }

  // A schedule source alone also covers reused destinations and edit notices.
  // Bind the first admitted message to a durable receipt while it is still current.
  async function receipt(session, messageId) {
    const tasks = await ctx.get('schedule').catalog()
    return tasks.find(t => t.target.kind === 'new' && t.lastDelivery?.targetSessionId === session.id &&
      t.lastDelivery.messageId === messageId && !t.involvedSessionIds.includes(session.id))?.id
  }
  function safe(session, run) {
    const agent = ctx.agents.get(session.id)
    return runs.get(session) === run && agent?.session === session && agent.status === 'idle' &&
      agent.inbox?.nextStep?.length === 0 && agent.inbox?.nextTurn?.length === 0 &&
      !ctx.workspaceRegistry.archivedSessionIds.includes(session.id)
  }
  async function archive(session, run) {
    // Admission can precede the scheduler's flush/commit on a fast run.
    const id = await run.receipt ?? await receipt(session, run.messageId)
    if (!id || !safe(session, run)) return
    const tasks = await ctx.get('schedule').catalog()
    if (!tasks.some(t => t.id === id && t.target.kind === 'new') ||
        tasks.some(t => t.target.sessionId === session.id)) return
    if (safe(session, run)) await ctx.workspaceRegistry.archiveSession(session.id, {})
  }
  function cancel(session) {
    const run = runs.get(session)
    if (run?.timer) { clearTimeout(run.timer); timers.delete(run.timer) }
    runs.delete(session)
  }
  ctx.on('agent/disposed', ({ agent }) => cancel(agent.session), { global: true })
  ctx.on('session/event', (session, { type, data }) => {
    if (minutes < 0) return
    if (type === 'turn/start') {
      cancel(session)
      if (data.turn === 1 && mainSession(session) && !session.header.parentSession && !session.header.isSeeded) runs.set(session, {})
      return
    }
    const run = runs.get(session)
    if (!run) return
    if (type === 'user/message') {
      if (['runtime-context', 'auto-memory'].includes(data.source?.kind)) return
      if (run.receipt || data.source?.kind !== 'schedule' || !data.id) return cancel(session)
      run.messageId = data.id
      run.receipt = receipt(session, data.id).catch(() => undefined)
    } else if ((type === 'agent/inbox/spliced' && data.inserted.length) ||
               (type === 'tool/result' && (data.error || data.message.isError)) ||
               (type === 'assistant/message' && data.interrupted)) {
      cancel(session)
    } else if (type === 'turn/end') {
      if (!run.receipt || data.reason.kind !== 'completed' || data.turn !== 1) return cancel(session)
      run.timer = setTimeout(() => {
        timers.delete(run.timer)
        archive(session, run).catch(() => ctx.logger.warn('Session link: auto-archive skipped after host error'))
          .finally(() => { if (runs.get(session) === run) runs.delete(session) })
      }, minutes * 60_000)
      timers.add(run.timer)
    }
  }, { global: true })
  return { state, set }
}
