// Which main sessions the user has switched session management on for. Owned by the user:
// only the settings switch in the Web UI (through the Remote API) writes it, never a model tool.
import { mkdirSync, readFileSync, writeFileSync, renameSync, unlinkSync, lstatSync } from 'node:fs'
import { randomUUID } from 'node:crypto'
import { join } from 'node:path'

const MAX = 5000
const validId = id => typeof id === 'string' && /^[\w.:-]{1,200}$/.test(id)

export function createManageStore(dir, { logger = console } = {}) {
  const file = join(dir, 'manage.json')
  let ids = new Set()
  try {
    const st = lstatSync(file)
    if (st.isFile()) {
      const value = JSON.parse(readFileSync(file, 'utf8'))
      if (value?.version === 1 && Array.isArray(value.sessions)) ids = new Set(value.sessions.filter(validId).slice(-MAX))
    }
  } catch (e) { if (e?.code !== 'ENOENT') logger.warn?.('[dsh-session-link] could not read session management state; starting with all sessions off', e?.message) }
  function save() {
    mkdirSync(dir, { recursive: true, mode: 0o700 })
    const temp = join(dir, `.manage-${randomUUID()}.tmp`)
    try {
      writeFileSync(temp, JSON.stringify({ version: 1, sessions: [...ids] }), { mode: 0o600, flag: 'wx' })
      renameSync(temp, file)
    } catch (e) { try { unlinkSync(temp) } catch {} throw e }
  }
  return {
    has: id => ids.has(id),
    /** Persist first, then expose: a failed write leaves the previous state in effect. */
    set(id, enabled) {
      if (!validId(id) || typeof enabled !== 'boolean') throw new TypeError('invalid session management change')
      if (ids.has(id) === enabled) return enabled
      const previous = ids
      ids = new Set(ids)
      if (enabled) { ids.delete(id); ids.add(id); while (ids.size > MAX) ids.delete(ids.values().next().value) } else ids.delete(id)
      try { save() } catch (e) { ids = previous; throw e }
      return enabled
    },
  }
}
