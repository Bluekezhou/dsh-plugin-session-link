// Which main sessions the user has switched session management on for. Owned by the user:
// only the settings switch in the Web UI (through the Remote API) writes it, never a model tool.
import { mkdirSync, readFileSync, writeFileSync, renameSync, unlinkSync, lstatSync } from 'node:fs'
import { randomUUID } from 'node:crypto'
import { join } from 'node:path'

const MAX = 5000
const validId = id => typeof id === 'string' && /^[\w.:-]{1,200}$/.test(id)

export function createManageStore(dir, { logger = console } = {}) {
  return createStore(dir, 'manage', 'sessions', validId, logger)
}

export function createSendStore(dir) {
  return createStore(dir, 'send-grants', 'grants', key => typeof key === 'string' && key.length > 0, console)
}

function createStore(dir, name, field, valid, logger) {
  const file = dir && join(dir, `${name}.json`)
  let ids = new Set()
  if (file) try {
    const st = lstatSync(file)
    if (st.isFile()) {
      const value = JSON.parse(readFileSync(file, 'utf8'))
      if (value?.version === 1 && Array.isArray(value[field])) ids = new Set(value[field].filter(valid).slice(-MAX))
    }
  } catch (e) { if (e?.code !== 'ENOENT') logger.warn?.(`[dsh-session-link] could not read ${name}; starting with no grants`, e?.message) }
  function save() {
    if (!file) return
    mkdirSync(dir, { recursive: true, mode: 0o700 })
    const temp = join(dir, `.${name}-${randomUUID()}.tmp`)
    try {
      writeFileSync(temp, JSON.stringify({ version: 1, [field]: [...ids] }), { mode: 0o600, flag: 'wx' })
      renameSync(temp, file)
    } catch (e) { try { unlinkSync(temp) } catch {} throw e }
  }
  return {
    has: id => ids.has(id),
    /** Persist first, then expose: a failed write leaves the previous state in effect. */
    set(id, enabled) {
      if (!valid(id) || typeof enabled !== 'boolean') throw new TypeError(`invalid ${name} change`)
      if (ids.has(id) === enabled) return enabled
      const previous = ids
      ids = new Set(ids)
      if (enabled) { ids.delete(id); ids.add(id); while (ids.size > MAX) ids.delete(ids.values().next().value) } else ids.delete(id)
      try { save() } catch (e) { ids = previous; throw e }
      return enabled
    },
  }
}
