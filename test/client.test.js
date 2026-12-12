import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { runInNewContext } from 'node:vm'
const mod = { exports: {} }; runInNewContext(readFileSync(new URL('../client.js', import.meta.url), 'utf8'), { module: mod })
const { call, words } = mod.exports
test('switch calls the owner-only Remote API and accepts only a well-formed state', async () => {
  const seen = []
  const rpc = { async call(ch, ep, payload) { seen.push([ch, ep, payload]); return { ok: true, value: { available: true, enabled: true, extra: 'x' } } } }
  assert.deepEqual({ ...await call(rpc, 'setManage', { sessionId: 's', enabled: true }) }, { available: true, enabled: true })
  assert.deepEqual(JSON.parse(JSON.stringify(seen)), [['/api', 'sessionLink/setManage', { args: { sessionId: 's', enabled: true } }]])
  await assert.rejects(call({ async call() { return { ok: false, error: { message: 'denied' } } } }, 'manageState', {}), /denied/)
  await assert.rejects(call({ async call() { return { ok: true, value: { enabled: 'yes' } } } }, 'manageState', {}))
  for (const l of ['zh', 'en']) assert.ok(words[l].label && words[l].help && words[l].failed.includes('{message}'))
})
