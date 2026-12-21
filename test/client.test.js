import test from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { runInNewContext } from 'node:vm'
const mod = { exports: {} }; runInNewContext(readFileSync(new URL('../client.js', import.meta.url), 'utf8'), { module: mod })
const { call, words } = mod.exports
test('only management stays in the model menu; archive settings are profile-wide', () => {
  const entries = []
  const ctx = {
    effect: fn => fn(), locale: { register() {}, bind: () => key => words.zh[key] },
    slots: { inject: (_, fn) => fn(), register: entry => entries.push(entry) },
  }
  const window = { __ModuleLoader__: { load: ({ factory }) => factory(() => ({})).apply(ctx) } }
  runInNewContext(readFileSync(new URL('../client.js', import.meta.url), 'utf8'), { window })
  assert.deepEqual(entries.map(e => [e.name, e.id, e.label?.()]), [
    ['conversation.input.model.options', 'session-link.manage', undefined],
    ['conversation.input.dock', 'session-link.view', undefined],
    ['conversation.chat.turnTail', 'session-link.read', undefined],
    ['settings.section', 'session-link', '会话互联'],
  ])
})
test('archive settings use owner RPC and reject invalid delays', async () => {
  const rpc = { async call(channel, path, { args }) {
    assert.equal(path, 'sessionLink/setArchiveDelay')
    return { ok: true, value: { available: true, minutes: args.minutes } }
  } }
  assert.equal((await call(rpc, 'setArchiveDelay', { minutes: 0 })).minutes, 0)
  await assert.rejects(call(rpc, 'setArchiveDelay', { minutes: null }))
  for (const lang of ['zh', 'en']) assert.ok(words[lang].archive && words[lang].later.includes('{minutes}'))
})
test('switch calls the owner-only Remote API and accepts only a well-formed state', async () => {
  const seen = []
  const rpc = { async call(ch, ep, payload) { seen.push([ch, ep, payload]); return { ok: true, value: { available: true, enabled: true, extra: 'x' } } } }
  assert.deepEqual({ ...await call(rpc, 'setManage', { sessionId: 's', enabled: true }) }, { available: true, enabled: true })
  assert.deepEqual(JSON.parse(JSON.stringify(seen)), [['/api', 'sessionLink/setManage', { args: { sessionId: 's', enabled: true } }]])
  await assert.rejects(call({ async call() { return { ok: false, error: { message: 'denied' } } } }, 'manageState', {}), /denied/)
  await assert.rejects(call({ async call() { return { ok: true, value: { enabled: 'yes' } } } }, 'manageState', {}))
  for (const l of ['zh', 'en']) assert.ok(words[l].label && words[l].help && words[l].failed.includes('{message}'))
})
