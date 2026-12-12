(() => {
  'use strict';
  const NS = 'session-link';
  const words = {
    zh: { label: '会话管理', on: '已开启', help: '允许本会话的助手新建、归档和恢复会话（create_session / archive_session / unarchive_session）。只对本会话生效，新建出来的会话默认关闭；归档或恢复不是它自己建的会话时仍需你批准。', failed: '无法切换会话管理：{message}', unknown: '未知错误' },
    en: { label: 'Session management', on: 'On', help: 'Let the assistant in this session create, archive and restore sessions (create_session / archive_session / unarchive_session). Applies to this session only; sessions it creates start switched off, and archiving or restoring a session it did not create still asks you.', failed: 'Could not switch session management: {message}', unknown: 'unknown error' },
  };
  // Owner-only Remote calls; the Host also refuses subagent sessions.
  async function call(rpc, method, args, signal) {
    const r = await rpc.call('/api', 'sessionLink/' + method, { args }, signal);
    if (!r?.ok) throw new Error(r?.error?.message || '');
    const v = r.value;
    if (!v || typeof v.available !== 'boolean' || typeof v.enabled !== 'boolean') throw new Error('');
    return { available: v.available, enabled: v.enabled };
  }
  if (typeof module !== 'undefined' && module.exports && typeof window === 'undefined') { module.exports = { call, words }; return; }
  window.__ModuleLoader__.load({ id: '@local/dsh-plugin-session-link', factory(require) {
    const React = require('react'), h = React.createElement;
    const css = '.slink-row{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:6px 8px;font:var(--dsw-font-s-14);color:var(--dsw-alias-label-primary)}.slink-label{display:flex;flex-direction:column;min-width:0}.slink-help{font:var(--dsw-font-xs-12,12px/1.4 sans-serif);color:var(--dsw-alias-label-secondary);max-width:18rem;white-space:normal}.slink-switch{flex:none;position:relative;width:32px;height:18px;border-radius:9px;border:0;padding:0;cursor:pointer;background:var(--dsw-alias-border-l2);transition:background .15s}.slink-switch[aria-checked=true]{background:var(--dsw-alias-brand-primary,var(--dsw-alias-label-primary))}.slink-switch::after{content:"";position:absolute;top:2px;left:2px;width:14px;height:14px;border-radius:50%;background:var(--dsw-alias-bg-layer-1,#fff);transition:transform .15s}.slink-switch[aria-checked=true]::after{transform:translateX(14px)}.slink-switch:disabled{opacity:.5;cursor:default}.slink-switch:focus-visible{outline:2px solid currentColor;outline-offset:2px}';
    return { inject: ['slots', 'locale', 'connection'], apply(ctx) {
      ctx.effect(() => ctx.locale.register(NS, words)); const t = ctx.locale.bind(NS);
      function Toggle({ sessionId, locked, reportFailure }) {
        const [state, setState] = React.useState(null), [pending, setPending] = React.useState(false);
        React.useEffect(() => {
          const abort = new AbortController();
          call(ctx.connection.rpc, 'manageState', { sessionId }, abort.signal).then(v => { if (!abort.signal.aborted) setState(v); }, () => { if (!abort.signal.aborted) setState(null); });
          return () => abort.abort();
        }, [sessionId]);
        if (!state?.available) return null;
        const flip = () => {
          const next = !state.enabled; setPending(true);
          call(ctx.connection.rpc, 'setManage', { sessionId, enabled: next })
            .then(v => setState(v), e => reportFailure?.(t('failed', { message: e?.message || t('unknown') })))
            .finally(() => setPending(false));
        };
        return h('div', { className: 'slink-row' }, h('style', null, css),
          h('span', { className: 'slink-label', id: 'slink-label-' + sessionId }, h('span', null, t('label')), h('span', { className: 'slink-help' }, t('help'))),
          h('button', { type: 'button', role: 'switch', className: 'slink-switch', 'aria-checked': state.enabled, 'aria-labelledby': 'slink-label-' + sessionId, disabled: locked || pending, onClick: flip }));
      }
      ctx.slots.inject('conversation.input.model.options', () => ctx.slots.register({ name: 'conversation.input.model.options', id: 'session-link.manage', order: 60 }, Toggle));
    } };
  } });
})();
