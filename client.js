(() => {
  'use strict';
  const NS = 'session-link';
  const words = {
    zh: { label: '会话管理', on: '已开启', help: '允许本会话的助手新建、归档和恢复会话（create_session / archive_session / unarchive_session）。只对本会话生效，新建出来的会话默认关闭；归档或恢复不是它自己建的会话时仍需你批准。', failed: '无法切换会话管理：{message}', unknown: '未知错误' },
    en: { label: 'Session management', on: 'On', help: 'Let the assistant in this session create, archive and restore sessions (create_session / archive_session / unarchive_session). Applies to this session only; sessions it creates start switched off, and archiving or restoring a session it did not create still asks you.', failed: 'Could not switch session management: {message}', unknown: 'unknown error' },
  };
  Object.assign(words.zh, { archive: '定时任务自动归档', title: '会话互联', denied: '仅所有者可设置自动归档。', info: '对当前配置下所有工作区的「每次新建会话」定时任务生效。仅在首轮正常结束且没有工具报错时归档。复用会话和有追加消息的会话会保留。更改选项将取消等待中的归档。', off: '关闭', now: '完成后立即归档', later: '完成 {minutes} 分钟后归档', saving: '正在保存…', loading: '正在读取…', unavailable: '调度服务不可用', archiveError: '无法设置自动归档：{message}' });
  Object.assign(words.en, { archive: 'Scheduled session archiving', title: 'Session link', denied: 'Only the owner can configure automatic archiving.', info: 'Applies across this profile. Only first turns completed without tool errors qualify. Reused sessions and follow-ups are kept. Changing this option cancels pending archives.', off: 'Off', now: 'Archive on completion', later: 'Archive after {minutes} min', saving: 'Saving…', loading: 'Loading…', unavailable: 'Scheduler unavailable', archiveError: 'Cannot configure auto-archive: {message}' });
  const delays = [-1, 0, 5, 30, 60];
  // Owner-only Remote calls; the Host also refuses subagent sessions.
  async function call(rpc, method, args, signal) {
    const r = await rpc.call('/api', 'sessionLink/' + method, { args }, signal);
    if (!r?.ok) throw Object.assign(new Error(r?.error?.message || ''), { code: r?.error?.code });
    const v = r.value;
    if (method === 'archiveState' || method === 'setArchiveDelay') {
      if (typeof v?.available !== 'boolean' || !delays.includes(v.minutes)) throw new Error('');
      return { minutes: v.minutes, available: v.available };
    }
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
      const label = minutes => minutes < 0 ? t('off') : minutes === 0 ? t('now') : t('later', { minutes });
      function Archive() {
        const [state, update] = React.useState(null), [pending, saving] = React.useState(false);
        const [error, setError] = React.useState('');
        React.useEffect(() => {
          const abort = new AbortController();
          call(ctx.connection.rpc, 'archiveState', {}, abort.signal).then(v => {
            if (!abort.signal.aborted) update(v);
          }, e => { if (!abort.signal.aborted) setError(e.code === 'remote-access/denied' ? t('denied') : t('archiveError', { message: e.message || t('unknown') })); });
          return () => abort.abort();
        }, []);
        const save = minutes => {
          if (minutes === state.minutes || pending) return;
          setError('');
          saving(true);
          call(ctx.connection.rpc, 'setArchiveDelay', { minutes }).then(update, e => setError(t('archiveError', { message: e.message || t('unknown') }))).finally(() => saving(false));
        };
        return h('section', { style: { padding: '16px', font: 'var(--dsw-font-s-14)' } },
          h('label', { style: { display: 'flex', alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap', gap: '12px' } },
            h('strong', null, t('archive')),
            state && h('select', { value: state.minutes, disabled: pending, onChange: e => save(Number(e.target.value)),
              style: { font: 'inherit', color: 'inherit', background: 'var(--dsw-alias-bg-layer-1)', padding: '6px', border: '1px solid var(--dsw-alias-border-l2)', borderRadius: '6px' } },
              ...delays.map(minutes => h('option', { key: minutes, value: minutes, disabled: !state.available && minutes >= 0 }, label(minutes))))),
          h('p', { style: { color: 'var(--dsw-alias-label-secondary)', lineHeight: 1.6 } }, t('info')),
          h('div', { role: 'status' }, error || (!state ? t('loading') : pending ? t('saving') : !state.available ? t('unavailable') : '')));
      }
      ctx.slots.inject('settings.section', () => ctx.slots.register({ name: 'settings.section', id: NS, order: 66, label: () => t('title') }, Archive));
    } };
  } });
})();
