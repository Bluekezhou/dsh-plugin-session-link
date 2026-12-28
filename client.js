(() => {
  'use strict';
  const NS = 'session-link';
  const words = {
    zh: { label: '会话管理', on: '已开启', help: '允许本会话的助手新建、归档和恢复会话。新会话默认关闭此权限。如果会话不是该助手创建的，归档或恢复前需你批准。', failed: '无法切换会话管理：{message}', unknown: '未知错误' },
    en: { label: 'Session management', on: 'On', help: 'Let this assistant create, archive and restore sessions. This permission is off by default in new sessions. Archiving or restoring sessions it didn’t create requires your approval.', failed: 'Could not switch session management: {message}', unknown: 'unknown error' },
  };
  Object.assign(words.zh, { archive: '定时任务自动归档', title: '会话互联', denied: '仅所有者可设置自动归档。', info: '对当前配置下所有工作区的「每次新建会话」定时任务生效。仅在首轮正常结束且没有工具报错时归档。复用会话和有追加消息的会话会保留。更改选项将取消等待中的归档。', off: '关闭', now: '完成后立即归档', later: '完成 {minutes} 分钟后归档', saving: '正在保存…', loading: '正在读取…', unavailable: '调度服务不可用', archiveError: '无法设置自动归档：{message}' });
  Object.assign(words.en, { archive: 'Scheduled session archiving', title: 'Session link', denied: 'Only the owner can configure automatic archiving.', info: 'Applies across this profile. Only first turns completed without tool errors qualify. Reused sessions and follow-ups are kept. Changing this option cancels pending archives.', off: 'Off', now: 'Archive on completion', later: 'Archive after {minutes} min', saving: 'Saving…', loading: 'Loading…', unavailable: 'Scheduler unavailable', archiveError: 'Cannot configure auto-archive: {message}' });
  Object.assign(words.zh, {
    helpLabel: '会话管理说明',
    adaptive: '自适应', hours: '完成 {count} 小时后归档', day: '完成 1 天后归档', days: '完成 {count} 天后归档',
    protection: '未读保护', latest: '每个任务仅保护最新结果', all: '保护所有未读结果',
    adaptiveHelp: '按任务周期的一半保留（10 分钟至 7 天），一次性任务保留 24 小时。查看会话时暂停归档，离开后至少保留 5 分钟。',
    readHelp: '未读时延长保留，每日任务可保留 24 小时，每周和一次性任务 7 天，最长 14 天。结果末尾在前台连续可见 2 秒即视为已读，也可手动标记。',
    markRead: '标记已读', readDone: '已读', readError: '标记失败，请重试。',
  });
  Object.assign(words.en, {
    helpLabel: 'About session management',
    adaptive: 'Adaptive', hours: 'Archive after {count} hours', day: 'Archive after 1 day', days: 'Archive after {count} days',
    protection: 'Unread protection', latest: 'Latest result per task only', all: 'All unread results',
    adaptiveHelp: 'Keep results for half the task interval (10 minutes to 7 days), or 24 hours for one-time tasks. Archiving pauses while viewing the session and for at least 5 minutes after leaving.',
    readHelp: 'Unread results stay longer: 24 hours for daily tasks, 7 days for weekly or one-time tasks, up to 14 days overall. Mark as read manually or keep the end of the result visible in the foreground for 2 seconds.',
    markRead: 'Mark as read', readDone: 'Read', readError: 'Could not mark as read. Try again.',
  });
  const delays = [-1, -2, 0, 5, 30, 60, 180, 360, 720, 1440, 4320, 10080];
  const protections = ['latest', 'all', 'off'];
  const archiveArgs = (minutes, protection = 'latest') => minutes === -2 ? { minutes, protection } : { minutes };
  // The slot's top-level seq can refer to the last assistant message.
  function resultSeq({ turn }) {
    const seq = turn?.end?.seq;
    return turn?.turn === 1 && Number.isSafeInteger(seq) && seq >= 0 ? seq : null;
  }
  // Owner-only Remote calls; the Host also refuses subagent sessions.
  async function call(rpc, method, args, signal) {
    const r = await rpc.call('/api', 'sessionLink/' + method, { args }, signal);
    if (!r?.ok) throw Object.assign(new Error(r?.error?.message || ''), { code: r?.error?.code });
    const v = r.value;
    if (method === 'archiveState' || method === 'setArchiveDelay') {
      if (typeof v?.available !== 'boolean' || !delays.includes(v.minutes)) throw new Error('');
      if (v.minutes === -2) {
        if (!protections.includes(v.protection)) throw new Error('');
        return { minutes: -2, available: v.available, protection: v.protection };
      }
      return { minutes: v.minutes, available: v.available };
    }
    if (method === 'archiveView') {
      if (typeof v?.tracked !== 'boolean' || typeof v.read !== 'boolean') throw new Error('');
      return { tracked: v.tracked, read: v.read };
    }
    if (!v || typeof v.available !== 'boolean' || typeof v.enabled !== 'boolean') throw new Error('');
    return { available: v.available, enabled: v.enabled };
  }
  // The composer outlives virtualized chat rows. Probe once per opening or
  // completed run, and renew only a lease the Host actually granted.
  function watchView(rpc, sessionId, publish) {
    const send = action => call(rpc, 'archiveView', { sessionId, seq: -1, action });
    let generation = 0, timer, tracked = false, active = false, ignored = false;
    async function pulse(current, retry = 0) {
      try {
        const state = await send('view');
        if (current !== generation) {
          if (!active && state.tracked) send('leave').catch(() => {});
          return;
        }
        tracked = state.tracked;
        ignored = !tracked;
        publish(tracked && !state.read);
      } catch (error) {
        if (current !== generation || error.code === 'remote-access/denied') return;
        if (!tracked && retry < 3) timer = setTimeout(() => pulse(current, retry + 1), 1000 * 2 ** retry);
      }
      if (tracked && current === generation) timer = setTimeout(() => pulse(current), 60_000);
    }
    function leave() {
      active = false;
      generation++;
      clearTimeout(timer);
      if (tracked) send('leave').catch(() => {});
      tracked = false;
      publish(false);
    }
    function sync() {
      if (document.visibilityState !== 'visible') return leave();
      if (active || ignored) return;
      active = true;
      pulse(++generation);
    }
    document.addEventListener('visibilitychange', sync);
    window.addEventListener('pagehide', leave);
    window.addEventListener('pageshow', sync);
    sync();
    return () => {
      document.removeEventListener('visibilitychange', sync);
      window.removeEventListener('pagehide', leave);
      window.removeEventListener('pageshow', sync);
      leave();
    };
  }
  function watchResult(node, mark) {
    if (typeof IntersectionObserver === 'undefined') return; // Manual action still works.
    let visible = false, disposed = false, timer;
    const foreground = () => document.visibilityState === 'visible' && document.hasFocus();
    function reset() {
      clearTimeout(timer);
      if (visible && foreground()) timer = setTimeout(() => {
        const pending = observer.takeRecords();
        if (pending.length) intersect(pending);
        else if (visible && foreground()) mark();
      }, 2000);
    }
    function intersect(entries) {
      if (disposed) return;
      const last = entries[entries.length - 1];
      visible = last.isIntersecting && last.intersectionRatio >= 0.5;
      reset();
    }
    const observer = new IntersectionObserver(intersect, { threshold: 0.5 });
    observer.observe(node);
    document.addEventListener('visibilitychange', reset);
    window.addEventListener('focus', reset);
    window.addEventListener('blur', reset);
    return () => {
      disposed = true;
      visible = false;
      clearTimeout(timer);
      observer.disconnect();
      document.removeEventListener('visibilitychange', reset);
      window.removeEventListener('focus', reset);
      window.removeEventListener('blur', reset);
    };
  }
  if (typeof module !== 'undefined' && module.exports && typeof window === 'undefined') { module.exports = { call, words, watchView, watchResult, archiveArgs, resultSeq }; return; }
  window.__ModuleLoader__.load({ id: '@local/dsh-plugin-session-link', factory(require) {
    const React = require('react'), h = React.createElement;
    const css = '.slink-row{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:5px 8px;border-radius:10px;font:var(--dsw-font-s-14);color:var(--dsw-alias-label-primary)}.slink-switch{flex:none;position:relative;width:32px;height:18px;border-radius:9px;border:0;padding:0;cursor:pointer;background:var(--dsw-alias-border-l2);transition:background .15s}.slink-switch[aria-checked=true]{background:var(--dsw-alias-brand-primary,var(--dsw-alias-label-primary))}.slink-switch::after{content:"";position:absolute;top:2px;left:2px;width:14px;height:14px;border-radius:50%;background:var(--dsw-alias-bg-layer-1,#fff);transition:transform .15s}.slink-switch[aria-checked=true]::after{transform:translateX(14px)}.slink-switch:disabled{opacity:.5;cursor:default}.slink-switch:focus-visible{outline:2px solid currentColor;outline-offset:2px}';
    const helpCss = `
      .slink-row:hover,.slink-row:has(:focus-visible){background-color:var(--dsw-alias-interactive-bg-hover,color-mix(in srgb,var(--dsw-alias-label-primary) 5%,transparent))}
      .slink-label{display:inline-flex;align-items:center;gap:2px}
      .slink-question{display:grid;place-items:center;flex:none;width:24px;height:24px;padding:0;border:0;background:transparent;color:var(--dsw-alias-label-secondary);cursor:help;border-radius:50%}
      .slink-question span{box-sizing:border-box;width:14px;height:14px;border:1px solid currentColor;border-radius:50%;font:600 11px/12px sans-serif;text-align:center}
      .slink-question:hover,.slink-question:focus-visible{color:var(--dsw-alias-label-primary)}
      .slink-question:focus-visible{outline:2px solid currentColor}
    `;
    return { inject: ['slots', 'locale', 'connection'], apply(ctx) {
      ctx.effect(() => ctx.locale.register(NS, words)); const t = ctx.locale.bind(NS);
      const tipStyle = {
        position: 'fixed', inset: 'auto', margin: 0, pointerEvents: 'none', boxSizing: 'border-box',
        width: 'min(18rem, 100vw - 16px)', padding: '8px 10px', borderRadius: '8px',
        background: 'var(--dsw-alias-bg-layer-1)', color: 'var(--dsw-alias-label-primary)',
        border: '1px solid var(--dsw-alias-border-l2)', font: 'var(--dsw-font-xs-12)',
        lineHeight: 1.5, whiteSpace: 'normal', textAlign: 'start',
      };
      function Toggle({ sessionId, locked, reportFailure }) {
        const tip = React.useRef(null);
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
        const help = t('help');
        const supportsTip = typeof HTMLElement !== 'undefined' && typeof HTMLElement.prototype.showPopover === 'function';
        const showHelp = ({ currentTarget: trigger }) => {
          const node = tip.current;
          if (!node?.showPopover) return;
          // Top layer keeps the hint outside the menu's scroll clipping.
          node.showPopover();
          const rect = trigger.getBoundingClientRect();
          const view = trigger.ownerDocument.documentElement;
          const above = rect.top - node.offsetHeight - 6;
          node.style.left = Math.max(8, Math.min(rect.left, view.clientWidth - node.offsetWidth - 8)) + 'px';
          node.style.top = Math.max(8, above >= 8 ? above : Math.min(rect.bottom + 6, view.clientHeight - node.offsetHeight - 8)) + 'px';
        };
        const hideHelp = () => tip.current?.hidePopover?.();
        return h('div', { className: 'slink-row' }, h('style', null, css + helpCss),
          supportsTip && h('span', { ref: tip, popover: 'manual', role: 'tooltip', style: tipStyle }, help),
          h('span', { className: 'slink-label' },
            h('span', { id: 'slink-label-' + sessionId }, t('label')),
            h('button', {
              type: 'button', role: 'menuitem', className: 'slink-question', title: supportsTip ? undefined : help,
              'aria-label': t('helpLabel'), 'aria-description': help,
              onPointerEnter: e => { if (e.pointerType !== 'touch') showHelp(e); },
              onPointerLeave: hideHelp,
              onFocus: e => { if (e.currentTarget.matches(':focus-visible')) showHelp(e); },
              onClick: e => { if (tip.current?.matches(':popover-open')) hideHelp(); else showHelp(e); },
              onBlur: hideHelp,
              onKeyDown: e => { if (e.key === 'Escape') hideHelp(); },
            }, h('span', { 'aria-hidden': true }, '?'))),
          h('button', { type: 'button', role: 'switch', className: 'slink-switch', 'aria-checked': state.enabled, 'aria-labelledby': 'slink-label-' + sessionId, 'aria-description': help, disabled: locked || pending, onClick: flip }));
      }
      ctx.slots.inject('conversation.input.model.options', () => ctx.slots.register({ name: 'conversation.input.model.options', id: 'session-link.manage', order: 60 }, Toggle));
      const unread = new Set(), listeners = new Set();
      function subscribe(fn) { listeners.add(fn); return () => listeners.delete(fn); }
      function publish(sessionId, value) {
        if (value === unread.has(sessionId)) return;
        if (value) unread.add(sessionId); else unread.delete(sessionId);
        for (const fn of listeners) fn();
      }
      function ArchiveDock({ sessionId, session }) {
        const ready = session.openState === 'open' && !session.running && !session.subagent && !session.removed && !session.blank;
        React.useEffect(() => {
          if (ready) return watchView(ctx.connection.rpc, sessionId, value => publish(sessionId, value));
        }, [sessionId, ready]);
        return null;
      }
      const control = { font: 'inherit', color: 'inherit', background: 'var(--dsw-alias-bg-layer-1)', padding: '6px', border: '1px solid var(--dsw-alias-border-l2)', borderRadius: '6px', maxWidth: '100%' };
      function ReadButton({ sessionId, seq, onRead }) {
        const ref = React.useRef(null), busy = React.useRef(false);
        const [status, setStatus] = React.useState('');
        const mark = React.useCallback(async () => {
          if (busy.current || !unread.has(sessionId)) return;
          busy.current = true;
          setStatus('saving');
          try {
            const state = await call(ctx.connection.rpc, 'archiveView', { sessionId, seq, action: 'read' });
            if (state.tracked && !state.read) throw new Error('');
            if (state.read) onRead(true);
            publish(sessionId, false);
          } catch { setStatus('readError'); }
          finally { busy.current = false; }
        }, [sessionId, seq, onRead]);
        React.useEffect(() => watchResult(ref.current, mark), [mark]);
        return h('div', { style: { font: 'var(--dsw-font-xs-12)', color: 'var(--dsw-alias-label-secondary)' } },
          h('button', { type: 'button', ref, style: control, onClick: mark, disabled: status === 'saving' }, t(status === 'saving' ? 'saving' : 'markRead')),
          status === 'readError' && h('span', { role: 'alert' }, t(status)));
      }
      function ReadResult({ sessionId, seq }) {
        const show = React.useSyncExternalStore(subscribe, () => unread.has(sessionId));
        const [done, onRead] = React.useState(false);
        React.useEffect(() => {
          if (!done) return;
          const timer = setTimeout(() => onRead(false), 2000);
          return () => clearTimeout(timer);
        }, [done]);
        if (done) return h('small', { role: 'status', style: { color: 'var(--dsw-alias-label-secondary)' } }, t('readDone'));
        return show ? h(ReadButton, { sessionId, seq, onRead }) : null;
      }
      function ArchiveTail(props) {
        const { sessionId } = props, seq = resultSeq(props);
        return seq === null ? null : h(ReadResult, { key: sessionId + ':' + seq, sessionId, seq });
      }
      ctx.slots.inject('conversation.input.dock', () => ctx.slots.register({ name: 'conversation.input.dock', id: 'session-link.view' }, ArchiveDock));
      ctx.slots.inject('conversation.chat.turnTail', () => ctx.slots.register({ name: 'conversation.chat.turnTail', id: 'session-link.read', order: 50 }, ArchiveTail));
      function label(minutes) {
        if (minutes === -2) return t('adaptive');
        if (minutes === -1) return t('off');
        if (minutes === 0) return t('now');
        if (minutes === 1440) return t('day');
        if (minutes > 1440) return t('days', { count: minutes / 1440 });
        if (minutes > 60) return t('hours', { count: minutes / 60 });
        return t('later', { minutes });
      }
      const row = { display: 'flex', alignItems: 'center', justifyContent: 'space-between', flexWrap: 'wrap', gap: '12px', marginBottom: '8px' };
      const help = { color: 'var(--dsw-alias-label-secondary)', lineHeight: 1.6 };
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
        const save = (minutes, protection = 'latest') => {
          if (pending || (minutes === state.minutes && (minutes !== -2 || state.protection === protection))) return;
          setError('');
          saving(true);
          const args = archiveArgs(minutes, protection);
          call(ctx.connection.rpc, 'setArchiveDelay', args).then(update, e => setError(t('archiveError', { message: e.message || t('unknown') }))).finally(() => saving(false));
        };
        return h('section', { style: { padding: '16px', font: 'var(--dsw-font-s-14)' } },
          h('label', { style: row },
            h('strong', null, t('archive')),
            state && h('select', { style: control, value: state.minutes, disabled: pending, onChange: e => save(Number(e.target.value)) },
              ...delays.map(minutes => h('option', { key: minutes, value: minutes, disabled: !state.available && minutes !== -1 }, label(minutes))))),
          state?.minutes === -2 && h('label', { style: row },
            t('protection'),
            h('select', { style: control, value: state.protection, disabled: pending || !state.available, onChange: e => save(-2, e.target.value) },
              ...protections.map(value => h('option', { key: value, value }, t(value))))),
          state?.minutes === -2 && h('p', { style: help }, t('adaptiveHelp'), state.protection !== 'off' && ' ' + t('readHelp')),
          h('p', { style: help }, t('info')),
          h('div', { role: 'status' }, error || (!state ? t('loading') : pending ? t('saving') : !state.available ? t('unavailable') : '')));
      }
      ctx.slots.inject('settings.section', () => ctx.slots.register({ name: 'settings.section', id: NS, order: 66, label: () => t('title') }, Archive));
    } };
  } });
})();
