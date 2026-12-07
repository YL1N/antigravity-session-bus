(() => {
  'use strict';

  const BINDING = __AGY_SB_BINDING__;
  const VERSION = __AGY_SB_VERSION__;
  const STYLE_ID = 'agy-session-bus-ui-style';
  const PILL_ID = 'agy-sb-toggle-btn';
  const POPOVER_ID = 'agy-sb-popover';
  const TOAST_ID = 'agy-sb-toast';

  if (typeof window.__agySessionBusUiDispose === 'function') {
    try { window.__agySessionBusUiDispose(); } catch {}
  }

  let disposed = false;
  let reqSeq = 0;
  const pending = new Map();
  let lastPath = '';
  let lastState = null;
  let sessionsByCid = new Map();
  let lastSidebarCid = '';
  let popoverOpen = false;
  let toastTimer = null;
  let scanScheduled = false;
  let inFlightToggle = false;

  // ---------- Bridge RPC ----------
  window.__agySessionBusResolve = (reqId, result) => {
    const entry = pending.get(reqId);
    if (!entry) return;
    pending.delete(reqId);
    clearTimeout(entry.timer);
    entry.resolve(result);
  };

  function callBridge(action, payload = {}, timeoutMs = 8000) {
    return new Promise((resolve) => {
      const fn = window[BINDING];
      if (typeof fn !== 'function') {
        resolve({ ok: false, error: 'Session Bus UI bridge unavailable' });
        return;
      }
      const reqId = 'sb_' + (++reqSeq) + '_' + Date.now();
      const timer = setTimeout(() => {
        pending.delete(reqId);
        resolve({ ok: false, error: 'Bridge timeout' });
      }, timeoutMs);
      pending.set(reqId, { resolve, timer });
      try {
        fn(JSON.stringify({ reqId, action, payload }));
      } catch (err) {
        pending.delete(reqId);
        clearTimeout(timer);
        resolve({ ok: false, error: err && err.message ? err.message : 'Bridge call failed' });
      }
    });
  }

  // ---------- i18n ----------
  function isChineseUI() {
    const agLang = (document.documentElement.getAttribute('data-ag-lang') || '').toLowerCase();
    if (agLang.startsWith('zh')) return true;
    if (agLang.startsWith('en')) return false;
    if (window.__AGY_I18N_CONFIG__ && /^zh/i.test(String(window.__AGY_I18N_CONFIG__.lang || ''))) return true;
    if (document.querySelector('button[aria-label="更多操作"], button[aria-label="复制"]')) return true;
    return /^zh/i.test(document.documentElement.lang || '');
  }

  function L() {
    if (isChineseUI()) {
      return {
        always: '常驻',
        sleep: '休眠',
        liveTag: '监听中',
        pendingTag: '待激活',
        sleepTag: '休眠',
        nativeTag: '原生推送',
        hubTag: '中心',
        unreadSuffix: (n) => n + ' 未读',
        popoverTitle: 'Session Bus 会话开关',
        popoverHint: '点击行内开关单独调节常驻 / 休眠，点击标题跳转会话',
        emptyList: '暂无会话记录',
        tipAlwaysLive: 'Session Bus：常驻监听中（左键切休眠，右键管理全部会话）',
        tipAlwaysPending: 'Session Bus：已设为常驻（下次发消息自动挂起监听 · 左键切休眠，右键管理全部）',
        tipSleep: 'Session Bus：休眠省额（不挂后台任务，消息存信箱 · 左键切常驻，右键管理全部）',
        toastAlwaysLive: '已切换为「常驻」· 后台监听运行中',
        toastAlwaysPending: '已切换为「常驻」· 发送任意消息后自动挂起监听',
        toastAlwaysNative: '已切换为「常驻」· 原生直推在线',
        toastSleep: '已切换为「休眠」· 不再常驻后台（消息自动存信箱）',
        toastErr: (m) => '切换失败：' + m,
        menuToSleep: 'Session Bus：切换为休眠',
        menuToAlways: 'Session Bus：切换为常驻监听',
      };
    }
    return {
      always: 'Pinned',
      sleep: 'Sleep',
      liveTag: 'Live',
      pendingTag: 'Armed',
      sleepTag: 'Sleep',
      nativeTag: 'Native',
      hubTag: 'Hub',
      unreadSuffix: (n) => n + ' unread',
      popoverTitle: 'Session Bus Controls',
      popoverHint: 'Toggle Pinned / Sleep per session; click title to open',
      emptyList: 'No sessions recorded yet',
      tipAlwaysLive: 'Session Bus: Pinned & listening (Click to sleep, Right-click for all sessions)',
      tipAlwaysPending: 'Session Bus: Pinned (arms on next message · Click to sleep, Right-click for all)',
      tipSleep: 'Session Bus: Asleep / hook-only (Click to pin, Right-click for all sessions)',
      toastAlwaysLive: 'Switched to Pinned · listener active',
      toastAlwaysPending: 'Switched to Pinned · listener will arm on next turn',
      toastAlwaysNative: 'Switched to Pinned · native push ready',
      toastSleep: 'Switched to Sleep · no idle background task',
      toastErr: (m) => 'Toggle failed: ' + m,
      menuToSleep: 'Session Bus: Set to Sleep',
      menuToAlways: 'Session Bus: Pin (Always Listen)',
    };
  }

  function currentConversationId() {
    const m = location.pathname.match(/^\/c\/([0-9a-f-]{8,})/i);
    return m ? m[1] : '';
  }

  // ---------- Styles (Native Theme Variables) ----------
  function ensureStyles() {
    if (document.getElementById(STYLE_ID)) return;
    const style = document.createElement('style');
    style.id = STYLE_ID;
    style.textContent = [
      '/* Antigravity Session Bus Toggle UI v' + VERSION + ' */',
      '#' + PILL_ID + ' {',
      '  -webkit-app-region: no-drag;',
      '  display: inline-flex;',
      '  align-items: center;',
      '  gap: 5px;',
      '  height: 26px;',
      '  padding: 0 9px;',
      '  border-radius: 9999px;',
      '  font-size: 12px;',
      '  font-weight: 500;',
      '  line-height: 1;',
      '  cursor: pointer;',
      '  user-select: none;',
      '  white-space: nowrap;',
      '  border: 1px solid var(--border, rgba(128,128,128,0.24));',
      '  background: transparent;',
      '  color: var(--muted-foreground, var(--foreground, #525252));',
      '  transition: background-color 140ms ease, border-color 140ms ease, color 140ms ease, opacity 120ms ease;',
      '  flex-shrink: 0;',
      '}',
      '#' + PILL_ID + ':hover {',
      '  background: var(--accent, rgba(128,128,128,0.12));',
      '  color: var(--foreground, #171717);',
      '}',
      '#' + PILL_ID + '[data-state="always-live"] {',
      '  color: #15803d;',
      '  border-color: rgba(22, 163, 74, 0.32);',
      '  background: rgba(22, 163, 74, 0.09);',
      '}',
      '#' + PILL_ID + '[data-state="always-live"]:hover {',
      '  background: rgba(22, 163, 74, 0.16);',
      '}',
      '#' + PILL_ID + '[data-state="always-pending"] {',
      '  color: #b45309;',
      '  border-color: rgba(217, 119, 6, 0.34);',
      '  background: rgba(217, 119, 6, 0.09);',
      '}',
      '#' + PILL_ID + '[data-state="always-pending"]:hover {',
      '  background: rgba(217, 119, 6, 0.16);',
      '}',
      '.dark #' + PILL_ID + '[data-state="always-live"], html[data-ag-theme-mode="dark"] #' + PILL_ID + '[data-state="always-live"] {',
      '  color: #4ade80;',
      '  border-color: rgba(74, 222, 128, 0.32);',
      '  background: rgba(34, 197, 94, 0.14);',
      '}',
      '.dark #' + PILL_ID + '[data-state="always-pending"], html[data-ag-theme-mode="dark"] #' + PILL_ID + '[data-state="always-pending"] {',
      '  color: #fbbf24;',
      '  border-color: rgba(251, 191, 36, 0.34);',
      '  background: rgba(245, 158, 11, 0.14);',
      '}',
      '.agy-sb-dot {',
      '  width: 6.5px;',
      '  height: 6.5px;',
      '  border-radius: 9999px;',
      '  background: currentColor;',
      '  opacity: 0.5;',
      '  flex-shrink: 0;',
      '}',
      '#' + PILL_ID + '[data-state="always-live"] .agy-sb-dot {',
      '  background: #16a34a;',
      '  opacity: 1;',
      '  box-shadow: 0 0 0 2px rgba(22, 163, 74, 0.18);',
      '}',
      '#' + PILL_ID + '[data-state="always-pending"] .agy-sb-dot {',
      '  background: #d97706;',
      '  opacity: 1;',
      '}',
      '.agy-sb-unread {',
      '  display: inline-flex;',
      '  align-items: center;',
      '  justify-content: center;',
      '  min-width: 15px;',
      '  height: 15px;',
      '  padding: 0 4px;',
      '  border-radius: 9999px;',
      '  background: #dc2626;',
      '  color: #ffffff;',
      '  font-size: 10px;',
      '  font-weight: 600;',
      '  line-height: 1;',
      '}',
      '#' + POPOVER_ID + ' {',
      '  position: fixed;',
      '  z-index: 99998;',
      '  width: 340px;',
      '  max-height: 420px;',
      '  display: flex;',
      '  flex-direction: column;',
      '  border-radius: 12px;',
      '  background: var(--background, #fcfcfb);',
      '  color: var(--foreground, #1f1e1d);',
      '  border: 1px solid var(--border, rgba(0,0,0,0.14));',
      '  box-shadow: 0 12px 32px rgba(0, 0, 0, 0.18);',
      '  overflow: hidden;',
      '  font-size: 12.5px;',
      '}',
      '.agy-sb-pop-hdr {',
      '  padding: 10px 12px 8px;',
      '  border-bottom: 1px solid var(--border, rgba(128,128,128,0.16));',
      '}',
      '.agy-sb-pop-title {',
      '  font-weight: 600;',
      '  font-size: 13px;',
      '  display: flex;',
      '  align-items: center;',
      '  justify-content: space-between;',
      '}',
      '.agy-sb-pop-hint {',
      '  margin-top: 3px;',
      '  font-size: 11px;',
      '  color: var(--muted-foreground, #737373);',
      '}',
      '.agy-sb-pop-list {',
      '  overflow-y: auto;',
      '  padding: 6px;',
      '  display: flex;',
      '  flex-direction: column;',
      '  gap: 2px;',
      '}',
      '.agy-sb-row {',
      '  display: flex;',
      '  align-items: center;',
      '  justify-content: space-between;',
      '  gap: 8px;',
      '  padding: 6px 8px;',
      '  border-radius: 8px;',
      '}',
      '.agy-sb-row:hover {',
      '  background: var(--accent, rgba(128,128,128,0.10));',
      '}',
      '.agy-sb-row-main {',
      '  min-width: 0;',
      '  flex: 1;',
      '  cursor: pointer;',
      '  display: flex;',
      '  flex-direction: column;',
      '  gap: 2px;',
      '}',
      '.agy-sb-row-title {',
      '  font-weight: 500;',
      '  overflow: hidden;',
      '  text-overflow: ellipsis;',
      '  white-space: nowrap;',
      '  display: flex;',
      '  align-items: center;',
      '  gap: 5px;',
      '}',
      '.agy-sb-row-meta {',
      '  font-size: 10.5px;',
      '  color: var(--muted-foreground, #737373);',
      '  display: flex;',
      '  align-items: center;',
      '  gap: 6px;',
      '}',
      '.agy-sb-tag {',
      '  font-size: 10px;',
      '  padding: 1px 5px;',
      '  border-radius: 4px;',
      '  background: var(--accent, rgba(128,128,128,0.14));',
      '  color: var(--muted-foreground, #525252);',
      '  flex-shrink: 0;',
      '}',
      '.agy-sb-mini-toggle {',
      '  flex-shrink: 0;',
      '  height: 24px;',
      '  padding: 0 9px;',
      '  border-radius: 9999px;',
      '  font-size: 11.5px;',
      '  font-weight: 500;',
      '  cursor: pointer;',
      '  border: 1px solid var(--border, rgba(128,128,128,0.28));',
      '  background: transparent;',
      '  color: var(--muted-foreground, #525252);',
      '  display: inline-flex;',
      '  align-items: center;',
      '  gap: 4px;',
      '}',
      '.agy-sb-mini-toggle[data-eff="always"] {',
      '  color: #15803d;',
      '  border-color: rgba(22, 163, 74, 0.35);',
      '  background: rgba(22, 163, 74, 0.10);',
      '}',
      '.dark .agy-sb-mini-toggle[data-eff="always"], html[data-ag-theme-mode="dark"] .agy-sb-mini-toggle[data-eff="always"] {',
      '  color: #4ade80;',
      '}',
      '#' + TOAST_ID + ' {',
      '  position: fixed;',
      '  right: 20px;',
      '  bottom: 20px;',
      '  z-index: 99999;',
      '  padding: 8px 13px;',
      '  border-radius: 10px;',
      '  font-size: 12.5px;',
      '  font-weight: 500;',
      '  background: var(--background, #fcfcfb);',
      '  color: var(--foreground, #1f1e1d);',
      '  border: 1px solid var(--border, rgba(0,0,0,0.16));',
      '  box-shadow: 0 8px 24px rgba(0,0,0,0.15);',
      '  opacity: 0;',
      '  transform: translateY(6px);',
      '  transition: opacity 140ms ease, transform 140ms ease;',
      '  pointer-events: none;',
      '}',
      '#' + TOAST_ID + '[data-open="1"] {',
      '  opacity: 1;',
      '  transform: translateY(0);',
      '}',
    ].join('\n');
    (document.head || document.documentElement).appendChild(style);
  }

  function showToast(text, durationMs = 2600) {
    let el = document.getElementById(TOAST_ID);
    if (!el) {
      el = document.createElement('div');
      el.id = TOAST_ID;
      document.body.appendChild(el);
    }
    el.textContent = text;
    el.setAttribute('data-open', '1');
    if (toastTimer) clearTimeout(toastTimer);
    toastTimer = setTimeout(() => {
      if (el) el.setAttribute('data-open', '0');
    }, durationMs);
  }

  function navigateToConversation(convId, projectId = '') {
    if (!convId) return;
    const link =
      document.querySelector('[data-testid="conversation-row-sidebar"][data-cascade-id="' + convId + '"] a[href^="/c/"]') ||
      document.querySelector('a[href="/c/' + convId + '"]');
    if (link) {
      link.click();
      return;
    }
    const url = new URL(location.href);
    url.pathname = '/c/' + convId;
    if (projectId) url.searchParams.set('project', projectId);
    try {
      window.history.pushState({}, '', url.pathname + url.search);
      window.dispatchEvent(new PopStateEvent('popstate'));
    } catch {
      window.location.assign(url.toString());
    }
  }

  // ---------- Render Titlebar Pill ----------
  function computeVisualState(item, pushReady) {
    if (!item || item.effective_mode !== 'always') return 'sleep';
    if (item.listening || pushReady) return 'always-live';
    return 'always-pending';
  }

  function renderPill() {
    if (disposed) return;
    ensureStyles();
    const cid = currentConversationId();
    const moreBtn = document.querySelector('[data-testid="titlebar-more-actions"]');
    if (!cid || !moreBtn || !moreBtn.parentElement) {
      const stale = document.getElementById(PILL_ID);
      if (stale) stale.remove();
      return;
    }

    let pill = document.getElementById(PILL_ID);
    if (!pill) {
      pill = document.createElement('button');
      pill.id = PILL_ID;
      pill.type = 'button';
      pill.setAttribute('data-agy-sb-ui', '1');

      const dot = document.createElement('span');
      dot.className = 'agy-sb-dot';
      const label = document.createElement('span');
      label.className = 'agy-sb-label';
      const unread = document.createElement('span');
      unread.className = 'agy-sb-unread';
      unread.style.display = 'none';

      pill.appendChild(dot);
      pill.appendChild(label);
      pill.appendChild(unread);

      pill.addEventListener('click', (ev) => {
        ev.preventDefault();
        ev.stopPropagation();
        if (ev.altKey || ev.metaKey || ev.ctrlKey) {
          togglePopover(pill);
          return;
        }
        handleToggle(currentConversationId());
      });

      pill.addEventListener('contextmenu', (ev) => {
        ev.preventDefault();
        ev.stopPropagation();
        togglePopover(pill);
      });

      moreBtn.parentElement.insertBefore(pill, moreBtn);
    } else if (pill.parentElement !== moreBtn.parentElement) {
      moreBtn.parentElement.insertBefore(pill, moreBtn);
    }

    const str = L();
    const cur = (lastState && lastState.current && lastState.current.conversation_id === cid)
      ? lastState.current
      : sessionsByCid.get(cid) || null;
    const pushReady = Boolean(lastState && lastState.push_ready);
    const visual = computeVisualState(cur, pushReady);
    pill.setAttribute('data-state', visual);

    const labelEl = pill.querySelector('.agy-sb-label');
    if (labelEl) {
      labelEl.textContent = visual === 'sleep' ? str.sleep : str.always;
    }
    const unreadEl = pill.querySelector('.agy-sb-unread');
    const unreadCnt = cur ? Number(cur.unread_count || 0) : 0;
    if (unreadEl) {
      if (unreadCnt > 0) {
        unreadEl.textContent = String(unreadCnt);
        unreadEl.style.display = 'inline-flex';
      } else {
        unreadEl.style.display = 'none';
      }
    }
    if (visual === 'always-live') pill.title = str.tipAlwaysLive;
    else if (visual === 'always-pending') pill.title = str.tipAlwaysPending;
    else pill.title = str.tipSleep;
  }

  // ---------- Popover (Right-Click All-Session Manager) ----------
  function closePopover() {
    popoverOpen = false;
    const pop = document.getElementById(POPOVER_ID);
    if (pop) pop.remove();
  }

  function renderPopoverContent(pop) {
    while (pop.firstChild) pop.removeChild(pop.firstChild);
    const str = L();

    const hdr = document.createElement('div');
    hdr.className = 'agy-sb-pop-hdr';
    const title = document.createElement('div');
    title.className = 'agy-sb-pop-title';
    const titleSpan = document.createElement('span');
    titleSpan.textContent = str.popoverTitle;
    title.appendChild(titleSpan);
    if (lastState && lastState.total_unread > 0) {
      const badge = document.createElement('span');
      badge.className = 'agy-sb-unread';
      badge.textContent = str.unreadSuffix(lastState.total_unread);
      title.appendChild(badge);
    }
    const hint = document.createElement('div');
    hint.className = 'agy-sb-pop-hint';
    hint.textContent = str.popoverHint;
    hdr.appendChild(title);
    hdr.appendChild(hint);
    pop.appendChild(hdr);

    const list = document.createElement('div');
    list.className = 'agy-sb-pop-list';
    const items = (lastState && Array.isArray(lastState.sessions)) ? lastState.sessions : [];
    if (!items.length) {
      const empty = document.createElement('div');
      empty.style.padding = '12px';
      empty.style.textAlign = 'center';
      empty.style.opacity = '0.65';
      empty.textContent = str.emptyList;
      list.appendChild(empty);
    } else {
      const pushReady = Boolean(lastState && lastState.push_ready);
      for (const it of items) {
        const row = document.createElement('div');
        row.className = 'agy-sb-row';

        const main = document.createElement('div');
        main.className = 'agy-sb-row-main';
        main.addEventListener('click', () => {
          closePopover();
          navigateToConversation(it.conversation_id, it.project_id || '');
        });

        const tRow = document.createElement('div');
        tRow.className = 'agy-sb-row-title';
        const tText = document.createElement('span');
        tText.style.overflow = 'hidden';
        tText.style.textOverflow = 'ellipsis';
        tText.textContent = it.title || it.conversation_id.slice(0, 8);
        tRow.appendChild(tText);
        if (it.is_hub) {
          const hubBadge = document.createElement('span');
          hubBadge.className = 'agy-sb-tag';
          hubBadge.textContent = (it.aliases && it.aliases[0]) ? it.aliases[0] : str.hubTag;
          tRow.appendChild(hubBadge);
        }
        if (it.unread_count > 0) {
          const uBadge = document.createElement('span');
          uBadge.className = 'agy-sb-unread';
          uBadge.textContent = String(it.unread_count);
          tRow.appendChild(uBadge);
        }

        const meta = document.createElement('div');
        meta.className = 'agy-sb-row-meta';
        const statusText = document.createElement('span');
        if (it.effective_mode === 'always') {
          statusText.textContent = it.listening ? str.liveTag : (pushReady ? str.nativeTag : str.pendingTag);
        } else {
          statusText.textContent = str.sleepTag;
        }
        meta.appendChild(statusText);

        main.appendChild(tRow);
        main.appendChild(meta);

        const btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'agy-sb-mini-toggle';
        btn.setAttribute('data-eff', it.effective_mode || 'sleep');
        const bDot = document.createElement('span');
        bDot.className = 'agy-sb-dot';
        const bLbl = document.createElement('span');
        bLbl.textContent = it.effective_mode === 'always' ? str.always : str.sleep;
        btn.appendChild(bDot);
        btn.appendChild(bLbl);
        btn.addEventListener('click', (ev) => {
          ev.preventDefault();
          ev.stopPropagation();
          handleToggle(it.conversation_id);
        });

        row.appendChild(main);
        row.appendChild(btn);
        list.appendChild(row);
      }
    }
    pop.appendChild(list);
  }

  async function togglePopover(anchorEl) {
    if (popoverOpen) {
      closePopover();
      return;
    }
    await refreshState();
    if (disposed) return;
    const pop = document.createElement('div');
    pop.id = POPOVER_ID;
    pop.setAttribute('data-agy-sb-ui', '1');
    renderPopoverContent(pop);
    document.body.appendChild(pop);

    const rc = anchorEl.getBoundingClientRect();
    const popW = 340;
    const left = Math.max(12, Math.min(window.innerWidth - popW - 12, rc.right - popW));
    const top = Math.min(window.innerHeight - 120, rc.bottom + 6);
    pop.style.left = left + 'px';
    pop.style.top = top + 'px';
    popoverOpen = true;
  }

  // ---------- Sidebar Context/More Menu Item ----------
  function injectSidebarMenuItem(menuEl) {
    if (!menuEl || !lastSidebarCid) return;
    if (menuEl.querySelector('[data-agy-sb-menu="1"]')) return;
    // Only inject into conversation row menus (check for existing rename/archive/delete/fork items)
    const items = menuEl.querySelectorAll('[role="menuitem"]');
    if (!items.length) return;
    const texts = [...items].map((el) => (el.textContent || '').trim()).join(' ');
    if (!/(Rename|Archive|Delete|Pin|Fork|重命名|归档|删除|置顶|派生)/i.test(texts)) return;

    const cid = lastSidebarCid;
    const cached = sessionsByCid.get(cid);
    const isAlways = cached && cached.effective_mode === 'always';
    const str = L();

    const refItem = items[items.length - 1];
    const mi = document.createElement('div');
    mi.setAttribute('role', 'menuitem');
    mi.tabIndex = -1;
    mi.className = refItem.className;
    mi.setAttribute('data-agy-sb-menu', '1');
    mi.setAttribute('data-agy-sb-ui', '1');
    mi.style.cursor = 'pointer';

    const dot = document.createElement('span');
    dot.className = 'agy-sb-dot';
    dot.style.marginRight = '8px';
    dot.style.background = isAlways ? '#16a34a' : 'currentColor';
    dot.style.opacity = isAlways ? '1' : '0.45';
    const txt = document.createElement('span');
    txt.textContent = isAlways ? str.menuToSleep : str.menuToAlways;
    mi.appendChild(dot);
    mi.appendChild(txt);

    mi.addEventListener('click', (ev) => {
      ev.preventDefault();
      ev.stopPropagation();
      // Close native menu via Escape
      try {
        document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', bubbles: true }));
      } catch {}
      handleToggle(cid);
    });

    refItem.parentElement.appendChild(mi);
  }

  // ---------- Actions & State Refresh ----------
  async function refreshState() {
    if (disposed) return;
    const cid = currentConversationId();
    const res = await callBridge('get_state', { conversationId: cid });
    if (disposed || !res || !res.ok) return;
    lastState = res;
    sessionsByCid = new Map();
    if (Array.isArray(res.sessions)) {
      for (const s of res.sessions) {
        if (s && s.conversation_id) sessionsByCid.set(s.conversation_id, s);
      }
    }
    if (res.current && res.current.conversation_id) {
      sessionsByCid.set(res.current.conversation_id, res.current);
    }
    renderPill();
    if (popoverOpen) {
      const pop = document.getElementById(POPOVER_ID);
      if (pop) renderPopoverContent(pop);
    }
  }

  async function handleToggle(targetCid) {
    if (!targetCid || inFlightToggle) return;
    inFlightToggle = true;
    const str = L();
    try {
      const res = await callBridge('toggle_session', {
        conversationId: targetCid,
        activeConversationId: currentConversationId(),
      });
      if (!res || !res.ok) {
        showToast(str.toastErr((res && res.error) || 'unknown'), 3500);
        return;
      }
      if (res.overview && res.overview.ok) {
        lastState = res.overview;
        sessionsByCid = new Map();
        for (const s of res.overview.sessions || []) {
          if (s && s.conversation_id) sessionsByCid.set(s.conversation_id, s);
        }
        if (res.overview.current && res.overview.current.conversation_id) {
          sessionsByCid.set(res.overview.current.conversation_id, res.overview.current);
        }
      }
      renderPill();
      if (popoverOpen) {
        const pop = document.getElementById(POPOVER_ID);
        if (pop) renderPopoverContent(pop);
      }
      const st = res.state || {};
      if (st.effective_mode === 'always') {
        if (st.push_ready) showToast(str.toastAlwaysNative);
        else if (st.listening) showToast(str.toastAlwaysLive);
        else showToast(str.toastAlwaysPending, 3200);
      } else {
        showToast(str.toastSleep);
      }
    } finally {
      inFlightToggle = false;
    }
  }

  // ---------- Event Listeners & Observers ----------
  function onDocPointerDown(ev) {
    const row = ev.target && ev.target.closest && ev.target.closest('[data-testid="conversation-row-sidebar"][data-cascade-id]');
    if (row) {
      const cid = row.getAttribute('data-cascade-id') || '';
      if (cid) lastSidebarCid = cid;
    }
    if (popoverOpen) {
      const pop = document.getElementById(POPOVER_ID);
      const pill = document.getElementById(PILL_ID);
      if (pop && !pop.contains(ev.target) && (!pill || !pill.contains(ev.target))) {
        closePopover();
      }
    }
  }

  function onDocKeyDown(ev) {
    if (ev.key === 'Escape' && popoverOpen) closePopover();
  }

  function scheduleScan() {
    if (scanScheduled || disposed) return;
    scanScheduled = true;
    requestAnimationFrame(() => {
      scanScheduled = false;
      if (disposed) return;
      renderPill();
      document.querySelectorAll('[role="menu"]').forEach(injectSidebarMenuItem);
    });
  }

  document.addEventListener('pointerdown', onDocPointerDown, true);
  document.addEventListener('contextmenu', onDocPointerDown, true);
  document.addEventListener('keydown', onDocKeyDown, true);

  const observer = new MutationObserver(scheduleScan);
  observer.observe(document.documentElement, { childList: true, subtree: true });

  const pathTimer = setInterval(() => {
    if (disposed) return;
    const p = location.pathname;
    if (p !== lastPath) {
      lastPath = p;
      closePopover();
      renderPill();
      refreshState();
    } else if (!document.getElementById(PILL_ID) && currentConversationId()) {
      renderPill();
    }
  }, 600);

  const pollTimer = setInterval(() => {
    if (disposed || document.visibilityState !== 'visible') return;
    refreshState();
  }, 5000);

  function dispose() {
    disposed = true;
    clearInterval(pathTimer);
    clearInterval(pollTimer);
    if (toastTimer) clearTimeout(toastTimer);
    observer.disconnect();
    document.removeEventListener('pointerdown', onDocPointerDown, true);
    document.removeEventListener('contextmenu', onDocPointerDown, true);
    document.removeEventListener('keydown', onDocKeyDown, true);
    document.querySelectorAll('[data-agy-sb-ui="1"], #' + STYLE_ID + ', #' + TOAST_ID).forEach((el) => el.remove());
    for (const entry of pending.values()) {
      clearTimeout(entry.timer);
      entry.resolve({ ok: false, error: 'Disposed' });
    }
    pending.clear();
  }

  window.__agySessionBusUiDispose = dispose;
  window.__AGY_SESSION_BUS_UI__ = { version: VERSION, dispose, refresh: refreshState };

  lastPath = location.pathname;
  renderPill();
  refreshState();
})();
