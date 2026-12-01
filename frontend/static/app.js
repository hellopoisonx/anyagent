(() => {
  'use strict';

  const AVATARS = [
    `<svg viewBox="0 0 36 36" width="100%" height="100%" fill="none"><path d="M15.4 5.2c1.2-2.2 4-2.2 5.2 0l10.6 19.6c1.1 2.1-.4 4.7-2.8 4.7H7.6c-2.4 0-3.9-2.6-2.8-4.7L15.4 5.2Z" fill="#d9468f"/><circle cx="15" cy="21" r="1.7" fill="#180814"/><circle cx="21" cy="21" r="1.7" fill="#180814"/></svg>`,
    `<svg viewBox="0 0 36 36" width="100%" height="100%" fill="none"><path d="M11 10c3-4 11-4 14 0 5 1 7 7 4 12 2 5-3 9-9 8-4 3-11 2-13-3-5-2-6-9-2-13 0-2 3-4 6-4Z" fill="#7c63e6"/><circle cx="15" cy="18.5" r="1.6" fill="#120c2b"/><circle cx="21" cy="18.5" r="1.6" fill="#120c2b"/></svg>`,
    `<svg viewBox="0 0 36 36" width="100%" height="100%" fill="none"><rect x="5" y="6" width="26" height="24" rx="11" fill="#2cb67d"/><circle cx="14.5" cy="18" r="1.7" fill="#071e15"/><circle cx="21.5" cy="18" r="1.7" fill="#071e15"/></svg>`,
    `<svg viewBox="0 0 36 36" width="100%" height="100%" fill="none"><path d="M18 5c7.2 0 12 5.2 12 12.5V28c0 1.8-2.2 2.7-3.5 1.4L24 27l-3 2.5-3-2.5-3 2.5-3-2.5-2.5 2.4C8.2 30.7 6 29.8 6 28V17.5C6 10.2 10.8 5 18 5Z" fill="#e89c3a"/><circle cx="14.5" cy="17" r="1.7" fill="#231405"/><circle cx="21.5" cy="17" r="1.7" fill="#231405"/></svg>`,
  ];

  const state = {
    activeId: '',
    activeName: 'New Bot',
    activeMeta: '',
    activeWorkspace: '',
    activeVariant: 0,
    thread: { agentId: '', createdAt: '', messages: [] },
    loadSeq: 0,
    runningAbort: null,
    runningAgentId: '',
    settingsOpen: false,
    adapters: [],
  };

  const els = {
    shell: document.getElementById('app-shell'),
    agentList: document.getElementById('agent-list'),
    activeInput: document.getElementById('active-agent-input'),
    chatHeaderAvatar: document.getElementById('chat-header-avatar'),
    chatHeaderName: document.getElementById('chat-header-name'),
    chatHeaderMeta: document.getElementById('chat-header-meta'),
    chatThread: document.getElementById('chat-thread'),
    chatEmpty: document.getElementById('chat-empty-state'),
    composerForm: document.getElementById('composer-form'),
    composerInput: document.getElementById('composer-input'),
    sendBtn: document.getElementById('btn-send'),
    iconSend: document.getElementById('icon-send'),
    iconStop: document.getElementById('icon-stop'),
    deleteBtn: document.getElementById('btn-delete-agent'),
    expandBtn: document.getElementById('btn-expand-inspector'),
    collapseBtn: document.getElementById('btn-collapse-inspector'),
    settingsBtn: document.getElementById('btn-toggle-settings'),
    inspectorBody: document.getElementById('inspector-body'),
    createDialog: document.getElementById('create-agent-dialog'),
    createForm: document.getElementById('create-agent-form'),
    createError: document.getElementById('create-agent-error'),
    formAdapter: document.getElementById('form-adapter'),
    formModel: document.getElementById('form-model'),
    formBaseURL: document.getElementById('form-baseurl'),
    modelSuggestions: document.getElementById('model-suggestions'),
    routineDialog: document.getElementById('routine-dialog'),
    routineForm: document.getElementById('routine-form'),
    routineError: document.getElementById('routine-error'),
    pluginsDialog: document.getElementById('plugins-dialog'),
    tenantLabel: document.getElementById('tenant-label'),
    formTenant: document.getElementById('form-tenant'),
  };

  function avatarSVG(variant) {
    const idx = Math.abs(Number(variant) || 0) % AVATARS.length;
    return AVATARS[idx];
  }

  function currentTenant() {
    return (els.tenantLabel.textContent || 'default').trim() || 'default';
  }

  function formatTime(d) {
    return d.toLocaleTimeString([], { hour: 'numeric', minute: '2-digit' });
  }

  function formatDateStamp(raw) {
    const d = raw ? new Date(raw) : new Date();
    if (Number.isNaN(d.getTime())) return `Today ${formatTime(new Date())}`;
    const now = new Date();
    const sameDay =
      d.getFullYear() === now.getFullYear() &&
      d.getMonth() === now.getMonth() &&
      d.getDate() === now.getDate();
    if (sameDay) return `Today ${formatTime(d)}`;
    return `${d.toLocaleDateString([], { month: 'short', day: 'numeric' })} ${formatTime(d)}`;
  }

  function renderAvatars(root) {
    root.querySelectorAll('[data-avatar-render]').forEach((node) => {
      node.innerHTML = avatarSVG(node.getAttribute('data-avatar-render'));
    });
  }

  function selectAgent(id, meta) {
    if (!id) {
      state.activeId = '';
      state.activeWorkspace = '';
      state.thread = { agentId: '', createdAt: '', messages: [] };
      els.activeInput.value = '';
      els.chatHeaderAvatar.innerHTML = '';
      els.chatHeaderName.textContent = 'New Bot';
      els.chatHeaderMeta.textContent = '';
      els.chatHeaderMeta.title = '';
      els.composerInput.placeholder = 'Message New Bot';
      els.deleteBtn.classList.add('hidden');
      setStreaming(false, 'Idle');
      renderThread();
      return;
    }

    const row = els.agentList.querySelector(`[data-agent-id="${CSS.escape(id)}"]`);
    state.activeId = id;
    state.activeName = (meta && meta.name) || (row && row.dataset.agentName) || 'New Bot';
    state.activeMeta = (meta && meta.meta) || (row && row.dataset.agentMeta) || '';
    state.activeWorkspace = (meta && meta.workspace !== undefined ? meta.workspace : (row && row.dataset.agentWorkspace)) || '';
    state.activeVariant = Number((meta && meta.variant) ?? (row && row.dataset.avatarVariant) ?? 0);

    els.activeInput.value = id;
    els.agentList.querySelectorAll('.agent-item').forEach((btn) => {
      btn.classList.toggle('is-active', btn.dataset.agentId === id);
    });

    els.chatHeaderAvatar.innerHTML = avatarSVG(state.activeVariant);
    els.chatHeaderName.textContent = state.activeName;
    els.chatHeaderMeta.textContent = state.activeWorkspace
      ? `${state.activeMeta} · ${state.activeWorkspace}`
      : state.activeMeta;
    els.chatHeaderMeta.title = state.activeWorkspace || state.activeMeta;
    els.composerInput.placeholder = `Message ${state.activeName}`;
    els.deleteBtn.classList.remove('hidden');
    setStreaming(Boolean(state.runningAbort && state.runningAgentId === id));

    if (state.thread.agentId !== id) {
      state.thread = { agentId: id, createdAt: '', messages: [] };
      renderThread();
    }
    loadThread(id);
    refreshInspector();
  }

  async function loadThread(id) {
    if (!id) return;
    const seq = ++state.loadSeq;
    try {
      const resp = await fetch(`/api/agents/${encodeURIComponent(id)}/messages`);
      if (seq !== state.loadSeq || state.activeId !== id) return;
      if (!resp.ok) {
        if (resp.status === 404 && window.htmx) {
          window.htmx.trigger(document.body, 'agents-changed');
        }
        return;
      }
      const data = await resp.json();
      if (seq !== state.loadSeq || state.activeId !== id) return;

      const messages = (data.messages || []).map((m) => ({
        role: m.role,
        text: m.text || '',
        reasoning: m.reasoning || '',
        tools: (m.tools || []).map((t) => ({
          callID: t.callID || '',
          name: t.name || 'tool',
          arguments: t.arguments || '',
          output: t.hasOutput ? (t.output || '') : undefined,
        })),
        approvals: [],
      }));

      state.thread = {
        agentId: id,
        createdAt: formatDateStamp(data.createdAt),
        messages,
      };
      renderThread();
      if (!state.runningAbort && data.running) {
        setStreaming(false, 'Running');
      }
    } catch {
      // Leave current thread view untouched on transient network error.
    }
  }

  function refreshInspector() {
    if (!state.activeId || !window.htmx) return;
    const qs = state.settingsOpen ? '?settings=1' : '';
    window.htmx.ajax('GET', `/ui/agents/${encodeURIComponent(state.activeId)}/inspector${qs}`, {
      target: '#inspector-body',
      swap: 'innerHTML',
    });
  }

  function createTextEl(tag, className, text) {
    const el = document.createElement(tag);
    if (className) el.className = className;
    if (text !== undefined) el.textContent = text;
    return el;
  }

  function buildApprovalCard(ap) {
    const card = createTextEl('div', 'approval-card');
    card.dataset.approvalCall = ap.callID;

    if (ap.settled) {
      card.classList.add('is-settled', ap.approved ? 'is-approved' : 'is-denied');
      const head = createTextEl('div', 'approval-head');
      head.appendChild(createTextEl('strong', '', ap.name));
      const label = ap.approved ? (ap.remember ? 'Approved (remembered)' : 'Approved') : 'Denied';
      head.appendChild(createTextEl('span', 'verdict-badge', label));
      card.appendChild(head);
      return card;
    }

    const head = createTextEl('div', 'approval-head');
    head.appendChild(createTextEl('strong', '', `Approval required · ${ap.name}`));
    head.appendChild(createTextEl('span', 'perm-badge', ap.permission || 'tool'));
    card.appendChild(head);

    if (ap.arguments) {
      card.appendChild(createTextEl('pre', 'approval-args', ap.arguments));
    }

    const actions = createTextEl('div', 'approval-actions');
    const url = `/ui/agents/${encodeURIComponent(state.activeId)}/approvals/${encodeURIComponent(ap.callID)}`;

    const mkBtn = (label, cls, vals) => {
      const btn = createTextEl('button', cls, label);
      btn.type = 'button';
      btn.setAttribute('hx-post', url);
      btn.setAttribute('hx-vals', JSON.stringify(vals));
      btn.setAttribute('hx-target', 'closest .approval-card');
      btn.setAttribute('hx-swap', 'outerHTML');
      return btn;
    };

    actions.appendChild(mkBtn('Approve', 'btn-approve', { approved: 'true' }));
    actions.appendChild(mkBtn('Always', 'btn-approve-always', { approved: 'true', remember: 'true' }));
    actions.appendChild(mkBtn('Deny', 'btn-deny', { approved: 'false', reason: 'denied in web ui' }));
    card.appendChild(actions);

    if (window.htmx) window.htmx.process(card);
    return card;
  }

  function buildAssistantRow(msg) {
    const row = createTextEl('div', 'msg-row msg-row-assistant');

    if (msg.reasoning) {
      const details = createTextEl('details', 'thought-block');
      if (msg._thoughtOpen) details.open = true;
      details.addEventListener('toggle', () => { msg._thoughtOpen = details.open; });
      details.appendChild(createTextEl('summary', '', 'Thought process'));
      details.appendChild(createTextEl('div', 'thought-body', msg.reasoning));
      row.appendChild(details);
    }

    if (msg.tools && msg.tools.length) {
      for (const tool of msg.tools) {
        const details = createTextEl('details', 'tool-block');
        if (tool._open) details.open = true;
        details.addEventListener('toggle', () => { tool._open = details.open; });
        const label = tool.output !== undefined ? `Tool · ${tool.name} ✓` : `Tool · ${tool.name} …`;
        details.appendChild(createTextEl('summary', '', label));
        if (tool.arguments) {
          details.appendChild(createTextEl('pre', 'tool-code', tool.arguments));
        }
        if (tool.output !== undefined) {
          details.appendChild(createTextEl('pre', 'tool-code', tool.output));
        }
        row.appendChild(details);
      }
    }

    if (msg.approvals && msg.approvals.length) {
      for (const ap of msg.approvals) {
        row.appendChild(buildApprovalCard(ap));
      }
    }

    if (msg.error) {
      row.appendChild(createTextEl('div', 'msg-bubble is-error', msg.error));
    } else if (msg.text) {
      row.appendChild(createTextEl('div', 'msg-bubble', msg.text));
    } else if (msg.streaming) {
      const bubble = createTextEl('div', 'msg-bubble');
      const dots = createTextEl('span', 'typing-pulse');
      dots.innerHTML = '<span></span><span></span><span></span>';
      bubble.appendChild(dots);
      row.appendChild(bubble);
    }

    const botBadge = createTextEl('div', 'msg-bot-avatar');
    const av = createTextEl('span', 'avatar-slot avatar-sm');
    av.innerHTML = avatarSVG(state.activeVariant);
    botBadge.appendChild(av);
    row.appendChild(botBadge);

    return row;
  }

  function renderThread() {
    els.chatThread.innerHTML = '';
    if (!state.activeId) {
      els.chatThread.appendChild(els.chatEmpty);
      els.chatEmpty.classList.remove('hidden');
      return;
    }

    const thread = state.thread;
    const stamp = createTextEl('div', 'thread-timestamp', thread.createdAt || formatDateStamp());
    els.chatThread.appendChild(stamp);

    for (const msg of thread.messages) {
      if (msg.role === 'user') {
        const row = createTextEl('div', 'msg-row msg-row-user');
        row.appendChild(createTextEl('div', 'msg-bubble', msg.text));
        els.chatThread.appendChild(row);
      } else if (msg.role === 'notification') {
        const row = createTextEl('div', 'msg-row msg-row-assistant');
        const details = createTextEl('details', 'tool-block');
        details.appendChild(createTextEl('summary', '', 'Notification'));
        details.appendChild(createTextEl('pre', 'tool-code', msg.text));
        row.appendChild(details);
        els.chatThread.appendChild(row);
      } else {
        els.chatThread.appendChild(buildAssistantRow(msg));
      }
    }

    els.chatThread.scrollTop = els.chatThread.scrollHeight;
  }

  function setStreaming(active, statusText) {
    els.iconSend.classList.toggle('hidden', active);
    els.iconStop.classList.toggle('hidden', !active);
    els.sendBtn.title = active ? 'Stop generation' : 'Send message';
    els.sendBtn.setAttribute('aria-label', active ? 'Stop generation' : 'Send message');
    const pill = document.getElementById('screen-status-pill');
    if (pill) {
      pill.textContent = statusText || (active ? 'Running' : 'Idle');
      pill.classList.toggle('is-running', active || statusText === 'Running');
    }
  }

  async function streamRun({ url, body, userPrompt }) {
    if (!state.activeId) {
      openCreateDialog();
      return;
    }
    if (state.runningAbort) return;

    const agentId = state.activeId;
    if (state.thread.agentId !== agentId) {
      state.thread = { agentId, createdAt: formatDateStamp(), messages: [] };
    }
    const thread = state.thread;

    if (userPrompt) {
      thread.messages.push({ role: 'user', text: userPrompt });
    }
    const assistantMsg = {
      role: 'assistant',
      text: '',
      reasoning: '',
      tools: [],
      approvals: [],
      streaming: true,
    };
    thread.messages.push(assistantMsg);
    renderThread();

    const abort = new AbortController();
    state.runningAbort = abort;
    state.runningAgentId = agentId;
    setStreaming(true, 'Starting…');

    let hadError = false;
    const consumeBlock = (rawEvent) => {
      for (const line of rawEvent.split('\n')) {
        if (!line.startsWith('data:')) continue;
        const payload = line.slice(5).trim();
        if (!payload) continue;
        let ev;
        try {
          ev = JSON.parse(payload);
        } catch {
          continue;
        }
        if (ev.type === 'error') hadError = true;
        applySSEEvent(agentId, assistantMsg, ev);
      }
    };

    try {
      const fetchOpts = { method: 'POST', signal: abort.signal };
      if (body !== undefined) {
        fetchOpts.headers = { 'Content-Type': 'application/json' };
        fetchOpts.body = JSON.stringify(body);
      }
      const resp = await fetch(url, fetchOpts);

      if (!resp.ok) {
        hadError = true;
        let errText = `HTTP ${resp.status}`;
        try {
          const j = await resp.json();
          if (j && j.error) errText = j.error;
        } catch {}
        assistantMsg.streaming = false;
        assistantMsg.error = errText;
        if (state.activeId === agentId) renderThread();
        return;
      }

      const reader = resp.body.getReader();
      const decoder = new TextDecoder();
      let buf = '';

      while (true) {
        const { done, value } = await reader.read();
        buf += done ? decoder.decode() : decoder.decode(value, { stream: true });
        buf = buf.replace(/\r\n/g, '\n');

        let idx;
        while ((idx = buf.indexOf('\n\n')) !== -1) {
          consumeBlock(buf.slice(0, idx));
          buf = buf.slice(idx + 2);
        }
        if (done) {
          if (buf.trim()) consumeBlock(buf);
          break;
        }
      }
    } catch (err) {
      hadError = true;
      if (err && err.name === 'AbortError') {
        if (!assistantMsg.text) assistantMsg.text = '(Stopped)';
      } else {
        assistantMsg.error = String(err && err.message ? err.message : err);
      }
    } finally {
      assistantMsg.streaming = false;
      state.runningAbort = null;
      state.runningAgentId = '';
      if (state.activeId === agentId) {
        setStreaming(false, 'Idle');
        renderThread();
        if (!hadError) loadThread(agentId);
        refreshInspector();
      }
      if (window.htmx) window.htmx.trigger(document.body, 'agents-changed');
    }
  }

  function sendPrompt(text) {
    const prompt = text.trim();
    if (!prompt) return;
    if (!state.activeId) {
      openCreateDialog();
      return;
    }
    streamRun({
      url: `/api/agents/${encodeURIComponent(state.activeId)}/runs`,
      body: { input: prompt },
      userPrompt: prompt,
    });
  }

  function applySSEEvent(agentId, msg, ev) {
    const isActive = state.activeId === agentId;
    switch (ev.type) {
      case 'turn':
        if ((ev.turn || 1) > 1) {
          if (msg._turnHadTool) {
            msg.text = '';
            msg._turnHadTool = false;
          }
          if (msg.reasoning) msg._needReasoningSep = true;
        }
        if (isActive) setStreaming(true, `Turn ${ev.turn || 1}`);
        break;
      case 'reasoning':
        if (msg._needReasoningSep && ev.delta) {
          msg.reasoning += '\n';
          msg._needReasoningSep = false;
        }
        msg.reasoning += ev.delta || '';
        break;
      case 'text':
        msg.text += ev.delta || '';
        break;
      case 'tool_call':
        msg._turnHadTool = true;
        msg.tools.push({
          callID: ev.callID || '',
          name: ev.name || 'tool',
          arguments: ev.arguments || '',
        });
        if (isActive) setStreaming(true, `Running ${ev.name || 'tool'}`);
        break;
      case 'approval_required':
        msg.approvals.push({
          callID: ev.callID || '',
          name: ev.name || 'tool',
          arguments: ev.arguments || '',
          permission: ev.permission || '',
          settled: false,
        });
        if (isActive) {
          setStreaming(true, 'Awaiting approval');
          refreshInspector();
        }
        break;
      case 'approval_resolved': {
        const target = msg.approvals.find((a) => a.callID === ev.callID);
        if (target) {
          target.settled = true;
          target.approved = Boolean(ev.approved);
          target.remember = Boolean(ev.remember);
        }
        if (isActive) {
          setStreaming(true, 'Running');
          refreshInspector();
        }
        break;
      }
      case 'tool_result': {
        const target = msg.tools.find((t) => ev.callID && t.callID === ev.callID) || msg.tools[msg.tools.length - 1];
        if (target) {
          target.output = ev.output || '';
        } else {
          msg.tools.push({ callID: ev.callID || '', name: ev.name || 'tool', output: ev.output || '' });
        }
        break;
      }
      case 'done':
        if (ev.output && !msg.text) msg.text = ev.output;
        msg.streaming = false;
        break;
      case 'error':
        msg.error = ev.output || ev.delta || 'Run failed';
        msg.streaming = false;
        break;
      default:
        break;
    }

    if (isActive) renderThread();
  }

  function applyAdapterHints(adapterID, updateModelValue) {
    const found = state.adapters.find((a) => a.id === adapterID);
    els.modelSuggestions.innerHTML = '';
    if (!found) return;
    if (found.baseURL) els.formBaseURL.placeholder = found.baseURL;
    const models = found.models || [];
    for (const m of models) {
      const opt = document.createElement('option');
      opt.value = m;
      els.modelSuggestions.appendChild(opt);
    }
    if (models.length) {
      els.formModel.placeholder = models[0];
      if (updateModelValue) els.formModel.value = models[0];
    } else {
      els.formModel.placeholder = adapterID === 'openai' ? 'gpt-4o-mini' : 'model-name';
      if (updateModelValue && state.adapters.some((a) => (a.models || []).includes(els.formModel.value))) {
        els.formModel.value = '';
      }
    }
  }

  async function loadAdapterCatalog() {
    try {
      const resp = await fetch(`/api/capabilities?tenantID=${encodeURIComponent(currentTenant())}`);
      if (!resp.ok) return;
      const caps = await resp.json();
      const adapters = caps.adapters || [];
      if (!adapters.length) return;
      state.adapters = adapters;

      const prev = els.formAdapter.value;
      els.formAdapter.innerHTML = '';
      for (const a of adapters) {
        const opt = document.createElement('option');
        opt.value = a.id;
        opt.textContent = a.id;
        els.formAdapter.appendChild(opt);
      }
      if (adapters.some((a) => a.id === prev)) {
        els.formAdapter.value = prev;
      }
      applyAdapterHints(els.formAdapter.value, !els.formModel.value);
    } catch {
      // Keep static fallback options if capabilities query fails.
    }
  }

  function openCreateDialog() {
    els.createError.classList.add('hidden');
    els.createError.textContent = '';
    els.formTenant.value = currentTenant();
    els.createDialog.showModal();
    loadAdapterCatalog();
  }

  // Event wiring
  document.addEventListener('click', (e) => {
    const closeTarget = e.target.closest('[data-close-dialog]');
    if (closeTarget) {
      const dlg = document.getElementById(closeTarget.getAttribute('data-close-dialog'));
      if (dlg) dlg.close();
      return;
    }

    const routineBtn = e.target.closest('[data-open-routine]');
    if (routineBtn) {
      if (!state.activeId) {
        openCreateDialog();
        return;
      }
      els.routineError.classList.add('hidden');
      els.routineError.textContent = '';
      els.routineForm.reset();
      els.routineDialog.showModal();
      return;
    }

    const runRoutineBtn = e.target.closest('[data-run-routine]');
    if (runRoutineBtn && state.activeId) {
      const routineId = runRoutineBtn.getAttribute('data-run-routine');
      const prompt = runRoutineBtn.getAttribute('data-routine-prompt') || runRoutineBtn.getAttribute('data-routine-title') || '';
      streamRun({
        url: `/api/agents/${encodeURIComponent(state.activeId)}/routines/${encodeURIComponent(routineId)}/run`,
        userPrompt: prompt,
      });
      return;
    }

    const agentBtn = e.target.closest('.agent-item');
    if (agentBtn && els.agentList.contains(agentBtn)) {
      selectAgent(agentBtn.dataset.agentId);
    }
  });

  ['btn-new-agent', 'btn-empty-create', 'btn-composer-plus'].forEach((id) => {
    const btn = document.getElementById(id);
    if (btn) btn.addEventListener('click', openCreateDialog);
  });

  els.formAdapter.addEventListener('change', () => {
    applyAdapterHints(els.formAdapter.value, true);
  });

  document.getElementById('btn-plugins').addEventListener('click', () => {
    els.pluginsDialog.showModal();
    if (window.htmx) {
      window.htmx.ajax('GET', `/ui/capabilities?tenantID=${encodeURIComponent(currentTenant())}`, {
        target: '#plugins-list',
        swap: 'innerHTML',
      });
    }
  });

  document.getElementById('btn-tenant').addEventListener('click', () => {
    const next = window.prompt('Default tenant ID for new bots:', currentTenant());
    if (next && next.trim()) {
      els.tenantLabel.textContent = next.trim();
      els.formTenant.value = next.trim();
    }
  });

  els.collapseBtn.addEventListener('click', () => {
    els.shell.classList.add('inspector-collapsed');
    els.expandBtn.classList.remove('hidden');
  });

  els.expandBtn.addEventListener('click', () => {
    els.shell.classList.remove('inspector-collapsed');
    els.expandBtn.classList.add('hidden');
  });

  els.settingsBtn.addEventListener('click', () => {
    state.settingsOpen = !state.settingsOpen;
    const panel = document.getElementById('inspector-settings');
    if (panel) panel.classList.toggle('hidden', !state.settingsOpen);
  });

  els.deleteBtn.addEventListener('click', () => {
    if (!state.activeId || !window.htmx) return;
    if (!window.confirm(`Delete bot "${state.activeName}"?`)) return;
    const targetId = state.activeId;
    window.htmx.ajax('DELETE', `/ui/agents/${encodeURIComponent(targetId)}`, { swap: 'none' });
  });

  els.composerInput.addEventListener('input', () => {
    els.composerInput.style.height = 'auto';
    els.composerInput.style.height = `${Math.min(els.composerInput.scrollHeight, 140)}px`;
  });

  els.composerInput.addEventListener('keydown', (e) => {
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault();
      els.composerForm.requestSubmit();
    }
  });

  els.composerForm.addEventListener('submit', (e) => {
    e.preventDefault();
    if (state.runningAbort && state.runningAgentId === state.activeId) {
      state.runningAbort.abort();
      return;
    }
    const text = els.composerInput.value;
    if (!text.trim()) return;
    if (!state.activeId) {
      openCreateDialog();
      return;
    }
    els.composerInput.value = '';
    els.composerInput.style.height = 'auto';
    sendPrompt(text);
  });

  els.routineForm.addEventListener('submit', async (e) => {
    e.preventDefault();
    if (!state.activeId) return;
    els.routineError.classList.add('hidden');
    els.routineError.textContent = '';

    const fd = new FormData(els.routineForm);
    const body = new URLSearchParams();
    for (const [k, v] of fd.entries()) body.set(k, String(v));

    try {
      const resp = await fetch(`/ui/agents/${encodeURIComponent(state.activeId)}/routines`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
        body,
      });
      const html = await resp.text();
      if (!resp.ok) {
        els.routineError.textContent = html || `Failed (${resp.status})`;
        els.routineError.classList.remove('hidden');
        return;
      }
      const box = document.getElementById('routines-container');
      if (box) {
        box.outerHTML = html;
        const nextBox = document.getElementById('routines-container');
        if (nextBox && window.htmx) window.htmx.process(nextBox);
      }
      els.routineDialog.close();
    } catch (err) {
      els.routineError.textContent = String(err && err.message ? err.message : err);
      els.routineError.classList.remove('hidden');
    }
  });

  // htmx lifecycle hooks
  document.body.addEventListener('htmx:afterSwap', (e) => {
    if (e.detail.target === els.agentList) {
      renderAvatars(els.agentList);
      if (!state.activeId) {
        const first = els.agentList.querySelector('.agent-item');
        if (first) selectAgent(first.dataset.agentId);
      } else {
        const current = els.agentList.querySelector(`[data-agent-id="${CSS.escape(state.activeId)}"]`);
        if (current) {
          current.classList.add('is-active');
        } else {
          selectAgent('');
        }
      }
    }
  });

  document.body.addEventListener('htmx:responseError', (e) => {
    if (e.detail.elt === els.createForm) {
      els.createError.textContent = e.detail.xhr.responseText || `Failed (${e.detail.xhr.status})`;
      els.createError.classList.remove('hidden');
    }
  });

  document.body.addEventListener('agent-created', (e) => {
    els.createDialog.close();
    els.createForm.reset();
    els.formTenant.value = currentTenant();
    applyAdapterHints(els.formAdapter.value, true);
    const d = e.detail || {};
    if (d.id) {
      selectAgent(d.id, { name: d.name, meta: d.meta, workspace: d.workspace, variant: d.variant });
      if (els.composerInput.value.trim()) els.composerInput.focus();
    }
  });

  document.body.addEventListener('agent-deleted', (e) => {
    const d = e.detail || {};
    if (d.id && d.id === state.activeId) {
      selectAgent('');
      els.inspectorBody.innerHTML = `<div class="inspector-top"><div class="screen-card"><div class="screen-monitor-icon">🖥</div></div><div class="screen-caption">New Bot's screen</div></div><div class="inspector-bottom"><div id="routines-container" class="routines-empty"><p class="routines-desc">Routines are recurring tasks this Bot runs on a schedule.</p><button type="button" class="pill-btn" data-open-routine>Create Routine</button></div></div>`;
    }
    if (window.htmx) window.htmx.trigger(document.body, 'agents-changed');
  });
})();
