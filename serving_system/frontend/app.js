(() => {
  'use strict';
  const $ = (selector) => document.querySelector(selector);
  const keys = {
    chats: 'lakehouse-ai.chats.v1',
    endpoint: 'lakehouse-ai.endpoint.v1',
    model: 'lakehouse-ai.model.v1',
    mode: 'lakehouse-ai.mode.v1',
  };
  const read = (key, fallback) => { try { return JSON.parse(localStorage.getItem(key)) ?? fallback; } catch { return fallback; } };
  const write = (key, value) => { try { localStorage.setItem(key, JSON.stringify(value)); return true; } catch { showToast('Could not save to this browser. Check your storage settings.'); return false; } };
  let chats = read(keys.chats, []);
  if (!Array.isArray(chats)) chats = [];
  chats = chats.filter((chat) => chat && typeof chat.id === 'string' && Array.isArray(chat.messages));
  let endpoint = read(keys.endpoint, '');
  if (typeof endpoint !== 'string') endpoint = '';
  let selectedModel = read(keys.model, '');
  let selectedMode = read(keys.mode, '');
  let builtIn = null;
  let activeId = null;
  let sending = false;
  let toastTimer;
  const prompt = $('#prompt');
  const messages = $('#messages');
  const history = $('#historyList');
  const dialog = $('#settingsDialog');
  const modelPicker = $('#modelPicker');
  const geminiModels = $('#geminiModels');
  const modeBar = $('#modeBar');
  const modeTrigger = $('#modeTrigger');
  const modePicker = $('#modePicker');
  const modeOptions = $('#modeOptions');
  const numberFormat = new Intl.NumberFormat();
  const markdown = window.markdownit?.({ html: false, linkify: true });

  const MODE_LABELS = {
    auto: 'Full Lakehouse',
    data: 'Data (Gold & BI)',
    catalog: 'Catalog (OM)',
    ops: 'Ops & Logs',
    chat_only: 'Chat only',
  };
  const MODE_META = {
    auto: { icon: '#i-spark', tone: 'purple', sub: 'Data · Catalog · Ops', desc: 'Tất cả 8 nguồn chỉ đọc Lakehouse' },
    data: { icon: '#i-chart', tone: 'green', sub: 'Gold · BI · RAG', desc: '37 bảng gold, Superset & tìm SP RAG' },
    catalog: { icon: '#i-database', tone: 'blue', sub: 'OpenMetadata · Docs', desc: 'Schema, lineage & thuật ngữ RAG' },
    ops: { icon: '#i-flow', tone: 'peach', sub: 'Prom · ES · AF · Trino', desc: 'Metrics, log, DAG & ingest_log' },
    chat_only: { icon: '#i-chat', tone: 'slate', sub: 'Gemini only', desc: 'Chỉ Gemini, không gọi tool' },
  };

  if (markdown) {
    const validateLink = markdown.validateLink;
    markdown.validateLink = (target) => {
      try {
        const { protocol } = new URL(target, location.href);
        return ['https:', 'http:', 'mailto:'].includes(protocol) && validateLink(target);
      } catch {
        return false;
      }
    };
    markdown.renderer.rules.link_open = (tokens, index, options, _env, renderer) => {
      tokens[index].attrSet('target', '_blank');
      tokens[index].attrSet('rel', 'noopener noreferrer');
      return renderer.renderToken(tokens, index, options);
    };
    markdown.renderer.rules.image = (tokens, index, options, env, renderer) => {
      const token = tokens[index];
      const { escapeHtml } = markdown.utils;
      const label = renderer.renderInlineAsText(token.children, options, env) || 'Open image';
      const src = escapeHtml(token.attrGet('src'));
      return `<a href="${src}" target="_blank" rel="noopener noreferrer">${escapeHtml(label)}</a>`;
    };
    markdown.renderer.rules.table_open = () => '<div class="markdown-table"><table>\n';
    markdown.renderer.rules.table_close = () => '</table></div>\n';
  }

  function normalizeMarkdownTables(raw) {
    if (typeof raw !== 'string' || !raw.includes('|')) return raw;

    const splitCells = (line) => {
      let s = line.trim();
      if (s.startsWith('|')) s = s.slice(1);
      if (s.endsWith('|')) s = s.slice(0, -1);
      return s.split('|').map((c) => c.trim());
    };

    const isSepCell = (cell) => /^:?-{2,}:?$/.test(cell.trim());

    const parseSeparatorLine = (line) => {
      const expanded = line.replace(/(:?-{2,}:?)(?=\s+:?-{2,}:?)/g, '$1 |');
      const cells = splitCells(expanded);
      if (!cells.length || !cells.every((c) => c && isSepCell(c))) return null;
      return cells;
    };

    // Pass 1: expand flattened single-line tables ("| a | b | | :--- | :--- | | 1 | 2 |") outside code fences.
    const lines = raw.replace(/\r\n?/g, '\n').split('\n');
    const expandedLines = [];
    let fence = null;
    for (const line of lines) {
      const fenceMatch = line.match(/^\s*(```+|~~~+)/);
      if (fenceMatch) {
        const mark = fenceMatch[1][0];
        if (!fence) fence = mark;
        else if (fence === mark) fence = null;
        expandedLines.push(line);
        continue;
      }
      if (!fence && /\|\s*\|/.test(line) && /\|\s*:?-{2,}:?/.test(line)) {
        const firstPipe = line.indexOf('|');
        const prefix = line.slice(0, firstPipe).trim();
        const tablePart = line.slice(firstPipe);
        if (prefix) expandedLines.push(prefix, '');
        expandedLines.push(...tablePart.replace(/\|\s*\|/g, '|\n|').split('\n'));
      } else {
        expandedLines.push(line);
      }
    }

    // Pass 2: normalize separator pipe counts, body cell padding, and blank lines around tables.
    const out = [];
    fence = null;
    for (let i = 0; i < expandedLines.length; i++) {
      const line = expandedLines[i];
      const fenceMatch = line.match(/^\s*(```+|~~~+)/);
      if (fenceMatch) {
        const mark = fenceMatch[1][0];
        if (!fence) fence = mark;
        else if (fence === mark) fence = null;
        out.push(line);
        continue;
      }
      if (!fence && i + 1 < expandedLines.length && line.includes('|')) {
        const sepCells = parseSeparatorLine(expandedLines[i + 1]);
        if (sepCells) {
          const headerCells = splitCells(line);
          if (headerCells.length >= 2) {
            const colCount = headerCells.length;
            const normSep = Array.from({ length: colCount }, (_, k) => sepCells[k] || '---');
            if (out.length && out[out.length - 1].trim() !== '') out.push('');
            out.push(`| ${headerCells.join(' | ')} |`);
            out.push(`| ${normSep.join(' | ')} |`);
            i += 2;
            while (i < expandedLines.length) {
              const rowLine = expandedLines[i];
              if (!rowLine.trim() || !rowLine.includes('|') || /^\s*(```+|~~~+|#{1,6}\s|[-*]\s|\d+\.\s)/.test(rowLine)) {
                break;
              }
              const rowCells = splitCells(rowLine);
              while (rowCells.length < colCount) rowCells.push('');
              if (rowCells.length > colCount) {
                rowCells.splice(colCount - 1, rowCells.length - colCount + 1, rowCells.slice(colCount - 1).join(' | '));
              }
              out.push(`| ${rowCells.join(' | ')} |`);
              i += 1;
            }
            if (i < expandedLines.length && expandedLines[i].trim() !== '') out.push('');
            i -= 1;
            continue;
          }
        }
      }
      out.push(line);
    }
    return out.join('\n');
  }

  function renderReply(element, content) {
    if (markdown) element.innerHTML = markdown.render(normalizeMarkdownTables(content));
    else element.textContent = content;
  }

  function showToast(text) {
    const toast = $('#toast');
    toast.textContent = text;
    toast.classList.add('visible');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => toast.classList.remove('visible'), 4500);
  }

  function modelOptions() {
    if (Array.isArray(builtIn?.models)) return builtIn.models;
    return builtIn ? [{ id: builtIn.model, display_name: builtIn.display_name || 'BigHouse Gemini' }] : [];
  }

  function activeModel() {
    return modelOptions().find((model) => model.id === selectedModel)
      ?? modelOptions().find((model) => model.id === builtIn?.model);
  }

  function availableModes() {
    if (Array.isArray(builtIn?.modes) && builtIn.modes.length) return builtIn.modes;
    return [{ id: builtIn?.mode || 'chat_only', label: MODE_LABELS[builtIn?.mode] || 'Chat only', available: true }];
  }

  function activeMode() {
    const modes = availableModes();
    const usable = (m) => m.available && m.allowed !== false;
    const chosen = modes.find((m) => m.id === selectedMode && usable(m));
    if (chosen) return chosen.id;
    const fallback = modes.find((m) => m.id === builtIn?.mode && usable(m)) ?? modes.find(usable);
    return fallback?.id || 'chat_only';
  }

  function renderModePicker() {
    const show = !endpoint && builtIn && Array.isArray(builtIn.modes) && builtIn.modes.length > 1;
    modeBar.hidden = !show;
    if (!show) return;
    const current = activeMode();
    const activeObj = builtIn.modes.find((m) => m.id === current) || builtIn.modes[0];
    const activeMeta = MODE_META[current] || MODE_META.auto;

    const triggerIcon = $('#modeTriggerIcon');
    triggerIcon.className = `mode-trigger-icon ${activeMeta.tone}`;
    triggerIcon.querySelector('use').setAttribute('href', activeMeta.icon);
    $('#modeTriggerLabel').textContent = activeObj?.label || MODE_LABELS[current] || current;
    $('#modeTriggerSub').textContent = builtIn?.user ? `${activeMeta.sub} · ${builtIn.user}` : activeMeta.sub;

    const template = $('#modeOptionTemplate');
    const rows = builtIn.modes.map((m) => {
      const row = template.content.firstElementChild.cloneNode(true);
      const meta = MODE_META[m.id] || MODE_META.chat_only;
      const isActive = m.id === current;
      const allowed = m.allowed !== false;
      row.dataset.mode = m.id;
      row.disabled = !m.available || !allowed;
      row.setAttribute('aria-pressed', String(isActive));
      const iconBox = row.querySelector('.mode-icon');
      iconBox.className = `mode-icon ${meta.tone}`;
      iconBox.querySelector('use').setAttribute('href', meta.icon);
      row.querySelector('strong').textContent = m.label;
      row.querySelector('small').textContent = m.description || meta.desc || '';
      const status = row.querySelector('.mode-status');
      status.textContent = isActive ? 'Active' : !allowed ? 'No access' : m.available ? 'Available' : 'Off';
      status.classList.toggle('active', isActive);
      return row;
    });
    modeOptions.replaceChildren(...rows);
  }

  function renderModelPicker() {
    const modelInUse = !endpoint && builtIn?.configured ? activeModel() : null;
    $('#modelSummaryLabel').textContent = modelInUse?.display_name ?? (endpoint ? 'Custom endpoint' : 'Models');
    $('#modelSummaryIcon').hidden = !modelInUse;

    const template = $('#geminiModelTemplate');
    const rows = modelOptions().map((model) => {
      const row = template.content.firstElementChild.cloneNode(true);
      const active = model.id === modelInUse?.id;
      row.dataset.model = model.id;
      row.disabled = !builtIn.configured;
      row.setAttribute('aria-pressed', String(active));
      row.querySelector('strong').textContent = model.display_name;
      const status = row.querySelector('.model-status');
      status.textContent = active ? 'Active' : builtIn.configured ? 'Available' : 'Not connected';
      status.classList.toggle('active', active);
      return row;
    });
    geminiModels.replaceChildren(...rows);
  }

  function connectorSummary() {
    const c = builtIn?.connectors || {};
    const names = [];
    if (c.trino_gold) names.push('Trino gold');
    if (c.superset) names.push('Superset');
    if (c.pgvector) names.push('pgvector RAG');
    if (c.openmetadata) names.push('OpenMetadata');
    if (c.prometheus) names.push('Prometheus');
    if (c.elasticsearch) names.push('Elasticsearch');
    if (c.airflow) names.push('Airflow');
    if (c.trino_ops) names.push('Trino ops');
    return names;
  }

  function updateConnection() {
    renderModelPicker();
    renderModePicker();
    const btn = $('#connectionButton');
    const connected = Boolean(!endpoint && builtIn?.configured && connectorSummary().length);

    if (endpoint) {
      $('#connectionLabel').textContent = 'Custom endpoint';
      $('#composerNote').textContent = 'Messages go to your configured endpoint.';
    } else if (builtIn) {
      const mode = activeMode();
      const sources = connectorSummary();
      if (!builtIn.configured) {
        $('#connectionLabel').textContent = 'Gemini key missing';
        $('#composerNote').textContent = 'Set GEMINI_API_KEY in BigHouse/.env and restart the chat server.';
      } else if (mode === 'data') {
        $('#connectionLabel').textContent = 'Data (Gold & BI)';
        $('#composerNote').textContent = 'Read-only Data scope (Superset, 37 iceberg.gold tables & pgvector RAG).';
      } else if (mode === 'catalog') {
        $('#connectionLabel').textContent = 'Catalog (OM)';
        $('#composerNote').textContent = 'Read-only OpenMetadata scope (schemas, descriptions, lineage & glossary RAG).';
      } else if (mode === 'ops') {
        $('#connectionLabel').textContent = 'Ops & Logs';
        $('#composerNote').textContent = 'Read-only Ops scope (Prometheus, Elasticsearch, Airflow API v2, Trino ops).';
      } else if (mode === 'auto' && sources.length) {
        $('#connectionLabel').textContent = builtIn.user === 'analyst' ? 'Data & Catalog' : (sources.length >= 6 ? 'Full Lakehouse' : 'Catalog & Logs');
        $('#composerNote').textContent = `Connected read-only: ${sources.join(', ')}.`;
      } else {
        $('#connectionLabel').textContent = 'Chat only';
        $('#composerNote').textContent = 'Gemini can answer general questions. No tools active in this mode.';
      }
    } else {
      $('#connectionLabel').textContent = 'Backend not connected';
      $('#composerNote').textContent = 'Connect an AI backend in settings to start a conversation.';
    }
    btn.classList.toggle('configured', Boolean(endpoint || builtIn?.configured));
    btn.classList.toggle('connected', connected);
  }

  async function detectBackend() {
    try {
      const response = await fetch('/api/chat/status', { signal: AbortSignal.timeout(3000) });
      if (!response.ok) return;
      const status = await response.json();
      if (typeof status.configured === 'boolean') builtIn = status;
    } catch {
      // The standalone static preview can still use a custom endpoint.
    } finally {
      if (!sending) updateConnection();
    }
  }

  function resizePrompt() { prompt.style.height = 'auto'; prompt.style.height = `${Math.min(prompt.scrollHeight, 160)}px`; }
  function closeSidebar() { $('#sidebar').classList.remove('open'); $('#sidebarOverlay').classList.remove('open'); }
  function createId() { return globalThis.crypto?.randomUUID?.() || `${Date.now()}-${Math.random().toString(36).slice(2)}`; }
  function activeChat() { return chats.find((chat) => chat.id === activeId); }
  function saveChats() { write(keys.chats, chats); }

  function renderHistory() {
    history.replaceChildren();
    const query = $('#searchInput').value.trim().toLowerCase();
    const filtered = chats.filter((chat) => String(chat.title || '').toLowerCase().includes(query));
    if (!filtered.length) {
      const empty = document.createElement('p'); empty.className = 'history-empty';
      empty.textContent = query ? 'No conversations found.' : 'Your conversations will appear here.';
      history.append(empty); return;
    }
    for (const chat of filtered) {
      const item = document.createElement('div'); item.className = `history-item${chat.id === activeId ? ' active' : ''}`;
      const select = document.createElement('button'); select.className = 'history-select'; select.type = 'button'; select.textContent = chat.title || 'New conversation';
      select.addEventListener('click', () => { if (sending) return showToast('Wait for the current response to finish.'); activeId = chat.id; render(); closeSidebar(); });
      const remove = document.createElement('button'); remove.className = 'icon-button history-delete'; remove.type = 'button'; remove.setAttribute('aria-label', `Delete ${chat.title || 'conversation'}`);
      remove.innerHTML = '<svg><use href="#i-trash"></use></svg>';
      remove.addEventListener('click', () => { if (sending) return showToast('Wait for the current response to finish.'); if (!confirm('Delete this conversation from this browser?')) return; chats = chats.filter((entry) => entry.id !== chat.id); if (activeId === chat.id) activeId = null; saveChats(); render(); });
      item.append(select, remove); history.append(item);
    }
  }

  function replyMetrics(metrics) {
    const result = {};
    for (const key of ['output_tokens', 'ttft_ms']) {
      const value = metrics?.[key];
      if (Number.isSafeInteger(value) && value >= 0) result[key] = value;
    }
    return result;
  }

  function renderMetrics(tracker, metrics) {
    const { output_tokens: tokens, ttft_ms: ttft } = replyMetrics(metrics);
    const items = [];
    if (tokens !== undefined) items.push(`${numberFormat.format(tokens)} output ${tokens === 1 ? 'token' : 'tokens'}`);
    if (ttft !== undefined) items.push(`TTFT ${numberFormat.format(ttft)} ms`);
    tracker.textContent = items.join(' · ');
    tracker.hidden = items.length === 0;
  }

  function renderToolChips(container, toolsUsed) {
    if (!container) return;
    if (!Array.isArray(toolsUsed) || !toolsUsed.length) {
      container.replaceChildren();
      container.hidden = true;
      return;
    }
    container.replaceChildren(
      ...toolsUsed.map((name) => {
        const chip = document.createElement('span');
        chip.className = 'tool-chip';
        chip.textContent = String(name);
        return chip;
      })
    );
    container.hidden = false;
  }

  function appendMessage(role, content, metrics, toolsUsed) {
    const row = document.createElement('article'); row.className = `message ${role}`;
    const avatar = document.createElement('div'); avatar.className = 'message-avatar';
    const mark = document.createElement('img');
    mark.src = role === 'user' ? 'assets/user-avatar.svg' : 'assets/bighouse.png';
    mark.alt = '';
    mark.width = mark.height = role === 'user' ? 32 : 24;
    avatar.append(mark);
    const body = document.createElement('div'); body.className = 'message-content';
    const name = document.createElement('strong'); name.textContent = role === 'user' ? 'USER' : 'BigHouse';
    const text = document.createElement(role === 'user' ? 'p' : 'div');
    let tracker;
    let toolActivity;
    let toolChips;
    if (role === 'user') {
      text.textContent = content;
      body.append(name);
    } else {
      const heading = document.createElement('div'); heading.className = 'message-heading';
      tracker = document.createElement('span'); tracker.className = 'message-metrics';
      tracker.title = 'Output tokens reported by the provider. TTFT measures time from the server request to the first visible text.';
      renderMetrics(tracker, metrics);
      heading.append(name, tracker);
      toolActivity = document.createElement('div'); toolActivity.className = 'tool-activity'; toolActivity.hidden = true;
      toolChips = document.createElement('div'); toolChips.className = 'tool-chips';
      renderToolChips(toolChips, toolsUsed);
      body.append(heading, toolActivity);
      text.className = 'message-markdown';
      renderReply(text, content);
      body.append(text, toolChips);
      row.append(avatar, body);
      messages.append(row);
      return { text, tracker, toolActivity, toolChips };
    }
    body.append(text); row.append(avatar, body); messages.append(row);
    return { text, tracker };
  }

  async function readReply(response, onDelta, onToolEvent) {
    if (!response.ok) {
      const body = await response.json().catch(() => null);
      throw new Error(typeof body?.detail === 'string' ? body.detail : `The endpoint returned HTTP ${response.status}.`);
    }
    if (!response.headers.get('Content-Type')?.includes('application/x-ndjson')) {
      const body = await response.json();
      return { reply: body.reply, metrics: replyMetrics(body.metrics), toolsUsed: body.tools_used || [] };
    }
    let buffer = '';
    let reply = '';
    let metrics = {};
    let toolsUsed = [];
    for await (const chunk of response.body.pipeThrough(new TextDecoderStream())) {
      const lines = (buffer + chunk).split('\n');
      buffer = lines.pop();
      for (const line of lines) {
        if (!line.trim()) continue;
        const event = JSON.parse(line);
        if (event.error) throw new Error(event.error);
        if (event.tool_event && onToolEvent) onToolEvent(event.tool_event);
        if (event.metrics) metrics = { ...metrics, ...replyMetrics(event.metrics) };
        if (Array.isArray(event.tools_used)) toolsUsed = event.tools_used;
        if (event.done === true) return { reply, metrics, toolsUsed };
        if (typeof event.delta === 'string') {
          reply += event.delta;
          onDelta(reply, event.metrics ? metrics : undefined);
        }
      }
    }
    throw new Error('The reply was interrupted.');
  }

  function render() {
    const chat = activeChat();
    const hasMessages = Boolean(chat && chat.messages.length);
    $('#welcome').hidden = hasMessages; messages.hidden = !hasMessages;
    messages.replaceChildren();
    if (chat) chat.messages.forEach((message) => {
      if (message && (message.role === 'user' || message.role === 'assistant') && typeof message.content === 'string') {
        appendMessage(message.role, message.content, message.metrics, message.toolsUsed);
      }
    });
    renderHistory();
    $('#chatArea').scrollTop = $('#chatArea').scrollHeight;
  }

  function newChat() {
    if (sending) return showToast('Wait for the current response to finish.');
    activeId = null; prompt.value = ''; resizePrompt(); render(); closeSidebar(); prompt.focus();
  }

  function openSettings() { $('#endpoint').value = endpoint; if (!dialog.open) dialog.showModal(); }
  $('#newChat').addEventListener('click', newChat);
  $('#openSidebar').addEventListener('click', () => { $('#sidebar').classList.add('open'); $('#sidebarOverlay').classList.add('open'); });
  $('#closeSidebar').addEventListener('click', closeSidebar);
  $('#sidebarOverlay').addEventListener('click', closeSidebar);
  $('#toggleSearch').addEventListener('click', () => { const box = $('#searchBox'); box.hidden = !box.hidden; if (!box.hidden) $('#searchInput').focus(); else { $('#searchInput').value = ''; renderHistory(); } });
  $('#searchInput').addEventListener('input', renderHistory);
  $('#settingsButton').addEventListener('click', openSettings);
  $('#connectionButton').addEventListener('click', openSettings);
  modeOptions.addEventListener('click', (event) => {
    const row = event.target.closest('button[data-mode]');
    if (!row || row.disabled) return;
    if (sending) return showToast('Wait for the current response to finish.');
    selectedMode = row.dataset.mode;
    write(keys.mode, selectedMode);
    updateConnection();
    modePicker.hidePopover?.();
    modeTrigger.focus();
  });
  geminiModels.addEventListener('click', (event) => {
    const row = event.target.closest('button[data-model]');
    if (!row || row.disabled) return;
    if (sending) return showToast('Wait for the current response to finish.');
    selectedModel = row.dataset.model;
    write(keys.model, selectedModel);
    if (endpoint) {
      endpoint = '';
      write(keys.endpoint, endpoint);
    }
    updateConnection();
    modelPicker.hidePopover();
    $('#modelTrigger').focus();
  });
  $('#closeSettings').addEventListener('click', () => dialog.close());
  $('#cancelSettings').addEventListener('click', () => dialog.close());
  $('#settingsForm').addEventListener('submit', (event) => {
    event.preventDefault();
    const value = $('#endpoint').value.trim();
    if (value) {
      try { const parsed = new URL(value); if (!['http:', 'https:'].includes(parsed.protocol) || parsed.username || parsed.password) throw new Error(); }
      catch { return showToast('Enter a valid HTTP or HTTPS URL without credentials.'); }
    }
    endpoint = value;
    write(keys.endpoint, endpoint);
    if (!sending) updateConnection();
    dialog.close();
    showToast(value ? 'Custom endpoint saved.' : 'Custom endpoint cleared.');
  });
  document.querySelectorAll('.suggestion').forEach((button) => button.addEventListener('click', () => { prompt.value = button.dataset.prompt; resizePrompt(); prompt.focus(); }));
  prompt.addEventListener('input', resizePrompt);
  prompt.addEventListener('keydown', (event) => { if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) { event.preventDefault(); $('#chatForm').requestSubmit(); } });
  document.addEventListener('keydown', (event) => { if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k' && !dialog.open) { event.preventDefault(); newChat(); } });
  $('#chatForm').addEventListener('submit', async (event) => {
    event.preventDefault();
    const content = prompt.value.trim();
    if (!content || sending) return;
    const target = endpoint || (builtIn && '/api/chat');
    if (!target) { openSettings(); return showToast('Add a chat endpoint to send your message.'); }
    const existing = activeChat();
    const chat = existing || { id: createId(), title: content.slice(0, 48), messages: [] };
    const userMessage = { role: 'user', content };
    const requestMessages = [...chat.messages, userMessage].map((message) => ({
      role: message?.role,
      content: message?.content,
    }));
    if (!existing) { chats.unshift(chat); activeId = chat.id; }
    chat.messages.push(userMessage); prompt.value = ''; resizePrompt(); render();
    sending = true;
    $('#sendButton').disabled = true;
    prompt.readOnly = true;
    $('#composerNote').textContent = 'Waiting for a response…';
    const { text: responseText, tracker, toolActivity, toolChips } = appendMessage('assistant', 'Thinking…');
    const chatArea = $('#chatArea');
    chatArea.scrollTop = chatArea.scrollHeight;
    let animationFrame;
    let pendingReply = '';
    try {
      const response = await fetch(target, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Accept: endpoint ? 'application/json' : 'application/x-ndjson',
        },
        body: JSON.stringify(endpoint
          ? { messages: requestMessages }
          : { messages: requestMessages.slice(-41), model: activeModel()?.id, mode: activeMode() }),
        signal: AbortSignal.timeout(85000),
      });
      const { reply, metrics, toolsUsed } = await readReply(
        response,
        (partial, liveMetrics) => {
          if (liveMetrics) renderMetrics(tracker, liveMetrics);
          if (toolActivity) toolActivity.hidden = true;
          pendingReply = partial;
          if (animationFrame) return;
          animationFrame = requestAnimationFrame(() => {
            animationFrame = undefined;
            const atBottom = chatArea.scrollHeight - chatArea.scrollTop - chatArea.clientHeight < 48;
            renderReply(responseText, pendingReply);
            if (atBottom) chatArea.scrollTop = chatArea.scrollHeight;
          });
        },
        (toolEvent) => {
          if (!toolActivity) return;
          const label = toolEvent.label || toolEvent.name || 'tool';
          toolActivity.hidden = false;
          toolActivity.dataset.status = toolEvent.status || 'running';
          if (toolEvent.status === 'running') {
            toolActivity.textContent = `Đang tra cứu: ${label}…`;
            $('#composerNote').textContent = `Đang gọi ${label}…`;
          } else if (toolEvent.status === 'error') {
            toolActivity.textContent = `Lỗi khi gọi: ${label}`;
          } else {
            toolActivity.textContent = `Đã đọc: ${label}`;
          }
          chatArea.scrollTop = chatArea.scrollHeight;
        }
      );
      cancelAnimationFrame(animationFrame);
      if (toolActivity) toolActivity.hidden = true;
      if (typeof reply !== 'string' || !reply.trim()) throw new Error('The endpoint returned no text.');
      chat.messages.push({ role: 'assistant', content: reply.trim(), metrics, toolsUsed });
      const atBottom = chatArea.scrollHeight - chatArea.scrollTop - chatArea.clientHeight < 48;
      renderReply(responseText, reply.trim());
      renderMetrics(tracker, metrics);
      renderToolChips(toolChips, toolsUsed);
      if (atBottom) chatArea.scrollTop = chatArea.scrollHeight;
      saveChats();
    } catch (error) {
      chat.messages.pop();
      if (!existing) { chats = chats.filter((item) => item.id !== chat.id); activeId = null; }
      prompt.value = content; resizePrompt(); render();
      showToast(`${error.message || 'Could not reach the endpoint.'} Your draft was restored.`);
    } finally {
      cancelAnimationFrame(animationFrame);
      sending = false;
      $('#sendButton').disabled = false;
      prompt.readOnly = false;
      updateConnection();
    }
  });
  updateConnection(); render();
  detectBackend();
})();
