(() => {
  'use strict';
  const $ = (selector) => document.querySelector(selector);
  const keys = { chats: 'lakehouse-ai.chats.v1', endpoint: 'lakehouse-ai.endpoint.v1', model: 'lakehouse-ai.model.v1' };
  const read = (key, fallback) => { try { return JSON.parse(localStorage.getItem(key)) ?? fallback; } catch { return fallback; } };
  const write = (key, value) => { try { localStorage.setItem(key, JSON.stringify(value)); return true; } catch { showToast('Could not save to this browser. Check your storage settings.'); return false; } };
  let chats = read(keys.chats, []);
  if (!Array.isArray(chats)) chats = [];
  chats = chats.filter((chat) => chat && typeof chat.id === 'string' && Array.isArray(chat.messages));
  let endpoint = read(keys.endpoint, '');
  if (typeof endpoint !== 'string') endpoint = '';
  let selectedModel = read(keys.model, '');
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
  const numberFormat = new Intl.NumberFormat();
  const markdown = window.markdownit?.({ html: false, linkify: true });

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

  function renderReply(element, content) {
    if (markdown) element.innerHTML = markdown.render(content);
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

  function updateConnection() {
    renderModelPicker();

    if (endpoint) {
      $('#connectionLabel').textContent = 'Custom endpoint';
      $('#composerNote').textContent = 'Messages go to your configured endpoint.';
    } else if (builtIn) {
      $('#connectionLabel').textContent = builtIn.configured ? 'Chat only' : 'Gemini key missing';
      $('#composerNote').textContent = builtIn.configured
        ? 'Gemini can answer general questions. This chat has no connected data.'
        : 'Set GEMINI_API_KEY in BigHouse/.env and restart the chat server.';
    } else {
      $('#connectionLabel').textContent = 'Backend not connected';
      $('#composerNote').textContent = 'Connect an AI backend in settings to start a conversation.';
    }
    $('#connectionButton').classList.toggle('configured', Boolean(endpoint || builtIn?.configured));
  }
  async function detectBackend() {
    try {
      const response = await fetch('/api/chat/status', { signal: AbortSignal.timeout(3000) });
      if (!response.ok) return;
      const status = await response.json();
      if (status.mode === 'chat_only' && typeof status.configured === 'boolean') builtIn = status;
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

  function appendMessage(role, content, metrics) {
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
    if (role === 'user') {
      text.textContent = content;
      body.append(name);
    } else {
      const heading = document.createElement('div'); heading.className = 'message-heading';
      tracker = document.createElement('span'); tracker.className = 'message-metrics';
      tracker.title = 'Output tokens reported by the provider. TTFT measures time from the server request to the first visible text.';
      renderMetrics(tracker, metrics);
      heading.append(name, tracker);
      body.append(heading);
      text.className = 'message-markdown';
      renderReply(text, content);
    }
    body.append(text); row.append(avatar, body); messages.append(row);
    return { text, tracker };
  }
  async function readReply(response, onDelta) {
    if (!response.ok) {
      const body = await response.json().catch(() => null);
      throw new Error(typeof body?.detail === 'string' ? body.detail : `The endpoint returned HTTP ${response.status}.`);
    }
    if (!response.headers.get('Content-Type')?.includes('application/x-ndjson')) {
      const body = await response.json();
      return { reply: body.reply, metrics: replyMetrics(body.metrics) };
    }
    let buffer = '';
    let reply = '';
    let metrics = {};
    for await (const chunk of response.body.pipeThrough(new TextDecoderStream())) {
      const lines = (buffer + chunk).split('\n');
      buffer = lines.pop();
      for (const line of lines) {
        if (!line.trim()) continue;
        const event = JSON.parse(line);
        if (event.error) throw new Error(event.error);
        if (event.metrics) metrics = { ...metrics, ...replyMetrics(event.metrics) };
        if (event.done === true) return { reply, metrics };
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
    if (chat) chat.messages.forEach((message) => { if (message && (message.role === 'user' || message.role === 'assistant') && typeof message.content === 'string') appendMessage(message.role, message.content, message.metrics); });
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
    const { text: responseText, tracker } = appendMessage('assistant', 'Thinking…');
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
          : { messages: requestMessages.slice(-41), model: activeModel()?.id }),
        signal: AbortSignal.timeout(85000),
      });
      const { reply, metrics } = await readReply(response, (partial, liveMetrics) => {
        if (liveMetrics) renderMetrics(tracker, liveMetrics);
        pendingReply = partial;
        if (animationFrame) return;
        animationFrame = requestAnimationFrame(() => {
          animationFrame = undefined;
          const atBottom = chatArea.scrollHeight - chatArea.scrollTop - chatArea.clientHeight < 48;
          renderReply(responseText, pendingReply);
          if (atBottom) chatArea.scrollTop = chatArea.scrollHeight;
        });
      });
      cancelAnimationFrame(animationFrame);
      if (typeof reply !== 'string' || !reply.trim()) throw new Error('The endpoint returned no text.');
      chat.messages.push({ role: 'assistant', content: reply.trim(), metrics });
      const atBottom = chatArea.scrollHeight - chatArea.scrollTop - chatArea.clientHeight < 48;
      renderReply(responseText, reply.trim());
      renderMetrics(tracker, metrics);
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
