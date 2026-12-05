(() => {
  'use strict';
  const $ = (selector) => document.querySelector(selector);
  const keys = { chats: 'lakehouse-ai.chats.v1', endpoint: 'lakehouse-ai.endpoint.v1' };
  const read = (key, fallback) => { try { return JSON.parse(localStorage.getItem(key)) ?? fallback; } catch { return fallback; } };
  const write = (key, value) => { try { localStorage.setItem(key, JSON.stringify(value)); return true; } catch { showToast('Could not save to this browser. Check your storage settings.'); return false; } };
  let chats = read(keys.chats, []);
  if (!Array.isArray(chats)) chats = [];
  chats = chats.filter((chat) => chat && typeof chat.id === 'string' && Array.isArray(chat.messages));
  let endpoint = read(keys.endpoint, '');
  if (typeof endpoint !== 'string') endpoint = '';
  let activeId = null;
  let sending = false;
  let toastTimer;
  const prompt = $('#prompt');
  const messages = $('#messages');
  const history = $('#historyList');
  const dialog = $('#settingsDialog');

  function showToast(text) {
    const toast = $('#toast');
    toast.textContent = text;
    toast.classList.add('visible');
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => toast.classList.remove('visible'), 4500);
  }
  function updateConnection() {
    $('#connectionLabel').textContent = endpoint ? 'Endpoint configured' : 'Backend not connected';
    $('#connectionButton').classList.toggle('configured', Boolean(endpoint));
    $('#composerNote').textContent = endpoint ? 'AI responses can make mistakes. Check important results.' : 'Connect an AI backend in settings to start a conversation.';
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
  function appendMessage(role, content) {
    const row = document.createElement('article'); row.className = `message ${role}`;
    const avatar = document.createElement('div'); avatar.className = 'message-avatar'; avatar.textContent = role === 'user' ? 'YOU' : '✦';
    const body = document.createElement('div'); body.className = 'message-content';
    const name = document.createElement('strong'); name.textContent = role === 'user' ? 'You' : 'Lakehouse AI';
    const text = document.createElement('p'); text.textContent = content;
    body.append(name, text); row.append(avatar, body); messages.append(row);
  }
  function render() {
    const chat = activeChat();
    const hasMessages = Boolean(chat && chat.messages.length);
    $('#welcome').hidden = hasMessages; messages.hidden = !hasMessages;
    messages.replaceChildren();
    if (chat) chat.messages.forEach((message) => { if (message && (message.role === 'user' || message.role === 'assistant') && typeof message.content === 'string') appendMessage(message.role, message.content); });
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
  $('#closeSettings').addEventListener('click', () => dialog.close());
  $('#cancelSettings').addEventListener('click', () => dialog.close());
  $('#settingsForm').addEventListener('submit', (event) => {
    event.preventDefault();
    const value = $('#endpoint').value.trim();
    if (value) {
      try { const parsed = new URL(value); if (!['http:', 'https:'].includes(parsed.protocol) || parsed.username || parsed.password) throw new Error(); }
      catch { return showToast('Enter a valid HTTP or HTTPS URL without credentials.'); }
    }
    endpoint = value; write(keys.endpoint, endpoint); updateConnection(); dialog.close(); showToast(value ? 'Endpoint saved. Connection has not been tested.' : 'Endpoint removed.');
  });
  document.querySelectorAll('.suggestion').forEach((button) => button.addEventListener('click', () => { prompt.value = button.dataset.prompt; resizePrompt(); prompt.focus(); }));
  prompt.addEventListener('input', resizePrompt);
  prompt.addEventListener('keydown', (event) => { if (event.key === 'Enter' && !event.shiftKey && !event.isComposing) { event.preventDefault(); $('#chatForm').requestSubmit(); } });
  document.addEventListener('keydown', (event) => { if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'k' && !dialog.open) { event.preventDefault(); newChat(); } });
  $('#chatForm').addEventListener('submit', async (event) => {
    event.preventDefault();
    const content = prompt.value.trim();
    if (!content || sending) return;
    if (!endpoint) { openSettings(); return showToast('Add a chat endpoint to send your message.'); }
    const existing = activeChat();
    const chat = existing || { id: createId(), title: content.slice(0, 48), messages: [] };
    const userMessage = { role: 'user', content };
    const requestMessages = [...chat.messages, userMessage];
    if (!existing) { chats.unshift(chat); activeId = chat.id; }
    chat.messages.push(userMessage); prompt.value = ''; resizePrompt(); render();
    sending = true; $('#sendButton').disabled = true; $('#composerNote').textContent = 'Waiting for a response…';
    try {
      const response = await fetch(endpoint, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ messages: requestMessages }) });
      if (!response.ok) throw new Error(`The endpoint returned HTTP ${response.status}.`);
      const data = await response.json();
      if (typeof data.reply !== 'string' || !data.reply.trim()) throw new Error('The endpoint returned an invalid response.');
      chat.messages.push({ role: 'assistant', content: data.reply }); saveChats(); render();
    } catch (error) {
      chat.messages.pop();
      if (!existing) { chats = chats.filter((item) => item.id !== chat.id); activeId = null; }
      prompt.value = content; resizePrompt(); render();
      showToast(`${error.message || 'Could not reach the endpoint.'} Your draft was restored.`);
    } finally { sending = false; $('#sendButton').disabled = false; updateConnection(); }
  });
  updateConnection(); render();
})();
