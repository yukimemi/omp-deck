// Run with: node --test tests/direct_activity.cjs
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const page = fs.readFileSync('src/direct.html', 'utf8');
const script = page.slice(page.indexOf('(() => {'), page.indexOf("  document.addEventListener('visibilitychange'"));

class Node {
  constructor(tag) {
    this.tag = tag;
    this.children = [];
    this.dataset = {};
    this.parentElement = null;
    this.className = '';
    this.textContent = '';
    this.open = false;
    this.classList = {
      contains: name => this.className.split(' ').includes(name),
      toggle: (name, enabled) => {
        const names = new Set(this.className.split(' '));
        if (enabled) names.add(name); else names.delete(name);
        this.className = [...names].filter(Boolean).join(' ');
      },
    };
  }
  get childElementCount() { return this.children.length; }
  append(...nodes) {
    for (const node of nodes) {
      node.remove();
      this.children.push(node);
      node.parentElement = this;
    }
  }
  remove() {
    if (this.parentElement) {
      const siblings = this.parentElement.children;
      siblings.splice(siblings.indexOf(this), 1);
      this.parentElement = null;
    }
  }
  replaceChildren(...nodes) {
    for (const node of [...this.children]) node.remove();
    this.append(...nodes);
  }
  querySelectorAll() { return []; }
  scrollIntoView() { this.scrolledIntoView = true; }
}

function chat(search = '') {
  const nodes = new Map();
  const get = id => {
    if (!nodes.has(id)) nodes.set(id, new Node('div'));
    return nodes.get(id);
  };
  get('draft').value = '';
  const responses = [], paths = [];
  const ui = vm.runInNewContext(script + `
    return { frameEvent, replaceHistory, applyState, poll, notice, clearNotice, post };
  })()`, {
    document: { hidden: false, getElementById: get, createElement: tag => new Node(tag) },
    location: { pathname: '/direct/test', search },
    URLSearchParams,
    setTimeout: () => 1,
    clearTimeout: () => {},
    AbortController,
    dismissDialog: () => {},
    showNextDialog: () => {},
    fetch: async path => {
      paths.push(path);
      const next = responses.shift();
      if (next instanceof Error) throw next;
      assert.ok(next, 'unexpected poll');
      if (next.status) return { ok: false, status: next.status, text: async () => 'refused' };
      return { ok: true, json: async () => next };
    },
  });
  const poll = async data => { responses.push(data); await ui.poll(); };
  const frame = (type, id, fields = {}) => ui.frameEvent({ type, toolCallId: id, toolName: 'bash', ...fields });
  const headings = id => get(id).children.map(node => node.children[0]?.textContent ?? node.textContent);
  return { ...ui, get, frame, headings, poll, responses, paths };
}

test('a linked page names its conversation in every request and ends once another one opens', async () => {
  const ui = chat('?sessionId=chat%2F1');
  await ui.poll({ alive: true, ready: false, cursor: 7, frames: [] });
  ui.responses.push({});
  await ui.post({ type: 'abort' });
  await ui.poll({ status: 409 });
  assert.deepEqual(ui.headings('activity'), []);
  await ui.poll({ status: 404 });
  assert.deepEqual(ui.paths, [
    '/api/direct/test/events?after=0&sessionId=chat%2F1',
    '/api/direct/test/command?sessionId=chat%2F1',
    '/api/direct/test/events?after=7&sessionId=chat%2F1',
    '/api/direct/test/events?after=7&sessionId=chat%2F1',
  ]);
  assert.match(ui.get('draft-status').textContent, /no longer open/);
  assert.equal(ui.get('send').disabled, true);
});

test('a linked page refuses to switch conversations and reports its own close as an end', async () => {
  const nodes = new Map(), handlers = {}, sent = [];
  let timers = [], closed = false;
  const get = id => {
    if (!nodes.has(id)) {
      nodes.set(id, Object.assign(new Node('div'), {
        value: '',
        addEventListener: (type, fn) => { handlers[id + ':' + type] = fn; },
        close() {},
      }));
    }
    return nodes.get(id);
  };
  vm.runInNewContext(page.slice(page.indexOf('(() => {'), page.lastIndexOf('</script>')), {
    document: {
      hidden: false,
      getElementById: get,
      createElement: tag => Object.assign(new Node(tag), { addEventListener() {} }),
      addEventListener() {},
    },
    window: { addEventListener() {} },
    location: { pathname: '/direct/test', search: '?sessionId=chat-1' },
    URLSearchParams,
    AbortController,
    confirm: message => message.startsWith('Close'),
    setTimeout: (fn, delay) => { if (delay <= 1500) timers.push(fn); return 1; },
    clearTimeout: () => {},
    fetch: async (path, { method = 'GET', body } = {}) => {
      if (method !== 'GET') sent.push(body ? JSON.parse(body).type : method + ' ' + path);
      if (method === 'DELETE') closed = true;
      else if (closed) return { ok: false, status: 404, text: async () => 'gone' };
      return { ok: true, json: async () => ({ alive: true, ready: true, cursor: 1, frames: [] }) };
    },
  });
  const settle = () => new Promise(resolve => setImmediate(resolve));
  const poll = async () => { const next = timers.at(-1); timers = []; next(); await settle(); };
  await settle();
  await poll();
  sent.length = 0;
  for (const text of ['/new', '/clear', '/resume other']) {
    get('draft').value = text;
    get('draft-status').textContent = '';
    handlers['draft:input']();
    assert.equal(get('send').disabled, false);
    await handlers['composer:submit']({ preventDefault() {} });
    assert.match(get('draft-status').textContent, /linked to one conversation/);
    assert.equal(get('draft').value, text);
  }
  assert.deepEqual(sent, []);
  get('draft-status').textContent = '';
  await handlers['close:click']();
  await poll();
  assert.deepEqual(sent, ['DELETE /api/direct/test?sessionId=chat-1']);
  assert.equal(get('status').textContent, 'Session ended');
  assert.equal(get('draft-status').textContent, '');
});

test('a page without a linked conversation sends no session ID', async () => {
  const ui = chat();
  await ui.poll({ alive: true, ready: false, cursor: 0, frames: [] });
  ui.responses.push({});
  await ui.post({ type: 'abort' });
  assert.deepEqual(ui.paths, ['/api/direct/test/events?after=0', '/api/direct/test/command']);
});

test('successful and failed tools are archived and a late update cannot resurrect either', () => {
  const ui = chat();
  ui.frame('tool_execution_start', 'a');
  ui.frame('tool_execution_start', 'b');
  assert.equal(ui.get('activity-summary').textContent, 'Activity · 2 running');
  ui.get('activity').children[1].open = true;
  ui.frame('tool_execution_end', 'a');
  ui.frame('tool_execution_end', 'b', { isError: true });
  ui.frame('tool_stream_update', 'b', { delta: 'late output' });
  assert.deepEqual(ui.headings('activity'), []);
  assert.deepEqual(ui.headings('completed-list'), ['bash · done', 'bash · failed']);
  assert.equal(ui.get('completed-list').children[1].open, false);
  assert.equal(ui.get('activity-panel').open, false);
  assert.equal(ui.get('activity-summary').textContent, 'Activity · 2 recent');
});

test('history and live tool results reconcile only the matching call', () => {
  const ui = chat();
  for (const id of ['a', 'b', 'c']) ui.frame('tool_execution_start', id);
  ui.replaceHistory([{ role: 'toolResult', toolCallId: 'b', toolName: 'eval', isError: true, content: 'failed' }]);
  ui.frameEvent({ type: 'message_end', message: { role: 'toolResult', toolCallId: 'a', content: 'done' } });
  assert.deepEqual(ui.headings('activity'), ['bash · running']);
  assert.deepEqual(ui.headings('completed-list'), ['eval · failed', 'bash · done']);
  ui.applyState({ isStreaming: false, isSettled: false, hasPendingAsyncWork: true });
  assert.equal(ui.get('activity-summary').textContent, 'Activity · 1 running · 2 recent');
  ui.frameEvent({ type: 'agent_end', isTerminal: false, yielded: true, awaitingAsyncWork: true });
  assert.deepEqual(ui.headings('activity'), ['bash · running']);
  ui.frameEvent({ type: 'session_settled' });
  ui.frame('tool_execution_update', 'c');
  assert.deepEqual(ui.headings('activity'), []);
  assert.equal(ui.headings('completed-list').at(-1), 'bash · result unavailable');
  ui.frame('tool_execution_end', 'c');
  assert.equal(ui.headings('completed-list').at(-1), 'bash · done');
});

test('disconnect and replay gap retire stale running cards without fabricating completion', async () => {
  const ui = chat();
  await ui.poll({ alive: true, ready: false, cursor: 1, frames: [{ type: 'tool_execution_start', toolCallId: 'stale', toolName: 'bash' }] });
  await ui.poll(new Error('offline'));
  assert.deepEqual(ui.headings('completed-list'), ['bash · unconfirmed']);
  assert.deepEqual(ui.headings('activity'), []);
  await ui.poll({ alive: true, ready: false, cursor: 2, frames: [{ type: 'tool_execution_update', toolCallId: 'stale', toolName: 'bash' }] });
  assert.deepEqual(ui.headings('activity'), ['bash · running']);
  await ui.poll({ alive: true, ready: false, cursor: 3, reset: true, frames: [{ type: 'tool_execution_start', toolCallId: 'fresh', toolName: 'read' }] });
  assert.deepEqual(ui.headings('completed-list'), ['bash · unconfirmed']);
  assert.deepEqual(ui.headings('activity'), ['Replay gap — restoring current history.', 'read · running']);
  ui.applyState({ isStreaming: false, isSettled: true });
  assert.equal(ui.get('activity-summary').textContent, 'Activity · 2 recent · 1 notice');
});

test('repeated recovery errors occupy one notice per operation and clear on recovery', () => {
  const ui = chat();
  for (let i = 0; i < 80; i++) {
    ui.notice('State unavailable ' + i, true, 'state');
    ui.notice('History unavailable ' + i, true, 'history');
  }
  assert.deepEqual(ui.headings('activity'), ['State unavailable 79', 'History unavailable 79']);
  assert.equal(ui.get('activity-summary').textContent, 'Activity · 2 notices (2 errors)');
  ui.applyState({ isSettled: true });
  ui.clearNotice('history');
  assert.equal(ui.get('activity-panel').hidden, true);
});

test('live command output reveals the newest notice but replay stays collapsed', () => {
  const ui = chat();
  ui.frameEvent({ type: 'command_output', text: 'Old command result' }, true);
  assert.equal(ui.get('activity-panel').open, false);
  for (let i = 0; i < 61; i++) ui.frame('tool_execution_start', `tool-${i}`);
  ui.frameEvent({ type: 'command_output', text: 'Command result' });
  assert.equal(ui.get('activity-panel').open, true);
  assert.deepEqual(ui.headings('activity').filter(text => !text.endsWith(' · running')), ['Old command result', 'Command result']);
  assert.equal(ui.get('activity').children.at(-1).scrolledIntoView, true);
});

test('running tools are not retired in the middle of compaction', () => {
  const ui = chat();
  ui.frame('tool_execution_start', 'a');
  ui.frameEvent({ type: 'auto_compaction_start' });
  ui.frameEvent({ type: 'agent_end', isTerminal: true });
  assert.deepEqual(ui.headings('completed-list'), []);
  ui.frameEvent({ type: 'auto_compaction_end' });
  assert.deepEqual(ui.headings('completed-list'), ['bash · result unavailable']);
});
