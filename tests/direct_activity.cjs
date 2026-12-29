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

const settle = () => new Promise(resolve => setImmediate(resolve));

// The whole page script against a fake deck, for behavior that starts at the composer.
function linkedPage() {
  const nodes = new Map(), handlers = {}, requests = [], frames = [];
  let timers = [];
  const get = id => {
    if (!nodes.has(id)) {
      const node = new Node('div');
      Object.assign(node, {
        value: '',
        addEventListener: (type, fn) => { handlers[id + ':' + type] = fn; },
        close() { this.open = false; },
        showModal() { this.open = true; },
      });
      nodes.set(id, node);
    }
    return nodes.get(id);
  };
  const ui = { get, gone: false, requests, replaced: [], frames, commands: [] };
  const window = {
    addEventListener() {},
    history: { replaceState: (_, __, path) => ui.replaced.push(path) },
  };
  vm.runInNewContext(page.slice(page.indexOf('(() => {'), page.lastIndexOf('</script>')), {
    document: {
      hidden: false,
      getElementById: get,
      createElement: tag => Object.assign(new Node(tag), { addEventListener() {} }),
      addEventListener() {},
    },
    window,
    location: { pathname: '/direct/test', search: '?sessionId=chat-1' },
    URLSearchParams,
    AbortController,
    setTimeout: (fn, delay) => { timers.push({ fn, delay }); return timers.length; },
    clearTimeout: () => {},
    fetch: async (path, options = {}) => {
      const route = path.replace('/api/direct/test', '');
      requests.push((options.method || 'GET') + ' ' + route.replace(/after=\d+&?/, ''));
      if (options.method === 'POST') {
        const command = JSON.parse(options.body);
        ui.commands.push(command);
        const data = { get_state: { isSettled: true }, get_messages: { messages: [] } }[command.type];
        if (data) frames.push({ type: 'response', id: command.id, command: command.type, success: true, data });
        return { ok: true };
      }
      if (ui.gone && route.includes('sessionId=')) return { ok: false, status: 404, text: async () => 'gone' };
      return { ok: true, json: async () => ({ alive: true, ready: true, cursor: 1, frames: frames.splice(0) }) };
    },
  });
  ui.poll = async () => {
    const due = timers.filter(timer => timer.delay <= 1500);
    timers = timers.filter(timer => timer.delay > 1500);
    requests.length = 0;
    due.at(-1).fn();
    await settle();
  };
  ui.expire = async () => {
    for (const timer of timers) if (timer.delay === 120000) timer.fn();
    timers = timers.filter(timer => timer.delay !== 120000);
    await settle();
  };
  ui.send = async text => {
    get('draft').value = text;
    handlers['draft:input']();
    requests.length = 0;
    handlers['composer:submit']({ preventDefault() {} });
    await settle();
  };
  return ui;
}

async function startSwitch() {
  const ui = linkedPage();
  await settle();
  for (let i = 0; i < 4; i++) await ui.poll();
  await ui.send('/new');
  assert.deepEqual(ui.requests, ['POST /command?sessionId=chat-1']);
  const command = ui.commands.at(-1);
  assert.equal(command.type, 'new_session');
  const reply = data => ui.frames.push({ type: 'response', id: command.id, command: 'new_session', success: true, data });
  return { ui, reply };
}

test('a switch from the linked page unlinks it only once omp confirms', async () => {
  const { ui, reply } = await startSwitch();
  await ui.poll();
  assert.deepEqual(ui.requests, ['GET /events?']);
  assert.deepEqual(ui.replaced, []);
  ui.gone = true;
  reply({ cancelled: false });
  await ui.poll();
  assert.deepEqual(ui.replaced, ['/direct/test']);
  assert.ok(ui.requests.slice(1).length && ui.requests.slice(1).every(path => path === 'POST /command'), String(ui.requests));
  await ui.poll();
  assert.equal(ui.requests[0], 'GET /events?');
  assert.notEqual(ui.get('status').textContent, 'Session ended');
});

test('a cancelled switch keeps the page linked and its draft', async () => {
  const { ui, reply } = await startSwitch();
  reply({ cancelled: true });
  await ui.poll();
  await ui.poll();
  assert.equal(ui.requests[0], 'GET /events?sessionId=chat-1');
  assert.deepEqual(ui.replaced, []);
  assert.equal(ui.get('draft').value, '/new');
});

test('a switch without a reply keeps the link, so an unknown conversation ends the page', async () => {
  const { ui } = await startSwitch();
  ui.gone = true;
  await ui.poll();
  assert.notEqual(ui.get('status').textContent, 'Session ended');
  await ui.expire();
  await ui.poll();
  assert.equal(ui.requests[0], 'GET /events?sessionId=chat-1');
  assert.equal(ui.get('status').textContent, 'Session ended');
  assert.match(ui.get('draft-status').textContent, /no longer open/);
  assert.equal(ui.get('draft').value, '/new');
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
