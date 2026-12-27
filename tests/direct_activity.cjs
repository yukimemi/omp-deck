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

function chat({generation = '', session = '', serve} = {}) {
  const nodes = new Map();
  const get = id => {
    if (!nodes.has(id)) nodes.set(id, new Node('div'));
    return nodes.get(id);
  };
  get('draft').value = '';
  const responses = [];
  const ui = vm.runInNewContext(script + `
    return { frameEvent, replaceHistory, applyState, poll, notice, clearNotice, post, http };
  })()`, {
    document: { hidden: false, getElementById: get, createElement: tag => new Node(tag), querySelector: () => ({content: generation}) },
    location: { pathname: '/direct/test%2Fbridge', search: session },
    URLSearchParams,
    setTimeout: () => 1,
    clearTimeout: () => {},
    AbortController,
    dismissDialog: () => { get('extension-dialog').open = false; },
    closePicker: () => { get('picker').hidden = true; },
    showNextDialog: () => {},
    fetch: serve || (async () => {
      const next = responses.shift();
      if (next instanceof Error) throw next;
      assert.ok(next, 'unexpected poll');
      return { ok: true, json: async () => next };
    }),
  });
  const poll = async data => { responses.push(data); await ui.poll(); };
  const frame = (type, id, fields = {}) => ui.frameEvent({ type, toolCallId: id, toolName: 'bash', ...fields });
  const headings = id => get(id).children.map(node => node.children[0]?.textContent ?? node.textContent);
  return { ...ui, get, frame, headings, poll };
}

const flush = () => new Promise(resolve => setImmediate(resolve));
const success = data => ({ok: true, status: 200, json: async () => data});
const failure = status => ({ok: false, status, text: async () => 'rejected'});

test('pinned state and paged history stay bound; a send race permanently stops the tab', async () => {
  let cursor = 0, active = true, transitioning = true, delayPoll, inFlight;
  const replies = [], requests = [];
  const ui = chat({generation: '7', session: '?sessionId=%73ession-1', serve: async (url, options) => {
    const target = new URL(url, 'http://test');
    requests.push(target);
    assert.equal(target.searchParams.get('sessionId'), 'session-1');
    assert.equal(target.searchParams.get('generation'), '7');
    if (target.pathname.endsWith('/events')) {
      if (transitioning) return failure(409);
      if (delayPoll) return new Promise(resolve => { inFlight = {resolve, signal: options.signal}; });
      return success({alive: true, ready: true, cursor: ++cursor, frames: replies.splice(0)});
    }
    const command = JSON.parse(options.body);
    if (!active) return failure(412);
    const response = {type: 'response', command: command.type, id: command.id, success: command.type !== 'get_messages'};
    if (command.type === 'get_state') response.data = {sessionId: 'session-1', sessionName: 'Original'};
    if (command.type === 'get_messages_page') {
      response.data = command.cursor
        ? {messages: [{role: 'user', content: 'second page'}]}
        : {messages: [{role: 'user', content: 'first page'}], nextCursor: 'page-2'};
    }
    replies.push(response);
    return success();
  }});
  ui.get('draft').value = 'my draft';
  await ui.poll();
  assert.match(ui.get('status').textContent, /connecting/i);
  transitioning = false;
  for (let i = 0; i < 4; i++) { await ui.poll(); await flush(); }
  assert.equal(ui.get('title').textContent, 'Original');
  assert.equal(ui.get('conversation').childElementCount, 2);
  ui.get('extension-dialog').open = true;
  delayPoll = true;
  const pendingPoll = ui.poll();

  active = false;
  await assert.rejects(ui.post({type: 'prompt', message: 'my draft', images: [{data: 'AAAA'}]}), /conversation changed/i);
  assert.equal(inFlight.signal.aborted, true);
  inFlight.resolve(success({alive: true, ready: true, cursor: 99, frames: [{type: 'notice', message: 'late response'}]}));
  await pendingPoll;
  const stoppedAt = requests.length;
  active = true;
  await ui.poll();
  await assert.rejects(ui.http('/api/direct/test%2Fbridge', {method: 'DELETE'}), /conversation changed/i);
  assert.equal(requests.length, stoppedAt);
  assert.equal(ui.headings('activity').includes('late response'), false);
  assert.match(ui.get('status').textContent, /conversation changed/i);
  assert.equal(ui.get('send').disabled, true);
  assert.equal(ui.get('attach').disabled, true);
  assert.equal(ui.get('composer').inert, true);
  assert.equal(ui.get('extension-dialog').open, false);
  assert.equal(ui.get('draft').value, 'my draft');
});

test('a switch before the first pinned poll stops the page; an unpinned tab still follows', async () => {
  const pinned = chat({generation: '7', session: '?sessionId=original', serve: async () => failure(412)});
  await pinned.poll();
  assert.match(pinned.get('status').textContent, /conversation changed/i);

  let active = 'original', cursor = 0;
  const replies = [];
  const unpinned = chat({serve: async (url, options) => {
    const query = new URL(url, 'http://test').searchParams;
    assert.equal(query.has('sessionId'), false);
    assert.equal(query.has('generation'), false);
    if (!options.method) {
      return success({alive: true, ready: true, cursor: ++cursor, frames: replies.splice(0)});
    }
    const {type, id} = JSON.parse(options.body);
    const data = type === 'get_state' ? {sessionId: active, sessionName: active} : {messages: []};
    replies.push({type: 'response', command: type, id, success: true, data});
    return success();
  }});
  await unpinned.poll();
  await unpinned.poll();
  await flush();
  assert.equal(unpinned.get('title').textContent, 'original');
  active = 'replacement';
  replies.push({type: 'session_info_update', info: {sessionId: active}});
  await unpinned.poll();
  await unpinned.poll();
  assert.equal(unpinned.get('title').textContent, 'replacement');
  assert.equal(unpinned.get('status').textContent, 'Ready');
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
