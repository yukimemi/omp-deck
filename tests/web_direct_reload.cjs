const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const script = fs.readFileSync('src/page.html', 'utf8').split('<script>')[1].split('</script>')[0];
const settle = () => new Promise(resolve => setImmediate(resolve));

for (const stopStatus of [202, 204]) {
  test(`stop (${stopStatus}) defers reload until all Direct tabs settle`, async () => {
    const elements = new Map(), events = {}, tabs = [], pending = [], timers = [];
    const alerts = [];
    let reloads = 0;
    vm.runInNewContext(script, {
      document: {
        getElementById(id) {
          if (!elements.has(id)) elements.set(id, { addEventListener(event, fn) { this[event] = fn; } });
          return elements.get(id);
        },
        addEventListener(event, fn) { events[event] = fn; },
      },
      window: {
        confirm: () => true,
        alert: text => alerts.push(text),
        addEventListener() {},
        open() {
          const tab = { location: {}, close() { this.closed = true; } };
          tabs.push(tab);
          return tab;
        },
      },
      location: { reload() { reloads++; } },
      fetch(url) {
        if (url === '/api/update') return Promise.resolve({ ok: true, json: async () => ({ available: false }) });
        if (url.endsWith('/direct')) return new Promise(resolve => pending.push(resolve));
        if (url === '/api/sessions/stop') return Promise.resolve({ status: stopStatus, ok: true });
        throw new Error(`unexpected request: ${url}`);
      },
      setInterval() {},
      setTimeout(fn) { timers.push(fn); },
    });
    function click(kind, id) {
      const btn = { dataset: { id }, classList: { contains: k => k === kind } };
      events.click({ target: { closest: () => btn } });
    }
    click('to-direct', 'first');
    click('to-direct', 'second');
    click('stop', 'stop');
    await settle();
    assert.equal(reloads, 0);
    pending[0]({ status: 202, json: async () => ({ id: 'chat first' }) });
    await settle();
    assert.equal(tabs[0].location.href, '/direct/chat%20first');
    timers.forEach(fn => fn());
    assert.equal(reloads, 0);
    pending[1]({ status: 500, text: async () => 'failed' });
    await settle();
    assert.equal(tabs[1].closed, true);
    assert.match(alerts[0], /Direct launch failed/);
    assert.equal(reloads, 1);
  });
}
