/**
 * AutomationClient.waitForRun against a real local HTTP server standing in
 * for core's run wait long poll and its readiness endpoint.
 */

const http = require('http');
const { test } = require('node:test');
const assert = require('node:assert');
const { LocalitasClient, APIError } = require('../src/index');

const WAIT = 'GET /apps/automation/api/runs/run_1/wait';

/**
 * Each question to a route gets the route's next answer, in order, the last
 * once they run out (a status, a JSON body and, optionally, headers); asks
 * keeps every question's query, and at when it came, by route.
 */
class FakeCore {
  constructor(answers) {
    this.answers = answers;
    this.asks = {};
    this.at = {};
    this.server = http.createServer((req, res) => {
      const url = new URL(req.url, 'http://core');
      const route = `${req.method} ${url.pathname}`;
      (this.asks[route] ||= []).push(url.searchParams);
      (this.at[route] ||= []).push(Date.now());
      const list = this.answers[route] || [];
      const answer = list[Math.min(this.asks[route].length, list.length) - 1] || [404, { error: 'not found' }];
      res.writeHead(answer[0], { 'Content-Type': 'application/json', ...(answer[2] || {}) });
      res.end(JSON.stringify(answer[1]));
    });
  }

  async start() {
    await new Promise((r) => this.server.listen(0, '127.0.0.1', r));
    return `http://127.0.0.1:${this.server.address().port}`;
  }

  close() {
    this.server.closeAllConnections();
    this.server.close();
  }
}

const waitAnswer = (finished, status) => [200, { finished, run: { id: 'run_1', status } }];

test('waitForRun asks again until core answers the run finished', async () => {
  const core = new FakeCore({ [WAIT]: [waitAnswer(false, 'queued'), waitAnswer(false, 'running'), waitAnswer(true, 'completed')] });
  const url = await core.start();
  try {
    const run = await new LocalitasClient(url, 't').automation().waitForRun('run_1', { timeout: 10000 });
    assert.deepStrictEqual(run, { id: 'run_1', status: 'completed' });
    assert.strictEqual(core.asks[WAIT].length, 3);
    for (const q of core.asks[WAIT]) {
      const hold = Number(q.get('timeout').replace(/ms$/, ''));
      assert.ok(hold > 0 && hold <= 25000, `asked with timeout ${q.get('timeout')}`);
    }
  } finally {
    core.close();
  }
});

test('waitForRun waits for a not-ready core, then asks again', async () => {
  const core = new FakeCore({
    [WAIT]: [[503, { error: 'node not ready: serving' }], waitAnswer(true, 'failed')],
    'GET /api/system/ready': [[200, { phase: 'ready', want: 'ready', ready: true }]],
  });
  const url = await core.start();
  try {
    const run = await new LocalitasClient(url, 't').automation().waitForRun('run_1', { timeout: 10000 });
    assert.strictEqual(run.status, 'failed');
    assert.strictEqual(core.asks['GET /api/system/ready'].length, 1);
  } finally {
    core.close();
  }
});

test('waitForRun rejects with core\'s answer for a refused run', async () => {
  const core = new FakeCore({ [WAIT]: [[403, { error: 'Access denied' }]] });
  const url = await core.start();
  try {
    await assert.rejects(
      new LocalitasClient(url, 't').automation().waitForRun('run_1', { timeout: 10000 }),
      (e) => e instanceof APIError && e.statusCode === 403,
    );
  } finally {
    core.close();
  }
});

const READY = 'GET /api/system/ready';
const readyAnswer = [200, { phase: 'ready', want: 'ready', ready: true }];
const unavailable = (retryAfter) => [503, { error: 'Failed to read run: no leader yet' }, { 'Retry-After': retryAfter }];

// A ready node that answers 503 (its store cannot take the call now: no
// leader, a shard moving) is asked again after its Retry-After: its
// readiness answers ready at once, so waitForRun used to ask again at once,
// refused as fast as the node answered.
test('waitForRun asks a ready node that answered 503 again after its Retry-After', async () => {
  const core = new FakeCore({ [WAIT]: [unavailable('1'), unavailable('1'), waitAnswer(true, 'completed')], [READY]: [readyAnswer] });
  const url = await core.start();
  try {
    const run = await new LocalitasClient(url, 't').automation().waitForRun('run_1', { timeout: 30000 });
    assert.strictEqual(run.status, 'completed');
    const at = core.at[WAIT];
    assert.strictEqual(at.length, 3);
    for (let i = 1; i < at.length; i++) {
      assert.ok(at[i] - at[i - 1] >= 1000, `asked again ${at[i] - at[i - 1]} ms after a 503 saying Retry-After: 1`);
    }
  } finally {
    core.close();
  }
});

// A Retry-After longer than what is left of the timeout ends the wait at the
// timeout, without asking again.
test('waitForRun ends at its timeout when the Retry-After outlasts it', async () => {
  const core = new FakeCore({ [WAIT]: [unavailable('30'), waitAnswer(true, 'completed')], [READY]: [readyAnswer] });
  const url = await core.start();
  try {
    const start = Date.now();
    await assert.rejects(
      new LocalitasClient(url, 't').automation().waitForRun('run_1', { timeout: 1500 }),
      /Timeout waiting for run run_1/,
    );
    const took = Date.now() - start;
    assert.ok(took >= 1000 && took < 10000, `gave up after ${took} ms, want its 1.5 s timeout`);
    assert.strictEqual(core.asks[WAIT].length, 1, 'asked again though the Retry-After outlasts the timeout');
  } finally {
    core.close();
  }
});

// An APIError carries core's Retry-After, read as seconds or as an HTTP
// date; a date past, a negative number, or anything else is no wait.
test('an APIError carries core\'s Retry-After', async () => {
  const in7s = new Date(Date.now() + 7000).toUTCString();
  const past = new Date(Date.now() - 60000).toUTCString();
  const cases = [[undefined, 0, 0], ['3', 3000, 3000], ['0', 0, 0], ['-5', 0, 0], ['soon', 0, 0], ['1.5', 0, 0], [in7s, 5000, 7000], [past, 0, 0]];
  const core = new FakeCore({});
  const url = await core.start();
  try {
    const client = new LocalitasClient(url, 't');
    for (const [header, low, high] of cases) {
      core.answers['GET /x'] = [[503, { error: 'busy' }, header === undefined ? {} : { 'Retry-After': header }]];
      core.asks['GET /x'] = [];
      await assert.rejects(client._do('GET', '/x'), (e) => {
        assert.ok(e instanceof APIError && e.statusCode === 503);
        assert.ok(e.retryAfterMs >= low && e.retryAfterMs <= high, `Retry-After ${header}: ${e.retryAfterMs} ms, want ${low}-${high}`);
        return true;
      });
    }
  } finally {
    core.close();
  }
});
