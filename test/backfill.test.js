/**
 * AutomationClient's backfill calls against a real local HTTP server
 * standing in for core's backfill routes.
 */

const http = require('http');
const { test } = require('node:test');
const assert = require('node:assert');
const { LocalitasClient, APIError } = require('../src/index');

const ONE = {
  id: 'backfill_1', automation_id: 'auto_1', from: '2026-12-01T00:00:00Z', to: '2026-12-01T09:00:00Z', reprocess: 'failed',
  max_active_runs: 2, reverse: true, state: 'running', progress: { slots: 10, made: 9, queued: 7, running: 2, skipped: 1 },
};

async function core(routes) {
  const calls = [];
  const server = http.createServer((req, res) => {
    let raw = '';
    req.on('data', (c) => { raw += c; });
    req.on('end', () => {
      const route = `${req.method} ${new URL(req.url, 'http://core').pathname}`;
      calls.push({ route, auth: req.headers.authorization, body: raw ? JSON.parse(raw) : null });
      const [status, body] = routes[route] || [404, { error: 'not found' }];
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(body));
    });
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  return { url: `http://127.0.0.1:${server.address().port}`, calls, close: () => new Promise((r) => { server.closeAllConnections(); server.close(r); }) };
}

const routes = {
  'POST /apps/automation/api/automations/auto_1/backfills': [201, ONE],
  'GET /apps/automation/api/automations/auto_1/backfills': [200, [ONE]],
  'GET /apps/automation/api/backfills/backfill_1': [200, ONE],
  'POST /apps/automation/api/backfills/backfill_1/pause': [200, { ...ONE, state: 'paused', is_paused: true }],
  'POST /apps/automation/api/backfills/backfill_1/unpause': [200, ONE],
  'POST /apps/automation/api/backfills/backfill_1/cancel': [409, { error: 'the backfill has completed or was cancelled' }],
  'POST /apps/automation/api/automations/auto_1/backfills/dry_run': [200, {
    automation_id: 'auto_1', reprocess: 'failed', reverse: true, total: 2, skipped: 1,
    slots: [{ logical_time: '2026-12-01T09:00:00Z', action: 'create' }, { logical_time: '2026-12-01T03:00:00Z', action: 'reprocess', run_id: 'run_3' }],
  }],
  'POST /apps/automation/api/automations/auto_2/backfills/dry_run': [400, { error: 'bad backfill: from is after to' }],
};

test('dryRunBackfill sends the backfill\'s request to its route, and a refusal is core\'s', async () => {
  const c = await core(routes);
  try {
    const a = new LocalitasClient(c.url, 't').automation();
    const plan = await a.dryRunBackfill('auto_1', '2026-12-01T00:00:00Z', '2026-12-01T09:00:00Z', { reprocess: 'failed', reverse: true, conf: { region: 'eu' } });
    assert.deepStrictEqual([plan.total, plan.skipped, plan.slots.map((s) => s.action)], [2, 1, ['create', 'reprocess']]);
    assert.strictEqual(c.calls[0].route, 'POST /apps/automation/api/automations/auto_1/backfills/dry_run');
    assert.deepStrictEqual(c.calls[0].body, { from: '2026-12-01T00:00:00Z', to: '2026-12-01T09:00:00Z', reprocess: 'failed', reverse: true, conf: { region: 'eu' } });
    await assert.rejects(a.dryRunBackfill('auto_2', '2026-12-01T09:00:00Z', '2026-12-01T00:00:00Z'), (e) => e instanceof APIError && e.statusCode === 400);
  } finally {
    await c.close();
  }
});

test('createBackfill sends the range and its settings, and leaves the defaults to core', async () => {
  const c = await core(routes);
  try {
    const a = new LocalitasClient(c.url, 't').automation();
    const b = await a.createBackfill('auto_1', '2026-12-01T00:00:00Z', '2026-12-01T09:00:00Z', { reprocess: 'failed', maxActiveRuns: 2, reverse: true, conf: { region: 'eu' } });
    assert.strictEqual(b.progress.made, 9);
    assert.deepStrictEqual(c.calls[0].body, { from: '2026-12-01T00:00:00Z', to: '2026-12-01T09:00:00Z', reprocess: 'failed', max_active_runs: 2, reverse: true, conf: { region: 'eu' } });
    assert.strictEqual(c.calls[0].auth, 'Bearer t');
    await a.createBackfill('auto_1', '2026-12-01T00:00:00Z', '2026-12-01T00:00:00Z');
    assert.deepStrictEqual(c.calls[1].body, { from: '2026-12-01T00:00:00Z', to: '2026-12-01T00:00:00Z', reverse: false });
  } finally {
    await c.close();
  }
});

test('listBackfills, getBackfill, pause, unpause, and a refused cancel', async () => {
  const c = await core(routes);
  try {
    const a = new LocalitasClient(c.url, 't').automation();
    assert.deepStrictEqual((await a.listBackfills('auto_1')).map((b) => b.id), ['backfill_1']);
    assert.strictEqual((await a.getBackfill('backfill_1')).progress.running, 2);
    assert.strictEqual((await a.pauseBackfill('backfill_1')).state, 'paused');
    assert.strictEqual((await a.unpauseBackfill('backfill_1')).state, 'running');
    await assert.rejects(a.cancelBackfill('backfill_1'), (e) => e instanceof APIError && e.statusCode === 409);
  } finally {
    await c.close();
  }
});
