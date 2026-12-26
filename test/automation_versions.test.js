/**
 * AutomationClient's versions, diff, export and import, and clear's
 * runOnLatest, against a real local HTTP server standing in for core.
 */

const http = require('http');
const { test, before, after } = require('node:test');
const assert = require('node:assert');
const { LocalitasClient, APIError } = require('../src/index');

const BASE = '/apps/automation/api/automations/auto_1';
const DOC = 'name: Nightly\ntrigger_type: manual\ndag_config:\n  nodes:\n    - node_id: fetch\n      node_type: http-api\n';

const calls = [];
const routes = {
  [`GET ${BASE}/versions`]: [200, { count: 2, current: 2, versions: [{ id: 'ver_2', version: 2, created_by: 'user_a', runs: 3 }, { id: 'ver_1', version: 1, created_by: 'user_a', runs: 0 }] }],
  [`GET ${BASE}/versions/1`]: [200, { id: 'ver_1', version: 1, dag_config: { nodes: [] }, trigger_config: {} }],
  [`GET ${BASE}/versions/1/diff/2`]: [200, { from: 1, to: 2, nodes_added: ['store'], nodes_removed: [], nodes_changed: [], trigger: [], dag: [], same: false }],
  [`GET ${BASE}/export`]: [200, DOC, 'application/yaml'],
  'GET /apps/automation/api/automations/missing/export': [404, { error: 'Automation not found' }],
  'POST /apps/automation/api/automations/import': [201, { id: 'auto_1', name: 'Nightly', version: 1, version_id: 'ver_1' }],
  'POST /apps/automation/api/runs/run_1/clear': [200, { run: { id: 'run_1', version: 2 }, cleared: ['fetch'] }],
};

const server = http.createServer((req, res) => {
  let body = '';
  req.on('data', (c) => { body += c; });
  req.on('end', () => {
    const url = new URL(req.url, 'http://core');
    calls.push({ route: `${req.method} ${url.pathname}`, query: url.search, type: req.headers['content-type'] || '', body });
    const [status, answer, type = 'application/json'] = routes[`${req.method} ${url.pathname}`] || [404, { error: 'not found' }];
    res.writeHead(status, { 'Content-Type': type });
    res.end(typeof answer === 'string' ? answer : JSON.stringify(answer));
  });
});

let auto;
before(async () => {
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  auto = new LocalitasClient(`http://127.0.0.1:${server.address().port}`, 't').automation();
});
after(() => {
  server.closeAllConnections();
  server.close();
});

test('versions, one version and a diff', async () => {
  const listing = await auto.versions('auto_1');
  assert.strictEqual(listing.current, 2);
  assert.deepStrictEqual(listing.versions.map((v) => v.version), [2, 1]);
  assert.deepStrictEqual((await auto.version('auto_1', 1)).dag_config, { nodes: [] });
  assert.deepStrictEqual((await auto.diffVersions('auto_1', 1, 2)).nodes_added, ['store']);
  assert.deepStrictEqual(calls.slice(-3).map((c) => c.route), [`GET ${BASE}/versions`, `GET ${BASE}/versions/1`, `GET ${BASE}/versions/1/diff/2`]);
});

test('export returns the YAML and import sends it as YAML', async () => {
  assert.strictEqual(await auto.exportAutomation('auto_1'), DOC);
  assert.strictEqual(calls.at(-1).query, '');
  assert.strictEqual(await auto.exportAutomation('auto_1', { version: 2 }), DOC);
  assert.strictEqual(calls.at(-1).query, '?version=2');
  const imported = await auto.importAutomation(DOC);
  assert.deepStrictEqual([imported.id, imported.version], ['auto_1', 1]);
  assert.strictEqual(calls.at(-1).type, 'application/yaml');
  assert.strictEqual(calls.at(-1).body, DOC);
});

test('a refused export rejects with core\'s answer', async () => {
  await assert.rejects(auto.exportAutomation('missing'), (e) => e instanceof APIError && e.statusCode === 404);
});

test('clear asks to run on the latest version only when told', async () => {
  await auto.clear('run_1', { tasks: ['fetch'], runOnLatest: true });
  let body = JSON.parse(calls.at(-1).body);
  assert.strictEqual(body.run_on_latest, true);
  assert.deepStrictEqual(body.tasks, ['fetch']);
  await auto.clear('run_1');
  body = JSON.parse(calls.at(-1).body);
  assert.strictEqual(body.run_on_latest, false);
});
