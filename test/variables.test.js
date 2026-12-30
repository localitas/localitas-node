/**
 * AutomationClient's variable calls against a real local HTTP server
 * standing in for core's variable routes.
 */

const http = require('http');
const { test } = require('node:test');
const assert = require('node:assert');
const { LocalitasClient, APIError } = require('../src/index');

const CITY = { id: 'var_1', scope: 'user', name: 'city', value: 'Lyon', description: 'where' };
const BASE = { id: 'var_2', scope: 'cluster', name: 'base', value: 'https://example.org', description: '' };

async function core(routes) {
  const calls = [];
  const server = http.createServer((req, res) => {
    let raw = '';
    req.on('data', (c) => { raw += c; });
    req.on('end', () => {
      const route = `${req.method} ${new URL(req.url, 'http://core').pathname}`;
      calls.push({ route, body: raw ? JSON.parse(raw) : null });
      const [status, body] = routes[route] || [404, { error: 'not found' }];
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(body === null ? '' : JSON.stringify(body));
    });
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  return { url: `http://127.0.0.1:${server.address().port}`, calls, close: () => new Promise((r) => { server.closeAllConnections(); server.close(r); }) };
}

const routes = {
  'GET /apps/automation/api/variables': [200, { variables: [CITY], cluster: [BASE] }],
  'GET /apps/automation/api/variables/var_1': [200, CITY],
  'POST /apps/automation/api/variables': [201, CITY],
  'PUT /apps/automation/api/variables/var_1': [200, { ...CITY, value: 'Nice' }],
  'DELETE /apps/automation/api/variables/var_1': [204, null],
  'POST /apps/automation/api/cluster-variables': [201, BASE],
  'DELETE /apps/automation/api/cluster-variables/var_2': [403, { error: 'Access denied' }],
};

test('variables: list, get, set, update and delete your own', async () => {
  const c = await core(routes);
  try {
    const a = new LocalitasClient(c.url, 't').automation();
    const listed = await a.listVariables();
    assert.deepStrictEqual([listed.variables.map((v) => v.name), listed.cluster.map((v) => v.name)], [['city'], ['base']]);
    assert.strictEqual((await a.getVariable('var_1')).value, 'Lyon');
    assert.strictEqual((await a.setVariable('city', 'Lyon', { description: 'where' })).id, 'var_1');
    assert.deepStrictEqual(c.calls[2], { route: 'POST /apps/automation/api/variables', body: { name: 'city', value: 'Lyon', description: 'where' } });
    assert.strictEqual((await a.updateVariable('var_1', 'city', 'Nice')).value, 'Nice');
    assert.deepStrictEqual(c.calls[3], { route: 'PUT /apps/automation/api/variables/var_1', body: { name: 'city', value: 'Nice', description: '' } });
    await a.deleteVariable('var_1');
    assert.strictEqual(c.calls[4].route, 'DELETE /apps/automation/api/variables/var_1');
  } finally {
    await c.close();
  }
});

test('variables: the cluster\'s go to their own routes, and a refusal is core\'s', async () => {
  const c = await core(routes);
  try {
    const a = new LocalitasClient(c.url, 't').automation();
    assert.strictEqual((await a.setVariable('base', 'https://example.org', { cluster: true })).scope, 'cluster');
    assert.strictEqual(c.calls[0].route, 'POST /apps/automation/api/cluster-variables');
    await assert.rejects(a.deleteVariable('var_2', { cluster: true }), (e) => e instanceof APIError && e.statusCode === 403);
  } finally {
    await c.close();
  }
});
