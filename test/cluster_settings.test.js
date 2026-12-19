const { LocalitasClient } = require('../src/index');
const http = require('http');
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');

// An admin lists the cluster settings, sets one with the value of its type,
// reads it back and resets it, each at the key's own path.
describe('cluster settings', () => {
  let server;
  let baseUrl;
  const seen = [];
  const models = [{ id: 'mlx-community/a', role: 'text' }];
  const unset = { key: 'core.llm.models', description: 'The LLM models', set: false, running: [] };

  before(async () => {
    server = http.createServer((req, res) => {
      let raw = '';
      req.on('data', (c) => { raw += c; });
      req.on('end', () => {
        seen.push({ call: `${req.method} ${req.url}`, body: raw ? JSON.parse(raw) : null });
        res.writeHead(200, { 'Content-Type': 'application/json' });
        if (req.url === '/api/cluster/settings') {
          res.end(JSON.stringify({ settings: [unset] }));
          return;
        }
        const set = req.method === 'PUT' || req.method === 'GET';
        res.end(JSON.stringify(set ? { ...unset, set: true, value: models } : unset));
      });
    });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    baseUrl = `http://127.0.0.1:${server.address().port}`;
  });

  after(() => server.close());

  it('lists, sets, reads and resets', async () => {
    const c = new LocalitasClient(baseUrl).withToken('lt_admin');
    assert.strictEqual((await c.clusterSettings())[0].key, 'core.llm.models');
    assert.strictEqual((await c.setClusterSetting('core.llm.models', models)).set, true);
    assert.deepStrictEqual((await c.clusterSetting('core.llm.models')).value, models);
    assert.strictEqual((await c.resetClusterSetting('core.llm.models')).set, false);
    assert.deepStrictEqual(seen.map((s) => s.call), [
      'GET /api/cluster/settings',
      'PUT /api/cluster/settings/core.llm.models',
      'GET /api/cluster/settings/core.llm.models',
      'DELETE /api/cluster/settings/core.llm.models',
    ]);
    assert.deepStrictEqual(seen[1].body, { value: models });
  });
});
