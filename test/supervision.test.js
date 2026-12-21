const { LocalitasClient } = require('../src/index');
const http = require('http');
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');

// Whether each node's app instances take requests, read from any node.
describe('supervision', () => {
  let server;
  let baseUrl;
  const seen = [];
  const nodes = {
    nodes: [
      {
        node_id: 'node-1',
        version: 3,
        instances: [{ app: 'weather', node_id: 'node-1', ready: false, reason: 'health check answered 503 Service Unavailable', failed_checks: 1, failed_calls: 0, history: [] }],
      },
      { node_id: 'node-2', version: 0, instances: [], error: 'not answering: connection refused' },
    ],
  };

  before(async () => {
    server = http.createServer((req, res) => {
      seen.push(`${req.method} ${req.url}`);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(nodes));
    });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    baseUrl = `http://127.0.0.1:${server.address().port}`;
  });

  after(() => server.close());

  it('reads every node\'s instances', async () => {
    const c = new LocalitasClient(baseUrl).withToken('lt_admin');
    const got = await c.supervision();
    assert.deepStrictEqual(seen, ['GET /api/system/supervision']);
    assert.strictEqual(got[0].instances[0].ready, false);
    assert.match(got[0].instances[0].reason, /503/);
    assert.match(got[1].error, /not answering/);
  });
});
