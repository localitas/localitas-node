const { LocalitasClient } = require('../src/index');
const http = require('http');
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');

// An admin lists what the apps ask for in their roles.json and approves
// one, by the app's name and the request's.
describe('role requests', () => {
  let server;
  let baseUrl;
  const seen = [];

  before(async () => {
    server = http.createServer((req, res) => {
      req.resume();
      req.on('end', () => {
        seen.push(`${req.method} ${req.url}`);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        if (req.url === '/api/app-roles') {
          res.end(JSON.stringify({ requests: [{ app: 'money', request: 'sync', status: 'pending', role: { name: 'money-sync', level: 'write', apps: ['money'] } }], problems: [] }));
          return;
        }
        res.end(JSON.stringify({ name: 'money-sync', level: 'write', apps: ['money'] }));
      });
    });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    baseUrl = `http://127.0.0.1:${server.address().port}`;
  });

  after(() => server.close());

  it('lists and approves', async () => {
    const c = new LocalitasClient(baseUrl).withToken('lt_admin');
    const listed = await c.listRoleRequests();
    assert.strictEqual(listed.requests[0].status, 'pending');
    const role = await c.approveRoleRequest('money', 'sync');
    assert.strictEqual(role.name, 'money-sync');
    assert.deepStrictEqual(seen, ['GET /api/app-roles', 'POST /api/app-roles/money/sync/approve']);
  });
});
