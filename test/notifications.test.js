const { LocalitasClient } = require('../src/index');
const http = require('http');
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');

let server;
let client;
let bodies = [];

before(() => {
  return new Promise((resolve) => {
    server = http.createServer((req, res) => {
      let body = '';
      req.on('data', (chunk) => (body += chunk));
      req.on('end', () => {
        if (req.method === 'POST' && req.url === '/api/notifications') {
          bodies.push(JSON.parse(body));
          res.writeHead(201, { 'Content-Type': 'application/json' });
          res.end('{"status":"created"}');
          return;
        }
        res.writeHead(404, { 'Content-Type': 'application/json' });
        res.end('{"error":"not found"}');
      });
    });
    server.listen(0, '127.0.0.1', () => {
      client = new LocalitasClient(`http://127.0.0.1:${server.address().port}`, 'lt_token');
      resolve();
    });
  });
});

after(() => {
  server.close();
});

describe('createNotification', () => {
  it('names nobody for the caller\'s own inbox', async () => {
    bodies = [];
    await client.createNotification({ title: 'backup finished', message: '3 files', app: 'backup', level: 'success' });
    assert.deepStrictEqual(bodies, [{ app: 'backup', level: 'success', title: 'backup finished', message: '3 files' }]);
  });

  it('names a person', async () => {
    bodies = [];
    await client.createNotification({ title: 'export failed', to: { user_id: 'u-alice' } });
    assert.deepStrictEqual(bodies[0].to, { user_id: 'u-alice' });
  });

  it('names the admins', async () => {
    bodies = [];
    await client.createNotification({ title: 'backup failed', to: { admins: true } });
    assert.deepStrictEqual(bodies[0].to, { admins: true });
  });

  it('asks core to push it', async () => {
    bodies = [];
    await client.createNotification({ title: 'backup failed', to: { admins: true }, delivery: 'push' });
    assert.strictEqual(bodies[0].delivery, 'push');
  });
});
