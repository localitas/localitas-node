/**
 * AutomationClient's sharing calls against a real local HTTP server
 * standing in for core's sharing routes.
 */

const http = require('http');
const { test } = require('node:test');
const assert = require('node:assert');
const { LocalitasClient, APIError, SHARE_WRITE } = require('../src/index');

const SHARES = {
  automation_id: 'auto_1', owner_id: 'alice',
  shares: [{ user_id: 'bob', level: 'read', email: 'bob@x', name: 'Bob', created_by: 'alice', created_at: '2026-12-26T10:00:00Z' }],
};

async function core(routes) {
  const calls = [];
  const server = http.createServer((req, res) => {
    let raw = '';
    req.on('data', (c) => { raw += c; });
    req.on('end', () => {
      const u = new URL(req.url, 'http://core');
      const route = `${req.method} ${req.url.split('?')[0]}`;
      calls.push({ route, query: u.search, body: raw ? JSON.parse(raw) : null });
      const [status, body] = routes[route] || [404, { error: 'not found' }];
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(status === 204 ? '' : JSON.stringify(body));
    });
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  return { url: `http://127.0.0.1:${server.address().port}`, calls, close: () => new Promise((r) => { server.closeAllConnections(); server.close(r); }) };
}

const routes = {
  'POST /apps/automation/api/automations/auto_1/shares': [201, SHARES],
  'POST /apps/automation/api/automations/auto_system/shares': [400, { error: "cannot share: the cluster's own automations are not shared" }],
  'GET /apps/automation/api/automations/auto_1/shares': [200, SHARES],
  'DELETE /apps/automation/api/automations/auto_1/shares/bob%2Fx': [204, null],
  'GET /apps/automation/api/automations': [200, { automations: [{ id: 'auto_9', owner_id: 'carol', access: 'write' }], count: 1 }],
};

test('share sends the person and level; shares, unshare and listShared read core', async () => {
  const c = await core(routes);
  try {
    const a = new LocalitasClient(c.url, 't').automation();
    const got = await a.share('auto_1', 'bob', SHARE_WRITE);
    assert.strictEqual(got.owner_id, 'alice');
    assert.deepStrictEqual(c.calls[0].body, { user_id: 'bob', level: 'write' });
    assert.strictEqual((await a.shares('auto_1')).shares[0].name, 'Bob');
    assert.strictEqual(await a.unshare('auto_1', 'bob/x'), undefined);
    assert.strictEqual(c.calls[2].route, 'DELETE /apps/automation/api/automations/auto_1/shares/bob%2Fx');
    const shared = await a.listShared();
    assert.deepStrictEqual(shared.map((s) => [s.id, s.access]), [['auto_9', 'write']]);
    assert.strictEqual(c.calls[3].query, '?source=shared');
  } finally {
    await c.close();
  }
});

test("a refusal rejects with core's answer, and a bad share sends nothing", async () => {
  const c = await core(routes);
  try {
    const a = new LocalitasClient(c.url, 't').automation();
    await assert.rejects(a.share('auto_system', 'bob'), (err) => err instanceof APIError && err.statusCode === 400);
    await assert.rejects(a.share('auto_1', 'bob', 'owner'), /read, write or admin/);
    await assert.rejects(a.share('auto_1', ''), /names the person/);
    assert.strictEqual(c.calls.length, 1);
  } finally {
    await c.close();
  }
});

const groupRoutes = {
  'POST /apps/automation/api/automations/auto_1/shares': [201, SHARES],
  'DELETE /apps/automation/api/automations/auto_1/shares/groups/fam%20ily': [204, null],
  'POST /apps/automation/api/automations/auto_1/transfer': [200, { automation_id: 'auto_1', owner_id: 'bob', previous_owner_id: 'alice' }],
  'POST /apps/automation/api/automations/auto_busy/transfer': [409, { error: 'cannot transfer now: a run of it is going' }],
};

test('shareGroup sends the group, unshareGroup its route, transfer the new owner', async () => {
  const c = await core(groupRoutes);
  try {
    const a = new LocalitasClient(c.url, 't').automation();
    await a.shareGroup('auto_1', 'family', SHARE_WRITE);
    assert.deepStrictEqual(c.calls[0].body, { group_id: 'family', level: 'write' });
    assert.strictEqual(await a.unshareGroup('auto_1', 'fam ily'), undefined);
    assert.strictEqual(c.calls[1].route, 'DELETE /apps/automation/api/automations/auto_1/shares/groups/fam%20ily');
    assert.deepStrictEqual(await a.transfer('auto_1', 'bob'), { automation_id: 'auto_1', owner_id: 'bob', previous_owner_id: 'alice' });
    assert.deepStrictEqual(c.calls[2].body, { user_id: 'bob' });
    await assert.rejects(a.transfer('auto_busy', 'bob'), (err) => err instanceof APIError && err.statusCode === 409);
    await assert.rejects(a.transfer('auto_1', ''), /names the person/);
    await assert.rejects(a.shareGroup('auto_1', ''), /names the group/);
    await assert.rejects(a.shareGroup('auto_1', 'family', 'owner'), /read, write or admin/);
    assert.strictEqual(c.calls.length, 4);
  } finally {
    await c.close();
  }
});
