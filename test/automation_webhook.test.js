/**
 * AutomationClient's webhook calls against a real local HTTP server standing
 * in for core's webhook routes, and signWebhook against the signature core
 * checks.
 */

const http = require('http');
const nodeCrypto = require('node:crypto');
const { test } = require('node:test');
const assert = require('node:assert');
const {
  LocalitasClient, APIError, WEBHOOK_SIGNATURE_HEADER, signWebhook, GITHUB_SIGNATURE_HEADER, signWebhookGitHub, webhookPayload,
} = require('../src/index');

const ON = { automation_id: 'auto_1', enabled: true, url: 'https://h/apps/automation/hooks/auto_1', signature_header: 'Localitas-Signature' };

async function core(routes) {
  const calls = [];
  const server = http.createServer((req, res) => {
    req.resume();
    req.on('end', () => {
      const route = `${req.method} ${new URL(req.url, 'http://core').pathname}`;
      calls.push({ route, auth: req.headers.authorization });
      const [status, body] = routes[route] || [404, { error: 'not found' }];
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(body === null ? '' : JSON.stringify(body));
    });
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  return { url: `http://127.0.0.1:${server.address().port}`, calls, close: () => new Promise((r) => { server.closeAllConnections(); server.close(r); }) };
}

test('the webhook calls reach core and read its answers', async () => {
  const c = await core({
    'POST /apps/automation/api/automations/auto_1/webhook': [201, { ...ON, secret: 'lcwh_one' }],
    'POST /apps/automation/api/automations/auto_1/webhook/rotate': [409, { error: 'the webhook is off: enable it first' }],
    'GET /apps/automation/api/automations/auto_1/webhook': [200, ON],
    'DELETE /apps/automation/api/automations/auto_1/webhook': [204, null],
  });
  try {
    const a = new LocalitasClient(c.url).withToken('t').automation();
    const made = await a.enableWebhook('auto_1');
    assert.strictEqual(made.secret, 'lcwh_one');
    assert.strictEqual(made.url, 'https://h/apps/automation/hooks/auto_1');
    await assert.rejects(a.rotateWebhook('auto_1'), (e) => e instanceof APIError && e.statusCode === 409);
    const info = await a.webhook('auto_1');
    assert.strictEqual(info.enabled, true);
    assert.strictEqual(info.secret, undefined);
    assert.strictEqual(await a.disableWebhook('auto_1'), undefined);
    assert.deepStrictEqual(c.calls.map((x) => x.route), [
      'POST /apps/automation/api/automations/auto_1/webhook',
      'POST /apps/automation/api/automations/auto_1/webhook/rotate',
      'GET /apps/automation/api/automations/auto_1/webhook',
      'DELETE /apps/automation/api/automations/auto_1/webhook',
    ]);
    assert.strictEqual(c.calls[0].auth, 'Bearer t');
  } finally {
    await c.close();
  }
});

test('rotateWebhook sends whether the old secret expires and reads until when it is kept', async () => {
  const bodies = [];
  const server = http.createServer((req, res) => {
    let raw = '';
    req.on('data', (d) => { raw += d; });
    req.on('end', () => {
      bodies.push(JSON.parse(raw));
      const expire = bodies[bodies.length - 1].expire_previous;
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(expire ? { ...ON, secret: 'lcwh_three' } : { ...ON, secret: 'lcwh_two', previous_secret_expires_at: '2026-12-30T10:00:01Z' }));
    });
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  try {
    const a = new LocalitasClient(`http://127.0.0.1:${server.address().port}`).withToken('t').automation();
    const kept = await a.rotateWebhook('auto_1');
    assert.strictEqual(kept.secret, 'lcwh_two');
    assert.strictEqual(kept.previous_secret_expires_at, '2026-12-30T10:00:01Z');
    const expired = await a.rotateWebhook('auto_1', { expirePrevious: true });
    assert.strictEqual(expired.secret, 'lcwh_three');
    assert.strictEqual(expired.previous_secret_expires_at, undefined);
    assert.deepStrictEqual(bodies, [{ expire_previous: false }, { expire_previous: true }]);
  } finally {
    await new Promise((r) => { server.closeAllConnections(); server.close(r); });
  }
});

test("signWebhookGitHub is GitHub's: their docs' test values", () => {
  // docs.github.com, "Validating webhook deliveries".
  const got = signWebhookGitHub("It's a Secret to Everybody", 'Hello, World!');
  assert.strictEqual(got, 'sha256=757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17');
  assert.strictEqual(signWebhookGitHub("It's a Secret to Everybody", Buffer.from('Hello, World!')), got);
  assert.notStrictEqual(signWebhookGitHub("It's a Secret to Everybody", 'Hello, World?'), got);
  assert.strictEqual(GITHUB_SIGNATURE_HEADER, 'X-Hub-Signature-256');
});

test("webhookPayload reads a webhook run's request, and nothing from other runs", () => {
  const data = { body: { ref: 'refs/heads/main' }, headers: { x_github_event: 'push' } };
  assert.deepStrictEqual(webhookPayload({ triggered_by: 'webhook', event_data: data }), data);
  assert.deepStrictEqual(webhookPayload({ triggered_by: 'webhook', event_data: JSON.stringify(data) }), data);
  for (const other of [null, {}, { triggered_by: 'manual', event_data: data }, { triggered_by: 'webhook', event_data: { city: 'Lyon' } }, { triggered_by: 'webhook', event_data: 'not json' }]) {
    assert.strictEqual(webhookPayload(other), null);
  }
});

test("signWebhook is the help's openssl recipe", () => {
  assert.strictEqual(signWebhook('lcwh_test', '{"city":"Lyon","days":3}', 1798765432),
    't=1798765432,v1=953614cab58cf32236ea28c508535d75100e55eff30186a2cbe3854faf7c4c0c');
  assert.strictEqual(signWebhook('lcwh_test', Buffer.from('{"city":"Lyon","days":3}'), 1798765432),
    't=1798765432,v1=953614cab58cf32236ea28c508535d75100e55eff30186a2cbe3854faf7c4c0c');
  assert.strictEqual(WEBHOOK_SIGNATURE_HEADER, 'Localitas-Signature');
});

test('signWebhook signs now, the body and the secret', () => {
  const before = Math.floor(Date.now() / 1000);
  const got = signWebhook('lcwh_s', '{}');
  const t = Number(got.split(',')[0].slice(2));
  assert.ok(t >= before && t <= Math.floor(Date.now() / 1000));
  const want = nodeCrypto.createHmac('sha256', 'lcwh_s').update(`${t}.{}`).digest('hex');
  assert.strictEqual(got, `t=${t},v1=${want}`);
  assert.notStrictEqual(signWebhook('lcwh_s', '{}', t), signWebhook('lcwh_s', '[]', t));
  assert.notStrictEqual(signWebhook('lcwh_s', '{}', t), signWebhook('lcwh_x', '{}', t));
});
