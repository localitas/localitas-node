/**
 * Integration test for an automation's webhook: enabled through node 1, a
 * request signed with signWebhook (or signWebhookGitHub) and no token runs
 * the automation through node 2; a rotated-out secret is taken until a
 * rotation expires it; unsigned, expired and disabled ones are refused.
 * Requires the integration cluster (make integration-cluster-start).
 */

const {
  LocalitasClient, WEBHOOK_SIGNATURE_HEADER, signWebhook, GITHUB_SIGNATURE_HEADER, signWebhookGitHub, webhookPayload,
} = require('../src/index.js');
const assert = require('assert');
const http = require('http');
const os = require('os');

const { integNodeURL } = require('./integ_env.js');

const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';

function lanIP() {
  for (const addrs of Object.values(os.networkInterfaces())) {
    for (const a of addrs || []) {
      if (a.family === 'IPv4' && !a.internal && !a.address.startsWith('169.254.')) return a.address;
    }
  }
  throw new Error('no LAN address for the test endpoint');
}

async function endpoint() {
  const server = http.createServer((req, res) => {
    req.resume();
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end('{}');
  });
  await new Promise((resolve) => server.listen(0, lanIP(), resolve));
  return { url: `http://${lanIP()}:${server.address().port}`, close: () => new Promise((r) => { server.closeAllConnections(); server.close(r); }) };
}

async function postHook(base, automationId, body, secret, github = false, extra = {}) {
  const headers = { 'Content-Type': 'application/json', ...extra };
  if (secret && github) headers[GITHUB_SIGNATURE_HEADER] = signWebhookGitHub(secret, body);
  else if (secret) headers[WEBHOOK_SIGNATURE_HEADER] = signWebhook(secret, body);
  const resp = await fetch(`${base}/apps/automation/hooks/${encodeURIComponent(automationId)}`, { method: 'POST', headers, body, redirect: 'manual' });
  const text = await resp.text();
  return { status: resp.status, body: text ? JSON.parse(text) : {} };
}

async function main() {
  console.log('localitas-node automation webhook integration tests\n');
  let failed = 0;
  const n1 = new LocalitasClient(integNodeURL(1)).withToken(INTEG_TOKEN);
  const n2url = integNodeURL(2);
  const ep = await endpoint();
  const name = `sdk_node_webhook_${Date.now()}`;
  let auto;
  try {
    auto = await n1._do('POST', '/apps/automation/api/automations', {
      name, description: 'node sdk webhook test', trigger_type: 'manual', is_enabled: true,
      dag_config: { dag_id: name, name, description: '', nodes: [
        { node_id: 'work', node_type: 'http-api', execution_strategy: 'any_node', metadata: { url: `${ep.url}/work`, method: 'POST', max_retries: 0, timeout_ms: 30000 } },
      ] },
    });
    const a = n1.automation();
    const made = await a.enableWebhook(auto.id);
    assert.ok(made.secret);
    assert.strictEqual((await a.webhook(auto.id)).secret, undefined);
    assert.strictEqual((await postHook(n2url, auto.id, '{}')).status, 401);
    const ok = await postHook(n2url, auto.id, '{}', made.secret);
    assert.strictEqual(ok.status, 202, JSON.stringify(ok.body));
    const run = await a.waitForRun(ok.body.run_id, { timeout: 120000 });
    assert.deepStrictEqual([run.status, run.triggered_by], ['completed', 'webhook']);
    assert.deepStrictEqual(webhookPayload(run), { body: {}, headers: { content_type: 'application/json' } });
    const push = '{"ref":"refs/heads/main","repository":{"full_name":"octo/hello"},"commits":[],"pusher":{"name":"octo"}}';
    const pushed = await postHook(n2url, auto.id, push, made.secret, true, { 'X-GitHub-Event': 'push', 'X-GitHub-Delivery': 'sdk-node-delivery' });
    assert.strictEqual(pushed.status, 202, JSON.stringify(pushed.body));
    const payload = webhookPayload(await a.waitForRun(pushed.body.run_id, { timeout: 120000 }));
    assert.deepStrictEqual(payload.body, JSON.parse(push));
    assert.deepStrictEqual([payload.headers.x_github_event, payload.headers.x_github_delivery], ['push', 'sdk-node-delivery']);
    assert.strictEqual(payload.headers.x_hub_signature_256, undefined);
    assert.ok(!JSON.stringify(payload).includes(made.secret));
    assert.strictEqual((await postHook(n2url, auto.id, '{}', made.secret, true)).status, 202);
    assert.strictEqual((await postHook(n2url, auto.id, '{}', `${made.secret}x`, true)).status, 401);
    const rotated = await a.rotateWebhook(auto.id);
    assert.notStrictEqual(rotated.secret, made.secret);
    assert.ok(rotated.previous_secret_expires_at);
    assert.strictEqual((await a.webhook(auto.id)).previous_secret_expires_at, rotated.previous_secret_expires_at);
    assert.ok([200, 202].includes((await postHook(n2url, auto.id, '{}', made.secret)).status));
    assert.ok([200, 202].includes((await postHook(n2url, auto.id, '{}', rotated.secret)).status));
    const expired = await a.rotateWebhook(auto.id, { expirePrevious: true });
    assert.strictEqual(expired.previous_secret_expires_at, undefined);
    for (const old of [made.secret, rotated.secret]) {
      assert.strictEqual((await postHook(n2url, auto.id, '{}', old)).status, 401);
    }
    assert.strictEqual((await postHook(n2url, auto.id, '{}', expired.secret)).status, 202);
    await a.disableWebhook(auto.id);
    assert.strictEqual((await postHook(n2url, auto.id, '{}', expired.secret)).status, 401);
    console.log('  PASS: a signed post with no token runs the automation, GitHub\'s way too; a rotated-out secret is taken until a rotation expires it; unsigned, expired and disabled are refused');
  } catch (e) {
    console.error(`  FAIL: webhook — ${e.stack || e.message}`);
    failed++;
  } finally {
    if (auto) await n1._do('DELETE', `/apps/automation/api/automations/${auto.id}`);
    await ep.close();
  }
  process.exit(failed > 0 ? 1 : 0);
}

main();
