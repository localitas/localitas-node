/**
 * Integration test for params and the trigger's conf and Idempotency-Key:
 * a keyed trigger sent through both nodes makes one run whose task receives
 * the rendered params. Requires the integration cluster
 * (make integration-cluster-start).
 */

const { LocalitasClient, CreateAutomationRequest, DAGConfig, Param, TriggerConfig, HTTPSettings, httpNode } = require('../src/index.js');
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

// bodyEndpoint answers at once and keeps each call's body.
function bodyEndpoint() {
  const bodies = [];
  const server = http.createServer((req, res) => {
    let body = '';
    req.on('data', (c) => { body += c; });
    req.on('end', () => {
      bodies.push(body);
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end('{"ok":true}');
    });
  });
  return new Promise((resolve) => server.listen(0, lanIP(), () => resolve({
    bodies, url: `http://${server.address().address}:${server.address().port}`, close: () => new Promise((r) => server.close(r)),
  })));
}

async function main() {
  const n1 = new LocalitasClient(integNodeURL(1)).withToken(INTEG_TOKEN);
  const n2 = new LocalitasClient(integNodeURL(2)).withToken(INTEG_TOKEN);
  const ep = await bodyEndpoint();
  const name = `node_params_${Date.now()}`;
  const auto = await n1.automation().create(new CreateAutomationRequest({
    name, triggerType: 'manual', isEnabled: true, triggerConfig: new TriggerConfig({}),
    dagConfig: new DAGConfig({
      dagId: name,
      nodes: [httpNode('forecast', 'any_node', new HTTPSettings({
        url: `${ep.url}/forecast`, method: 'POST', maxRetries: 0, timeoutMs: 30000,
        body: { city: '{{params.city}}', days: '{{params.days}}', by: '{{run.triggered_by}}' },
      }))],
      params: { city: new Param('string', { default: 'Paris' }), days: new Param('integer', { default: 7, minimum: 1, maximum: 30 }) },
    }),
  }));
  try {
    const run = await n1.automation().trigger(auto.id, { conf: { city: 'Lyon' }, idempotencyKey: name });
    assert.deepStrictEqual(run.event_data, { city: 'Lyon', days: 7 });
    const again = await n2.automation().trigger(auto.id, { conf: { city: 'Lyon' }, idempotencyKey: name });
    assert.strictEqual(again.id, run.id);
    await assert.rejects(n2.automation().trigger(auto.id, { conf: { city: 'Nice' }, idempotencyKey: name }), (e) => e.statusCode === 409);
    await assert.rejects(n1.automation().trigger(auto.id, { conf: { days: 99 } }), (e) => e.statusCode === 400 && /over maximum 30/.test(e.message));
    const done = await n2.automation().waitForRun(run.id, { timeout: 120000 });
    assert.strictEqual(done.status, 'completed');
    assert.deepStrictEqual(ep.bodies.map((b) => JSON.parse(b)), [{ city: 'Lyon', days: '7', by: 'manual' }]);
    console.log('  PASS: a keyed trigger with a conf makes one run whose task gets the rendered params');
  } catch (e) {
    console.error(`  FAIL: params — ${e.stack || e.message}`);
    process.exitCode = 1;
  } finally {
    await n1._do('DELETE', `/apps/automation/api/automations/${auto.id}`);
    await ep.close();
  }
}

main();
