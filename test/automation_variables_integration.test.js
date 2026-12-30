/**
 * Integration test for automation variables and the backfill dry run: a
 * variable set through one node is read by a run's task through the other,
 * the owner's over the cluster's; a dry run lists what a backfill would make
 * and makes nothing. Requires the integration cluster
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

function hourAgo(n) {
  const d = new Date();
  d.setUTCMinutes(0, 0, 0);
  return new Date(d.getTime() - n * 3600 * 1000).toISOString().replace('.000Z', 'Z');
}

async function variables(n1, n2) {
  const ep = await bodyEndpoint();
  const name = `node_city_${Date.now()}`;
  const cluster = await n1.automation().setVariable(name, 'Paris', { cluster: true });
  const mine = await n1.automation().setVariable(name, 'Lyon', { description: 'where' });
  const auto = await n1.automation().create(new CreateAutomationRequest({
    name, triggerType: 'manual', isEnabled: true, triggerConfig: new TriggerConfig({}),
    dagConfig: new DAGConfig({
      dagId: name,
      nodes: [httpNode('call', 'any_node', new HTTPSettings({
        url: `${ep.url}/call`, method: 'POST', maxRetries: 0, timeoutMs: 30000, body: { city: `{{var.${name}}}`, days: '{{params.days}}' },
      }))],
      params: { days: new Param('integer', { default: 7 }) },
    }),
  }));
  try {
    assert.deepStrictEqual([mine.scope, cluster.scope], ['user', 'cluster']);
    const listed = await n2.automation().listVariables();
    assert.ok(listed.variables.some((v) => v.name === name && v.value === 'Lyon'));
    assert.ok(listed.cluster.some((v) => v.name === name && v.value === 'Paris'));
    await assert.rejects(n2.automation().setVariable(name, 'x'), (e) => e.statusCode === 409);
    await assert.rejects(n1.automation().setVariable(`${name}_token`, 'x'), (e) => e.statusCode === 400);
    const runOnce = async (want) => {
      const run = await n2.automation().trigger(auto.id);
      assert.strictEqual((await n1.automation().waitForRun(run.id, { timeout: 120000 })).status, 'completed');
      assert.deepStrictEqual(JSON.parse(ep.bodies[ep.bodies.length - 1]), want);
    };
    await runOnce({ city: 'Lyon', days: 7 });
    await n2.automation().updateVariable(mine.id, name, 'Nice');
    await runOnce({ city: 'Nice', days: 7 });
    await n2.automation().deleteVariable(mine.id);
    await runOnce({ city: 'Paris', days: 7 });
    console.log('  PASS: a task read the owner\'s variable over the cluster\'s, each change at the next run');
  } finally {
    await n1._do('DELETE', `/apps/automation/api/automations/${auto.id}`);
    await n1.automation().deleteVariable(cluster.id, { cluster: true });
    await ep.close();
  }
}

async function dryRun(n1, n2) {
  const ep = await bodyEndpoint();
  const name = `node_dry_run_${Date.now()}`;
  const auto = await n1._do('POST', '/apps/automation/api/automations', {
    name, description: 'node sdk dry run test', trigger_type: 'periodic', is_enabled: true,
    trigger_config: { periodic: { schedule: '0 * * * *', timezone: 'UTC' } },
    dag_config: { dag_id: name, name, description: '', nodes: [{ node_id: 'work', node_type: 'http-api', execution_strategy: 'any_node', metadata: { url: `${ep.url}/work`, method: 'POST', max_retries: 0, timeout_ms: 600000 } }] },
  });
  try {
    const plan = await n2.automation().dryRunBackfill(auto.id, hourAgo(3), hourAgo(1));
    assert.deepStrictEqual([plan.total, plan.skipped, plan.slots.map((s) => s.action)], [3, 0, ['create', 'create', 'create']]);
    assert.deepStrictEqual(await n1.automation().listBackfills(auto.id), []);
    await assert.rejects(n1.automation().dryRunBackfill(auto.id, hourAgo(1), hourAgo(3)), (e) => e.statusCode === 400);
    console.log('  PASS: a dry run listed the three slots and made nothing');
  } finally {
    await n1._do('DELETE', `/apps/automation/api/automations/${auto.id}`);
    await ep.close();
  }
}

async function main() {
  const n1 = new LocalitasClient(integNodeURL(1)).withToken(INTEG_TOKEN);
  const n2 = new LocalitasClient(integNodeURL(2)).withToken(INTEG_TOKEN);
  try {
    await variables(n1, n2);
    await dryRun(n1, n2);
  } catch (e) {
    console.error(`  FAIL: variables and dry run — ${e.stack || e.message}`);
    process.exitCode = 1;
  }
}

main();
