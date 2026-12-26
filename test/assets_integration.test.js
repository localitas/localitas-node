/**
 * Assets through the Node SDK against the integration cluster, through both
 * nodes: an update keyed by its Idempotency-Key is recorded once and runs
 * the asset's consumer; a task naming the asset in its outlets updates it.
 * Run through core's make test-localitas-node.
 */

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');
const http = require('node:http');
const os = require('node:os');
const { LocalitasClient, AssetTrigger, TriggerConfig, CreateAutomationRequest, DAGConfig, httpNode, HTTPSettings } = require('../src/index.js');
const { integNodeURL } = require('./integ_env.js');

const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';

function lanIP() {
  for (const addrs of Object.values(os.networkInterfaces())) {
    for (const a of addrs || []) {
      if (a.family === 'IPv4' && !a.internal && !a.address.startsWith('169.254.')) return a.address;
    }
  }
  throw new Error('no LAN address: core refuses a loopback URL');
}

describe('assets through the Node SDK', () => {
  const n1 = new LocalitasClient(integNodeURL(1), INTEG_TOKEN).automation();
  const n2 = new LocalitasClient(integNodeURL(2), INTEG_TOKEN).automation();
  const bodies = [];
  const waiters = [];
  let server;
  let url;
  const cleanup = [];
  const nextCall = () => (bodies.length ? Promise.resolve(bodies.shift()) : new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('never: the consumer\'s call')), 120000);
    waiters.push((b) => { clearTimeout(timer); resolve(b); });
  }));

  before(async () => {
    server = http.createServer((req, res) => {
      let raw = '';
      req.on('data', (c) => { raw += c; });
      req.on('end', () => {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{}');
        if (req.url !== '/consume') return;
        const body = JSON.parse(raw || '{}');
        if (waiters.length) waiters.shift()(body); else bodies.push(body);
      });
    });
    await new Promise((resolve) => server.listen(0, lanIP(), resolve));
    url = 'http://' + lanIP() + ':' + server.address().port;
  });
  after(async () => {
    for (const fn of cleanup.reverse()) await fn().catch(() => {});
    server.closeAllConnections();
    await new Promise((resolve) => server.close(resolve));
  });

  it('records a keyed update once, runs the consumer, and a producer task updates the asset', async () => {
    const suffix = String(process.hrtime.bigint());
    const asset = await n1.createAsset('node_asset_' + suffix);
    cleanup.push(() => n1.deleteAsset(asset.id));
    const consumerName = 'node_asset_consumer_' + suffix;
    const consumer = await n1.create(new CreateAutomationRequest({
      name: consumerName, triggerType: 'asset', isEnabled: true,
      triggerConfig: new TriggerConfig({ asset: new AssetTrigger({ any: [asset.id] }) }),
      dagConfig: new DAGConfig({ dagId: consumerName, nodes: [httpNode('call', 'any_node', new HTTPSettings({ url: url + '/consume', method: 'POST', maxRetries: 0 }))] }),
    }));
    cleanup.push(() => n1._client._do('DELETE', '/apps/automation/api/automations/' + consumer.id));

    const key = 'node-load-' + suffix;
    const first = await n2.emitAssetEvent(asset.id, { rows: 9 }, { idempotencyKey: key });
    const again = await n1.emitAssetEvent(asset.id, { rows: 9 }, { idempotencyKey: key });
    assert.strictEqual(again.id, first.id);
    const body = await nextCall();
    assert.strictEqual(body.assets[asset.name].event.id, first.id);

    const producerName = 'node_asset_producer_' + suffix;
    const producer = await n1.create(new CreateAutomationRequest({
      name: producerName, triggerType: 'manual', isEnabled: true,
      dagConfig: new DAGConfig({ dagId: producerName, nodes: [httpNode('load', 'any_node', new HTTPSettings({ url: url + '/load', method: 'POST', maxRetries: 0 }), { outlets: [asset.id] })] }),
    }));
    cleanup.push(() => n1._client._do('DELETE', '/apps/automation/api/automations/' + producer.id));
    const run = await n2.trigger(producer.id);
    const done = await n1.waitForRun(run.id, { timeout: 120000 });
    assert.strictEqual(done.status, 'completed');
    const events = await n2.listAssetEvents(asset.id);
    assert.deepStrictEqual(events.map((e) => [e.run_id || '', e.task_id || '']), [[run.id, 'load'], ['', '']]);
    const second = await nextCall();
    assert.strictEqual(second.assets[asset.name].event.run_id, run.id);
    const detail = await n2.getAsset(asset.id);
    assert.deepStrictEqual([detail.producers.map((p) => p.id), detail.consumers.map((c) => c.id)], [[producer.id], [consumer.id]]);
  });
});
