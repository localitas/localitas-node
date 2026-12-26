const { LocalitasClient, APIError, AssetTrigger, TriggerConfig, allOf, anyOf, httpNode, HTTPSettings } = require('../src/index');
const http = require('http');
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');

const ASSETS = '/apps/automation/api/assets';

// A real HTTP server standing in for core: it records every call (method,
// path, headers, body) and answers through `answer`.
function recordingCore(answer) {
  const state = { calls: [], url: '', server: null };
  state.server = http.createServer((req, res) => {
    let raw = '';
    req.on('data', (c) => { raw += c; });
    req.on('end', () => {
      const call = { method: req.method, path: req.url, headers: req.headers, body: raw ? JSON.parse(raw) : null };
      state.calls.push(call);
      const [status, payload] = answer(call);
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end(payload === null ? '' : JSON.stringify(payload));
    });
  });
  return state;
}

describe('assets through the SDK', () => {
  const asset = { id: 'asset_1', name: 'orders', kind: 'data' };
  const core = recordingCore((call) => {
    const route = `${call.method} ${call.path.split('?')[0]}`;
    switch (route) {
      case `POST ${ASSETS}`: return [201, asset];
      case `GET ${ASSETS}`: return [200, { assets: [asset] }];
      case `GET ${ASSETS}/asset_1`: return [200, { ...asset, producers: [], consumers: [{ id: 'auto_1', name: 'c' }] }];
      case `DELETE ${ASSETS}/asset_1`: return [204, null];
      case `POST ${ASSETS}/asset_1/events`:
        return call.body && call.body.data && call.body.data.rows === 4 ? [409, { error: 'the Idempotency-Key was used' }] : [201, { id: 7, asset_id: 'asset_1' }];
      case `GET ${ASSETS}/asset_1/events`: return [200, { events: [{ id: 3 }, { id: 2 }] }];
      default: return [404, { error: 'not found' }];
    }
  });
  let a;
  before(async () => {
    await new Promise((r) => core.server.listen(0, '127.0.0.1', r));
    core.url = `http://127.0.0.1:${core.server.address().port}`;
    a = new LocalitasClient(core.url, 'lt_app').automation();
  });
  after(() => core.server.close());
  const last = () => core.calls[core.calls.length - 1];

  it('creates, lists, gets and deletes', async () => {
    assert.deepStrictEqual(await a.createAsset('orders', { uri: 's3://b/orders' }), asset);
    assert.deepStrictEqual(last().body, { name: 'orders', uri: 's3://b/orders' });
    await a.createAsset('inbox', { kind: 'folder', refId: 'dir_1' });
    assert.deepStrictEqual(last().body, { name: 'inbox', kind: 'folder', ref_id: 'dir_1' });
    assert.deepStrictEqual(await a.listAssets(), [asset]);
    assert.strictEqual((await a.getAsset('asset_1')).consumers[0].id, 'auto_1');
    await a.deleteAsset('asset_1');
    assert.strictEqual(last().method, 'DELETE');
  });

  it('emits with its key and data', async () => {
    assert.strictEqual((await a.emitAssetEvent('asset_1', { rows: 3 }, { idempotencyKey: 'load-1' })).id, 7);
    assert.strictEqual(last().headers['idempotency-key'], 'load-1');
    assert.deepStrictEqual(last().body, { data: { rows: 3 } });
    await a.emitAssetEvent('asset_1');
    assert.strictEqual(last().headers['idempotency-key'], undefined);
    assert.deepStrictEqual(last().body, {});
    await assert.rejects(a.emitAssetEvent('asset_1', { rows: 4 }, { idempotencyKey: 'load-1' }),
      (e) => e instanceof APIError && e.statusCode === 409);
  });

  it('pages events', async () => {
    assert.deepStrictEqual((await a.listAssetEvents('asset_1', { before: 4, limit: 2 })).map((e) => e.id), [3, 2]);
    assert.deepStrictEqual(new URLSearchParams(last().path.split('?')[1]).toString(), 'before=4&limit=2');
  });
});

describe('asset triggers', () => {
  it('build core JSON', () => {
    const cfg = new TriggerConfig({ asset: new AssetTrigger({ any: [allOf('a', 'b'), anyOf('c')], batch: true }) });
    assert.deepStrictEqual(JSON.parse(JSON.stringify(cfg)), { asset: { any: [{ all: ['a', 'b'] }, { any: ['c'] }], batch: true } });
    const node = httpNode('load', 'any_node', new HTTPSettings({ url: 'http://10.0.0.5/load', method: 'POST' }), { outlets: ['b'] });
    assert.deepStrictEqual(JSON.parse(JSON.stringify(node)).outlets, ['b']);
  });

  it('refuse bad conditions', () => {
    for (const bad of [{}, { all: ['a'], any: ['b'] }, { any: [''] }, { any: [{ some: ['a'] }] }, { any: [{ all: [] }] }, { any: [7] }, { any: ['a'], batch: 'yes' }]) {
      assert.throws(() => new AssetTrigger(bad), TypeError, JSON.stringify(bad));
    }
    assert.throws(() => httpNode('load', 'any_node', new HTTPSettings({ url: 'http://10.0.0.5/load' }), { outlets: [''] }), TypeError);
  });
});
