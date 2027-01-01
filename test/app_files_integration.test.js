/**
 * An app's own area of the managed files through both nodes of the
 * integration cluster. Requires the integration cluster; core's make
 * test-localitas-node names its nodes (INTEG_NODE1_URL, INTEG_NODE2_URL).
 */

const { describe, it, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert');
const { LocalitasClient, APIError, ConfigError } = require('../src/index');
const { integNodeURL } = require('./integ_env.js');

// The integration nodes' own token (core.auth.api_token in core's
// config-integration.yaml): core's own calls, which name the app whose area
// they act in, as an app run on the node with localitas run does.
const SYSTEM_TOKEN = 'lt_integsys_529a41042a5a57a7e0c8f39734077565a4c58aa9943766210ebbc20cc11fe8a6';

describe('AppFiles', () => {
  let before;
  beforeEach(() => { before = process.env.LOCALITAS_APP_ID; });
  afterEach(() => {
    if (before === undefined) delete process.env.LOCALITAS_APP_ID;
    else process.env.LOCALITAS_APP_ID = before;
  });

  it("stores, reads and removes in the app's own area through both nodes", async () => {
    const appId = `app_sdknode${String(process.hrtime.bigint()).padStart(21, '0')}`;
    process.env.LOCALITAS_APP_ID = appId;
    const writer = new LocalitasClient(integNodeURL(1)).withToken(SYSTEM_TOKEN).appFiles();
    const reader = new LocalitasClient(integNodeURL(2)).withToken(SYSTEM_TOKEN).appFiles();
    const body = Buffer.from('PMTiles\x03 the bytes of a region');

    const node = await writer.create('Maps', 'region.pmtiles', body);
    assert.strictEqual(node.owner_id, `app:${appId}`);
    assert.strictEqual(node.path, 'Maps/region.pmtiles');
    assert.strictEqual(node.size, body.length);
    const again = await writer.create('Maps', 'region.pmtiles', body);
    assert.strictEqual(again.name, 'region (2).pmtiles');

    assert.deepStrictEqual(await reader.readRange(node.id, 3, 5), body.subarray(3, 8));
    await assert.rejects(reader.readRange(node.id, 0, 0), RangeError);
    assert.strictEqual((await reader.stat(node.id)).id, node.id);

    for (const n of [node, again]) await writer.remove(n.id);
    await assert.rejects(reader.stat(node.id), (e) => e instanceof APIError && e.statusCode === 404);
    await assert.rejects(reader.readRange(node.id, 0, 4), (e) => e instanceof APIError && e.statusCode === 404);
  });

  it('an app with no ID has no area', async () => {
    process.env.LOCALITAS_APP_ID = '';
    const files = new LocalitasClient('http://localhost:1').withToken(SYSTEM_TOKEN).appFiles();
    for (const call of [() => files.create('Maps', 'a.bin', Buffer.from('x')), () => files.stat('x'), () => files.remove('x'), () => files.readRange('x', 0, 1)]) {
      await assert.rejects(call(), ConfigError);
    }
  });
});
