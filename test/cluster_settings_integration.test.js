/**
 * A value set through one node of the integration cluster is awaited on the
 * other, which answers once it runs it, compared as it runs it. Requires the
 * integration cluster; core's make test-localitas-node names its nodes
 * (INTEG_NODE1_URL, INTEG_NODE2_URL).
 */

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');
const { LocalitasClient, APIError } = require('../src/index');
const { integNodeURL } = require('./integ_env.js');

// The integration cluster's seeded API token for alice@test.local, an admin
// (core seeds/005_integ_api_token.sql).
const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';
const KEY = 'core.supervise.not_ready_alarm';

describe('awaitClusterSetting', () => {
  const node1 = new LocalitasClient(integNodeURL(1), INTEG_TOKEN);
  const node2 = new LocalitasClient(integNodeURL(2), INTEG_TOKEN);
  let runsBefore;

  before(async () => {
    runsBefore = (await node2.clusterSetting(KEY)).running;
    assert.notStrictEqual(runsBefore, '59m0s', `node 2 already runs ${KEY} 59m`);
  });
  after(async () => {
    await node1.resetClusterSetting(KEY);
    for (const node of [node1, node2]) {
      await node.awaitClusterSetting(KEY, runsBefore, { timeout: 60000 });
    }
  });

  it('answers through the other node once it runs the value, and times out on a value no one sets', async () => {
    const start = Date.now();
    await assert.rejects(node2.awaitClusterSetting(KEY, '59m', { timeout: 700 }), /Timeout waiting for the node to run/);
    assert.ok(Date.now() - start >= 600, `timed out after ${Date.now() - start}ms, want at 700ms`);

    await node1.setClusterSetting(KEY, '59m');
    const got = await node2.awaitClusterSetting(KEY, '59m', { timeout: 60000 });
    assert.strictEqual(got.reached, true);
    assert.strictEqual(got.set, true);
    assert.strictEqual(got.running, '59m0s');
  });

  it('refuses an undeclared key and a value the key refuses at once', async () => {
    for (const [key, value, status] of [['core.nope', 1, 404], [KEY, '10ms', 400], [KEY, 17, 400]]) {
      const start = Date.now();
      await assert.rejects(node2.awaitClusterSetting(key, value, { timeout: 60000 }),
        (e) => e instanceof APIError && e.statusCode === status);
      assert.ok(Date.now() - start < 5000, `${key} ${value} took ${Date.now() - start}ms`);
    }
  });
});
