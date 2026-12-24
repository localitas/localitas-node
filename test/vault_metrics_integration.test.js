/**
 * Vault sharing and IDs, and time-series queries, through both nodes of the
 * integration cluster. Requires the integration cluster; core's make
 * test-localitas-node names its nodes (INTEG_NODE1_URL, INTEG_NODE2_URL).
 */

const { describe, it, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert');
const { LocalitasClient, APIError } = require('../src/index');
const { integNodeURL } = require('./integ_env.js');

// The integration cluster's seeded API tokens for alice@test.local, an
// admin (core seeds/005_integ_api_token.sql), and bob, the second test user
// (seeds/006_integ_api_token_bob.sql).
const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';
const BOB_TOKEN = 'lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222';
const BOB_ID = '01KCN0000000000000000000B2';

const unique = (prefix) => `${prefix}_${process.hrtime.bigint()}`;
const MINUTE = 60 * 1000;

describe('vault sharing and IDs', () => {
  const alice = new LocalitasClient(integNodeURL(1), INTEG_TOKEN);
  const bob = new LocalitasClient(integNodeURL(2), BOB_TOKEN);
  let cred;
  let publicId;

  beforeEach(async () => {
    cred = await alice.vaultCreateCredential(unique('shared'), { data: { password: 's3cret' } });
    publicId = cred.public_id;
  });
  afterEach(async () => {
    await alice.vaultDeleteCredential(publicId);
  });

  it('shares with a user and stops', async () => {
    assert.deepStrictEqual(await alice.vaultListMembers(publicId), []);
    await alice.vaultAddMember(publicId, { userId: BOB_ID, permission: 'read' });
    assert.deepStrictEqual(await alice.vaultListMembers(publicId), [{ user_id: BOB_ID, permission: 'read' }]);
    assert.deepStrictEqual(await bob.vaultGetSecrets(publicId), { password: 's3cret' });

    await alice.vaultRemoveMember(publicId, { userId: BOB_ID });
    assert.deepStrictEqual(await alice.vaultListMembers(publicId), []);
    await assert.rejects(bob.vaultGetSecrets(publicId), APIError);
  });

  it('gives a credential a new ID that names it on every node', async () => {
    const old = publicId;
    publicId = await alice.vaultRegenerateId(old);
    assert.notStrictEqual(publicId, old);
    const onNode2 = new LocalitasClient(integNodeURL(2), INTEG_TOKEN);
    assert.strictEqual((await onNode2.vaultGetCredential(publicId)).name, cred.name);
    assert.deepStrictEqual(await onNode2.vaultGetSecrets(publicId), { password: 's3cret' });
    await assert.rejects(onNode2.vaultGetCredential(old), APIError);
  });
});

describe('queryMetrics', () => {
  it('reads through one node the points written through the other', async () => {
    const metric = unique('sdk.node.query');
    const writer = new LocalitasClient(integNodeURL(1), INTEG_TOKEN);
    const reader = new LocalitasClient(integNodeURL(2), INTEG_TOKEN);
    const at = new Date(Math.floor(Date.now() / 1000) * 1000 - MINUTE);
    const accepted = await writer.ingestMetrics([
      { name: metric, value: 1.5, type: 'gauge', tags: { host: 'a' }, timestamp: at.toISOString() },
      { name: metric, value: 2.5, type: 'gauge', tags: { host: 'b' }, timestamp: at.toISOString() },
    ]);
    assert.strictEqual(accepted, 2);

    const from = new Date(at.getTime() - 5 * MINUTE);
    const series = await reader.queryMetrics(metric, { from, to: new Date(at.getTime() + 5 * MINUTE) });
    assert.deepStrictEqual(series.map((s) => [s.tags.host, s.points.map((p) => p.value)]).sort(), [['a', [1.5]], ['b', [2.5]]]);

    const onlyB = await reader.queryMetrics(metric, { from, tags: { host: 'b' } });
    assert.deepStrictEqual(onlyB.map((s) => [s.metric, s.tags, s.points.map((p) => p.value)]), [[metric, { host: 'b' }, [2.5]]]);

    assert.deepStrictEqual(await reader.queryMetrics(metric, { from: new Date(at.getTime() + MINUTE) }), []);
  });
});
