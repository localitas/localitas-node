/**
 * Sharing through the Node SDK against the integration cluster: alice
 * shares her automation with bob at read through one node; through the
 * other bob lists it shared with him and is refused a trigger; given write,
 * his trigger runs; the grant removed, nothing is shared with him. Run
 * through core's make test-localitas-node.
 */

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');
const { LocalitasClient, APIError, SHARE_READ, SHARE_WRITE } = require('../src/index.js');
const { integNodeURL } = require('./integ_env.js');

const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';
const BOB_TOKEN = 'lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222';
const BOB_ID = '01KCN0000000000000000000B2';

describe('sharing through the Node SDK', () => {
  const alice = new LocalitasClient(integNodeURL(1), INTEG_TOKEN);
  const bob = new LocalitasClient(integNodeURL(2), BOB_TOKEN).automation();
  let auto;

  before(async () => {
    const name = `node_shared_${Date.now()}`;
    auto = await alice._do('POST', '/apps/automation/api/automations', {
      name, trigger_type: 'manual', trigger_config: {}, is_enabled: true,
      dag_config: { dag_id: name, name, nodes: [{ node_id: 'call', node_type: 'http-api', execution_strategy: 'any_node',
        metadata: { url: '/apps/automation/api/scheduler', method: 'GET', max_retries: 0, timeout_ms: 30000 } }] },
    });
  });
  after(async () => {
    if (auto) await alice._do('DELETE', `/apps/automation/api/automations/${auto.id}`);
  });

  const sharedLevel = async () => {
    const found = (await bob.listShared()).find((a) => a.id === auto.id);
    return found ? found.access : null;
  };

  it('read, then write, then unshared', async () => {
    const a = alice.automation();
    await a.share(auto.id, BOB_ID, SHARE_READ);
    assert.strictEqual(await sharedLevel(), 'read');
    await assert.rejects(bob.trigger(auto.id), (err) => err instanceof APIError && err.statusCode === 403);

    await a.share(auto.id, BOB_ID, SHARE_WRITE);
    const run = await bob.trigger(auto.id);
    const done = await bob.waitForRun(run.id, { timeout: 120000 });
    assert.strictEqual(done.status, 'completed');
    assert.deepStrictEqual((await a.shares(auto.id)).shares.map((s) => [s.user_id, s.level]), [[BOB_ID, 'write']]);

    await a.unshare(auto.id, BOB_ID);
    assert.strictEqual(await sharedLevel(), null);
  });
});
