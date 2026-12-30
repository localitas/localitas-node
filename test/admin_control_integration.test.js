/**
 * An admin of the cluster fixes a person's automation through the Node SDK
 * on the integration cluster: bob makes one through one node; through the
 * other alice, an admin, finds it in Everyone's with bob as its owner,
 * opens it under admin control and starts it, the run acting as bob; the
 * audit log holds what she did, bob reads it through myAudit, and bob may
 * not read the whole log. Run through core's make test-localitas-node.
 */

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');
const { LocalitasClient, APIError } = require('../src/index.js');
const { integNodeURL } = require('./integ_env.js');

const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';
const BOB_TOKEN = 'lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222';
const ALICE_ID = '01KCN0000000000000000000A1';
const BOB_ID = '01KCN0000000000000000000B2';

describe('an admin controls a person\'s automation through the Node SDK', () => {
  const alice = new LocalitasClient(integNodeURL(2), INTEG_TOKEN);
  const bob = new LocalitasClient(integNodeURL(1), BOB_TOKEN);
  let auto;

  before(async () => {
    const name = `node_admin_control_${Date.now()}`;
    auto = await bob._do('POST', '/apps/automation/api/automations', {
      name, trigger_type: 'manual', trigger_config: {}, is_enabled: true,
      dag_config: { dag_id: name, name, nodes: [{ node_id: 'call', node_type: 'http-api', execution_strategy: 'any_node',
        metadata: { url: '/apps/automation/api/scheduler', method: 'GET', max_retries: 0, timeout_ms: 30000 } }] },
    });
  });
  after(async () => {
    if (auto) await bob._do('DELETE', `/apps/automation/api/automations/${auto.id}`);
  });

  it('finds, opens and starts bob\'s automation, recorded', async () => {
    const a = alice.automation();
    const found = (await a.listEveryones()).find((x) => x.id === auto.id);
    assert.ok(found, 'bob\'s automation is in Everyone\'s');
    assert.strictEqual(found.owner.id, BOB_ID);
    assert.strictEqual(found.owner.state, 'active');
    assert.ok(!(await a.listEveryones(true)).some((x) => x.id === auto.id), 'bob is not away');

    const seen = await a.get(auto.id);
    assert.strictEqual(seen.admin_control, true);
    assert.strictEqual(seen.access, 'admin');
    const run = await a.trigger(auto.id);
    const done = await a.waitForRun(run.id, { timeout: 120000 });
    assert.strictEqual(done.owner_id, BOB_ID);

    const { entries } = await alice.auditLog({ app: 'automation', resourceId: auto.id });
    const actions = new Set(entries.map((e) => e.action));
    assert.ok(actions.has('automation.view') && actions.has('automation.trigger'), JSON.stringify(entries));
    assert.ok(entries.every((e) => e.actor_id === ALICE_ID && e.owner_id === BOB_ID));
    assert.strictEqual((await bob.myAudit({ resourceId: auto.id })).entries.length, entries.length);
    await assert.rejects(bob.auditLog(), (err) => err instanceof APIError && err.statusCode === 403);
  });

  // Disabling a person end to end is the Go SDK's suite, which runs alone:
  // node --test runs the files at once, beside others using bob's token.
  it('refuses a disable by a non-admin, of oneself and of no one', async () => {
    await assert.rejects(bob.disableUser(ALICE_ID), (err) => err instanceof APIError && err.statusCode === 403);
    for (const who of [ALICE_ID, '01KCN00000000000000000NONE']) {
      await assert.rejects(alice.disableUser(who), (err) => err instanceof APIError && err.statusCode === 409);
    }
    await assert.rejects(alice.enableUser(BOB_ID), (err) => err instanceof APIError && err.statusCode === 409);
    assert.ok((await alice.listUsers()).some((u) => u.id === BOB_ID && !u.disabled_at));
  });
});
