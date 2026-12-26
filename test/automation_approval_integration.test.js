/**
 * Integration test for human approval: alice's automation asks bob, who is
 * told, lists it and answers through the other node. Requires the
 * integration cluster (make integration-cluster-start).
 */

const { LocalitasClient, PubSubWS, Approval, Param, approvalNode } = require('../src/index.js');
const assert = require('assert');

const { integNodeURL, integNodeWSURL } = require('./integ_env.js');

const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';
const BOB_TOKEN = 'lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222';
const BOB_ID = '01KCN0000000000000000000B2';
const NOTIFICATIONS = 'localitas_global_notifications';

let passed = 0;
let failed = 0;

async function test(name, fn) {
  try {
    await fn();
    console.log(`  PASS: ${name}`);
    passed++;
  } catch (e) {
    console.error(`  FAIL: ${name} — ${e.stack || e.message}`);
    failed++;
  }
}

// toldOf resolves once bob is told the approval of runId waits for him,
// from the watch's start on.
function toldOf(ps, channel, noted) {
  const heard = new Set();
  const waiters = [];
  ps.watch(channel, noted, (msg) => {
    let hint;
    try { hint = JSON.parse(msg.value); } catch { return; }
    if (hint.type !== 'approval') return;
    heard.add(hint.item_id);
    for (const w of waiters.splice(0)) w();
  });
  return (runId) => new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`bob was never told run ${runId}'s approval waits for him`)), 120000);
    const check = () => {
      if (heard.has(runId)) {
        clearTimeout(timer);
        resolve();
      } else {
        waiters.push(check);
      }
    };
    check();
  });
}

async function main() {
  console.log('localitas-node automation approval integration tests\n');

  await test('bob answers alice\'s approval through the other node', async () => {
    const alice = new LocalitasClient(integNodeURL(1)).withToken(INTEG_TOKEN);
    const bob = new LocalitasClient(integNodeURL(2)).withToken(BOB_TOKEN);
    const name = `node_approval_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`;
    const ask = approvalNode('approve', 'any_node', new Approval({
      subject: 'Ship it?', body: 'Asked by {{run.id}}.', options: ['Ship', 'Hold'],
      params: { reason: new Param('string', { minLength: 3, required: true }) }, assignedUsers: [BOB_ID],
    }));
    const auto = await alice._do('POST', '/apps/automation/api/automations', {
      name, trigger_type: 'manual', trigger_config: {}, is_enabled: true,
      dag_config: { dag_id: name, name, nodes: [JSON.parse(JSON.stringify(ask))] },
    });
    const channel = `user:${BOB_ID}`;
    const noted = await bob.cache(NOTIFICATIONS).pubSub(channel).lastSeq();
    const ps = new PubSubWS({ url: `${integNodeWSURL(2)}/apps/cache/ws/${NOTIFICATIONS}`, token: BOB_TOKEN });
    try {
      const told = toldOf(ps, channel, noted);
      const run = await alice.automation().trigger(auto.id);
      await told(run.id);
      const pending = (await bob.automation().listPendingApprovals()).filter((p) => p.run_id === run.id);
      assert.strictEqual(pending.length, 1, JSON.stringify(pending));
      assert.deepStrictEqual([pending[0].task_id, pending[0].subject, pending[0].body], ['approve', 'Ship it?', `Asked by ${run.id}.`]);
      assert.deepStrictEqual((await alice.automation().listPendingApprovals()).filter((p) => p.run_id === run.id), []);

      await assert.rejects(bob.automation().respond(run.id, 'approve', { chosen: ['Hold'], params: { reason: 'no' } }), (e) => e.statusCode === 400);
      await assert.rejects(bob.automation().respond(run.id, 'approve', {}), TypeError);
      const res = await bob.automation().respond(run.id, 'approve', { chosen: ['Hold'], params: { reason: 'wait for QA' } });
      assert.deepStrictEqual([res.output.chosen, res.output.params, res.output.responded_by, res.output.timedout],
        [['Hold'], { reason: 'wait for QA' }, BOB_ID, false]);
      const done = await alice.automation().waitForRun(run.id, { timeout: 120000 });
      assert.strictEqual(done.status, 'completed');
      await assert.rejects(bob.automation().respond(run.id, 'approve', { chosen: ['Ship'], params: { reason: 'changed my mind' } }), (e) => e.statusCode === 409);
    } finally {
      ps.close();
      await alice._do('DELETE', `/apps/automation/api/automations/${auto.id}`);
    }
  });

  console.log(`\n${passed} passed, ${failed} failed`);
  if (failed > 0) process.exit(1);
}

main();
