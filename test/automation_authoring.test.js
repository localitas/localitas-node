const {
  CreateAutomationRequest, DAGConfig, TriggerConfig, HTTPSettings, httpNode, appCall,
  Branch, branchNode, when, group, TRIGGER_RULES, COMPLETION_SKIPPED,
} = require('../src/index');
const { describe, it } = require('node:test');
const assert = require('node:assert');

const wire = (v) => JSON.parse(JSON.stringify(v));
const call = (id, path, fields) => httpNode(id, 'any_node', new HTTPSettings({ app: appCall('ops', path) }), fields);

function deploy() {
  return new CreateAutomationRequest({
    name: 'deploy',
    triggerType: 'manual',
    isEnabled: true,
    triggerConfig: new TriggerConfig({}),
    dagConfig: new DAGConfig({
      dagId: 'deploy',
      groups: [group('etl', { tooltip: 'the pipeline' })],
      nodes: [
        call('create', '/cluster'),
        call('fetch', '/status', { dependencies: ['create'], group: 'etl.extract' }),
        branchNode('pick', 'any_node', new Branch({
          cases: [
            { when: when('{{fetch.response.env}}', '==', 'prod'), follow: ['deploy'] },
            { when: when('{{fetch.response.n}}', 'in', [1, 2]), follow: [] },
          ],
          default: ['skip'],
        }), { dependencies: ['fetch'] }),
        call('deploy', '/deploy', { dependencies: ['pick'] }),
        call('skip', '/skip', { dependencies: ['pick'] }),
        call('join', '/join', { dependencies: ['deploy', 'skip'], triggerRule: 'none_failed_min_one_success' }),
        call('delete', '/cluster', { dependencies: ['join'], teardownFor: ['create'], onFailureFailRun: true }),
      ],
    }),
  });
}

describe('automation authoring', () => {
  it('puts groups, teardowns, branches and the new rules on the wire as core reads them', () => {
    const dag = wire(deploy()).dag_config;
    const nodes = Object.fromEntries(dag.nodes.map((n) => [n.node_id, n]));
    assert.deepStrictEqual(dag.groups, [{ group_id: 'etl', tooltip: 'the pipeline' }]);
    assert.strictEqual(nodes.fetch.group, 'etl.extract');
    assert.deepStrictEqual(nodes.delete.teardown_for, ['create']);
    assert.strictEqual(nodes.delete.on_failure_fail_run, true);
    assert.strictEqual(nodes.join.trigger_rule, 'none_failed_min_one_success');
    assert.strictEqual(nodes.pick.node_type, 'branch');
    assert.deepStrictEqual(nodes.pick.metadata, {
      cases: [
        { when: { value: '{{fetch.response.env}}', op: '==', literal: 'prod' }, follow: ['deploy'] },
        { when: { value: '{{fetch.response.n}}', op: 'in', literal: [1, 2] }, follow: [] },
      ],
      default: ['skip'],
    });
    for (const unset of ['group', 'teardown_for', 'on_failure_fail_run']) assert.ok(!(unset in nodes.create), unset);
    assert.ok(!('groups' in wire(new DAGConfig({ dagId: 'x', nodes: [call('a', '/a')] }))));
    assert.deepStrictEqual(when('{{a.b}}', 'exists'), { value: '{{a.b}}', op: 'exists' });
  });

  it('takes every Airflow trigger rule', () => {
    assert.deepStrictEqual([...TRIGGER_RULES].sort(), ['all_done', 'all_failed', 'all_skipped', 'all_success', 'always',
      'none_failed', 'none_failed_min_one_success', 'none_skipped', 'one_failed', 'one_success']);
    for (const rule of TRIGGER_RULES) call('t', '/t', { triggerRule: rule });
    assert.strictEqual(COMPLETION_SKIPPED, 'skipped');
  });

  it('refuses what core would refuse, when built', () => {
    const cases = {
      rule: () => call('t', '/t', { triggerRule: 'one_done_maybe' }),
      group: () => call('t', '/t', { group: 'etl..x' }),
      'fail run off a teardown': () => call('t', '/t', { onFailureFailRun: true }),
      'teardown rule': () => call('t', '/t', { teardownFor: ['s'], triggerRule: 'all_done' }),
      'teardown of itself': () => call('t', '/t', { teardownFor: ['t'] }),
      'teardown not a list': () => call('t', '/t', { teardownFor: 's' }),
      'no template': () => when('prod', '==', 'prod'),
      op: () => when('{{a.b}}', '~', 'x'),
      'lt string': () => when('{{a.b}}', '<', '10'),
      'in empty': () => when('{{a.b}}', 'in', []),
      'in object': () => when('{{a.b}}', 'in', [{ x: 1 }]),
      'exists literal': () => when('{{a.b}}', 'exists', 'x'),
      'eq list': () => when('{{a.b}}', '==', [1]),
      'no cases': () => new Branch({ cases: [] }),
      'follow not a list': () => new Branch({ cases: [{ when: when('{{a.b}}', 'exists'), follow: 'x' }] }),
      'unknown branch key': () => new Branch({ cases: [{ when: when('{{a.b}}', 'exists'), follow: [] }], otherwise: [] }),
      'branch type': () => branchNode('b', 'any_node', { cases: [] }),
      'group id': () => group('g h'),
      'groups type': () => new DAGConfig({ dagId: 'x', nodes: [], groups: ['etl'] }),
    };
    for (const [name, build] of Object.entries(cases)) {
      assert.throws(build, TypeError, name);
    }
  });
});
