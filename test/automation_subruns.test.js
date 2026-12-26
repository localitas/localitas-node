const {
  CreateAutomationRequest, DAGConfig, TriggerConfig, HTTPSettings, httpNode, appCall,
  RunAutomation, runAutomationNode, deadline, callback,
} = require('../src/index');
const { describe, it } = require('node:test');
const assert = require('node:assert');

const wire = (v) => JSON.parse(JSON.stringify(v));

function parent() {
  return new CreateAutomationRequest({
    name: 'parent',
    triggerType: 'manual',
    isEnabled: true,
    triggerConfig: new TriggerConfig({
      deadlines: [deadline('queued_at', '30m', { notify: 'flash' }), deadline('started_at', '2h', { automationId: 'auto_alert' })],
      onFailure: callback('auto_alert'),
      onRetry: callback('auto_alert', { tasks: ['prep'] }),
    }),
    dagConfig: new DAGConfig({
      dagId: 'parent',
      nodes: [
        httpNode('prep', 'any_node', new HTTPSettings({ app: appCall('weather', '/api/prep') })),
        runAutomationNode('kid', 'any_node', new RunAutomation('auto_child', {
          conf: { city: '{{prep.response.city}}' }, wait: true, allowedStates: ['completed'], onParentEnd: 'abandon', timeout: '2h',
        }), { dependencies: ['prep'] }),
      ],
    }),
  });
}

describe('run_automation, deadlines and callbacks', () => {
  it('build the JSON core reads', () => {
    const body = wire(parent());
    const kid = body.dag_config.nodes[1];
    assert.strictEqual(kid.node_type, 'run_automation');
    assert.deepStrictEqual(kid.dependencies, ['prep']);
    assert.deepStrictEqual(kid.metadata, {
      automation_id: 'auto_child', conf: { city: '{{prep.response.city}}' }, wait: true, allowed_states: ['completed'],
      on_parent_end: 'abandon', timeout: '2h',
    });
    assert.deepStrictEqual(body.trigger_config.deadlines, [
      { reference: 'queued_at', interval: '30m', notify: 'flash' },
      { reference: 'started_at', interval: '2h', automation_id: 'auto_alert' },
    ]);
    assert.deepStrictEqual(body.trigger_config.on_failure, { automation_id: 'auto_alert' });
    assert.deepStrictEqual(body.trigger_config.on_retry, { automation_id: 'auto_alert', tasks: ['prep'] });
    assert.ok(!('on_success' in body.trigger_config));
    assert.deepStrictEqual(wire(runAutomationNode('k', 'any_node', new RunAutomation('a'))).metadata, { automation_id: 'a' });
  });

  it('refuse what core refuses', () => {
    const cases = {
      'no automation': () => new RunAutomation(''),
      'conf a list': () => new RunAutomation('a', { conf: [1] }),
      'states without wait': () => new RunAutomation('a', { failedStates: ['failed'] }),
      'unknown state': () => new RunAutomation('a', { wait: true, allowedStates: ['success'] }),
      'state twice': () => new RunAutomation('a', { wait: true, allowedStates: ['failed', 'failed'] }),
      'in both': () => new RunAutomation('a', { wait: true, allowedStates: ['failed'], failedStates: ['failed'] }),
      policy: () => new RunAutomation('a', { wait: true, onParentEnd: 'request_cancel' }),
      timeout: () => new RunAutomation('a', { wait: true, timeout: 'soon' }),
      'unknown field': () => new RunAutomation('a', { nope: 1 }),
      reference: () => deadline('fixed', '5m', { notify: 'flash' }),
      interval: () => deadline('queued_at', 'soon', { notify: 'flash' }),
      notify: () => deadline('queued_at', '5m', { notify: 'loud' }),
      'does nothing': () => deadline('queued_at', '5m'),
      'deadline twice': () => new TriggerConfig({ deadlines: [deadline('queued_at', '5m', { notify: 'flash' }), deadline('queued_at', '5m', { notify: 'flash' })] }),
      'callback target': () => callback(''),
      'callback task twice': () => callback('a', { tasks: ['x', 'x'] }),
      'not a callback': () => new TriggerConfig({ onFailure: 'a' }),
      'not a run': () => runAutomationNode('k', 'any_node', { automation_id: 'a' }),
    };
    for (const [name, build] of Object.entries(cases)) {
      assert.throws(build, (err) => err instanceof TypeError || err instanceof RangeError, name);
    }
  });
});
