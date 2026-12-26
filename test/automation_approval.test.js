const { Approval, Param, approvalNode, option } = require('../src/index');
const { describe, it } = require('node:test');
const assert = require('node:assert');

describe('Approval', () => {
  it('serializes to the metadata core decodes', () => {
    const node = approvalNode('approve', 'any_node', new Approval({
      subject: 'Ship {{build.response.version}}?', body: 'Asked by {{run.id}}.',
      options: ['Ship', option('Hold', ['wait'])],
      params: { reason: new Param('string', { default: 'no answer' }) },
      assignedUsers: ['u-bob'], responseTimeout: '24h', defaults: ['Hold'],
    }), { dependencies: ['build'] });
    assert.deepStrictEqual(JSON.parse(JSON.stringify(node)), {
      node_id: 'approve', node_type: 'approval', execution_strategy: 'any_node', dependencies: ['build'],
      metadata: {
        subject: 'Ship {{build.response.version}}?', body: 'Asked by {{run.id}}.',
        options: [{ label: 'Ship', follow: null }, { label: 'Hold', follow: ['wait'] }],
        params: { reason: { type: 'string', default: 'no answer' } },
        assigned_users: ['u-bob'], response_timeout: '24h', defaults: ['Hold'],
      },
    });
  });

  it('refuses what core refuses', () => {
    const two = ['Ship', 'Hold'];
    const cases = {
      'no subject': { options: two },
      'no options': { subject: 'Go?', options: [] },
      'a label twice': { subject: 'Go?', options: ['A', 'A'] },
      'a default not an option': { subject: 'Go?', options: two, defaults: ['Maybe'] },
      'two defaults, single': { subject: 'Go?', options: two, defaults: ['Ship', 'Hold'] },
      'a user twice': { subject: 'Go?', options: two, assignedUsers: ['u', 'u'] },
      'a timeout no duration': { subject: 'Go?', options: two, responseTimeout: 'soon' },
      'an unknown field': { subject: 'Go?', options: two, timeout: '1h' },
      'defaults, a required param': { subject: 'Go?', options: two, defaults: ['Hold'], params: { why: new Param('string', { required: true }) } },
      'a param no Param': { subject: 'Go?', options: two, params: { why: { type: 'string' } } },
    };
    for (const [name, opts] of Object.entries(cases)) {
      assert.throws(() => new Approval(opts), TypeError, name);
    }
    assert.throws(() => approvalNode('approve', 'any_node', { subject: 'Go?' }), TypeError);
    assert.throws(() => option('Ship', ['']), TypeError);
    assert.strictEqual(new Approval({ subject: 'Which?', options: two, multiple: true, defaults: two }).toJSON().multiple, true);
  });
});
