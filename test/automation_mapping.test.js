/**
 * Mapped tasks (expandOver) and weight rules build the wire JSON core
 * reads, what core would refuse is refused when built, and a mark or a
 * clear of one instance sends its map_index, against a real local HTTP
 * server standing in for core.
 */

const http = require('http');
const { test, before, after } = require('node:test');
const assert = require('node:assert');
const {
  LocalitasClient, HTTPSettings, httpNode, appCall, WEIGHT_RULE_UPSTREAM, WEIGHT_RULE_ABSOLUTE,
} = require('../src/index');

const wire = (v) => JSON.parse(JSON.stringify(v));
const call = (id, path, fields) => httpNode(id, 'any_node', new HTTPSettings({ app: appCall('ops', path) }), fields);

test('expand and weight_rule go on the wire', () => {
  const process = wire(call('process', '/items/{{map.item.id}}?i={{map.index}}', {
    dependencies: ['fetch'], expandOver: '{{fetch.response.items}}', priorityWeight: 3, weightRule: WEIGHT_RULE_UPSTREAM,
  }));
  assert.deepStrictEqual(process.expand, { over: '{{fetch.response.items}}' });
  assert.strictEqual(process.weight_rule, 'upstream');
  assert.strictEqual(process.priority_weight, 3);
  assert.strictEqual(wire(call('report', '/r', { weightRule: WEIGHT_RULE_ABSOLUTE })).weight_rule, 'absolute');
  const plain = wire(call('fetch', '/items'));
  assert.ok(!('expand' in plain) && !('weight_rule' in plain), JSON.stringify(plain));
});

test('what core would refuse is refused when built', () => {
  const bad = {
    'over no template': () => call('p', '/x', { dependencies: ['fetch'], expandOver: 'fetch.items' }),
    'over not upstream': () => call('p', '/x', { dependencies: ['fetch'], expandOver: '{{other.items}}' }),
    'map off a mapping': () => call('p', '/x/{{map.index}}'),
    'unknown map field': () => call('p', '/x/{{map.key}}', { dependencies: ['fetch'], expandOver: '{{fetch.items}}' }),
    'weight rule': () => call('p', '/x', { weightRule: 'heaviest' }),
    'node named map': () => call('map', '/x'),
    'mapped teardown': () => call('p', '/x', { dependencies: ['fetch'], expandOver: '{{fetch.items}}', teardownFor: ['fetch'] }),
  };
  for (const [name, build] of Object.entries(bad)) {
    assert.throws(build, Error, name);
  }
});

const calls = [];
const server = http.createServer((req, res) => {
  let body = '';
  req.on('data', (c) => { body += c; });
  req.on('end', () => {
    calls.push({ route: `${req.method} ${req.url}`, body: JSON.parse(body || '{}') });
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(req.url.endsWith('/clear') ? { run: { id: 'run_1' }, cleared: ['process[2]'] } : { id: 'run_1', status: 'running' }));
  });
});

let auto;
before(async () => {
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  auto = new LocalitasClient(`http://127.0.0.1:${server.address().port}`, 't').automation();
});
after(() => {
  server.closeAllConnections();
  server.close();
});

test('one instance is marked and cleared by its mapIndex, every instance without', async () => {
  await auto.setTaskState('run_1', 'process', 'success', { mapIndex: 2 });
  assert.strictEqual(calls.at(-1).route, 'POST /apps/automation/api/runs/run_1/tasks/process/state');
  assert.strictEqual(calls.at(-1).body.map_index, 2);
  await auto.setTaskState('run_1', 'process', 'failed');
  assert.ok(!('map_index' in calls.at(-1).body));
  const res = await auto.clear('run_1', { tasks: ['process'], mapIndex: 2 });
  assert.deepStrictEqual(res.cleared, ['process[2]']);
  assert.deepStrictEqual([calls.at(-1).body.tasks, calls.at(-1).body.map_index], [['process'], 2]);
  for (const bad of [-1, 1.5, '2']) {
    await assert.rejects(auto.clear('run_1', { tasks: ['process'], mapIndex: bad }), RangeError);
  }
});
