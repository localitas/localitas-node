const { LocalitasClient, DAGConfig, Param, TriggerConfig, HTTPSettings, httpNode, DAGNode } = require('../src/index');
const http = require('http');
const { describe, it } = require('node:test');
const assert = require('node:assert');

const wire = (v) => JSON.parse(JSON.stringify(v));

// A local HTTP server standing in for core, keeping each call.
function recorder() {
  const calls = [];
  const server = http.createServer((req, res) => {
    let body = '';
    req.on('data', (c) => { body += c; });
    req.on('end', () => {
      calls.push({ path: req.url, key: req.headers['idempotency-key'], type: req.headers['content-type'], body });
      res.writeHead(202, { 'Content-Type': 'application/json' });
      res.end('{"id":"run_1","status":"queued","event_data":{"city":"Lyon","days":7}}');
    });
  });
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve({ server, calls, url: `http://127.0.0.1:${server.address().port}` })));
}

describe('trigger', () => {
  it('sends the conf as the body and the key as the Idempotency-Key header', async () => {
    const { server, calls, url } = await recorder();
    try {
      const c = new LocalitasClient(url).withToken('t');
      const run = await c.automation().trigger('auto/1', { conf: { city: 'Lyon' }, idempotencyKey: 'order-7', triggerInfo: 'by hand' });
      assert.deepStrictEqual(run.event_data, { city: 'Lyon', days: 7 });
      await c.automation().trigger('a2', { conf: { days: 3 } });
      await c.automation().trigger('a3');
      assert.deepStrictEqual(calls.map((x) => [x.path, x.key, x.type]), [
        ['/apps/automation/api/automations/auto%2F1/trigger', 'order-7', 'application/json'],
        ['/apps/automation/api/automations/a2/trigger', undefined, 'application/json'],
        ['/apps/automation/api/automations/a3/trigger', undefined, undefined],
      ]);
      assert.deepStrictEqual(JSON.parse(calls[0].body), { trigger_info: 'by hand', conf: { city: 'Lyon' } });
      assert.deepStrictEqual(JSON.parse(calls[1].body), { conf: { days: 3 } });
      assert.strictEqual(calls[2].body, '');
    } finally {
      server.close();
    }
  });
});

describe('params and timeouts', () => {
  const settings = () => new HTTPSettings({ url: '/apps/x/api/y', method: 'POST' });

  it('encode the new task, run and DAG settings', () => {
    const n = httpNode('a', 'any_node', settings(), { retries: 3, retryDelay: '10s', retryExponentialBackoff: 2, maxRetryDelay: '5m', executionTimeout: '90s' });
    const w = wire(n);
    assert.deepStrictEqual([w.retry_exponential_backoff, w.max_retry_delay, w.execution_timeout], [2, '5m', '90s']);
    assert.strictEqual('retry_exponential_backoff' in wire(httpNode('b', 'any_node', settings(), { retryExponentialBackoff: 0 })), false);
    const dag = wire(new DAGConfig({ dagId: 'd', nodes: [n], params: { who: new Param('string', { required: true }), flag: new Param('boolean', { default: false }) } }));
    assert.deepStrictEqual(dag.params, { who: { type: 'string', required: true }, flag: { type: 'boolean', default: false } });
    assert.strictEqual('params' in wire(new DAGConfig({ dagId: 'd', nodes: [n] })), false);
    assert.deepStrictEqual(wire(new TriggerConfig({ maxActiveTasks: 4, dagrunTimeout: '2h' })), { max_active_tasks: 4, dagrun_timeout: '2h' });
  });

  it('refuse what core refuses', () => {
    for (const fields of [{ retryExponentialBackoff: 0.5 }, { retryExponentialBackoff: 11 }, { retryExponentialBackoff: '2' }, { maxRetryDelay: 'soon' }, { executionTimeout: 5 }]) {
      assert.throws(() => httpNode('a', 'any_node', settings(), fields), undefined, JSON.stringify(fields));
    }
    for (const id of ['params', 'run', 'event']) {
      assert.throws(() => new DAGNode(id, 'http-api'), /is reserved/);
    }
    assert.throws(() => new Param('date'), /must be one of/);
    assert.throws(() => new Param('string', { min: 1 }), /unknown field min/);
    assert.throws(() => new Param('integer', { minimum: '1' }), /minimum must be a number/);
    assert.throws(() => new DAGConfig({ dagId: 'd', nodes: [], params: { 'has-dash': new Param('string') } }), /a name is a letter/);
    assert.throws(() => new DAGConfig({ dagId: 'd', nodes: [], params: { x: { type: 'string' } } }), /must be a Param/);
    assert.throws(() => new TriggerConfig({ maxActiveTasks: 1001 }), /max_active_tasks/);
    assert.throws(() => new TriggerConfig({ dagrunTimeout: 'later' }), /dagrun_timeout/);
  });
});
