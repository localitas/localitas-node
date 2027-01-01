/**
 * Integration tests for automation's operator controls: a run marked
 * failed, a task cleared and marked, a rerun, the runs listed.
 * Requires the integration cluster (make integration-cluster-start).
 */

const { LocalitasClient, APIError } = require('../src/index.js');
const assert = require('assert');
const http = require('http');
const os = require('os');

const { integNodeURL } = require('./integ_env.js');

const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';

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

// lanIP is this machine's LAN address: core refuses a loopback URL, which
// names whichever node runs the call.
function lanIP() {
  for (const addrs of Object.values(os.networkInterfaces())) {
    for (const a of addrs || []) {
      if (a.family === 'IPv4' && !a.internal && !a.address.startsWith('169.254.')) return a.address;
    }
  }
  throw new Error('no LAN address for the test endpoint');
}

// signal is a count of events a test awaits one at a time.
function signal() {
  const waiters = [];
  let pending = 0;
  return {
    fire() {
      if (waiters.length) waiters.shift()();
      else pending++;
    },
    wait(what, ms = 120000) {
      if (pending > 0) {
        pending--;
        return Promise.resolve();
      }
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`never: ${what}`)), ms);
        waiters.push(() => { clearTimeout(timer); resolve(); });
      });
    },
  };
}

// heldEndpoint is the endpoint the automation calls: each call is held until
// released; a call its caller gives up is reported.
async function heldEndpoint() {
  const calls = signal();
  const gone = signal();
  let released = false;
  const holding = new Set();
  const server = http.createServer((req, res) => {
    req.resume();
    calls.fire();
    const answer = () => {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end('{}');
    };
    if (released) return answer();
    holding.add(answer);
    res.on('close', () => {
      if (holding.delete(answer)) gone.fire();
    });
  });
  await new Promise((resolve) => server.listen(0, lanIP(), resolve));
  return {
    url: `http://${lanIP()}:${server.address().port}`,
    calls,
    gone,
    release() {
      released = true;
      for (const answer of holding) {
        holding.delete(answer);
        answer();
      }
    },
    close: () => new Promise((resolve) => { server.closeAllConnections(); server.close(resolve); }),
  };
}

function latest(run, task) {
  const tries = (run.steps || []).filter((s) => s.node_id === task);
  return tries.sort((a, b) => b.try_number - a.try_number)[0];
}

async function main() {
  console.log('localitas-node automation controls integration tests\n');

  await test('mark, clear, mark and rerun a run through both nodes', async () => {
    const n1 = new LocalitasClient(integNodeURL(1)).withToken(INTEG_TOKEN);
    const n2 = new LocalitasClient(integNodeURL(2)).withToken(INTEG_TOKEN);
    const ep = await heldEndpoint();
    const name = `node_controls_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`;
    const call = (path, ms) => ({ url: ep.url + path, method: 'POST', max_retries: 0, timeout_ms: ms });
    const auto = await n1._do('POST', '/apps/automation/api/automations', {
      name, description: 'node sdk controls test', trigger_type: 'manual', trigger_config: {}, is_enabled: true,
      dag_config: { dag_id: name, name, description: '', nodes: [
        { node_id: 'work', node_type: 'http-api', execution_strategy: 'any_node', metadata: call('/work', 600000) },
        { node_id: 'after', node_type: 'http-api', execution_strategy: 'any_node', dependencies: ['work'], metadata: call('/after', 30000) },
      ] },
    });
    try {
      const run = await n2.automation().trigger(auto.id);
      await ep.calls.wait("work's call");
      const marked = await n2.automation().setRunState(run.id, 'failed', 'stuck');
      assert.deepStrictEqual([marked.status, marked.try_number], ['failed', 1]);
      assert.ok(marked.error.endsWith(': stuck'), marked.error);
      await ep.gone.wait('the held call given up');
      const got = await n1.automation().getRun(run.id);
      assert.deepStrictEqual([latest(got, 'work').status, latest(got, 'after').status], ['failed', 'skipped']);
      await assert.rejects(n1.automation().setRunState(run.id, 'failed'), (e) => e.statusCode === 409);
      await assert.rejects(n1.automation().setTaskState(run.id, 'nope', 'success'), (e) => e.statusCode === 404);

      ep.release();
      const cleared = await n1.automation().clear(run.id, { tasks: ['work'], downstream: true, reason: 'by hand' });
      assert.deepStrictEqual(cleared.cleared, ['work', 'after']);
      assert.strictEqual(cleared.run.try_number, 2);
      const done = await n2.automation().waitForRun(run.id, { timeout: 120000 });
      assert.deepStrictEqual([done.status, done.try_number], ['completed', 2]);

      const failedRun = await n2.automation().setTaskState(run.id, 'after', 'failed', { reason: 'bad output' });
      assert.deepStrictEqual([failedRun.status, failedRun.try_number], ['failed', 2]);
      await n1.automation().rerun(run.id, 'failed');
      const again = await n1.automation().waitForRun(run.id, { timeout: 120000 });
      assert.deepStrictEqual([again.status, again.try_number], ['completed', 3]);
      const runs = await n2.automation().listRuns(auto.id, { limit: 10 });
      assert.deepStrictEqual(runs.map((r) => [r.id, r.try_number]), [[run.id, 3]]);
    } finally {
      await n1._do('DELETE', `/apps/automation/api/automations/${auto.id}`);
      await ep.close();
    }
  });

  await test('a backfill runs its range once each, and a cancel ends the rest', async () => {
    const n1 = new LocalitasClient(integNodeURL(1)).withToken(INTEG_TOKEN);
    const n2 = new LocalitasClient(integNodeURL(2)).withToken(INTEG_TOKEN);
    const hour = new Date();
    hour.setUTCMinutes(0, 0, 0);
    const ago = (n) => new Date(hour.getTime() - n * 3600000).toISOString().replace('.000Z', 'Z');
    const hourly = async (prefix, ep) => {
      const name = `${prefix}_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`;
      return n1._do('POST', '/apps/automation/api/automations', {
        name, description: 'node sdk backfill test', trigger_type: 'periodic', is_enabled: true,
        trigger_config: { periodic: { schedule: '0 * * * *', timezone: 'UTC' } },
        dag_config: { dag_id: name, name, description: '', nodes: [
          { node_id: 'work', node_type: 'http-api', execution_strategy: 'any_node', metadata: { url: `${ep.url}/work`, method: 'POST', max_retries: 0, timeout_ms: 600000 } },
        ] },
      });
    };
    const backfillRuns = async (id) => (await n2.automation().listRuns(id, { limit: 50 })).filter((r) => r.triggered_by === 'backfill');
    const ran = await heldEndpoint();
    ran.release();
    const held = await heldEndpoint();
    const autos = [];
    try {
      const auto = await hourly('node_backfill', ran);
      autos.push(auto);
      const b = await n1.automation().createBackfill(auto.id, ago(3), ago(1), { maxActiveRuns: 1, reverse: true });
      assert.deepStrictEqual([b.state, b.progress.slots, b.max_active_runs, b.reverse], ['running', 3, 1, true]);
      const runs = await backfillRuns(auto.id);
      assert.strictEqual(runs.length, 3);
      for (const r of runs) {
        assert.strictEqual((await n2.automation().waitForRun(r.id, { timeout: 120000 })).status, 'completed');
      }
      const got = await n2.automation().getBackfill(b.id);
      assert.deepStrictEqual([got.progress.completed, got.progress.made], [3, 3]);
      assert.deepStrictEqual((await n2.automation().listBackfills(auto.id)).map((x) => x.id), [b.id]);

      const cancelled = await hourly('node_backfill_cancel', held);
      autos.push(cancelled);
      const cb = await n1.automation().createBackfill(cancelled.id, ago(4), ago(1), { maxActiveRuns: 1 });
      await held.calls.wait("the first run's call");
      assert.strictEqual((await n2.automation().pauseBackfill(cb.id)).state, 'paused');
      assert.strictEqual((await n2.automation().unpauseBackfill(cb.id)).state, 'running');
      const after = await n2.automation().cancelBackfill(cb.id);
      assert.deepStrictEqual([after.state, after.progress.failed], ['cancelled', 3]);
      held.release();
      const ends = [];
      for (const r of await backfillRuns(cancelled.id)) ends.push((await n2.automation().waitForRun(r.id, { timeout: 120000 })).status);
      assert.deepStrictEqual(ends.sort(), ['completed', 'failed', 'failed', 'failed']);
    } finally {
      for (const a of autos) await n1._do('DELETE', `/apps/automation/api/automations/${a.id}`);
      await ran.close();
      await held.close();
    }
  });

  await test("a backfill's conf is checked and every run it makes stores it", async () => {
    const n1 = new LocalitasClient(integNodeURL(1)).withToken(INTEG_TOKEN);
    const n2 = new LocalitasClient(integNodeURL(2)).withToken(INTEG_TOKEN);
    const hour = new Date();
    hour.setUTCMinutes(0, 0, 0);
    const ago = (n) => new Date(hour.getTime() - n * 3600000).toISOString().replace('.000Z', 'Z');
    const ran = await heldEndpoint();
    ran.release();
    const name = `node_backfill_conf_${Date.now()}_${Math.random().toString(36).slice(2, 6)}`;
    const auto = await n1._do('POST', '/apps/automation/api/automations', {
      name, description: 'node sdk backfill conf test', trigger_type: 'periodic', is_enabled: true,
      trigger_config: { periodic: { schedule: '0 * * * *', timezone: 'UTC' } },
      dag_config: { dag_id: name, name, description: '',
        params: { city: { type: 'string', default: 'Paris' }, days: { type: 'integer', default: 7, maximum: 30 } },
        nodes: [
          { node_id: 'work', node_type: 'http-api', execution_strategy: 'any_node',
            metadata: { url: `${ran.url}/work`, method: 'POST', max_retries: 0, timeout_ms: 600000, body: { city: '{{params.city}}', days: '{{params.days}}' } } },
        ] },
    });
    try {
      await assert.rejects(n2.automation().createBackfill(auto.id, ago(2), ago(1), { conf: { days: 99 } }),
        (e) => e instanceof APIError && e.statusCode === 400 && e.body.includes('days'));
      assert.deepStrictEqual(await n1.automation().listBackfills(auto.id), []);
      const b = await n1.automation().createBackfill(auto.id, ago(2), ago(1), { conf: { city: 'Lyon' } });
      assert.deepStrictEqual(b.conf, { city: 'Lyon' });
      const runs = (await n2.automation().listRuns(auto.id, { limit: 50 })).filter((r) => r.triggered_by === 'backfill');
      assert.strictEqual(runs.length, 2);
      for (const r of runs) {
        const done = await n2.automation().waitForRun(r.id, { timeout: 120000 });
        assert.deepStrictEqual([done.status, done.event_data], ['completed', { city: 'Lyon', days: 7 }]);
      }
      assert.deepStrictEqual((await n2.automation().getBackfill(b.id)).conf, { city: 'Lyon' });
    } finally {
      await n1._do('DELETE', `/apps/automation/api/automations/${auto.id}`);
      await ran.close();
    }
  });

  console.log(`\nResults: ${passed} passed, ${failed} failed`);
  process.exit(failed > 0 ? 1 : 0);
}

main();
