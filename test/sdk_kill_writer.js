'use strict';

// One writer of core's SDK kill scenario (make integration-cluster-sdk-kill,
// core's internal/integration/sdk_kill_writer_test.go has the protocol): its
// plan, one JSON line, on stdin; then write i, a data-API row, a cache key or
// a vault credential (i % 3) under its own key, never sent again, through the
// plan's node until stdin closes, the call in flight finished. One JSON line
// per write once the call returned: acknowledged, or the error exactly as the
// SDK rejected with it. After an acknowledged write it waits its pace
// (pace_ms, until a "pace <ms>" line changes it); after a failed one
// pause_after_error_ms.

const readline = require('node:readline');
const { LocalitasClient, APIError } = require('../src/index');

const OPS = ['row', 'cache', 'vault'];

async function main() {
  const lines = readline.createInterface({ input: process.stdin });
  let plan = null;
  let pace = 0;
  let stopped = false;
  let wake = () => {};
  const planned = new Promise((resolve) => {
    lines.on('line', (line) => {
      if (plan === null) {
        plan = JSON.parse(line);
        pace = plan.pace_ms;
        resolve();
      } else if (line.startsWith('pace ')) {
        pace = Number(line.slice('pace '.length));
      }
    });
  });
  lines.on('close', () => {
    stopped = true;
    wake();
  });
  await planned;
  const client = new LocalitasClient(plan.node_url, plan.token);
  const cache = client.cache(plan.cache);
  const insert = `INSERT INTO ${plan.table} (k, v, n) VALUES (?, ?, ?)`;
  for (let i = 0; !stopped; i++) {
    const op = OPS[i % OPS.length];
    const key = `${plan.tag}-${plan.writer}-${i}`;
    const value = `v-${key}`;
    const event = { writer: plan.writer, i, op, key, ok: false, status: 0, error_type: '', error: '', public_id: '' };
    const startedMs = Date.now();
    const started = performance.now();
    try {
      if (op === 'row') {
        await client.sqlExec(plan.database_id, insert, key, value, i);
      } else if (op === 'cache') {
        await cache.set(key, value);
      } else {
        event.public_id = (await client.vaultCreateCredential(key, { data: { k: value, n: String(i) } })).public_id;
      }
      event.ok = true;
    } catch (e) {
      event.error_type = e?.constructor?.name ?? typeof e;
      event.error = String(e?.message ?? e);
      if (e instanceof APIError) event.status = e.statusCode;
    }
    event.start_ms = startedMs;
    event.ms = Math.round(performance.now() - started);
    process.stdout.write(`${JSON.stringify(event)}\n`);
    const wait = event.ok ? pace : plan.pause_after_error_ms;
    if (!wait) continue;
    await new Promise((resolve) => {
      wake = resolve;
      setTimeout(resolve, wait);
    });
  }
}

main().catch((e) => {
  process.stderr.write(`sdk writer: ${e?.stack ?? e}\n`);
  process.exitCode = 2;
});
