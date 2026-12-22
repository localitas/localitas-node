/**
 * Data integrity through both nodes of the integration cluster: what the SDK
 * writes through one node, the other node answers exactly, once. Requires
 * the integration cluster; core's make test-localitas-node names its nodes
 * (INTEG_NODE1_URL, INTEG_NODE2_URL).
 */

const { describe, it, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert');
const dgram = require('node:dgram');
const fs = require('node:fs');
const http = require('node:http');
const os = require('node:os');
const path = require('node:path');
const {
  LocalitasClient, Database, Migrator, APIError,
  CreateAutomationRequest, DAGConfig, HTTPSettings, httpNode,
} = require('../src/index');

const { integNodeURL } = require('./integ_env.js');

// The integration cluster's seeded API token for alice@test.local, an admin
// (core seeds/005_integ_api_token.sql).
const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';

const MIGRATION_VERSION = '20260301-000000-000';
const MIGRATION = `
CREATE TABLE accounts (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, balance INTEGER NOT NULL CHECK (balance >= 0));
CREATE TABLE ledger (op_id TEXT PRIMARY KEY, account_id INTEGER NOT NULL, amount INTEGER NOT NULL);
CREATE TABLE vals (id INTEGER PRIMARY KEY, i INTEGER, f REAL, x, t TEXT, b BLOB);
INSERT INTO accounts (id, name, balance) VALUES (1, 'alice', 100), (2, 'bob', 0);
`;

// How long a change made through one node may take to show where only a
// follower's own copy answers (cluster settings' running values).
const FOLLOW_DEADLINE_MS = 10000;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function unique(prefix) {
  return `${prefix}_${process.hrtime.bigint()}`;
}

function nodes() {
  return [new LocalitasClient(integNodeURL(1), INTEG_TOKEN), new LocalitasClient(integNodeURL(2), INTEG_TOKEN)];
}

// This Mac's LAN address: an automation's url may not name a node's own
// loopback, so an endpoint core calls listens here (core's own integration
// tests do the same, externalListener).
function lanAddress() {
  return new Promise((resolve, reject) => {
    const s = dgram.createSocket('udp4');
    s.connect(9, '192.0.2.1', (err) => {
      if (err) {
        s.close();
        reject(err);
        return;
      }
      const { address } = s.address();
      s.close();
      resolve(address);
    });
  });
}

function listen(server, host) {
  return new Promise((resolve) => server.listen(0, host, () => resolve(server.address())));
}

class Account {
  constructor(id, name, balance) {
    this.id = id;
    this.name = name;
    this.balance = balance;
  }
}

class Transfer {
  constructor(opId, source, target, amount) {
    this.opId = opId;
    this.source = source;
    this.target = target;
    this.amount = amount;
  }

  statements() {
    return [
      { sql: 'UPDATE accounts SET balance = balance - ? WHERE id = ?', args: [this.amount, this.source] },
      { sql: 'UPDATE accounts SET balance = balance + ? WHERE id = ?', args: [this.amount, this.target] },
      { sql: 'INSERT INTO ledger (op_id, account_id, amount) VALUES (?, ?, ?)', args: [this.opId, this.source, -this.amount] },
    ];
  }

  unlessDone() {
    return { sql: 'SELECT 1 FROM ledger WHERE op_id = ?', args: [this.opId] };
  }
}

// Each test gets its own database, created and migrated through node 2.
function migratedDatabase() {
  const ctx = { n1: null, n2: null, db: '' };
  beforeEach(async () => {
    [ctx.n1, ctx.n2] = nodes();
    ctx.db = (await ctx.n2.createDatabase(unique('node_integrity'))).id;
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'integrity-'));
    fs.writeFileSync(path.join(dir, `${MIGRATION_VERSION}-accounts.sql`), MIGRATION);
    await Migrator.forDatabase(dir, ctx.n2, ctx.db).run();
  });
  afterEach(async () => {
    await ctx.n1.deleteDatabase(ctx.db);
  });
  ctx.accounts = async (client) => (await client.sqlQuery(ctx.db, 'SELECT id, name, balance FROM accounts ORDER BY id'))
    .rows.map((r) => new Account(...r));
  ctx.ledger = async (client) => (await client.sqlQuery(ctx.db, 'SELECT op_id, account_id, amount FROM ledger ORDER BY op_id')).rows;
  ctx.assertBothNodes = async (accounts, ledger) => {
    for (const client of [ctx.n1, ctx.n2]) {
      assert.deepStrictEqual(await ctx.accounts(client), accounts, client.baseUrl);
      assert.deepStrictEqual(await ctx.ledger(client), ledger, client.baseUrl);
    }
  };
  return ctx;
}

const START = [new Account(1, 'alice', 100), new Account(2, 'bob', 0)];

describe('database integrity', () => {
  const ctx = migratedDatabase();

  it('a migration applied through node 2 reads on node 1', async () => {
    assert.deepStrictEqual(await ctx.accounts(ctx.n1), START);
    const versions = (await ctx.n1.sqlQuery(ctx.db, 'SELECT version FROM schema_migrations ORDER BY version')).rows;
    assert.deepStrictEqual(versions, [['00000000-000000-000'], [MIGRATION_VERSION]]);
    const tables = (await ctx.n1.listTables(ctx.db)).map((t) => t.name).sort();
    assert.deepStrictEqual(tables, ['accounts', 'ledger', 'schema_migrations', 'vals']);
  });

  it('a migration run again through node 1 changes nothing', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'integrity-'));
    fs.writeFileSync(path.join(dir, `${MIGRATION_VERSION}-accounts.sql`), MIGRATION);
    await Migrator.forDatabase(dir, ctx.n1, ctx.db).run();
    await ctx.assertBothNodes(START, []);
  });

  it('a committed transaction is whole on both nodes', async () => {
    const t = new Transfer(unique('op'), 1, 2, 30);
    const answer = await ctx.n2.sqlTransaction(ctx.db, t.statements());
    assert.strictEqual(answer.rows_affected, 3);
    assert.ok(!answer.skipped);
    await ctx.assertBothNodes([new Account(1, 'alice', 70), new Account(2, 'bob', 30)], [[t.opId, 1, -30]]);
  });

  it('a transaction committed through Database.transaction is whole on both nodes', async () => {
    const db = new Database(ctx.db, { client: ctx.n2 });
    const t = new Transfer(unique('op'), 1, 2, 40);
    const transfer = db.transaction(() => {
      for (const st of t.statements()) db.prepare(st.sql).run(...st.args);
    });
    await transfer();
    await ctx.assertBothNodes([new Account(1, 'alice', 60), new Account(2, 'bob', 40)], [[t.opId, 1, -40]]);
  });

  it('a transaction that fails applies nothing on either node', async () => {
    const t = new Transfer(unique('op'), 2, 1, 500);
    const [debit, credit, entry] = t.statements();
    await assert.rejects(ctx.n2.sqlTransaction(ctx.db, [credit, entry, debit]), (e) => {
      assert.ok(e instanceof APIError);
      assert.strictEqual(e.statusCode, 400);
      assert.match(e.body, /CHECK/);
      return true;
    });
    await ctx.assertBothNodes(START, []);
  });

  it('a Database.transaction that fails applies nothing', async () => {
    const db = new Database(ctx.db, { client: ctx.n1 });
    const insert = 'INSERT INTO ledger (op_id, account_id, amount) VALUES (?, ?, ?)';
    const twice = db.transaction(() => {
      db.prepare(insert).run('dup', 1, 1);
      db.prepare(insert).run('dup', 1, 2);
    });
    await assert.rejects(twice(), APIError);
    await ctx.assertBothNodes(START, []);
  });

  it('a conditional write retried through the other node applies once', async () => {
    const t = new Transfer(unique('op'), 1, 2, 25);
    const first = await ctx.n1.sqlTransaction(ctx.db, t.statements(), t.unlessDone());
    assert.ok(!first.skipped);
    for (const client of [ctx.n2, ctx.n1, ctx.n2]) {
      const retry = await client.sqlTransaction(ctx.db, t.statements(), t.unlessDone());
      assert.strictEqual(retry.skipped, true, JSON.stringify(retry));
      assert.strictEqual(retry.rows_affected, 0);
    }
    await ctx.assertBothNodes([new Account(1, 'alice', 75), new Account(2, 'bob', 25)], [[t.opId, 1, -25]]);
  });

  it('a conditional write sent to both nodes at once applies once', async () => {
    const t = new Transfer(unique('op'), 1, 2, 5);
    const answers = await Promise.all([ctx.n1, ctx.n2, ctx.n1, ctx.n2]
      .map((c) => c.sqlTransaction(ctx.db, t.statements(), t.unlessDone())));
    assert.deepStrictEqual(answers.map((a) => Boolean(a.skipped)).sort(), [false, true, true, true], JSON.stringify(answers));
    await ctx.assertBothNodes([new Account(1, 'alice', 95), new Account(2, 'bob', 5)], [[t.opId, 1, -5]]);
  });
});

// Integers beyond Number's safe range travel as BigInt, each way.
const INTEGERS = [0, 1, -1, 2n ** 53n, 2n ** 53n + 1n, -(2n ** 53n + 1n), 2n ** 63n - 1n, -(2n ** 63n)];
const FLOATS = [0.1, -2.5, 1.7976931348623157e308, 5e-324, 2.2250738585072014e-308, 123456.789012345];
const TEXTS = ['', 'plain', 'a\u0000b', 'nul at end\u0000', '😀 emoji 👨‍👩‍👧 family', '日本語テキスト', '  ',
  'quote \' double " back \\ tab \t newline \n', '\u{10ffff}'];
const BLOBS = [Buffer.alloc(0), Buffer.from([0]), Buffer.from([...Array(256).keys()]), Buffer.from('😀'), Buffer.from([0xff, 0xfe, 0xfd])];

describe('typed values', () => {
  const ctx = migratedDatabase();

  it('int64 extremes round trip exactly', async () => {
    for (const [n, v] of INTEGERS.entries()) {
      await ctx.n2.sqlExec(ctx.db, 'INSERT INTO vals (id, i) VALUES (?, ?)', n, v);
    }
    const rows = (await ctx.n1.sqlQuery(ctx.db, 'SELECT i, typeof(i), CAST(i AS TEXT) FROM vals ORDER BY id')).rows;
    assert.deepStrictEqual(rows, INTEGERS.map((v) => [v, 'integer', String(v)]));
    const found = (await ctx.n1.sqlQuery(ctx.db, 'SELECT id FROM vals WHERE i = ?', 2n ** 53n + 1n)).rows;
    assert.deepStrictEqual(found, [[INTEGERS.indexOf(2n ** 53n + 1n)]]);
  });

  it('int64 extremes round trip in a transaction', async () => {
    await ctx.n2.sqlTransaction(ctx.db, INTEGERS.map((v, n) => ({ sql: 'INSERT INTO vals (id, i) VALUES (?, ?)', args: [n, v] })));
    const rows = (await ctx.n1.sqlQuery(ctx.db, 'SELECT i FROM vals ORDER BY id')).rows;
    assert.deepStrictEqual(rows.map((r) => r[0]), INTEGERS);
  });

  it('floats round trip exactly', async () => {
    for (const [n, v] of FLOATS.entries()) {
      await ctx.n2.sqlExec(ctx.db, 'INSERT INTO vals (id, f) VALUES (?, ?)', n, v);
    }
    const rows = (await ctx.n1.sqlQuery(ctx.db, 'SELECT f, typeof(f) FROM vals ORDER BY id')).rows;
    assert.deepStrictEqual(rows, FLOATS.map((v) => [v, 'real']));
  });

  // SQLite keeps -0.0 in a column without affinity (a REAL column stores it
  // as 0); core writes it as JSON -0.0.
  it('negative zero keeps its sign', async () => {
    await ctx.n2.sqlExec(ctx.db, 'INSERT INTO vals (id, x) VALUES (?, ?)', 1, -0);
    const [[value, kind]] = (await ctx.n1.sqlQuery(ctx.db, 'SELECT x, typeof(x) FROM vals')).rows;
    assert.strictEqual(kind, 'real');
    assert.ok(Object.is(value, -0), `${value} lost its sign`);
  });

  it('unicode text round trips exactly', async () => {
    for (const [n, v] of TEXTS.entries()) {
      await ctx.n2.sqlExec(ctx.db, 'INSERT INTO vals (id, t) VALUES (?, ?)', n, v);
    }
    const rows = (await ctx.n1.sqlQuery(ctx.db, 'SELECT t, hex(t), typeof(t) FROM vals ORDER BY id')).rows;
    assert.deepStrictEqual(rows, TEXTS.map((v) => [v, Buffer.from(v).toString('hex').toUpperCase(), 'text']));
  });

  it('bytes round trip exactly', async () => {
    for (const [n, v] of BLOBS.entries()) {
      await ctx.n2.sqlExec(ctx.db, 'INSERT INTO vals (id, b) VALUES (?, unhex(?))', n, v.toString('hex'));
    }
    const rows = (await ctx.n1.sqlQuery(ctx.db, 'SELECT hex(b), length(b), typeof(b) FROM vals ORDER BY id')).rows;
    assert.deepStrictEqual(rows, BLOBS.map((v) => [v.toString('hex').toUpperCase(), v.length, 'blob']));
  });

  // A BLOB reads back as a Buffer of its bytes through /query and the row
  // routes alike, never as text: a TEXT holding its base64 reads back as
  // that text.
  it('a blob reads the same through /query and the row route', async () => {
    await ctx.n2.sqlExec(ctx.db, 'INSERT INTO vals (id, b, t) VALUES (?, CAST(? AS BLOB), ?)', 1, 'a<b>', 'YTxiPg==');
    const table = (await ctx.n1.listTables(ctx.db)).find((t) => t.name === 'vals').id;
    const byRow = (await ctx.n1.getRow(ctx.db, table, '1')).values.b;
    const [[byQuery, text]] = (await ctx.n1.sqlQuery(ctx.db, 'SELECT b, t FROM vals')).rows;
    assert.deepStrictEqual(byRow, Buffer.from('a<b>'));
    assert.strictEqual(text, 'YTxiPg==');
    assert.ok(Buffer.isBuffer(byQuery), `a BLOB read back as ${typeof byQuery}`);
    assert.deepStrictEqual(byQuery, byRow);
  });

  // A Buffer or Uint8Array sent as an argument, through a transaction or a
  // row's values, is stored as a BLOB with every byte and reads back as a
  // Buffer through the other node.
  it('bytes bind as a blob and read back as a Buffer', async () => {
    await ctx.n2.sqlExec(ctx.db, 'INSERT INTO vals (id, b) VALUES (?, ?)', 0, BLOBS[0]);
    await ctx.n2.sqlTransaction(ctx.db, BLOBS.slice(1).map((v, n) => ({ sql: 'INSERT INTO vals (id, b) VALUES (?, ?)', args: [n + 1, new Uint8Array(v)] })));
    const table = (await ctx.n1.listTables(ctx.db)).find((t) => t.name === 'vals').id;
    const reversed = Buffer.from([...Array(256).keys()].reverse());
    await ctx.n2.insertRow(ctx.db, table, { id: 100, b: reversed });
    const rows = (await ctx.n1.sqlQuery(ctx.db, 'SELECT b, typeof(b), hex(b) FROM vals ORDER BY id')).rows;
    assert.deepStrictEqual(rows, [...BLOBS, reversed].map((v) => [v, 'blob', v.toString('hex').toUpperCase()]));
    assert.deepStrictEqual((await ctx.n1.getRow(ctx.db, table, '100')).values.b, reversed);
  });

  // 1e999 is +Inf to SQLite; it reads back as the Number, while an infinity
  // sent as an argument is refused and stores nothing (JSON.stringify would
  // have sent null, binding NULL).
  it('an infinity SQL stores reads back as the Number', async () => {
    await ctx.n2.sqlExec(ctx.db, 'INSERT INTO vals (id, f) VALUES (1, 1e999), (2, -1e999)');
    const rows = (await ctx.n1.sqlQuery(ctx.db, 'SELECT f, typeof(f) FROM vals ORDER BY id')).rows;
    assert.deepStrictEqual(rows, [[Infinity, 'real'], [-Infinity, 'real']]);
    for (const bad of [Infinity, -Infinity, NaN]) {
      await assert.rejects(ctx.n2.sqlExec(ctx.db, 'INSERT INTO vals (id, f) VALUES (?, ?)', 3, bad), (e) => e instanceof APIError && e.statusCode === 400);
    }
    assert.deepStrictEqual((await ctx.n1.sqlQuery(ctx.db, 'SELECT count(*) FROM vals')).rows, [[2]]);
  });
});

describe('vault integrity', () => {
  it('a secret put through one node reads exactly through the other', async () => {
    const [n1, n2] = nodes();
    const secrets = { api_key: 'sk-' + 'x'.repeat(64), note: 'pässwörd 🔐 \u0000 "quoted" \\', empty: '' };
    const cred = await n1.vaultCreateCredential(unique('node-integrity'), { url: 'https://example.test', data: secrets });
    assert.deepStrictEqual(await n2.vaultGetSecrets(cred.public_id), secrets);

    const rotated = { api_key: 'sk-rotated-日本', refresh: 'r'.repeat(512) };
    await n2.vaultUpdateSecrets(cred.public_id, rotated);
    assert.deepStrictEqual(await n1.vaultGetSecrets(cred.public_id), rotated);
    assert.deepStrictEqual(await n2.vaultGetSecrets(cred.public_id), rotated);

    await n1.vaultDeleteCredential(cred.public_id);
    for (const client of [n1, n2]) {
      await assert.rejects(client.vaultGetSecrets(cred.public_id), (e) => e instanceof APIError && e.statusCode === 404);
    }
  });
});

const SETTING = 'core.supervise.route_around_for';

async function waitRunning(client, key, want) {
  const deadline = Date.now() + FOLLOW_DEADLINE_MS;
  for (;;) {
    const got = await client.clusterSetting(key);
    if (JSON.stringify(got.running) === JSON.stringify(want) || Date.now() > deadline) return got;
    await sleep(100);
  }
}

describe('cluster settings integrity', () => {
  const [n1, n2] = nodes();

  it('both nodes declare the same keys', async () => {
    const keys = await Promise.all([n1, n2].map(async (c) => (await c.clusterSettings()).map((s) => s.key).sort()));
    assert.deepStrictEqual(keys[0], keys[1]);
    assert.ok(keys[0].includes(SETTING));
  });

  it('a setting set through one node is run by both and reset through the other', async () => {
    const before = await n2.clusterSetting(SETTING);
    assert.strictEqual(before.set, false, JSON.stringify(before));
    try {
      const answer = await n1.setClusterSetting(SETTING, '45s');
      assert.deepStrictEqual([answer.set, answer.value], [true, '45s']);
      for (const client of [n1, n2]) {
        const got = await waitRunning(client, SETTING, '45s');
        assert.deepStrictEqual([got.set, got.value, got.running], [true, '45s', '45s'], client.baseUrl);
        assert.strictEqual(got.updated_by_email, 'alice@test.local');
      }
      const reset = await n2.resetClusterSetting(SETTING);
      assert.strictEqual(reset.set, false);
      for (const client of [n1, n2]) {
        const got = await waitRunning(client, SETTING, before.running);
        assert.deepStrictEqual([got.set, got.running], [false, before.running], client.baseUrl);
      }
    } finally {
      await n1.resetClusterSetting(SETTING);
    }
  });

  it('a value its type refuses changes nothing', async () => {
    await assert.rejects(n1.setClusterSetting(SETTING, '10ms'), (e) => e instanceof APIError && e.statusCode === 400);
    assert.strictEqual((await n2.clusterSetting(SETTING)).set, false);
  });

  // An unset core.supervise.check_interval runs 10s, and that is what
  // /api/cluster/settings answers as running, never the raw zero field.
  it('an unset key reports the value the node runs', async () => {
    const got = await n1.clusterSetting('core.supervise.check_interval');
    assert.strictEqual(got.set, false);
    assert.strictEqual(got.running, '10s');
  });
});

describe('supervision integrity', () => {
  it('an app announced on node 2 is listed ready through both nodes', async () => {
    const [n1, n2] = nodes();
    const name = unique('node-integrity-app').replace(/_/g, '-');
    const server = http.createServer((req, res) => {
      if (req.url !== '/health.json') {
        res.writeHead(404).end();
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify({ name }));
    });
    const { port } = await listen(server, '127.0.0.1');
    const announcement = n2.announce(port);
    try {
      let deadline = Date.now() + 15000;
      while (announcement.name !== name) {
        assert.ok(Date.now() < deadline, 'the app was not registered');
        await sleep(100);
      }
      const node2 = (await n2.supervision()).find((s) => s.instances.some((i) => i.app === name)).node_id;
      for (const client of [n1, n2]) {
        deadline = Date.now() + 15000;
        let held;
        for (;;) {
          const status = await client.supervision();
          assert.deepStrictEqual(status.filter((s) => s.error), [], client.baseUrl);
          held = status.filter((s) => s.node_id === node2).flatMap((s) => s.instances).filter((i) => i.app === name);
          if (held.length && held[0].ready) break;
          assert.ok(Date.now() < deadline, `${client.baseUrl} never listed ${name} ready: ${JSON.stringify(status)}`);
          await sleep(200);
        }
        assert.strictEqual(held[0].node_id, node2);
      }
      await announcement.withdraw();
      for (const client of [n1, n2]) {
        const listed = (await client.supervision()).flatMap((s) => s.instances).filter((i) => i.app === name);
        assert.deepStrictEqual(listed, [], client.baseUrl);
      }
    } finally {
      await announcement.withdraw();
      server.close();
    }
  });
});

class JobResult {
  constructor(scanned, big, label, ratio) {
    this.scanned = scanned;
    this.big = big;
    this.label = label;
    this.ratio = ratio;
  }
}

const JOB_RESULT = new JobResult(3, 2n ** 53n + 1n, '日本語 😀', 0.1);

describe('automation integrity', () => {
  it('a run finished through runAsync is waited for through the other node', async () => {
    const [n1, n2] = nodes();
    const calls = [];
    const server = http.createServer((req, res) => {
      req.resume();
      req.on('end', () => {
        calls.push({ runId: req.headers['localitas-automation-run-id'] || '', key: req.headers['idempotency-key'] || '' });
        const accepted = n1.automation().runAsync(req, async () => ({ ...JOB_RESULT }));
        res.writeHead(accepted ? 202 : 400).end();
      });
    });
    const { address, port } = await listen(server, await lanAddress());
    const name = unique('node_integrity_job');
    const auto = await n1.automation().create(new CreateAutomationRequest({
      name,
      triggerType: 'manual',
      isEnabled: true,
      dagConfig: new DAGConfig({
        dagId: name,
        nodes: [httpNode('work', 'any_node', new HTTPSettings({
          url: `http://${address}:${port}/work`, method: 'POST', maxRetries: 0, timeoutMs: 5000,
        }))],
      }),
    }));
    try {
      const run = await n1.automation().trigger(auto.id);
      const done = await n2.automation().waitForRun(run.id, { timeout: 30000 });
      assert.strictEqual(done.status, 'completed', done.error);
      assert.deepStrictEqual(Object.assign(new JobResult(), done.result), JOB_RESULT);
      assert.strictEqual(calls.length, 1, JSON.stringify(calls));
      assert.strictEqual(calls[0].runId, run.id);
      assert.notStrictEqual(calls[0].key, '');
      assert.deepStrictEqual((await n1.automation().getRun(run.id)).result, { ...JOB_RESULT });
    } finally {
      await n1._do('DELETE', `/apps/automation/api/automations/${auto.id}`);
      server.close();
    }
  });
});

describe('pubsub integrity', () => {
  let n1;
  let n2;
  let cache;
  let channels;
  let published;

  beforeEach(async () => {
    [n1, n2] = nodes();
    cache = unique('node_integrity_ps');
    await n1.createCache(cache);
    channels = [n1, n2].map((c) => c.cache(cache).pubSub('orders'));
    // A group starts after the channel's newest message: made first, it is
    // handed every message published below.
    await channels[1].createGroup('workers');
    published = [];
    for (let n = 0; n < 20; n++) {
      const value = JSON.stringify({ n, text: `order ${n} 😀` });
      published.push([await channels[n % 2].publish(value), value]);
    }
  });

  afterEach(async () => {
    await n2.deleteCache(cache);
  });

  it('messages published through both nodes are numbered in order', async () => {
    const seqs = published.map(([seq]) => seq);
    assert.deepStrictEqual(seqs, [...seqs].sort((a, b) => a - b));
    assert.strictEqual(new Set(seqs).size, seqs.length);
    for (const channel of channels) {
      assert.strictEqual(await channel.lastSeq(), seqs[seqs.length - 1]);
    }
  });

  it('one consumer reading through both nodes reads each message once in order', async () => {
    const read = [];
    for (let turn = 0; turn < 4; turn++) {
      const batch = await channels[(turn + 1) % 2].read('reader', 6);
      read.push(...batch.map((m) => [m.seq, m.value]));
    }
    assert.deepStrictEqual(read, published);
    for (const channel of channels) {
      assert.deepStrictEqual(await channel.read('reader', 50), []);
    }
  });

  it('a group claimed through both nodes hands each message out once', async () => {
    const claimed = [];
    for (let turn = 0; turn < published.length; turn++) {
      const msg = await channels[turn % 2].claim('workers', `w${turn % 2}`);
      assert.ok(msg, `claim ${turn} found nothing`);
      claimed.push([msg.seq, msg.value]);
      await channels[(turn + 1) % 2].ack('workers', msg.seq);
    }
    assert.deepStrictEqual(claimed, published);
    for (const channel of channels) {
      assert.ok(!(await channel.claim('workers', 'late')));
    }
  });
});
