/**
 * A migration's rollback and a read with a staleness bound, through both
 * nodes of the integration cluster. Requires the integration cluster; core's
 * make test-localitas-node names its nodes (INTEG_NODE1_URL, INTEG_NODE2_URL).
 */

const { describe, it, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert');
const { LocalitasClient, APIError } = require('../src/index');
const { integNodeURL } = require('./integ_env.js');

// The integration cluster's seeded API token for alice@test.local, an admin
// (core seeds/005_integ_api_token.sql).
const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';
const VERSION = '20261224-000000-000';

describe('rollbackDatabaseMigration and sqlQueryWith', () => {
  const node1 = new LocalitasClient(integNodeURL(1), INTEG_TOKEN);
  const node2 = new LocalitasClient(integNodeURL(2), INTEG_TOKEN);
  let db;

  beforeEach(async () => {
    db = await node1.createDatabase(`sdk_node_rollback_${process.hrtime.bigint()}`);
  });
  afterEach(async () => {
    await node1.deleteDatabase(db.id);
  });

  it('runs the down SQL once through the other node', async () => {
    const m = await node1.applyMigration(db.id, VERSION, 'notes', 'CREATE TABLE IF NOT EXISTS notes (body TEXT)', 'DROP TABLE notes');

    const back = await node2.rollbackDatabaseMigration(db.id, m.id);
    assert.strictEqual(back.id, m.id);
    assert.ok(back.rolled_back_at);
    const count = await node1.sqlQuery(db.id, "SELECT COUNT(*) FROM sqlite_master WHERE name = 'notes'");
    assert.deepStrictEqual(count.rows, [[0]]);
    assert.deepStrictEqual(await node1.rollbackDatabaseMigration(db.id, m.id), back);

    const again = await node2.applyMigration(db.id, VERSION, 'notes', 'CREATE TABLE IF NOT EXISTS notes (body TEXT)', 'DROP TABLE notes');
    assert.strictEqual(again.id, m.id);
    assert.strictEqual(again.rolled_back_at, undefined);
    await node1.sqlExec(db.id, "INSERT INTO notes (body) VALUES ('back')");

    const noDown = await node1.applyMigration(db.id, '20261224-000001-000', 'more', 'CREATE TABLE IF NOT EXISTS more (x)');
    await assert.rejects(node2.rollbackDatabaseMigration(db.id, noDown.id), (e) => e instanceof APIError && e.statusCode === 409);
  });

  it('answers a read within its staleness', async () => {
    await node1.sqlExec(db.id, 'CREATE TABLE IF NOT EXISTS kv (k TEXT, v INTEGER)');
    await node1.sqlExec(db.id, 'INSERT INTO kv (k, v) VALUES (?, ?)', 'a', 1);
    const read = await node2.sqlQueryWith(db.id, { maxStaleness: '1h' }, 'SELECT k, v FROM kv');
    assert.deepStrictEqual(read.rows, [['a', 1]]);
  });
});
