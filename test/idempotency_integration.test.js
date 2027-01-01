/**
 * A write sent again under its Idempotency-Key, through both nodes of the
 * integration cluster. Requires the integration cluster; core's make
 * test-localitas-node names its nodes (INTEG_NODE1_URL, INTEG_NODE2_URL).
 */

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');
const { randomUUID } = require('node:crypto');
const { LocalitasClient, APIError } = require('../src/index');
const { integNodeURL } = require('./integ_env.js');

// The integration cluster's seeded API token for alice@test.local, an admin
// (core seeds/005_integ_api_token.sql).
const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';

describe('withIdempotencyKey', () => {
  const node1 = new LocalitasClient(integNodeURL(1), INTEG_TOKEN);
  const node2 = new LocalitasClient(integNodeURL(2), INTEG_TOKEN);
  let db;

  before(async () => {
    db = await node1.createDatabase(`sdk_node_idempotency_${process.hrtime.bigint()}`);
    await node1.sqlExec(db.id, 'CREATE TABLE orders (id INTEGER PRIMARY KEY, v TEXT)');
  });
  after(async () => {
    await node1.deleteDatabase(db.id);
  });

  it('applies a write sent again through either node once, and refuses the key with another write', async () => {
    const key = randomUUID();
    const first = await node1.withIdempotencyKey(key).sqlExec(db.id, 'INSERT INTO orders (v) VALUES (?)', 'a');
    assert.strictEqual(first.rows_affected, 1);
    for (const node of [node1, node2]) {
      assert.deepStrictEqual(await node.withIdempotencyKey(key).sqlExec(db.id, 'INSERT INTO orders (v) VALUES (?)', 'a'), first);
    }
    assert.deepStrictEqual((await node2.sqlQuery(db.id, 'SELECT count(*) FROM orders')).rows, [[1]]);

    await assert.rejects(node2.withIdempotencyKey(key).sqlExec(db.id, 'INSERT INTO orders (v) VALUES (?)', 'b'),
      (e) => e instanceof APIError && e.statusCode === 422);
    await node2.withIdempotencyKey(randomUUID()).sqlExec(db.id, 'INSERT INTO orders (v) VALUES (?)', 'b');
    assert.deepStrictEqual((await node1.sqlQuery(db.id, 'SELECT count(*) FROM orders')).rows, [[2]]);
  });
});
