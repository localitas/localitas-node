/**
 * A whole database exported through one node of the integration cluster and
 * imported through the other. Requires the integration cluster; core's make
 * test-localitas-node names its nodes (INTEG_NODE1_URL, INTEG_NODE2_URL).
 */

const { describe, it, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { LocalitasClient, APIError } = require('../src/index');
const { integNodeURL } = require('./integ_env.js');

// The integration cluster's seeded API token for alice@test.local, an admin
// (core seeds/005_integ_api_token.sql).
const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';

describe('exportDatabase and importDatabase', () => {
  const node1 = new LocalitasClient(integNodeURL(1), INTEG_TOKEN);
  const node2 = new LocalitasClient(integNodeURL(2), INTEG_TOKEN);
  let db;
  const made = [];

  beforeEach(async () => {
    db = await node1.createDatabase(`sdk_node_export_${process.hrtime.bigint()}`);
    made.push(db.id);
    await node1.sqlExec(db.id, 'CREATE TABLE notes (body TEXT, photo BLOB)');
    await node1.sqlExec(db.id, "INSERT INTO notes (rowid, body, photo) VALUES (3, 'three', x'00ff'), (8, 'eight', NULL)");
  });
  afterEach(async () => {
    while (made.length) await node1.deleteDatabase(made.pop());
  });

  async function importedReadsTheRows(src) {
    const imported = await node1.importDatabase(`sdk_node_imported_${process.hrtime.bigint()}`, src);
    made.push(imported.id);
    const res = await node2.sqlQuery(imported.id, 'SELECT rowid, body, hex(photo) FROM notes ORDER BY rowid');
    assert.deepStrictEqual(res.rows, [[3, 'three', '00FF'], [8, 'eight', '']]);
  }

  it('exports to bytes that import back through the other node', async () => {
    const file = await node2.exportDatabase(db.id);
    assert.ok(Buffer.isBuffer(file));
    assert.strictEqual(file.subarray(0, 16).toString('latin1'), 'SQLite format 3\u0000');
    await importedReadsTheRows(file);
  });

  it('exports to a path, whole, that imports back from the path', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'sdk-node-export-'));
    try {
      const dest = path.join(dir, 'notes.sqlitedb');
      const size = await node2.exportDatabase(db.id, dest);
      assert.strictEqual(size, fs.statSync(dest).size);
      assert.deepStrictEqual(fs.readdirSync(dir), ['notes.sqlitedb']);
      await importedReadsTheRows(dest);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('refuses a file that is no database and a database that is not there', async () => {
    await assert.rejects(node2.importDatabase('not_a_database', Buffer.from('not a database')), (e) => e instanceof APIError && e.statusCode === 400);
    await assert.rejects(node2.exportDatabase('db_01NOSUCHDATABASE00000000'), (e) => e instanceof APIError && e.statusCode === 404);
  });
});
