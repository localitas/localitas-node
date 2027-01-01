const { LocalitasClient } = require('../src/index');
const http = require('node:http');
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');

describe('withIdempotencyKey', () => {
  let server;
  let baseUrl;
  const seen = [];

  before(async () => {
    server = http.createServer((req, res) => {
      seen.push([`${req.method} ${req.url}`, req.headers['idempotency-key'] || '']);
      req.resume();
      req.on('end', () => {
        res.setHeader('Content-Type', 'application/json');
        res.end('{}');
      });
    });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    baseUrl = `http://127.0.0.1:${server.address().port}`;
  });
  after(() => server.close());

  it('sends the key on writes, never on reads, and the client it came from none', async () => {
    const plain = new LocalitasClient(baseUrl, 'tok');
    const keyed = plain.withIdempotencyKey('order-42');
    assert.strictEqual(keyed.token, 'tok');
    assert.strictEqual(plain.idempotencyKey, '');
    await keyed.sqlExec('db1', 'INSERT INTO t VALUES (1)');
    await keyed.deleteDatabase('db1');
    await keyed.getDatabase('db1');
    await keyed.ingestDogStatsD('m:1|c');
    await keyed._do('POST', '/own', {}, { headers: { 'Idempotency-Key': 'its-own' } });
    await plain.sqlExec('db1', 'INSERT INTO t VALUES (1)');
    assert.deepStrictEqual(seen, [
      ['POST /apps/data/api/databases/db1/exec', 'order-42'],
      ['DELETE /apps/data/api/databases/db1', 'order-42'],
      ['GET /apps/data/api/databases/db1', ''],
      ['POST /apps/tsdb/api/ingest', 'order-42'],
      ['POST /own', 'its-own'],
      ['POST /apps/data/api/databases/db1/exec', ''],
    ]);
  });
});
