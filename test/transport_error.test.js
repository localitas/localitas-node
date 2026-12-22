'use strict';

// A call core gives no answer to rejects with TransportError naming the
// call, the node it went to and why, and is sent once: a write that ends so
// may have been applied. Real sockets: a port nobody listens on, a server
// that drops the connection once it has the request.

const { describe, it } = require('node:test');
const assert = require('node:assert');
const net = require('node:net');
const { LocalitasClient, TransportError } = require('../src/index');

async function freePort() {
  const s = net.createServer();
  await new Promise((resolve) => s.listen(0, '127.0.0.1', resolve));
  const { port } = s.address();
  await new Promise((resolve) => s.close(resolve));
  return port;
}

// A server that reads each request whole and closes its connection
// without a word.
async function dropping() {
  const server = { requests: 0 };
  server.net = net.createServer((conn) => {
    let data = Buffer.alloc(0);
    conn.on('data', (chunk) => {
      data = Buffer.concat([data, chunk]);
      const end = data.indexOf('\r\n\r\n');
      if (end < 0) return;
      const length = Number(/content-length: *(\d+)/i.exec(data.subarray(0, end).toString())?.[1] ?? 0);
      if (data.length < end + 4 + length) return;
      server.requests++;
      conn.destroy();
    });
  });
  await new Promise((resolve) => server.net.listen(0, '127.0.0.1', resolve));
  server.url = `http://127.0.0.1:${server.net.address().port}`;
  return server;
}

describe('TransportError', () => {
  it('names the call and the node of a refused connection', async () => {
    const url = `http://127.0.0.1:${await freePort()}`;
    const err = await new LocalitasClient(url, 't').sqlExec('db1', 'INSERT INTO t (v) VALUES (?)', 1).catch((e) => e);
    assert.ok(err instanceof TransportError, String(err));
    assert.strictEqual(err.method, 'POST');
    assert.strictEqual(err.url, `${url}/apps/data/api/databases/db1/exec`);
    assert.strictEqual(err.code, 'ECONNREFUSED');
    assert.ok(err.message.startsWith(`POST ${url}/apps/data/api/databases/db1/exec: `), err.message);
    assert.match(err.message, /ECONNREFUSED/);
  });

  it('names the call of a dropped connection, which is not sent again', async () => {
    const server = await dropping();
    try {
      const err = await new LocalitasClient(server.url, 't').cache('c').set('k', 'v').catch((e) => e);
      assert.ok(err instanceof TransportError, String(err));
      assert.strictEqual(err.method, 'PUT');
      assert.strictEqual(err.url, `${server.url}/apps/cache/api/caches/c/keys/k`);
      assert.ok(err.message.startsWith(`PUT ${server.url}/apps/cache/api/caches/c/keys/k: `), err.message);
      assert.strictEqual(server.requests, 1);
    } finally {
      server.net.close();
    }
  });

  it('leaves waitReady waiting for a node that refuses', async () => {
    const client = new LocalitasClient(`http://127.0.0.1:${await freePort()}`, 't');
    const waited = new AbortController();
    setTimeout(() => waited.abort(new Error('waited')), 500);
    await assert.rejects(client.waitReady(undefined, { signal: waited.signal }), (e) => e === waited.signal.reason);
  });
});
