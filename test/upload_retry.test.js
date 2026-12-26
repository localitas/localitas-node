const { LocalitasClient, APIError } = require('../src/index');
const http = require('http');
const { describe, it } = require('node:test');
const assert = require('node:assert');

const UPLOADS = '/apps/filesystem/api/uploads';

// core's upload protocol for one upload, answering 409 "the upload is being
// written" to the first heldPatches PATCHes and heldHeads HEADs, as core does
// while a dropped PATCH still holds the upload, and headStatus, when set, to
// every HEAD.
async function tusServer({ heldPatches = 0, heldHeads = 0, headStatus = 0 } = {}) {
  const s = { got: Buffer.alloc(0), length: 0, calls: [] };
  const server = http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      s.calls.push(req.method);
      const answer = (status, headers = {}, body = '') => {
        res.writeHead(status, headers);
        res.end(body);
      };
      if (req.method !== 'GET' && req.headers['tus-resumable'] !== '1.0.0') return answer(412, {}, 'Tus-Resumable is required');
      if (req.method === 'POST' && req.url === UPLOADS) {
        s.length = Number(req.headers['upload-length']);
        return answer(201, { Location: `${UPLOADS}/u1` });
      }
      if (req.method === 'HEAD' && req.url === `${UPLOADS}/u1`) {
        if (headStatus) return answer(headStatus);
        if (heldHeads > 0) {
          heldHeads -= 1;
          return answer(409);
        }
        return answer(200, { 'Upload-Offset': String(s.got.length), 'Upload-Length': String(s.length) });
      }
      if (req.method === 'PATCH' && req.url === `${UPLOADS}/u1`) {
        if (heldPatches > 0) {
          heldPatches -= 1;
          return answer(409, {}, 'the upload is held by another request that has not let go; try again');
        }
        if (req.headers['upload-offset'] !== String(s.got.length)) return answer(409, { 'Upload-Offset': String(s.got.length) }, 'wrong offset');
        s.got = Buffer.concat([s.got, ...chunks]);
        const headers = { 'Upload-Offset': String(s.got.length) };
        if (s.got.length === s.length) headers['Localitas-Node-Id'] = 'n1';
        return answer(204, headers);
      }
      if (req.method === 'GET' && req.url === '/apps/filesystem/api/nodes/n1') {
        return answer(200, { 'Content-Type': 'application/json' }, JSON.stringify({ id: 'n1', name: 'held.bin', size: s.got.length }));
      }
      return answer(404, {}, '404 page not found');
    });
  });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  s.url = `http://127.0.0.1:${server.address().port}`;
  s.close = () => new Promise((resolve) => server.close(resolve));
  s.seen = () => s.calls.join(' ');
  return s;
}

describe('uploadFile while the upload is held', () => {
  it('tries again a PATCH and a HEAD refused while the upload is held, and the upload lands whole', async () => {
    const s = await tusServer({ heldPatches: 1, heldHeads: 1 });
    try {
      const data = Buffer.from('held upload '.repeat(100));
      const node = await new LocalitasClient(s.url, 'tok').uploadFile('root', 'held.bin', data, { chunkBytes: 500 });
      assert.strictEqual(node.id, 'n1');
      assert.ok(s.got.equals(data), `${s.got.length} bytes landed, want ${data.length}`);
      assert.strictEqual(s.seen(), 'POST PATCH HEAD HEAD PATCH PATCH PATCH GET');
    } finally {
      await s.close();
    }
  });

  it('fails with the HEAD\'s 409 when the upload is held past the retries', async () => {
    const s = await tusServer({ heldPatches: 1, headStatus: 409 });
    try {
      await assert.rejects(new LocalitasClient(s.url, 'tok').uploadFile('root', 'held.bin', Buffer.from('held'), { retries: 2 }),
        (e) => e instanceof APIError && e.method === 'HEAD' && e.statusCode === 409);
      assert.strictEqual(s.seen(), 'POST PATCH HEAD HEAD');
    } finally {
      await s.close();
    }
  });

  for (const status of [404, 410]) {
    it(`does not try again an upload gone (HEAD ${status})`, async () => {
      const s = await tusServer({ heldPatches: 1, headStatus: status });
      try {
        await assert.rejects(new LocalitasClient(s.url, 'tok').uploadFile('root', 'held.bin', Buffer.from('held')),
          (e) => e instanceof APIError && e.method === 'HEAD' && e.statusCode === status && e.body.includes('start it again'));
        assert.strictEqual(s.seen(), 'POST PATCH HEAD');
      } finally {
        await s.close();
      }
    });
  }
});
