const { LocalitasClient } = require('../src/index');
const http = require('http');
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');

// vaultUpdateSecrets replaces a credential's secret data, keeping its name
// and address: PUT .../secrets with the data alone.
describe('vaultUpdateSecrets', () => {
  let server;
  let baseUrl;
  let seen;

  before(async () => {
    server = http.createServer((req, res) => {
      let body = '';
      req.on('data', (c) => { body += c; });
      req.on('end', () => {
        seen = { line: `${req.method} ${req.url}`, body: JSON.parse(body) };
        res.writeHead(204);
        res.end();
      });
    });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    baseUrl = `http://127.0.0.1:${server.address().port}`;
  });

  after(() => server.close());

  it('sends the data alone', async () => {
    await new LocalitasClient(baseUrl).withToken('lt_job').vaultUpdateSecrets('cred-1', { refresh_token: 'rotated' });
    assert.strictEqual(seen.line, 'PUT /apps/vault/api/credentials/cred-1/secrets');
    assert.deepStrictEqual(seen.body, { data: { refresh_token: 'rotated' } });
  });
});
