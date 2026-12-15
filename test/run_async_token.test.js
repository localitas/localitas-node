const { LocalitasClient, scope, AUTOMATION_RUN_ID_HEADER } = require('../src/index');
const http = require('http');
const nodeCrypto = require('crypto');
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');

// The public key of the Ed25519 seed of 32 bytes of 7.
const GOLDEN_PUBLIC_KEY = '6kpsY-KcUgq-9VB7Ey7F-ZVHdq6-vnuSQh7qaRRG0iw';
const ED25519_PKCS8_PREFIX = Buffer.from('302e020100300506032b657004220420', 'hex');

function signEd25519(seedByte, claims) {
  const key = nodeCrypto.createPrivateKey({ key: Buffer.concat([ED25519_PKCS8_PREFIX, Buffer.alloc(32, seedByte)]), format: 'der', type: 'pkcs8' });
  const pub = nodeCrypto.createPublicKey(key).export({ format: 'jwk' }).x;
  const payload = Buffer.from(JSON.stringify({ ...claims, kid: scope.ed25519KeyId(Buffer.from(pub, 'base64url')) })).toString('base64url');
  return payload + '.' + nodeCrypto.sign(null, Buffer.from(payload), key).toString('base64url');
}

describe('runAsync completes with the job\'s own token', () => {
  let server;
  let baseUrl;
  const bearers = [];
  let waiting = null;

  before(async () => {
    scope.setIdentityPublicKeys(GOLDEN_PUBLIC_KEY);
    server = http.createServer((req, res) => {
      req.resume();
      req.on('end', () => {
        bearers.push(req.headers.authorization);
        if (waiting) waiting();
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{"status":"completed"}');
      });
    });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    baseUrl = `http://127.0.0.1:${server.address().port}`;
  });

  after(() => {
    server.close();
    scope.resetIdentityPublicKeys();
  });

  const nextBearer = () => new Promise((resolve) => {
    if (bearers.length) return resolve(bearers.shift());
    waiting = () => { waiting = null; resolve(bearers.shift()); };
  });

  // A job's token, minted for its try, lasts as long as the try (a job of
  // days included) and completes it; a call with any other token is
  // completed with the app's own.
  it('completes a job\'s try with the token core sent it', async () => {
    const now = Math.floor(Date.now() / 1000);
    const job = signEd25519(7, { sys: true, permission: 'admin', run: 'r1', try: 'r1/import/1', iat: now, exp: now + 3600 });
    const person = signEd25519(7, { user_id: 'u1', email: 'a@b.c', permission: 'write', iat: now, exp: now + 300 });
    const automation = new LocalitasClient(baseUrl).withToken('lt_app').automation();
    for (const [sent, completesWith] of [[job, job], [person, 'lt_app'], ['', 'lt_app']]) {
      const headers = { [AUTOMATION_RUN_ID_HEADER]: 'r1', 'Idempotency-Key': 'r1/import/1' };
      if (sent) headers.Authorization = 'Bearer ' + sent;
      assert.strictEqual(automation.runAsync({ headers }, async () => null), true);
      assert.strictEqual(await nextBearer(), 'Bearer ' + completesWith);
    }
  });

  // The work of a job core called makes its calls with the job's token,
  // through forJob, so a role given to that job is what the work gets; a
  // call that is not a job's works with the app's own token.
  it('lets the work call core with the job\'s token', async () => {
    const now = Math.floor(Date.now() / 1000);
    const job = signEd25519(7, { sys: true, permission: 'admin', run: 'r1', try: 'r1/sync/1', iat: now, exp: now + 3600 });
    const person = signEd25519(7, { user_id: 'u1', email: 'a@b.c', permission: 'write', iat: now, exp: now + 300 });
    const app = new LocalitasClient(baseUrl).withToken('lt_app');
    for (const [sent, callsWith] of [[job, job], [person, 'lt_app'], ['', 'lt_app']]) {
      const headers = { [AUTOMATION_RUN_ID_HEADER]: 'r1', 'Idempotency-Key': 'r1/sync/1' };
      if (sent) headers.Authorization = 'Bearer ' + sent;
      const jobClient = app.forJob({ headers });
      assert.strictEqual(app.automation().runAsync({ headers }, async () => { await jobClient.listUsers(); return null; }), true);
      assert.strictEqual(await nextBearer(), 'Bearer ' + callsWith, 'the work\'s call');
      await nextBearer();
    }
  });
});

describe('isRefused', () => {
  // Core refusing a request is no reason to ask again; core failing, or
  // being too busy, is.
  it('tells a refusal from a failure', () => {
    const { APIError, isRefused } = require('../src/index');
    for (const [status, want] of [[403, true], [400, true], [404, true], [429, false], [408, false], [503, false]]) {
      assert.strictEqual(isRefused(new APIError('GET', '/x', status, '')), want, String(status));
    }
    assert.strictEqual(isRefused(new Error('connection refused')), false);
  });
});
