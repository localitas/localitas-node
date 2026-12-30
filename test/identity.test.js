const { LocalitasClient, scope } = require('../src/index');
const http = require('http');
const nodeCrypto = require('crypto');
const { describe, it, before, after, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert');

// What core signs at T0 under the Ed25519 seed of 32 bytes of 7; core's
// internal/auth golden test pins the same strings.
const GOLDEN_PUBLIC_KEY = '6kpsY-KcUgq-9VB7Ey7F-ZVHdq6-vnuSQh7qaRRG0iw';
const GOLDEN_TOKEN = 'eyJlbWFpbCI6ImFsaWNlQHRlc3QubG9jYWwiLCJuYW1lIjoiQWxpY2UiLCJ1c2VyX2lkIjoidTEiLCJwZXJtaXNzaW9uIjoid3JpdGUiLCJpYXQiOjE3OTIyMzg0MDAsImV4cCI6MTc5MjIzODcwMCwibWF4IjoxNzkyMzI0ODAwLCJraWQiOiJlZDI1NTE5LV9vRXNFdk9yVE9hcyJ9.C8hu4KQIKHVrA_NyuOnESy33xUYWVqZWDyrONgSpvaTPxCU_aa7xf1N9POyND7eOnwGTh0Pffo71Y-mB3yO9Dg';
const LEGACY_GOLDEN_TOKEN = 'eyJlbWFpbCI6ImFsaWNlQHRlc3QubG9jYWwiLCJuYW1lIjoiQWxpY2UiLCJ1c2VyX2lkIjoidTEiLCJwZXJtaXNzaW9uIjoid3JpdGUifQ.qpBZu3EVKLK3lKw_8Y2WD_VP9nCqx849D30L0r9fo5Y';
const TEST_API_TOKEN = 'lt_test_cluster_token';
const T0 = Date.UTC(2026, 9, 17, 12, 0, 0) / 1000;

// The PKCS#8 DER prefix of an Ed25519 private key; the seed follows it.
const ED25519_PKCS8_PREFIX = Buffer.from('302e020100300506032b657004220420', 'hex');

function signEd25519(seedByte, claims) {
  const key = nodeCrypto.createPrivateKey({ key: Buffer.concat([ED25519_PKCS8_PREFIX, Buffer.alloc(32, seedByte)]), format: 'der', type: 'pkcs8' });
  const pub = nodeCrypto.createPublicKey(key).export({ format: 'jwk' }).x;
  const payload = Buffer.from(JSON.stringify({ ...claims, kid: scope.ed25519KeyId(Buffer.from(pub, 'base64url')) })).toString('base64url');
  return payload + '.' + nodeCrypto.sign(null, Buffer.from(payload), key).toString('base64url');
}

function signHmac(apiToken, claims) {
  const payload = Buffer.from(JSON.stringify(claims)).toString('base64url');
  const key = Buffer.from(nodeCrypto.createHash('sha256').update('localitas-internal-token-v1:' + apiToken).digest().toString('base64'));
  return payload + '.' + nodeCrypto.createHmac('sha256', key).update(payload).digest('base64url');
}

const fresh = (now, ttl = 300) => ({ user_id: 'u1', email: 'alice@test.local', permission: 'write', iat: now, exp: now + ttl, max: now + 86400 });

const LEGACY_ENV = { LOCALITAS_API_TOKEN: TEST_API_TOKEN, LOCALITAS_ACCEPT_LEGACY_IDENTITY_TOKENS: 'true' };

async function withEnv(values, fn) {
  const saved = {};
  for (const k of Object.keys(values)) {
    saved[k] = process.env[k];
    process.env[k] = values[k];
  }
  try {
    return await fn();
  } finally {
    for (const [k, v] of Object.entries(saved)) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  }
}

function assertLegacyRefused(token) {
  assert.throws(() => scope.parseBearerToken(token, { now: T0 }), /legacy identity tokens are no longer accepted/);
}

describe('identity tokens', () => {
  beforeEach(() => {
    scope.setIdentityPublicKeys(GOLDEN_PUBLIC_KEY);
  });

  it("verifies core's Ed25519 token", () => {
    const c = scope.parseBearerToken(GOLDEN_TOKEN, { now: T0 });
    assert.deepStrictEqual([c.user_id, c.permission, c.exp], ['u1', 'write', T0 + 300]);
  });

  it('rejects expired tokens', () => {
    scope.parseBearerToken(GOLDEN_TOKEN, { now: T0 + 300 + 119 });
    assert.throws(() => scope.parseBearerToken(GOLDEN_TOKEN, { now: T0 + 300 + 121 }), /expired/);
  });

  // A container's clock stops while its Mac sleeps and is behind for a
  // while after it wakes: a token core just minted then looks issued in the
  // future. It is core's all the same; only expiry ends it.
  it("an app whose clock is behind takes core's token", () => {
    for (const behind of [121, 15 * 60, 9 * 3600]) {
      assert.strictEqual(scope.parseBearerToken(GOLDEN_TOKEN, { now: T0 - behind }).user_id, 'u1');
    }
  });

  it("rejects another cluster's key", () => {
    assert.throws(() => scope.parseBearerToken(signEd25519(0, fresh(T0)), { now: T0 }));
  });

  it('refuses HMAC-signed tokens even when legacy acceptance is asked for', async () => {
    await withEnv(LEGACY_ENV, () => {
      assertLegacyRefused(LEGACY_GOLDEN_TOKEN);
      assertLegacyRefused(signHmac(TEST_API_TOKEN, fresh(T0)));
      assertLegacyRefused(signHmac(TEST_API_TOKEN, { ...fresh(T0), kid: 'hmac' }));
      assertLegacyRefused(signHmac(TEST_API_TOKEN, { ...fresh(T0), permission: 'admin' }));
    });
  });

  it('refuses a token without an expiry even when legacy acceptance is asked for', async () => {
    const { exp, max, ...noExp } = fresh(T0);
    await withEnv(LEGACY_ENV, () => {
      assertLegacyRefused(signEd25519(7, noExp));
      assertLegacyRefused(signEd25519(7, { ...noExp, exp: 0 }));
    });
    scope.parseBearerToken(signEd25519(7, fresh(T0)), { now: T0 });
  });

  it('takes the public key from the environment', async () => {
    await withEnv({ ...LEGACY_ENV, LOCALITAS_IDENTITY_PUBLIC_KEY: GOLDEN_PUBLIC_KEY }, () => {
      scope.resetIdentityPublicKeys();
      scope.parseBearerToken(GOLDEN_TOKEN, { now: T0 });
      assertLegacyRefused(LEGACY_GOLDEN_TOKEN);
    });
  });
});

// Core addresses each identity it hands an app to that app's ID
// (LOCALITAS_APP_ID): an app takes only those, so another app cannot pass it
// one it was handed, as core's word or as the person's.
describe('identity tokens addressed to this app', () => {
  const THIS_APP = 'app_0123456789abcdef0123456789abcdef';
  const OTHER_APP = 'app_fedcba9876543210fedcba9876543210';
  const header = (claims) => {
    const now = Math.floor(Date.now() / 1000);
    return 'Bearer ' + signEd25519(7, { ...claims, iat: now, exp: now + 300 });
  };

  beforeEach(() => {
    scope.setIdentityPublicKeys(GOLDEN_PUBLIC_KEY);
  });

  it('takes only tokens addressed to it', async () => {
    await withEnv({ LOCALITAS_APP_ID: THIS_APP }, () => {
      for (const [claims, taken] of [
        [{ sys: true, aud: 'app:' + THIS_APP }, true],
        [{ sys: true, aud: 'app:' + OTHER_APP }, false],
        [{ sys: true, aud: 'ext-app' }, false],
        [{ user_id: 'u1', permission: 'read', aud: 'app:' + THIS_APP }, true],
        [{ user_id: 'u1', permission: 'read', aud: 'app:' + OTHER_APP }, false],
      ]) {
        const got = scope.identityFromAuthHeader(header(claims));
        assert.strictEqual(Object.keys(got).length > 0, taken, JSON.stringify(claims));
        if (!taken) assert.throws(() => scope.requireScope(header(claims), scope.SCOPE_READ), /authorization required/);
      }
    });
  });

  it('an app that does not know its ID takes any', async () => {
    await withEnv({ LOCALITAS_APP_ID: '' }, () => {
      assert.ok(Object.keys(scope.identityFromAuthHeader(header({ sys: true, aud: 'app:' + OTHER_APP }))).length > 0);
    });
  });

  // Another app's job calls this app through core, which tells it which
  // app calls and at what level its roles let it: no person, and not core.
  it('another app reaches this one at its level', async () => {
    await withEnv({ LOCALITAS_APP_ID: THIS_APP }, () => {
      const aud = 'app:' + THIS_APP;
      const claims = scope.requireScope(header({ app: OTHER_APP, job: 'scan-attachments', permission: 'write', aud }), scope.SCOPE_WRITE);
      assert.strictEqual(scope.callerApp(claims), OTHER_APP);
      assert.ok(!claims.user_id && !claims.sys);
      assert.throws(() => scope.requireScope(header({ app: OTHER_APP, permission: 'read', aud }), scope.SCOPE_WRITE), /insufficient permission/);
      const person = scope.requireScope(header({ user_id: 'u1', permission: 'read', app: OTHER_APP, aud }), scope.SCOPE_READ);
      assert.strictEqual(scope.callerApp(person), '');
    });
  });
});

// An app holding no public key of core's (no LOCALITAS_IDENTITY_PUBLIC_KEY,
// none loaded from core) cannot verify any token: that is the app's
// misconfiguration, a 503 naming what it lacks, not the caller's bad token
// (an empty identity, answered 401). The app logs it once until a token
// verifies again, and neither says nor logs a secret.
describe('an app holding no identity key', () => {
  const now = Math.floor(Date.now() / 1000);
  const good = 'Bearer ' + signEd25519(7, fresh(now));
  let logged;
  let saved;

  beforeEach(() => {
    logged = [];
    saved = console.error;
    console.error = (...args) => logged.push(args.join(' '));
  });
  afterEach(() => {
    console.error = saved;
    scope.setIdentityPublicKeys(GOLDEN_PUBLIC_KEY);
  });

  it('answers 503 naming what it lacks, logged once', async () => {
    await withEnv({ LOCALITAS_API_TOKEN: TEST_API_TOKEN }, () => {
      scope.setIdentityPublicKeys(GOLDEN_PUBLIC_KEY);
      assert.strictEqual(scope.identityFromAuthHeader(good).user_id, 'u1');
      scope.setIdentityPublicKeys();
      for (let i = 0; i < 3; i++) {
        for (const call of [() => scope.identityFromAuthHeader(good), () => scope.requireScope(good, scope.SCOPE_READ)]) {
          assert.throws(call, (err) => {
            assert.ok(err instanceof scope.NoIdentityKeyError, String(err));
            assert.strictEqual(err.status, 503);
            assert.match(err.message, /LOCALITAS_IDENTITY_PUBLIC_KEY/);
            assert.ok(!err.message.includes(TEST_API_TOKEN));
            return true;
          });
        }
      }
      assert.strictEqual(logged.length, 1, logged.join('\n'));
      assert.match(logged[0], /LOCALITAS_IDENTITY_PUBLIC_KEY/);
      assert.ok(!logged[0].includes(TEST_API_TOKEN));

      scope.setIdentityPublicKeys(GOLDEN_PUBLIC_KEY);
      assert.strictEqual(scope.identityFromAuthHeader(good).user_id, 'u1');
      const forged = 'Bearer ' + signEd25519(9, fresh(now));
      assert.deepStrictEqual(scope.identityFromAuthHeader(forged), {});
      assert.throws(() => scope.requireScope(forged, scope.SCOPE_READ), (err) => err.status === 401);
      scope.setIdentityPublicKeys();
      assert.throws(() => scope.identityFromAuthHeader(good), scope.NoIdentityKeyError);
      assert.strictEqual(logged.length, 2, 'the key lost again after a verified token is logged again');
    });
  });

  it('no token and a legacy token stay an empty identity', () => {
    scope.setIdentityPublicKeys();
    assert.deepStrictEqual(scope.identityFromAuthHeader(''), {});
    assert.deepStrictEqual(scope.identityFromAuthHeader('Bearer ' + LEGACY_GOLDEN_TOKEN), {});
  });
});

describe('identity tokens with core', () => {
  let server;
  let url;
  const state = { seen: [], refreshes: [], askedKeyWith: [], refreshed: '' };

  before(async () => {
    server = http.createServer((req, res) => {
      const auth = req.headers['authorization'];
      const send = (body) => { res.setHeader('Content-Type', 'application/json'); res.end(JSON.stringify(body)); };
      if (req.url === '/api/auth/identity/public-key') {
        state.askedKeyWith.push(auth);
        return send({ alg: 'EdDSA', public_key: GOLDEN_PUBLIC_KEY, accept_legacy: true });
      }
      if (req.url === '/api/auth/identity/refresh') {
        state.refreshes.push(auth);
        return send({ token: state.refreshed });
      }
      if (req.url === '/api/auth/identity/for-user') {
        let body = '';
        req.on('data', (d) => { body += d; });
        req.on('end', () => { state.forUser = { auth, body: JSON.parse(body) }; send({ token: 'minted', expires_at: 1 }); });
        return undefined;
      }
      state.seen.push(auth);
      return send([]);
    });
    await new Promise((r) => server.listen(0, '127.0.0.1', r));
    url = `http://127.0.0.1:${server.address().port}`;
  });
  after(() => server.close());
  beforeEach(() => {
    Object.assign(state, { seen: [], refreshes: [], askedKeyWith: [] });
    scope.setIdentityPublicKeys(GOLDEN_PUBLIC_KEY);
  });
  afterEach(() => scope.setIdentityPublicKeys(GOLDEN_PUBLIC_KEY));

  it('loads the public key from core and refuses legacy tokens though core says accept_legacy', async () => {
    const { exp, max, ...noExp } = fresh(T0);
    await withEnv({ ...LEGACY_ENV, CORE_URL: url, LOCALITAS_IDENTITY_PUBLIC_KEY: '' }, async () => {
      scope.resetIdentityPublicKeys();
      await scope.loadIdentityPublicKey();
      scope.parseBearerToken(GOLDEN_TOKEN, { now: T0 });
      assert.deepStrictEqual(state.askedKeyWith, [`Bearer ${TEST_API_TOKEN}`]);
      assertLegacyRefused(LEGACY_GOLDEN_TOKEN);
      assertLegacyRefused(signHmac(TEST_API_TOKEN, fresh(T0)));
      assertLegacyRefused(signEd25519(7, noExp));
    });
  });

  it('refreshes the identity token a client acts with near its expiry', async () => {
    const original = signEd25519(7, fresh(T0));
    state.refreshed = signEd25519(7, fresh(T0 + 270));
    const client = new LocalitasClient(url, original);
    client.now = () => T0;
    await client.listDatabases();
    client.now = () => T0 + 270;
    await client.listDatabases();
    assert.deepStrictEqual(state.refreshes, [`Bearer ${original}`]);
    assert.deepStrictEqual(state.seen, [`Bearer ${original}`, `Bearer ${state.refreshed}`]);
  });

  it("asks core for a user's token", async () => {
    const token = await new LocalitasClient(url, TEST_API_TOKEN).identityForUser('bob', 'write', 120);
    assert.strictEqual(token, 'minted');
    assert.strictEqual(state.forUser.auth, `Bearer ${TEST_API_TOKEN}`);
    assert.deepStrictEqual(state.forUser.body, { user_id: 'bob', permission: 'write', ttl_seconds: 120 });
  });
});
