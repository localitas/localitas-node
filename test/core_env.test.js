// A process finds core through its environment alone: core sets CORE_URL and
// LOCALITAS_API_TOKEN for every app it starts, and `localitas run` for any
// other process. No file of the node's home is read, as in the Go and Python
// SDKs.
const { LocalitasClient, ConfigError, defaultToken } = require('../src/index');
const fs = require('fs');
const http = require('http');
const os = require('os');
const path = require('path');
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert');

async function withEnv(values, fn) {
  const saved = {};
  for (const k of Object.keys(values)) {
    saved[k] = process.env[k];
    if (values[k] === undefined) delete process.env[k];
    else process.env[k] = values[k];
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

describe('a process finds core in its environment alone', () => {
  let server;
  let url;
  const calls = [];
  before(async () => {
    server = http.createServer((req, res) => {
      calls.push(`${req.url} ${req.headers.authorization}`);
      res.setHeader('Content-Type', 'application/json');
      res.end('[]');
    });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    url = `http://127.0.0.1:${server.address().port}`;
  });
  after(() => server.close());

  it('reaches the core its environment names with the token it gives', async () => {
    await withEnv({ CORE_URL: url, LOCALITAS_API_TOKEN: 'lt_container' }, async () => {
      assert.strictEqual(defaultToken(), 'lt_container');
      await LocalitasClient.default().listDatabases();
    });
    assert.strictEqual(calls.pop(), '/apps/data/api/databases Bearer lt_container');
  });

  it('reads no file of the home, naming the variable and localitas run', async () => {
    const home = fs.mkdtempSync(path.join(os.tmpdir(), 'home-'));
    fs.writeFileSync(path.join(home, 'core.env'), `CORE_URL=${url}\nLOCALITAS_API_TOKEN=lt_node\n`, { mode: 0o600 });
    fs.writeFileSync(path.join(home, 'config.yaml'), 'core:\n  auth:\n    api_token: lt_node\n', { mode: 0o600 });
    await withEnv({ CORE_URL: undefined, LOCALITAS_API_TOKEN: undefined, LOCALITAS_HOME: home, HOME: home }, () => {
      assert.throws(() => LocalitasClient.default(), (e) => e instanceof ConfigError && /CORE_URL is not set/.test(e.message) && e.message.includes('localitas run'));
      assert.strictEqual(defaultToken(), '');
    });
  });

  it('names the token variable when only the URL is set', async () => {
    await withEnv({ CORE_URL: url, LOCALITAS_API_TOKEN: undefined }, () => {
      assert.throws(() => LocalitasClient.default(), (e) => e instanceof ConfigError && /LOCALITAS_API_TOKEN is not set/.test(e.message) && e.message.includes('localitas run'));
    });
  });

  it('refuses a URL that is not core\'s, naming it', async () => {
    await withEnv({ CORE_URL: 'core.invalid:1', LOCALITAS_API_TOKEN: 'lt_node' }, () => {
      assert.throws(() => LocalitasClient.default(), (e) => e instanceof ConfigError && e.message.includes('"core.invalid:1" (from the environment)'));
    });
  });
});
