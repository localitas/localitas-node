/**
 * Localitas Node.js SDK — mirrors the Go client at /client/client.go.
 *
 * Usage:
 *   const { LocalitasClient } = require('@localitas/client');
 *   const client = LocalitasClient.default();
 *   const notes = client.db('notes');
 *   const forecast = await client.app('weather').get('/api/forecast');
 *   client.cache('events').subscribe('orders', 'worker-1', (msg) => console.log(msg.value));
 */

const { checkAppName, checkAppPath } = require('./address');

// Header the platform sets on automation-triggered HTTP calls; carries the run
// ID a handler publishes its async result back to (see AutomationClient.runAsync).
const AUTOMATION_RUN_ID_HEADER = 'Localitas-Automation-Run-ID';

// The levels an automation is shared at (Airflow's can_read and can_edit
// per DAG; Google Drive's viewer, editor, owner).
const SHARE_READ = 'read';
const SHARE_WRITE = 'write';
const SHARE_ADMIN = 'admin';
const SHARE_LEVELS = [SHARE_READ, SHARE_WRITE, SHARE_ADMIN];

// How close to its expiry a client refreshes the identity token it acts with.
const REFRESH_BEFORE_SECONDS = 60;

// The phases of a node's lifecycle waitReady can wait for: every shard has a
// leader; core serves its own calls (users still get 503); every route serves.
const PHASE_RAFT_READY = 'raft_ready';
const PHASE_SERVING = 'serving';
const PHASE_READY = 'ready';

// How long core holds one readiness question before answering that the node
// is not there yet: under core's shortest HTTP write timeout (30 s), which
// would cut a longer one.
const READY_POLL_TIMEOUT_S = 25;
// How long core holds one wait for a run before answering that it has not
// finished, under the same write timeout.
const RUN_WAIT_HOLD_S = 25;
// How long core holds one wait for a setting before answering that its node
// does not run the value yet, under core's 30 s write timeout.
const SETTING_WAIT_HOLD_S = 25;
const REDIAL_FIRST_MS = 100;
const REDIAL_MAX_MS = 5000;
// How long to wait before asking a ready node again that answered 503
// without saying how long.
const DEFAULT_RETRY_AFTER_MS = 1000;

// Core's JSON carries SQLite's 64-bit integers and its floats exactly; a
// Number holds neither every int64 nor, through JSON.stringify, -0. An
// integer beyond Number's safe range is read as a BigInt, from the text core
// wrote (JSON.parse source text access), and a BigInt is written as the
// integer it is; -0 is written -0.0, which core binds as a float.
const INTEGER_LITERAL = /^-?\d+$/;

function parseJSON(text) {
  return JSON.parse(text, (key, value, context) => (
    typeof value === 'number' && !Number.isSafeInteger(value) && context && INTEGER_LITERAL.test(context.source)
      ? BigInt(context.source)
      : value
  ));
}

// A Buffer or Uint8Array is written as a BLOB, {"base64": ...}, as the data
// API binds and answers one, and a number JSON has none for (an infinity,
// NaN) as {"real": "Infinity"}, which core refuses as an argument where
// JSON.stringify would write null and so bind NULL. The replacer reads the
// holder's own value: JSON.stringify hands it a Buffer's toJSON.
function stringifyJSON(body) {
  return JSON.stringify(body, function replace(key, value) {
    const raw = this[key];
    if (raw instanceof Uint8Array) return { base64: Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength).toString('base64') };
    if (typeof value === 'bigint') return JSON.rawJSON(value.toString());
    if (Object.is(value, -0)) return JSON.rawJSON('-0.0');
    if (typeof value === 'number' && !Number.isFinite(value)) {
      return { real: Number.isNaN(value) ? 'NaN' : (value > 0 ? 'Infinity' : '-Infinity') };
    }
    return value;
  });
}

// The reals JSON has no number for, as the data API names them.
const NON_FINITE = { Infinity: Infinity, '-Infinity': -Infinity, NaN: NaN };

/** A value as the data API writes it, as JavaScript holds it: a BLOB,
 *  {"base64": ...}, as a Buffer; a real JSON has no number for,
 *  {"real": "Infinity"}, as the Number; an integer beyond Number's safe
 *  range is already a BigInt (parseJSON). */
function sqlValue(value) {
  if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
    const keys = Object.keys(value);
    if (keys.length === 1 && keys[0] === 'base64' && typeof value.base64 === 'string') return Buffer.from(value.base64, 'base64');
    if (keys.length === 1 && keys[0] === 'real' && value.real in NON_FINITE) return NON_FINITE[value.real];
  }
  return value;
}

/** A row the data API answers ({values: {...}}) with its values as
 *  JavaScript holds them. */
function withSQLValues(row) {
  if (row && typeof row.values === 'object' && row.values !== null) {
    return { ...row, values: Object.fromEntries(Object.entries(row.values).map(([k, v]) => [k, sqlValue(v)])) };
  }
  return row;
}

class APIError extends Error {
  constructor(method, path, statusCode, body, retryAfterMs = 0) {
    super(`${method} ${path}: ${statusCode} ${body}`);
    this.method = method;
    this.path = path;
    this.statusCode = statusCode;
    this.body = body;
    // How long core said to wait before asking again (its Retry-After), in
    // ms; 0 when it said nothing.
    this.retryAfterMs = retryAfterMs;
  }
}

/** A Retry-After header (RFC 9110 10.2.3), delay-seconds or an HTTP date,
 *  as the ms until it from now: 0 for none, a date past, or a value that is
 *  neither. */
function retryAfterMs(header, now = Date.now()) {
  const value = (header ?? '').trim();
  if (!value) return 0;
  if (/^-?\d+$/.test(value)) return Math.max(Number(value), 0) * 1000;
  if (/^\d/.test(value)) return 0;
  const at = Date.parse(value);
  return Number.isNaN(at) ? 0 : Math.max(at - now, 0);
}

/**
 * A call core gave no answer to: the connection was refused or dropped, or
 * the answer stopped coming. It names the call and the node it went to, as
 * Go's *url.Error does; `cause` is fetch's error and `code` the system's
 * (ECONNREFUSED, ECONNRESET, UND_ERR_SOCKET, ...). A write that ends so may
 * have been applied, unless the connection was refused: it is not sent
 * again.
 */
class TransportError extends Error {
  constructor(method, url, cause) {
    let inner = cause;
    while (inner?.cause) inner = inner.cause;
    super(`${method} ${url}: ${transportReason(inner)}`, { cause });
    this.name = 'TransportError';
    this.method = method;
    this.url = url;
    this.code = transportCode(cause);
  }
}

/** What e, the innermost of fetch's errors, says happened. */
function transportReason(e) {
  if (e?.message) return e.message;
  const each = Array.isArray(e?.errors) ? e.errors.map((x) => x?.message).filter(Boolean) : [];
  return each.length ? each.join('; ') : String(e?.code ?? e);
}

/** The system code along e's causes (or among an AggregateError's). */
function transportCode(e) {
  for (; e; e = e.cause) {
    if (e.code) return e.code;
    const coded = Array.isArray(e.errors) ? e.errors.find((x) => x?.code) : undefined;
    if (coded) return coded.code;
  }
  return undefined;
}

/**
 * fetch(url, opts) and its answer's text. A call core gave no answer to
 * rejects with the TransportError naming it, but one the caller's own
 * signal ended, which rejects as the signal did.
 */
async function send(method, url, opts) {
  try {
    const resp = await fetch(url, { ...opts, method });
    return { resp, text: await resp.text() };
  } catch (e) {
    if (opts.signal?.aborted) throw e;
    throw new TransportError(method, url, e);
  }
}

/**
 * Whether err is core refusing the request (a 4xx other than 408 and 429):
 * asking again will be refused again, so a caller stops and says why
 * instead of retrying.
 * @returns {boolean}
 */
function isRefused(err) {
  return err instanceof APIError && err.statusCode >= 400 && err.statusCode < 500 && err.statusCode !== 408 && err.statusCode !== 429;
}

/**
 * This app's own area of the cluster's managed files: the tree core keeps
 * for the app under its ID (owner app:<its ID>), replicated as every managed
 * file is. The app reaches it with its own token and no role, as it reaches
 * its own databases and caches; no person, admin or other app does. When the
 * app is uninstalled its files go to the area's trash. Hold a file by its ID:
 * its path only shows where it is.
 */
class AppFiles {
  constructor(client) {
    this._client = client;
    const appId = process.env.LOCALITAS_APP_ID || '';
    this._owner = appId ? `app:${appId}` : '';
  }

  _path(rest, query = {}) {
    if (!this._owner) {
      throw new ConfigError("LOCALITAS_APP_ID is not set: core sets it for every app it starts; an app's own files are kept under its ID");
    }
    return '/apps/filesystem/api/nodes' + rest + '?' + new URLSearchParams({ ...query, owner_id: this._owner });
  }

  /** Store body (a Buffer or Uint8Array) as a new file named name in the
   *  area's folder folder, a path made as needed ('' for the area's top),
   *  under a free variant of the name where it is taken ("name (2).ext");
   *  resolves to its node. */
  async create(folder, name, body) {
    const query = { name, conflict: 'rename' };
    if (folder) query.folder = folder;
    const path = this._path('', query);
    const headers = this._client._keyed('POST', { 'Content-Type': 'application/octet-stream' });
    const bearer = await this._client._bearer();
    if (bearer) headers['Authorization'] = `Bearer ${bearer}`;
    const { resp, text } = await send('POST', this._client._url(path), { headers, body });
    if (!resp.ok) throw new APIError('POST', path, resp.status, text, retryAfterMs(resp.headers.get('retry-after')));
    const node = parseJSON(text);
    if (!node?.id) throw new Error(`core stored ${name} but named no file ID`);
    return node;
  }

  /** The area's file or folder id. */
  async stat(id) {
    return this._client._do('GET', this._path(`/${esc(id)}`));
  }

  /** Move the area's file or folder id to the area's trash. */
  async remove(id) {
    await this._client._do('DELETE', this._path(`/${esc(id)}`));
  }

  /** The length bytes of the area's file id from offset, read from
   *  whichever node holds them, as a Buffer. Core's answer must be those
   *  bytes (206 from offset): the whole file, or bytes from elsewhere,
   *  rejects, never bytes at the wrong place. */
  async readRange(id, offset, length) {
    if (!(offset >= 0) || !(length > 0)) throw new RangeError(`a range of ${length} bytes from ${offset} is no range`);
    const path = this._path(`/${esc(id)}/content`);
    const headers = { Range: `bytes=${offset}-${offset + length - 1}` };
    const bearer = await this._client._bearer();
    if (bearer) headers['Authorization'] = `Bearer ${bearer}`;
    let resp;
    try {
      resp = await fetch(this._client._url(path), { method: 'GET', headers });
    } catch (e) {
      throw new TransportError('GET', this._client._url(path), e);
    }
    if (!resp.ok) throw new APIError('GET', path, resp.status, await resp.text(), retryAfterMs(resp.headers.get('retry-after')));
    const got = /^bytes (\d+)-\d+\/(\d+|\*)$/.exec(resp.headers.get('content-range') || '');
    if (resp.status !== 206 || !got || Number(got[1]) !== offset) {
      await resp.arrayBuffer();
      throw new Error(`asked core for bytes ${offset}-${offset + length - 1} of ${id}, it answered ${resp.status} ${JSON.stringify(resp.headers.get('content-range') || '')}`);
    }
    return Buffer.from(await resp.arrayBuffer()).subarray(0, length);
  }
}

/** A client is missing configuration it cannot guess, such as CORE_URL. */
class ConfigError extends Error {
  constructor(message) {
    super(message);
    this.name = 'ConfigError';
  }
}

// How a process learns where core is and which token it acts with: core
// gives an app it starts (a container, a FaaS function) CORE_URL and
// LOCALITAS_API_TOKEN, and writes the same variables, with its loopback URL,
// to core.env in its home for the other processes of its machine (an app
// launchd runs, a tool). Each is read from the environment first, from the
// home's file second; the Go and Python SDKs read them the same way.
const CORE_URL_VAR = 'CORE_URL';
const TOKEN_VAR = 'LOCALITAS_API_TOKEN';
const HOME_VAR = 'LOCALITAS_HOME';
const CORE_ENV_FILE = 'core.env';

const CORE_URL_UNSET = 'CORE_URL is not set: core sets it for every app it starts and writes it to core.env in its home ($LOCALITAS_HOME, else ~/.localitas) for the other processes of its machine; outside core pass the URL to the constructor';

/** The home of the core this process belongs to: $LOCALITAS_HOME, else ~/.localitas. */
function coreHome() {
  return process.env[HOME_VAR] || require('path').join(require('os').homedir(), '.localitas');
}

/** { url, token, source, file }: each variable from the environment when
 *  set, else from the home's core.env; source is where the URL came from. */
function coreSettings() {
  let url = (process.env[CORE_URL_VAR] || '').trim();
  let token = (process.env[TOKEN_VAR] || '').trim();
  const file = require('path').join(coreHome(), CORE_ENV_FILE);
  let source = 'environment';
  if (!url || !token) {
    let content = '';
    try {
      content = require('fs').readFileSync(file, 'utf8');
    } catch (_) {
      content = '';
    }
    for (const raw of content.split('\n')) {
      const line = raw.trim();
      const eq = line.indexOf('=');
      if (!line || line.startsWith('#') || eq < 0) continue;
      const key = line.slice(0, eq).trim();
      const value = line.slice(eq + 1).trim();
      if (key === CORE_URL_VAR && !url) {
        url = value;
        source = file;
      } else if (key === TOKEN_VAR && !token) {
        token = value;
      }
    }
  }
  return { url, token, source, file };
}

/** Core's base URL without trailing slashes: CORE_URL, else the one in the
 *  home's core.env; a ConfigError naming the variable and the file when
 *  there is none or it is not an absolute http(s) URL. */
function coreUrlFromEnv() {
  const { url: raw, source, file } = coreSettings();
  if (!raw) throw new ConfigError(`${CORE_URL_UNSET} (${file} has none)`);
  let parsed = null;
  try {
    parsed = new URL(raw);
  } catch (_) {
    parsed = null;
  }
  if (!parsed || (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') || !parsed.host) {
    throw new ConfigError(`CORE_URL ${JSON.stringify(raw)} (from the ${source}) is not an absolute http(s) URL`);
  }
  return raw.replace(/\/+$/, '');
}

/** The WebSocket URL of a cache's pub/sub socket on core at baseUrl: ws for
 *  http, wss for https. Every socket the SDK opens is built here. */
function cacheSocketUrl(baseUrl, cache) {
  const base = String(baseUrl || '').replace(/\/+$/, '');
  if (!base) throw new ConfigError(CORE_URL_UNSET);
  const scheme = base.startsWith('https://') ? 'wss://' : 'ws://';
  return scheme + base.replace(/^https?:\/\//, '') + `/apps/cache/ws/${esc(cache)}`;
}

class LocalitasClient {
  constructor(baseUrl = '', token = '') {
    this.baseUrl = String(baseUrl || '').replace(/\/+$/, '');
    this.token = token;
    /** Unix seconds now; identity tokens are refreshed against it. */
    this.now = () => Date.now() / 1000;
    /** The Idempotency-Key this client's writes carry (withIdempotencyKey). */
    this.idempotencyKey = '';
  }

  /** The client of an app: core's URL (CORE_URL) and the app's token
   *  (LOCALITAS_API_TOKEN), each from the environment core gives an app it
   *  starts, else from the core.env core writes in its home for the other
   *  processes of its machine. Throws a ConfigError naming the variable and
   *  the file when one is missing or malformed. */
  static default() {
    const baseUrl = coreUrlFromEnv();
    const { token, file } = coreSettings();
    if (!token) throw new ConfigError(`LOCALITAS_API_TOKEN is not set: core sets it for every app it starts and writes it to ${file} for the other processes of its machine; outside core pass the token to the constructor`);
    return new LocalitasClient(baseUrl, token);
  }

  /** baseUrl + path; a ConfigError for a client without a base URL. */
  _url(path) {
    if (!this.baseUrl) throw new ConfigError(CORE_URL_UNSET);
    return this.baseUrl + path;
  }

  /** The token to send. An identity token within a minute of its expiry is
   *  first refreshed with core (POST /api/auth/identity/refresh), up to the
   *  max claim core fixed when it minted it; if the refresh fails the current
   *  token is sent and core decides. */
  async _bearer() {
    if (!this.token) return '';
    const { unverifiedClaims } = require('./scope');
    const claims = unverifiedClaims(this.token);
    const exp = Number(claims.exp || 0);
    const max = Number(claims.max || 0);
    if (exp && max > exp && exp - this.now() < REFRESH_BEFORE_SECONDS) {
      try {
        const resp = await fetch(this._url('/api/auth/identity/refresh'), {
          method: 'POST', headers: { Authorization: `Bearer ${this.token}` },
        });
        if (resp.ok) {
          const body = await resp.json();
          if (body && body.token) this.token = body.token;
        }
      } catch (_) {
        // keep the current token; core decides
      }
    }
    return this.token;
  }

  /** Ask core for a short-lived identity token for an existing user, so the
   *  app's background work can act as that user. Only core's system token may
   *  ask; core grants at most write, never more than the user's own
   *  permission, caps the lifetime at 15 minutes and audit-logs it. */
  async identityForUser(userId, permission = 'read', ttlSeconds = 300) {
    const resp = await this._do('POST', '/api/auth/identity/for-user', { user_id: userId, permission, ttl_seconds: ttlSeconds });
    return (resp && resp.token) || '';
  }

  withToken(token) {
    return new LocalitasClient(this.baseUrl, token);
  }

  /**
   * This client with its writes (every call but GET and HEAD) sent with key
   * as their Idempotency-Key: core applies each at most once, answering the
   * same write sent again with its first answer (Idempotent-Replayed: true),
   * 409 while the first still runs and 422 for the key with another write;
   * a key is kept for core.idempotency.ttl (24h). Use one key per write,
   * and the same key for every attempt of it:
   *
   *   const keyed = client.withIdempotencyKey(crypto.randomUUID());
   *   await keyed.sqlExec(db, 'INSERT INTO orders (id) VALUES (?)', 42);
   *   // on a failure that may have applied, send it again through keyed
   *
   * Uploads (tus) resume by offset and carry none.
   * @returns {LocalitasClient}
   */
  withIdempotencyKey(key) {
    const c = new LocalitasClient(this.baseUrl, this.token);
    c.now = this.now;
    c.idempotencyKey = key || '';
    return c;
  }

  /** headers with this client's Idempotency-Key when method writes and
   *  headers name none. */
  _keyed(method, headers) {
    const out = { ...headers };
    const named = Object.keys(out).some((k) => k.toLowerCase() === 'idempotency-key');
    if (this.idempotencyKey && method !== 'GET' && method !== 'HEAD' && !named) out['Idempotency-Key'] = this.idempotencyKey;
    return out;
  }

  /**
   * This client acting with the token core sent with a call (a request, or
   * its headers) when the call is a job's, minted for its try: what the
   * job's work does at core is what the roles give that job, for as long as
   * the try runs. This client itself for any other call.
   * @returns {LocalitasClient}
   */
  forJob(req) {
    if (!req || typeof req === 'string') return this;
    const headers = req.headers && typeof req.headers === 'object' ? req.headers : req;
    const { parseBearerToken, tokenFromAuthHeader } = require('./scope');
    const token = tokenFromAuthHeader(headerValue(headers, 'Authorization'));
    if (!token) return this;
    try {
      if (!parseBearerToken(token).try) return this;
    } catch {
      return this;
    }
    return this.withToken(token);
  }

  /**
   * Call another app by name: its endpoints are at /apps/ext/<name> on core,
   * whichever node runs it.
   * @param {string} name - The app's name.
   * @returns {AppRef}
   */
  app(name) {
    return new AppRef(this, checkAppName(name));
  }

  /**
   * The app's system database named name, as a Database. Its ID is resolved
   * on first use (and retried on the next use after a failure), so an app
   * started while core's data shard elects does not fail here.
   * @param {string} name - The database's name.
   * @returns {Database}
   */
  db(name) {
    if (typeof name !== 'string' || !name) throw new TypeError('db name must be a non-empty string');
    return new Database(null, { client: this, name });
  }

  // ── Databases ──────────────────────────────────────────────

  async listDatabases() {
    return this._do('GET', '/apps/data/api/databases');
  }

  async createDatabase(name, system = false) {
    if (system) return this._do('POST', '/apps/data/api/system-dbs', { name });
    return this._do('POST', '/apps/data/api/databases', { name });
  }

  async getDatabase(dbId) {
    return this._do('GET', `/apps/data/api/databases/${esc(dbId)}`);
  }

  async deleteDatabase(dbId) {
    return this._do('DELETE', `/apps/data/api/databases/${esc(dbId)}`);
  }

  /**
   * Export database dbId, whole, as a SQLite file: one point in time, the
   * person's tables without Localitas's own (its replication tables and
   * search index), which any sqlite3 opens. Without dest it resolves to the
   * file's bytes (a Buffer); with dest, a path, it writes the file beside
   * that name, renames it there once whole, and resolves to its size. A
   * system database is refused (403), as is an export the node has no room
   * to copy (507).
   * @param {string} dbId
   * @param {string|null} [dest]
   * @returns {Promise<Buffer|number>}
   */
  async exportDatabase(dbId, dest = null) {
    const route = `/apps/data/api/databases/${esc(dbId)}/export`;
    const url = this._url(route);
    const headers = {};
    const bearer = await this._bearer();
    if (bearer) headers['Authorization'] = `Bearer ${bearer}`;
    let resp;
    try {
      resp = await fetch(url, { method: 'GET', headers });
    } catch (e) {
      throw new TransportError('GET', url, e);
    }
    if (!resp.ok) throw new APIError('GET', route, resp.status, await resp.text());
    if (dest === null) return Buffer.from(await resp.arrayBuffer());
    const fs = require('fs');
    const path = require('path');
    const { pipeline } = require('stream/promises');
    const { Readable } = require('stream');
    const part = path.join(path.dirname(dest), `.${path.basename(dest)}.part`);
    try {
      await pipeline(Readable.fromWeb(resp.body), fs.createWriteStream(part));
    } catch (e) {
      fs.rmSync(part, { force: true });
      throw new TransportError('GET', url, e);
    }
    fs.renameSync(part, dest);
    return fs.statSync(dest).size;
  }

  /**
   * Make a new database named name ('' for the server's default) from a
   * SQLite file: src is a path or the file's bytes (a Buffer or Uint8Array).
   * Its tables, rows and rowids, sequences, indexes, views, triggers and
   * pragmas come in; nothing is kept unless all of it is. A file that is not
   * SQLite, is in WAL mode, damaged, a node's own copy or holds virtual
   * tables is refused (400); one past core.apps.data.import_max_bytes is
   * 413; no room on the node is 507.
   * @param {string} name
   * @param {string|Uint8Array} src
   * @returns {Promise<object>} the new database
   */
  async importDatabase(name, src) {
    let route = '/apps/data/api/databases/import';
    if (name) route += `?name=${encodeURIComponent(name)}`;
    const url = this._url(route);
    const headers = this._keyed('POST', { 'Content-Type': 'application/vnd.sqlite3' });
    const bearer = await this._bearer();
    if (bearer) headers['Authorization'] = `Bearer ${bearer}`;
    const opts = { method: 'POST', headers };
    if (typeof src === 'string') {
      const fs = require('fs');
      headers['Content-Length'] = String(fs.statSync(src).size);
      opts.body = fs.createReadStream(src);
      opts.duplex = 'half';
    } else {
      opts.body = src;
    }
    const { resp, text } = await send('POST', url, opts);
    if (!resp.ok) throw new APIError('POST', route, resp.status, text);
    return parseJSON(text);
  }

  // ── Migrations ─────────────────────────────────────────────

  async listMigrations(dbId) {
    return this._do('GET', `/apps/data/api/databases/${esc(dbId)}/migrations`);
  }

  async applyMigration(dbId, version, description, upSql, downSql = '') {
    return this._do('POST', `/apps/data/api/databases/${esc(dbId)}/migrations`, {
      version, description, up_sql: upSql, down_sql: downSql,
    });
  }

  /**
   * Run migration migrationId's down SQL (its id as applyMigration answered
   * it) in one replicated transaction and record it rolled back. One already
   * rolled back answers its record and runs nothing; one with no down SQL is
   * a 409. Applying its version again runs its up SQL again, under the same
   * ID.
   */
  async rollbackDatabaseMigration(dbId, migrationId) {
    return this._do('POST', `/apps/data/api/databases/${esc(dbId)}/migrations/${esc(migrationId)}/rollback`);
  }

  // ── Tables & Rows ──────────────────────────────────────────

  async listTables(dbId) {
    return this._do('GET', `/apps/data/api/databases/${esc(dbId)}/tables`);
  }

  // A row's values, and SQL's arguments and answers, are as JavaScript holds
  // them: a Number, a BigInt beyond 2^53, a string, a Buffer (a BLOB), null.

  async insertRow(dbId, tableId, values) {
    return withSQLValues(await this._do('POST', `/apps/data/api/databases/${esc(dbId)}/tables/${esc(tableId)}/rows`, { values }));
  }

  async updateRow(dbId, tableId, rowId, values) {
    return this._do('PUT', `/apps/data/api/databases/${esc(dbId)}/tables/${esc(tableId)}/rows/${esc(rowId)}`, { values });
  }

  async deleteRow(dbId, tableId, rowId) {
    return this._do('DELETE', `/apps/data/api/databases/${esc(dbId)}/tables/${esc(tableId)}/rows/${esc(rowId)}`);
  }

  async listRows(dbId, tableId, limit = 100, offset = 0) {
    const rows = await this._do('GET', `/apps/data/api/databases/${esc(dbId)}/tables/${esc(tableId)}/rows?limit=${limit}&offset=${offset}`);
    return (rows || []).map(withSQLValues);
  }

  async getRow(dbId, tableId, rowId) {
    return withSQLValues(await this._do('GET', `/apps/data/api/databases/${esc(dbId)}/tables/${esc(tableId)}/rows/${esc(rowId)}`));
  }

  // ── Raw SQL ────────────────────────────────────────────────

  async sqlExec(dbId, sql, ...args) {
    return this._do('POST', `/apps/data/api/databases/${esc(dbId)}/exec`, { sql, args });
  }

  /** A read: {columns, types (each column's declared type), rows}, each
   *  value as JavaScript holds it. */
  async sqlQuery(dbId, sql, ...args) {
    const result = await this._do('POST', `/apps/data/api/databases/${esc(dbId)}/query`, { sql, args });
    if (result && Array.isArray(result.rows)) result.rows = result.rows.map((row) => row.map(sqlValue));
    return result;
  }

  /**
   * sqlQuery with options: maxStaleness, a duration as Go writes one ('500ms',
   * '5s', '1h'), lets the node reached answer from its own copy when that
   * copy was confirmed current within it, with no leader to ask; past it the
   * read is a 503 to try again. Without it, a linearizable read.
   */
  async sqlQueryWith(dbId, { maxStaleness = '' } = {}, sql, ...args) {
    const body = { sql, args };
    if (maxStaleness) body.max_staleness = maxStaleness;
    const result = await this._do('POST', `/apps/data/api/databases/${esc(dbId)}/query`, body);
    if (result && Array.isArray(result.rows)) result.rows = result.rows.map((row) => row.map(sqlValue));
    return result;
  }

  /**
   * Apply statements ({sql, args}) as one atomic transaction. `unlessExists`
   * ({sql, args}) makes it conditional: core runs that read-only query inside
   * the replicated transaction, on the state every node holds at its place in
   * the log, and applies nothing when it returns a row. The result then has
   * `skipped: true` — a success, not an error — so of writers racing on one
   * condition exactly one applies. Core refuses a query that is not one
   * read-only SELECT, WITH or VALUES statement.
   */
  async sqlTransaction(dbId, statements, unlessExists) {
    const body = { statements };
    if (unlessExists) body.unless_exists = unlessExists;
    return this._do('POST', `/apps/data/api/databases/${esc(dbId)}/exec`, body);
  }

  // ── Search ─────────────────────────────────────────────────

  async searchFts(query, limit = 100, databaseId = '') {
    let path = `/apps/data/api/search?q=${esc(query)}&limit=${limit}`;
    if (databaseId) path += `&database_id=${esc(databaseId)}`;
    return this._do('GET', path);
  }

  /**
   * Register the app listening on port with core, so core proxies to it and
   * runs its jobs. The app tells core only where it is (that port on its own
   * host); core reads the rest from its health.json,
   * cron.json, events.json and public-paths.json. Returns at once and, in the background,
   * waits until core is ready (waitReady) and registers the app once, since
   * core reads the app while registering it. A registration core answers 503
   * (not ready: it restarted) waits again; one it answers 502 (the app does
   * not answer yet) is asked again after a bounded backoff; any other failure
   * is logged as an error and not tried again. Call withdraw() on shutdown.
   *
   * In a container it does nothing: core registers app containers itself
   * when Docker reports them healthy, and only core knows the port it
   * published.
   */
  announce(port) {
    return new Announcement(this, port);
  }

  /**
   * Wait until the node this client talks to is at phase (PHASE_READY,
   * PHASE_SERVING or PHASE_RAFT_READY) with every hook of it finished. Asks
   * core's readiness endpoint, a long poll core answers at the transition
   * itself, and asks again when core answers that the node is not there
   * yet: the poll's timeout passed, or the node drains (its next boot
   * follows). Resolves once ready; rejects with signal's reason once signal
   * aborts, and with any other failure, a fault no waiting mends.
   */
  async waitReady(phase = PHASE_READY, { signal } = {}) {
    await this._waitReady(phase, signal);
  }

  /** waitReady, resolving to whether the node was not at phase when first
   *  asked. */
  async _waitReady(phase, signal) {
    let redial = REDIAL_FIRST_MS;
    for (let again = false; ; again = true) {
      signal?.throwIfAborted();
      let answer;
      try {
        answer = await this._askReady(phase, signal);
      } catch (e) {
        if (signal?.aborted || !coreDown(e)) throw e;
        // Core's process is not running or not yet listening: the one case
        // with no event to wait on, so dial again after a bounded backoff.
        await sleep(redial, signal);
        redial = Math.min(2 * redial, REDIAL_MAX_MS);
        continue;
      }
      redial = REDIAL_FIRST_MS;
      if (answer.ready) return again;
      // A draining node answers at once until its HTTP stops; core says when
      // to ask again.
      if (answer.phase === 'draining' || answer.phase === 'stopped') await sleep(answer.retryAfterMs, signal);
    }
  }

  /**
   * After a call failed with err because core could not take it
   * (notReady), wait until it may be asked again: until the node is ready
   * (waitReady), and, when it was ready already, for the Retry-After of its
   * 503 (its store could not take the call now: no leader, a shard moving).
   * Asking such a node again at once is refused again, as fast as it can
   * answer. Rejects with signal's reason once signal aborts.
   */
  async _waitToAskAgain(err, signal) {
    const waited = await this._waitReady(PHASE_READY, signal);
    if (waited || !(err instanceof APIError) || err.statusCode !== 503) return;
    await sleep(err.retryAfterMs > 0 ? err.retryAfterMs : DEFAULT_RETRY_AFTER_MS, signal);
  }

  /** Ask core's readiness endpoint once, held up to READY_POLL_TIMEOUT_S. */
  async _askReady(phase, signal) {
    const path = `/api/system/ready?phase=${esc(phase)}&timeout=${READY_POLL_TIMEOUT_S}s`;
    const { resp, text } = await send('GET', this._url(path), { signal });
    if (resp.status !== 200 && resp.status !== 503) throw new APIError('GET', path, resp.status, text);
    let answer = null;
    try {
      answer = JSON.parse(text);
    } catch {
      answer = null;
    }
    if (!answer || typeof answer !== 'object' || answer.ready !== (resp.status === 200)) {
      throw new APIError('GET', path, resp.status, `not core's readiness answer: ${text}`);
    }
    const retryAfter = Number(resp.headers.get('retry-after') ?? '1');
    return { ready: answer.ready, phase: answer.phase || '', retryAfterMs: (Number.isFinite(retryAfter) && retryAfter >= 0 ? retryAfter : 1) * 1000 };
  }

  // ── Permissions ────────────────────────────────────────────

  /** Make the calling user the owner of an unowned resource (or one it already owns). */
  async claimResource(app, resourceType, resourceId) {
    return this._do('POST', '/api/permissions/set-owner', {
      app, resource_type: resourceType, resource_id: resourceId,
    });
  }

  /** The calling user's permission on a resource ('' for none). */
  async checkPermission(app, resourceType, resourceId) {
    const result = await this._do('POST', '/api/permissions/check', {
      app, resource_type: resourceType, resource_id: resourceId,
    });
    return result?.permission || '';
  }

  // The *AsUser methods let an app backend, holding the node's system token,
  // act for the user making the request. Core admits them from that token
  // alone: a person's token, an admin's too, is refused with 403.

  async setResourceOwnerAsUser(userId, app, resourceType, resourceId) {
    return this._do('POST', `/api/permissions/users/${esc(userId)}/set-owner`, {
      app, resource_type: resourceType, resource_id: resourceId,
    });
  }

  async checkPermissionAsUser(userId, app, resourceType, resourceId) {
    const result = await this._do('POST', `/api/permissions/users/${esc(userId)}/check`, {
      app, resource_type: resourceType, resource_id: resourceId,
    });
    return result?.permission || '';
  }

  async deleteResourcePermissionsAsUser(userId, app, resourceType, resourceId) {
    const path = `/api/permissions/users/${esc(userId)}/resources/${esc(app)}/${esc(resourceType)}/${esc(resourceId)}`;
    return this._do('DELETE', path);
  }

  async listResourceMembers(app, resourceType, resourceId) {
    const path = `/api/permissions/${esc(app)}/${esc(resourceType)}/${esc(resourceId)}/members`;
    const result = await this._do('GET', path);
    return result?.members || [];
  }

  async addResourceMember(app, resourceType, resourceId, userId = '', groupId = '', permission = 'read') {
    const path = `/api/permissions/${esc(app)}/${esc(resourceType)}/${esc(resourceId)}/members`;
    return this._do('POST', path, { user_id: userId, group_id: groupId, permission });
  }

  async removeResourceMember(app, resourceType, resourceId, userId = '', groupId = '') {
    const path = `/api/permissions/${esc(app)}/${esc(resourceType)}/${esc(resourceId)}/members`;
    return this._do('DELETE', path, { user_id: userId, group_id: groupId });
  }

  async getResourceOwner(app, resourceType, resourceId) {
    const path = `/api/permissions/${esc(app)}/${esc(resourceType)}/${esc(resourceId)}/owner`;
    const result = await this._do('GET', path);
    return result?.owner_id || '';
  }

  async deleteResourcePermissions(app, resourceType, resourceId) {
    const path = `/api/permissions/${esc(app)}/${esc(resourceType)}/${esc(resourceId)}`;
    return this._do('DELETE', path);
  }

  async listAccessibleResources(app, resourceType) {
    const path = `/api/permissions/accessible?app=${esc(app)}&resource_type=${esc(resourceType)}`;
    const result = await this._do('GET', path);
    return result?.resources || [];
  }

  async getUserGroupIds(userId) {
    const path = `/api/users/${esc(userId)}/groups`;
    const result = await this._do('GET', path);
    return result?.group_ids || [];
  }

  async listUsers() {
    const result = await this._do('GET', '/api/users');
    return result?.users || [];
  }

  /**
   * Disable the person (admins only): they sign in through no door (their
   * sessions end, their tokens are refused) and their automations do not
   * run, until enableUser; recorded in the audit log. Rejects with core's
   * 409 for yourself, the last enabled admin, no such person, or one
   * disabled already. Resolves { id, email, name, disabled_at }.
   */
  async disableUser(userId) {
    return this._do('POST', `/api/users/${esc(userId)}/disable`);
  }

  /**
   * Enable a disabled person again (admins only): they sign in again and
   * their automations that were on run again. Rejects with core's 409 for
   * no such person or one not disabled.
   */
  async enableUser(userId) {
    return this._do('POST', `/api/users/${esc(userId)}/enable`);
  }

  /**
   * The cluster's audit log, newest first: { entries, next }, each entry
   * { id, actor_id, action, app, resource_type, resource_id, owner_id,
   * detail, created_at }; next is the before of the page after. filter
   * narrows it: actorId, ownerId, app, resourceType, resourceId, action,
   * since (Unix seconds), before, limit. Admins only (core's 403).
   */
  async auditLog(filter = {}) {
    return this._do('GET', `/api/audit${auditQuery(filter)}`);
  }

  /** What was done to your things and to you, narrowed as auditLog. */
  async myAudit(filter = {}) {
    return this._do('GET', `/api/audit/mine${auditQuery(filter)}`);
  }

  /**
   * What every app asks for in its roles.json, read from the apps now:
   * { requests: [{ app, request, role, status }], problems: [...] }, status
   * pending, approved or changed. Admins only.
   */
  async listRoleRequests() {
    return this._do('GET', '/api/app-roles');
  }

  /**
   * Approve the role app asks for as name, as the app asks it now: it is
   * saved as a role for that app alone, returned. Admins only.
   */
  async approveRoleRequest(app, name) {
    return this._do('POST', `/api/app-roles/${esc(app)}/${esc(name)}/approve`);
  }

  // ── Cluster settings ──
  // A cluster setting is one value every node runs a key core declares
  // with, replicated through Raft; it wins over each node's
  // config-core.yaml until it is reset. Each key is answered as
  // { key, description, set, value, updated_by, updated_by_email,
  // updated_at, running }, value and running the JSON of the key's type.

  /** Every key core declares, its setting and what this node runs. */
  async clusterSettings() {
    const result = await this._do('GET', '/api/cluster/settings');
    return result?.settings || [];
  }

  /** One declared key; 404 for a key core does not declare. */
  async clusterSetting(key) {
    return this._do('GET', `/api/cluster/settings/${esc(key)}`);
  }

  /**
   * Make value, the key's type as JSON, what every node runs key with.
   * Admins only; an undeclared key or a value its type refuses is refused
   * (400) and nothing changes.
   */
  async setClusterSetting(key, value) {
    return this._do('PUT', `/api/cluster/settings/${esc(key)}`, { value });
  }

  /**
   * Return key once the node answering runs it with running, the key's type
   * as JSON, without polling: core's long poll answers as soon as the node
   * applies a change that makes it run the value, or after core's hold that
   * it does not, when it asks again. A set is answered once the cluster
   * committed it; each node runs it once it applied it. The value is
   * compared as the node runs it: "1h" is the "1h0m0s" it reports. An
   * undeclared key (404) or a value the key refuses (400) rejects with
   * core's APIError; a core that cannot answer yet is waited for as
   * waitForRun waits; the wait rejects after timeout ms.
   */
  async awaitClusterSetting(key, running, { timeout = 60000 } = {}) {
    const signal = AbortSignal.timeout(timeout);
    const deadline = Date.now() + timeout;
    const want = JSON.stringify(running);
    const timedOut = () => new Error(`Timeout waiting for the node to run ${key} ${want}`);
    for (;;) {
      const remaining = deadline - Date.now();
      if (remaining <= 0 || signal.aborted) throw timedOut();
      const holdMs = Math.min(SETTING_WAIT_HOLD_S * 1000, remaining);
      const query = new URLSearchParams({ running: want, timeout: `${holdMs}ms` });
      let answer;
      try {
        answer = await this._do('GET', `/api/cluster/settings/${esc(key)}?${query}`, null, { signal });
      } catch (e) {
        if (signal.aborted) throw timedOut();
        if (!notReady(e)) throw e;
        try {
          await this._waitToAskAgain(e, signal);
        } catch (err) {
          if (signal.aborted) throw timedOut();
          throw err;
        }
        continue;
      }
      if (!answer || answer.reached === undefined) {
        throw new Error(`core answered no reached for ${key}: it does not wait for settings`);
      }
      if (answer.reached) return answer;
    }
  }

  /** Remove key's setting: every node runs it from its own file again. Admins only. */
  async resetClusterSetting(key) {
    return this._do('DELETE', `/api/cluster/settings/${esc(key)}`);
  }

  // The cluster's backup keys (admin): the key slots every S3 backup
  // drive's bucket holds, each the backup master key wrapped by a key a
  // person keeps. A slot is { id, kind ('recovery' or 'passphrase'),
  // created_at, created_by }; a repository written is { drive_id, name,
  // location, error }, error empty when it was written.

  /** { slots, kit_issued }: nothing that opens a slot. */
  async backupKeys() {
    return this._do('GET', '/api/cluster/backup/keys');
  }

  /**
   * Issue the emergency kit: { kit: { recovery_key, repository_id, slot },
   * repositories }. The recovery key is in this answer alone: core keeps no
   * copy. A later kit names the recovery slot it replaces; one that names
   * none is refused (409).
   */
  async issueBackupKit(replaces = '') {
    return this._do('POST', '/api/cluster/backup/kit', replaces ? { replaces } : null);
  }

  /** Add a passphrase slot (at least 12 characters): { slot, repositories }. */
  async addBackupPassphrase(passphrase) {
    return this._do('POST', '/api/cluster/backup/keys', { passphrase });
  }

  /** Remove a key slot from the cluster and every repository; the last one is refused (409). */
  async removeBackupKey(slotId) {
    return this._do('DELETE', `/api/cluster/backup/keys/${esc(slotId)}`);
  }

  /**
   * Whether each node's app instances take requests: one entry per node,
   * { node_id, version, instances, error }, each instance { app, node_id,
   * ready, since, reason, failed_checks, failed_calls, history }. Each node
   * checks its own instances; a node that did not answer has error.
   */
  async supervision() {
    const result = await this._do('GET', '/api/system/supervision');
    return result?.nodes || [];
  }

  async listGroups() {
    const result = await this._do('GET', '/api/groups');
    return result?.groups || [];
  }

  // ── Vault ──────────────────────────────────────────────────

  async vaultListCredentials() {
    const result = await this._do('GET', '/apps/vault/api/credentials');
    return result?.credentials || [];
  }

  async vaultGetSecrets(publicId) {
    return this._do('GET', `/apps/vault/api/credentials/${esc(publicId)}/secrets`);
  }

  /**
   * Create a credential holding the secrets data, which are text: bytes, or
   * a string holding a lone surrogate, reject with NotTextError.
   */
  async vaultCreateCredential(name, { url = '', keychainSync = false, data = {} } = {}) {
    credentialText(name, url, data);
    return this._do('POST', '/apps/vault/api/credentials', {
      name, url, keychain_sync: keychainSync, data,
    });
  }

  async vaultUpdateCredential(publicId, name, { url = '', keychainSync = false, data = {} } = {}) {
    credentialText(name, url, data);
    return this._do('PUT', `/apps/vault/api/credentials/${esc(publicId)}`, {
      name, url, keychain_sync: keychainSync, data,
    });
  }

  /**
   * Replace credential publicId's secret data, keeping its name and
   * address: what a job writes for a token that rotates. A person needs
   * write on it; a job needs both sides: its owner shares it with
   * Localitas at write, and a role opens it to the job at write. The
   * secrets are text (NotTextError).
   */
  async vaultUpdateSecrets(publicId, data) {
    credentialText('', '', data);
    return this._do('PUT', `/apps/vault/api/credentials/${esc(publicId)}/secrets`, { data });
  }

  async vaultDeleteCredential(publicId) {
    return this._do('DELETE', `/apps/vault/api/credentials/${esc(publicId)}`);
  }

  /** Credential publicId's metadata, never its secrets. */
  async vaultGetCredential(publicId) {
    return this._do('GET', `/apps/vault/api/credentials/${esc(publicId)}`);
  }

  /**
   * Give credential publicId a new public ID, the old one no longer naming
   * it, and return the new one. Its secrets are unchanged.
   */
  async vaultRegenerateId(publicId) {
    const result = await this._do('POST', `/apps/vault/api/credentials/${esc(publicId)}/regenerate-id`);
    return result?.public_id || '';
  }

  /** The users and groups credential publicId is shared with: each { user_id or group_id, permission }. */
  async vaultListMembers(publicId) {
    const result = await this._do('GET', `/apps/vault/api/credentials/${esc(publicId)}/members`);
    return result?.members || [];
  }

  /** Share credential publicId with a user or a group. */
  async vaultAddMember(publicId, { userId = '', groupId = '', permission = 'read' } = {}) {
    return this._do('POST', `/apps/vault/api/credentials/${esc(publicId)}/members`, { user_id: userId, group_id: groupId, permission });
  }

  /** Stop sharing credential publicId with a user or a group. */
  async vaultRemoveMember(publicId, { userId = '', groupId = '' } = {}) {
    return this._do('DELETE', `/apps/vault/api/credentials/${esc(publicId)}/members`, { user_id: userId, group_id: groupId });
  }

  // ── Files ──────────────────────────────────────────────────

  /**
   * Copy node id, a folder with what is in it, into folder parentId ('' or
   * 'root' for the root) as name: the new node, or with replace the node
   * whose content it replaced. The copy counts toward the quota (507 when it
   * does not fit); a folder is never copied into itself (400); a taken name
   * without replace is a 409.
   */
  async copyNode(id, { parentId = '', name = '', replace = false } = {}) {
    return this._do('POST', `/apps/filesystem/api/nodes/${esc(id)}/copy`, { parent_id: parentId, name, replace });
  }

  /**
   * Upload src (a path, or the bytes as a Buffer or Uint8Array) into folder
   * parentId ('root' for the root) as name, as a resumable upload (tus 1.0,
   * /apps/filesystem/api/uploads): chunkBytes a request, and after a part
   * that failed (a dropped connection, a node restarting) from where core
   * says the upload is, up to retries times a part; a request answered 409
   * while an earlier request (a dropped part) still holds the upload is
   * tried again the same way. A HEAD's 404 or 410 is the upload lost.
   * Resolves to the file's node. conflict is what a taken name does: 'fail' (the default, a 409),
   * 'rename' or 'replace'. Refusals reject with APIError: 413 past
   * core.apps.filesystem.upload.max_bytes, 507 past the quota or a full
   * disk, 409 a taken name, 404 a folder the caller cannot see or an upload
   * whose node is gone.
   * @param {string} parentId
   * @param {string} name
   * @param {string|Uint8Array} src
   * @param {{conflict?: string, chunkBytes?: number, retries?: number}} [opts]
   * @returns {Promise<object>}
   */
  async uploadFile(parentId, name, src, { conflict = '', chunkBytes = 8 << 20, retries = 5 } = {}) {
    const fs = require('fs');
    let size;
    let readPart;
    let fd = null;
    if (typeof src === 'string') {
      fd = fs.openSync(src, 'r');
      size = fs.fstatSync(fd).size;
      readPart = (offset, n) => {
        const buf = Buffer.alloc(n);
        const got = fs.readSync(fd, buf, 0, n, offset);
        return buf.subarray(0, got);
      };
    } else {
      const bytes = Buffer.from(src.buffer ? src.buffer.slice(src.byteOffset, src.byteOffset + src.byteLength) : src);
      size = bytes.length;
      readPart = (offset, n) => bytes.subarray(offset, offset + n);
    }
    const b64 = (v) => Buffer.from(v, 'utf8').toString('base64');
    const meta = [`parent_id ${b64(parentId)}`, `name ${b64(name)}`];
    if (conflict) meta.push(`conflict ${b64(conflict)}`);
    const base = '/apps/filesystem/api/uploads';
    try {
      let r = await this._tus('POST', base, null, { 'Upload-Length': String(size), 'Upload-Metadata': meta.join(',') });
      if (r.status !== 201) throw new APIError('POST', base, r.status, r.text);
      const at = r.headers.get('location') || '';
      if (!at.startsWith(base + '/')) throw new Error(`upload ${name}: core named the upload ${JSON.stringify(at)}`);
      let offset = 0;
      let failed = 0;
      const retry = async (method, status) => {
        failed += 1;
        if (failed > retries) throw new APIError(method, at, status, `the request kept failing (${failed} times)`);
        await new Promise((resolve) => setTimeout(resolve, 500 * failed));
      };
      for (;;) {
        const part = readPart(offset, Math.min(chunkBytes, size - offset));
        r = null;
        try {
          r = await this._tus('PATCH', at, part, { 'Content-Type': 'application/offset+octet-stream', 'Upload-Offset': String(offset) });
        } catch (e) {
          if (!(e instanceof TransportError)) throw e;
        }
        if (r && r.status === 204) {
          offset = Number(r.headers.get('upload-offset'));
          failed = 0;
          if (offset >= size) return this._do('GET', `/apps/filesystem/api/nodes/${esc(r.headers.get('localitas-node-id') || '')}`);
          continue;
        }
        if (r && !tusRetryable(r.status)) throw new APIError('PATCH', at, r.status, r.text);
        await retry('PATCH', r ? r.status : 0);
        // The next part goes from where core says the upload is, read again
        // until core tells it.
        for (;;) {
          let head = null;
          try {
            head = await this._tus('HEAD', at, null, {});
          } catch (e) {
            if (!(e instanceof TransportError)) throw e;
          }
          if (head && head.status === 200) {
            offset = Number(head.headers.get('upload-offset'));
            break;
          }
          if (head && (head.status === 404 || head.status === 410)) throw new APIError('HEAD', at, head.status, 'the upload is gone; start it again');
          if (head && !tusRetryable(head.status)) throw new APIError('HEAD', at, head.status, head.text);
          await retry('HEAD', head ? head.status : 0);
        }
      }
    } finally {
      if (fd !== null) fs.closeSync(fd);
    }
  }

  /** One tus request: its status, headers and text, an HTTP error included. */
  async _tus(method, path, body, headers) {
    const url = this._url(path);
    const h = { 'Tus-Resumable': '1.0.0', ...headers };
    const bearer = await this._bearer();
    if (bearer) h['Authorization'] = `Bearer ${bearer}`;
    const opts = { headers: h };
    if (body !== null) opts.body = body;
    const { resp, text } = await send(method, url, opts);
    return { status: resp.status, headers: resp.headers, text };
  }

  /**
   * Share every item of itemIds with userId or groupId (one of them) at
   * level ('read', 'write' or 'admin'), all or nothing: one the caller may
   * not manage refuses them all (403, naming it), as do the grantee's own
   * item or one in the trash (400). notify (true) tells the people a share
   * is newly made with. Resolves to how many were shared.
   */
  async shareItems(itemIds, level, { userId = '', groupId = '', notify = true } = {}) {
    const body = { item_ids: itemIds, level, notify };
    if (userId) body.user_id = userId;
    if (groupId) body.group_id = groupId;
    return ((await this._do('POST', '/apps/filesystem/api/shares', body)) || {}).shared || 0;
  }

  /**
   * Add item itemId, a file or folder shared with the caller, to their own
   * files: a link in folder parentId ('root'), named name (the item's own
   * name when ''), named apart where the name is taken. The link grants
   * nothing: it leads only as far as the share does, and is not listed once
   * the share ends. Resolves to the link (its target_kind the item's kind).
   */
  async addToMyFiles(itemId, { parentId = 'root', name = '' } = {}) {
    if (!name) name = (await this._do('GET', `/apps/filesystem/api/nodes/${esc(itemId)}`)).name;
    return this._do('POST', '/apps/filesystem/api/nodes', { kind: 'link', parent_id: parentId, name, target_id: itemId, conflict: 'rename' });
  }

  /** The ID of every user in group groupId, those of the groups it holds too, however deep. */
  async groupMemberIds(groupId) {
    return ((await this._do('GET', `/api/groups/${esc(groupId)}/members`)) || {}).user_ids || [];
  }

  /** The caller's storage use and quota: { used_bytes, quota_bytes (0 unlimited), quota_set (false: the default) }. */
  async quota() {
    return this._do('GET', '/apps/filesystem/api/quota');
  }

  /** User userId's storage use and quota (admin). */
  async userQuota(userId) {
    return this._do('GET', `/apps/filesystem/api/users/${esc(userId)}/quota`);
  }

  /** Set user userId's quota: bytes, 0 for unlimited, null for the default; returns their use under it (admin). */
  async setUserQuota(userId, quotaBytes) {
    return this._do('PUT', `/apps/filesystem/api/users/${esc(userId)}/quota`, { quota_bytes: quotaBytes === undefined ? null : quotaBytes });
  }

  /** This app's own area of the managed files (AppFiles), named by the ID core gave the app (LOCALITAS_APP_ID). */
  appFiles() {
    return new AppFiles(this);
  }

  // ── Metrics (TSDB) ─────────────────────────────────────────

  /** Ingest structured metric points. Each is { name, value, type?, tags? }.
   *  Returns the accepted count. */
  async ingestMetrics(metrics) {
    const result = await this._do('POST', '/apps/tsdb/api/ingest', { metrics });
    return result?.accepted || 0;
  }

  /**
   * The points of metric from `from` to `to` (Dates; core's default: the
   * last hour), one series per tag set: each { metric, tags, points:
   * [{ timestamp, value }] }. `tags` keeps the series that carry every one
   * of them; a tag value holds no comma.
   */
  async queryMetrics(metric, { from, to, tags } = {}) {
    const q = new URLSearchParams({ metric });
    if (from) q.set('from', from.toISOString());
    if (to) q.set('to', to.toISOString());
    if (tags && Object.keys(tags).length) q.set('tags', Object.entries(tags).map(([k, v]) => `${k}:${v}`).join(','));
    return (await this._do('GET', `/apps/tsdb/api/query?${q}`)) || [];
  }

  /** Ingest DogStatsD-format metric lines (text/plain). Returns accepted count. */
  async ingestDogStatsD(lines) {
    const headers = this._keyed('POST', { 'Content-Type': 'text/plain' });
    const bearer = await this._bearer();
    if (bearer) headers['Authorization'] = `Bearer ${bearer}`;
    const { resp, text } = await send('POST', this._url('/apps/tsdb/api/ingest'), { headers, body: lines });
    if (!resp.ok) throw new APIError('POST', '/apps/tsdb/api/ingest', resp.status, text);
    return text ? (JSON.parse(text).accepted || 0) : 0;
  }

  // ── Notifications ──────────────────────────────────────────

  // A person's token may leave `to` out: the notification goes to their own
  // inbox. The node's own token has no inbox and must name one:
  // { user_id } or { admins: true }. delivery 'push' also sends it to each
  // of its people's Pushover; 'silent' shows no toast.
  async createNotification({ title, message = '', app = '', level = '', to, delivery }) {
    const body = { app, level, title, message };
    if (delivery) body.delivery = delivery;
    if (to) body.to = to;
    return this._do('POST', '/api/notifications', body);
  }

  // ── Cache ──────────────────────────────────────────────────

  /** Create a named in-memory cache. */
  async createCache(name) {
    return this._do('POST', '/apps/cache/api/caches', { name: text("a cache's name", name) });
  }

  /** List all named caches. */
  async listCaches() {
    return (await this._cacheDo('GET', '/apps/cache/api/caches')).caches ?? [];
  }

  /** Delete a named cache. Cannot delete 'public_paths'. */
  async deleteCache(name) {
    return this._do('DELETE', `/apps/cache/api/caches/${esc(name)}`);
  }

  /**
   * Return a CacheRef for key-value and data structure operations.
   * @param {string} name - Cache name.
   * @returns {CacheRef}
   */
  cache(name) {
    return new CacheRef(this, name);
  }

  /** Return an AutomationClient for run management and async job signaling. */
  automation() {
    return new AutomationClient(this);
  }

  // ── Transport ──────────────────────────────────────────────

  async _do(method, path, body = null, { signal, headers = {} } = {}) {
    const url = this._url(path);
    const opts = {
      method,
      headers: this._keyed(method, headers),
      signal,
    };

    const bearer = await this._bearer();
    if (bearer) {
      opts.headers['Authorization'] = `Bearer ${bearer}`;
    }
    if (body !== null) {
      opts.headers['Content-Type'] = 'application/json';
      opts.body = stringifyJSON(body);
    }

    const { resp, text } = await send(method, url, opts);

    if (!resp.ok) {
      throw new APIError(method, path, resp.status, text, retryAfterMs(resp.headers.get('retry-after')));
    }

    return text ? parseJSON(text) : null;
  }

  /** Call core with a text body of contentType and return the answer's body as text. */
  async _doText(method, path, body = null, contentType = '') {
    const opts = { method, headers: this._keyed(method, {}) };
    const bearer = await this._bearer();
    if (bearer) opts.headers['Authorization'] = `Bearer ${bearer}`;
    if (contentType) opts.headers['Content-Type'] = contentType;
    if (body !== null) opts.body = body;
    const { resp, text } = await send(method, this._url(path), opts);
    if (!resp.ok) throw new APIError(method, path, resp.status, text);
    return text;
  }

  /**
   * Call a cache data endpoint and return the result of core's envelope.
   * Every string the cache is given is text: a body holding bytes, or a
   * string with a lone surrogate, rejects with NotTextError before it is
   * sent.
   */
  async _cacheDo(method, path, body = null) {
    texts("a cache's string", body);
    const r = await this._do(method, path, body);
    if (r === null || typeof r !== 'object' || !('result' in r)) {
      throw new Error(`${method} ${path}: response has no result envelope: ${JSON.stringify(r)}`);
    }
    return r.result;
  }
}

/** Whether e says core's process is not there: it refused the connection,
 *  or dropped it without answering. */
function coreDown(e) {
  const code = e?.cause?.code ?? e?.code;
  return ['ECONNREFUSED', 'ECONNRESET', 'UND_ERR_SOCKET'].includes(code);
}

/** Whether core could not take the app because the app did not answer it
 *  yet (502): its port closed, or health.json not served yet. */
function appNotAnswering(e) {
  return e instanceof APIError && e.statusCode === 502;
}

/** Whether a call failed because core could not take it yet: it answered
 *  503 (not ready), or its process is not there. */
function notReady(e) {
  if (e instanceof APIError) return e.statusCode === 503;
  return coreDown(e);
}

function sleep(ms, signal) {
  return new Promise((resolve, reject) => {
    signal?.throwIfAborted();
    const onAbort = () => { clearTimeout(timer); reject(signal.reason); };
    const timer = setTimeout(() => { signal?.removeEventListener('abort', onAbort); resolve(); }, ms);
    timer.unref();
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

function inContainer() {
  const fs = require('fs');
  if (fs.existsSync('/.dockerenv')) return true;
  try {
    const cgroup = fs.readFileSync('/proc/1/cgroup', 'utf8');
    return ['docker', 'containerd', 'kubepods'].some((k) => cgroup.includes(k));
  } catch {
    return false;
  }
}

/** An app's registration with core, made by LocalitasClient.announce. */
class Announcement {
  constructor(client, port) {
    this._client = client;
    this._url = `http://localhost:${port}`;
    this._name = '';
    this._settled = false;
    this._stop = new AbortController();
    this._done = inContainer() ? Promise.resolve() : this._run();
    this._done.then(() => { this._settled = true; });
  }

  async _run() {
    const { signal } = this._stop;
    let redial = REDIAL_FIRST_MS;
    // The last registration's 503: a ready node's is asked again after its
    // Retry-After.
    let refused = null;
    for (;;) {
      try {
        await this._client._waitToAskAgain(refused, signal);
      } catch (e) {
        if (!signal.aborted) console.error(`waiting for core to be ready failed; the app at ${this._url} is not announced: ${e.message}`);
        return;
      }
      if (signal.aborted) return;
      refused = null;
      try {
        const app = await this._client._do('POST', '/apps/ext', { url: this._url });
        this._name = (app && app.name) || '';
        console.log(`announced ${this._name} at ${this._url}`);
        return;
      } catch (e) {
        if (signal.aborted) return;
        if (appNotAnswering(e)) {
          // The app announces before it serves: nothing tells this loop
          // when it starts answering, so core is asked again after a
          // bounded backoff.
          console.log(`core cannot reach the app at ${this._url} yet; asking again in ${redial} ms: ${e.message}`);
          try {
            await sleep(redial, signal);
          } catch {
            return;
          }
          redial = Math.min(2 * redial, REDIAL_MAX_MS);
          continue;
        }
        if (!notReady(e)) {
          console.error(`core refused the app at ${this._url}; it is not announced: ${e.message}`);
          return;
        }
        console.log(`core is not ready to take the app at ${this._url}; waiting for it: ${e.message}`);
        refused = e;
      }
    }
  }

  /** The app core registered, or '' while core has not taken it. */
  get name() {
    return this._settled ? this._name : '';
  }

  /** Stop announcing and take the app out of core, if core had taken it. A
   *  wait for core's readiness ends at once; a registration in flight is
   *  waited for, since only core's answer names the app it took. */
  async withdraw() {
    this._stop.abort();
    await this._done;
    if (this._name) {
      await this._client._do('DELETE', `/apps/ext/${esc(this._name)}`);
      this._name = '';
    }
  }
}

/**
 * Another app's endpoints, by the app's name: each call goes to
 * /apps/ext/<name><path> on core with the client's token, sends body as
 * JSON and resolves to the decoded JSON (null for an empty body). An error
 * status rejects with APIError; a path that is not a path rejects with
 * TypeError.
 */
class AppRef {
  constructor(client, name) {
    this._client = client;
    this.name = name;
  }

  async get(path) { return this._call('GET', path); }
  async post(path, body = null) { return this._call('POST', path, body); }
  async put(path, body = null) { return this._call('PUT', path, body); }
  async delete(path) { return this._call('DELETE', path); }

  async _call(method, path, body = null) {
    return this._client._do(method, `/apps/ext/${this.name}${checkAppPath(path)}`, body);
  }
}

function esc(s) {
  return encodeURIComponent(String(s));
}

/** Where the caller's variables are, or the cluster's. */
function variablesPath(cluster) {
  return cluster ? '/apps/automation/api/cluster-variables' : '/apps/automation/api/variables';
}

/** An audit log listing's query string from its filter, '' for none. */
function auditQuery(filter) {
  const names = { actorId: 'actor_id', ownerId: 'owner_id', app: 'app', resourceType: 'resource_type', resourceId: 'resource_id', action: 'action', since: 'since', before: 'before', limit: 'limit' };
  const q = new URLSearchParams();
  for (const [key, name] of Object.entries(names)) {
    if (filter[key]) q.set(name, String(filter[key]));
  }
  const s = q.toString();
  return s ? `?${s}` : '';
}

/** A mapped task instance's index: an integer from 0. */
function checkMapIndex(i) {
  if (!Number.isInteger(i) || i < 0) throw new RangeError(`mapIndex must be an instance's index from 0, got ${JSON.stringify(i)}`);
  return i;
}

/**
 * Whether an upload's request answered status is tried again: 409, a wrong
 * offset or the upload still held by an earlier request that has not let go
 * (a dropped PATCH), or core failing.
 */
function tusRetryable(status) {
  return status === 409 || status >= 500;
}

/**
 * A cache key refused before it is sent: "." and ".." are a URL's dot
 * segments, which clients and servers resolve away (RFC 3986 §5.2.4; fetch
 * resolves "%2E" too), so a request for them reaches another key. Core
 * answers 400 for them; Google Cloud Storage forbids the object names "."
 * and ".." alike.
 */
class InvalidCacheKeyError extends Error {
  constructor(message) {
    super(message);
    this.name = 'InvalidCacheKeyError';
  }
}

/**
 * A value refused before it is sent: a store of text (a vault secret, a
 * cache value) was given bytes, or a string holding a lone surrogate, which
 * is no Unicode text and would read back as U+FFFD. Core answers 400 for
 * one that arrives. Keep bytes as text: base64 or hex them.
 */
class NotTextError extends Error {
  constructor(message) {
    super(message);
    this.name = 'NotTextError';
  }
}

/** key escaped for a cache path; "." and ".." throw InvalidCacheKeyError. */
function cacheKey(key) {
  if (key === '.' || key === '..') {
    throw new InvalidCacheKeyError(`a cache key cannot be "." or "..": ${JSON.stringify(key)}`);
  }
  return esc(key);
}

/** value, or NotTextError when it is bytes or a string that is not text. */
function text(what, value) {
  if (value instanceof Uint8Array || value instanceof ArrayBuffer) {
    throw new NotTextError(`${what} is bytes, not text: base64 or hex them`);
  }
  if (typeof value === 'string' && !value.isWellFormed()) {
    throw new NotTextError(`${what} holds a lone surrogate, not text`);
  }
  return value;
}

/**
 * Throws NotTextError unless every string in value (a JSON body: objects,
 * arrays, their keys and their items) is text.
 */
function texts(what, value) {
  if (value instanceof Uint8Array || value instanceof ArrayBuffer) {
    text(what, value);
  } else if (Array.isArray(value)) {
    for (const v of value) texts(what, v);
  } else if (value !== null && typeof value === 'object') {
    for (const [k, v] of Object.entries(value)) {
      text(what, k);
      texts(what, v);
    }
  } else {
    text(what, value);
  }
}

/**
 * Throws NotTextError unless the credential's name, URL and secrets are
 * text: vault secrets are text, as HashiCorp Vault's KV values are JSON
 * strings.
 */
function credentialText(name, url, data) {
  text("the credential's name", name);
  text("the credential's URL", url);
  for (const [k, v] of Object.entries(data || {})) {
    text("a secret's key", k);
    text(`the secret ${JSON.stringify(k)}`, v);
  }
}

/**
 * A 404 the cache answered for an absent key, member or element. An unknown
 * cache is a plain-text 404 and is not a miss.
 */
function isMiss(e) {
  if (!(e instanceof APIError) || e.statusCode !== 404) return false;
  try {
    const body = JSON.parse(e.body);
    return body !== null && typeof body === 'object' && Boolean(body.error);
  } catch (_) {
    return false;
  }
}

/**
 * The API token LocalitasClient.default() uses: LOCALITAS_API_TOKEN, else
 * the one in the home's core.env; '' if neither has one.
 */
function defaultToken() {
  return coreSettings().token;
}

/**
 * Reference to a named cache. Provides Redis-like key-value operations
 * and typed data structure accessors.
 *
 * @example
 *   const cache = client.cache('sessions');
 *
 *   // KV with TTL
 *   await cache.set('user:abc', '{"name":"Alice"}', 1800);
 *   const val = await cache.get('user:abc');
 *
 *   // Rate limiting
 *   const count = await cache.incrWithTTL('rate:ip:1.2.3.4', 1, 60);
 *   if (count > 100) throw new Error('rate limited');
 *
 *   // Distributed lock
 *   const acquired = await cache.setNX('lock:resource', 'owner-1', 30);
 *
 *   // Data structures
 *   const list = cache.list('recent');
 *   await list.rpush('a', 'b', 'c');
 *
 *   const tags = cache.setStore('tags');
 *   await tags.add('go', 'rust');
 *
 *   const user = cache.hash('user:123');
 *   await user.set({ name: 'Alice', email: 'alice@example.com' });
 *
 *   const lb = cache.sortedSet('leaderboard');
 *   await lb.add(['alice', 1500], ['bob', 2100]);
 *
 *   const q = cache.queue('jobs', 1000);
 *   await q.enqueue('{"type":"email"}');
 *
 *   const ch = cache.pubSub('notifications', { maxSize: 1000, maxAgeSeconds: 1209600 });
 *   await ch.publish('{"type":"signup"}');
 *   const msgs = await ch.read('audit-svc', 50);
 *
 *   // Real-time delivery over the cache's socket
 *   const socket = cache.subscribe('notifications', 'worker-1', (msg) => console.log(msg.value));
 */
class CacheRef {
  constructor(client, name) {
    this._client = client;
    this._name = name;
    this._base = `/apps/cache/api/caches/${esc(name)}`;
    this._ws = null;
  }

  // ── Real-time ──────────────────────────────────────────────

  /**
   * PubSubWS.subscribe on this cache's socket, opened on first use from the
   * client's base URL and token and shared by later calls on this ref.
   * @returns {PubSubWS} the socket, to close() or listen on.
   */
  subscribe(channel, consumer, callback) {
    const ws = this._socket();
    ws.subscribe(channel, consumer, callback);
    return ws;
  }

  /**
   * PubSubWS.watch on this cache's socket (see subscribe).
   * @returns {PubSubWS}
   */
  watch(channel, afterSeq, callback) {
    const ws = this._socket();
    ws.watch(channel, afterSeq, callback);
    return ws;
  }

  /**
   * PubSubWS.watchLatest on this cache's socket (see subscribe).
   * @returns {PubSubWS}
   */
  watchLatest(channel, callback) {
    const ws = this._socket();
    ws.watchLatest(channel, callback);
    return ws;
  }

  /** @private */
  _socket() {
    if (!this._ws || this._ws._intentionalClose) {
      this._ws = new PubSubWS({ url: cacheSocketUrl(this._client.baseUrl, this._name), token: this._client.token });
    }
    return this._ws;
  }

  // ── KV ─────────────────────────────────────────────────────

  /** Get a key's value. Returns null on miss. */
  async get(key) {
    return this._get(`${this._base}/keys/${cacheKey(key)}`);
  }

  /**
   * get that sees every write committed before it, through whichever node it
   * entered: a plain read answers from that node's own copy, which may not
   * yet hold a write made through another node a moment ago. Use it where a
   * stale value is wrong, such as a count of failed logons.
   */
  async getConsistent(key) {
    return this._get(`${this._base}/keys/${cacheKey(key)}?consistent=true`);
  }

  /** @private */
  async _get(path) {
    try {
      const r = await this._client._cacheDo('GET', path);
      return r?.value ?? null;
    } catch (e) {
      if (isMiss(e)) return null;
      throw e;
    }
  }

  /**
   * Set a key with optional TTL in seconds. The value is text: bytes, or a
   * string holding a lone surrogate, reject with NotTextError.
   */
  async set(key, value, ttl = 0) {
    const path = `${this._base}/keys/${cacheKey(key)}`;
    return this._client._cacheDo('PUT', path, { value: text(`the value of cache key ${JSON.stringify(key)}`, value), ttl });
  }

  /**
   * Remaining time-to-live in seconds: -1 if the key has no expiry, -2 if it
   * doesn't exist or has expired. An unknown cache rejects.
   */
  async ttl(key) {
    try {
      const r = await this._client._cacheDo('GET', `${this._base}/keys/${cacheKey(key)}`);
      return r?.ttl_remaining ?? 0;
    } catch (e) {
      if (isMiss(e)) return -2;
      throw e;
    }
  }

  /**
   * Set or update the TTL (seconds) of an existing key. Resolves false if the
   * key doesn't exist; a non-positive ttl rejects (400).
   */
  async expire(key, ttl) {
    try {
      await this._client._cacheDo('POST', `${this._base}/keys/expire/${cacheKey(key)}`, { ttl });
      return true;
    } catch (e) {
      if (isMiss(e)) return false;
      throw e;
    }
  }

  /** Atomically set a key and return its old value, or null if it had none. */
  async getSet(key, value, ttl = 0) {
    const path = `${this._base}/keys/getset/${cacheKey(key)}`;
    const r = await this._client._cacheDo('POST', path, { value: text(`the value of cache key ${JSON.stringify(key)}`, value), ttl });
    return r?.had_old ? r.old_value : null;
  }

  /** Delete a key. */
  async del(key) {
    return this._client._cacheDo('DELETE', `${this._base}/keys/${cacheKey(key)}`);
  }

  /** Atomically increment. Creates with delta if missing. */
  async incr(key, delta = 1) {
    const r = await this._client._cacheDo('POST', `${this._base}/keys/incr/${cacheKey(key)}`, { delta });
    return r?.value ?? 0;
  }

  /** Atomic increment + set TTL only on first call. For rate limiting. */
  async incrWithTTL(key, delta = 1, ttl = 60) {
    const r = await this._client._cacheDo('POST', `${this._base}/keys/incrttl/${cacheKey(key)}`, { delta, ttl });
    return r?.value ?? 0;
  }

  /** Set only if key doesn't exist. Returns true if set. For distributed locks. */
  async setNX(key, value, ttl = 0) {
    const path = `${this._base}/keys/setnx/${cacheKey(key)}`;
    const r = await this._client._cacheDo('POST', path, { value: text(`the value of cache key ${JSON.stringify(key)}`, value), ttl });
    return r?.acquired ?? false;
  }

  /** List keys matching glob pattern. */
  async keys(pattern = '*') {
    const r = await this._client._cacheDo('GET', `${this._base}/keys?pattern=${esc(pattern)}`);
    return r?.keys ?? [];
  }

  /** Flush all data in this cache. */
  async flush() {
    return this._client._cacheDo('POST', `${this._base}/flush`);
  }

  /** Get cache stats. */
  async stats() {
    return this._client._cacheDo('GET', `${this._base}/stats`);
  }

  // ── Data structure accessors ────────────────────────────────

  /** @returns {ListRef} */
  list(name) { return new ListRef(this, name); }
  /** @returns {SetRef} */
  setStore(name) { return new SetRef(this, name); }
  /** @returns {HashRef} */
  hash(name) { return new HashRef(this, name); }
  /** @returns {SortedSetRef} */
  sortedSet(name) { return new SortedSetRef(this, name); }
  /** @returns {QueueRef} */
  queue(name, maxSize = 0) { return new QueueRef(this, name, maxSize); }
  /** @returns {StackRef} */
  stack(name, maxSize = 0) { return new StackRef(this, name, maxSize); }
  /** @returns {PubSubRef} */
  pubSub(channel, opts = {}) { return new PubSubRef(this, channel, opts); }
}

/** Double-headed deque. */
class ListRef {
  constructor(cache, name) {
    this._c = cache._client;
    this._base = `${cache._base}/lists/${esc(name)}`;
  }
  async lpush(...values) { return (await this._c._cacheDo('POST', `${this._base}/lpush`, { values }))?.length ?? 0; }
  async rpush(...values) { return (await this._c._cacheDo('POST', `${this._base}/rpush`, { values }))?.length ?? 0; }
  async lpop() { try { return (await this._c._cacheDo('POST', `${this._base}/lpop`))?.value; } catch(e) { if (isMiss(e)) return null; throw e; } }
  async rpop() { try { return (await this._c._cacheDo('POST', `${this._base}/rpop`))?.value; } catch(e) { if (isMiss(e)) return null; throw e; } }
  async range(start = 0, stop = -1) { return (await this._c._cacheDo('GET', `${this._base}?start=${start}&stop=${stop}`))?.values ?? []; }
  async len() { return (await this._c._cacheDo('GET', `${this._base}?start=0&stop=-1`))?.length ?? 0; }
  async del() { return this._c._cacheDo('DELETE', this._base); }
}

/** Unique unordered set. */
class SetRef {
  constructor(cache, name) {
    this._c = cache._client;
    this._base = `${cache._base}/sets/${esc(name)}`;
  }
  async add(...members) { return (await this._c._cacheDo('POST', `${this._base}/add`, { members }))?.added ?? 0; }
  async rem(...members) { return (await this._c._cacheDo('POST', `${this._base}/rem`, { members }))?.removed ?? 0; }
  async members() { return (await this._c._cacheDo('GET', this._base))?.members ?? []; }
  async del() { return this._c._cacheDo('DELETE', this._base); }
}

/** Field→value map. */
class HashRef {
  constructor(cache, name) {
    this._c = cache._client;
    this._base = `${cache._base}/hashes/${esc(name)}`;
  }
  async set(fields) { return this._c._cacheDo('PUT', this._base, { fields }); }
  async get(field) { try { return (await this._c._cacheDo('GET', `${this._base}/fields/${esc(field)}`))?.value; } catch(e) { if (isMiss(e)) return null; throw e; } }
  async getAll() { return (await this._c._cacheDo('GET', this._base))?.fields ?? {}; }
  async toJSON() { return (await this._c._cacheDo('GET', `${this._base}/json`))?.json ?? '{}'; }
  async fromJSON(jsonStr) { return this._c._cacheDo('PUT', `${this._base}/json`, { json: jsonStr }); }
  /** Remove fields from the hash. Resolves to the number removed. */
  async delFields(...fields) {
    let removed = 0;
    for (const field of fields) {
      removed += (await this._c._cacheDo('DELETE', `${this._base}/fields/${esc(field)}`))?.removed ?? 0;
    }
    return removed;
  }
  async del() { return this._c._cacheDo('DELETE', this._base); }
}

/** Members ordered by score. */
class SortedSetRef {
  constructor(cache, name) {
    this._c = cache._client;
    this._base = `${cache._base}/zsets/${esc(name)}`;
  }
  async add(...entries) { return (await this._c._cacheDo('POST', `${this._base}/add`, { entries: entries.map(([m,s]) => ({member:m,score:s})) }))?.added ?? 0; }
  async score(member) { try { return (await this._c._cacheDo('GET', `${this._base}/score/${esc(member)}`))?.score; } catch(e) { if (isMiss(e)) return null; throw e; } }
  async rank(member) { try { return (await this._c._cacheDo('GET', `${this._base}/rank/${esc(member)}`))?.rank ?? -1; } catch(e) { if (isMiss(e)) return -1; throw e; } }
  async range(start = 0, stop = -1) { return (await this._c._cacheDo('GET', `${this._base}?start=${start}&stop=${stop}`))?.entries ?? []; }
  /** Entries with scores between min and max (inclusive). */
  async rangeByScore(min, max) {
    const query = new URLSearchParams({ min: String(min), max: String(max) });
    return (await this._c._cacheDo('GET', `${this._base}/byscore?${query}`))?.entries ?? [];
  }
  async rem(...members) { return (await this._c._cacheDo('POST', `${this._base}/rem`, { members }))?.removed ?? 0; }
  async incrBy(member, delta) { return (await this._c._cacheDo('POST', `${this._base}/incrby`, { member, delta }))?.score ?? 0; }
  async del() { return this._c._cacheDo('DELETE', this._base); }
}

/** FIFO queue. Bounded queues drop oldest on overflow. */
class QueueRef {
  constructor(cache, name, maxSize) {
    this._c = cache._client;
    this._maxSize = maxSize;
    this._base = `${cache._base}/queues/${esc(name)}`;
  }
  async enqueue(value) { return (await this._c._cacheDo('POST', `${this._base}/enqueue`, { value, max_size: this._maxSize }))?.length ?? 0; }
  async dequeue() { try { return (await this._c._cacheDo('POST', `${this._base}/dequeue`))?.value; } catch(e) { if (isMiss(e)) return null; throw e; } }
  async peek() { try { return (await this._c._cacheDo('GET', this._base))?.value; } catch(e) { if (isMiss(e)) return null; throw e; } }
}

/** LIFO stack. Bounded stacks drop bottom on overflow. */
class StackRef {
  constructor(cache, name, maxSize) {
    this._c = cache._client;
    this._maxSize = maxSize;
    this._base = `${cache._base}/stacks/${esc(name)}`;
  }
  async push(value) { return (await this._c._cacheDo('POST', `${this._base}/push`, { value, max_size: this._maxSize }))?.length ?? 0; }
  async pop() { try { return (await this._c._cacheDo('POST', `${this._base}/pop`))?.value; } catch(e) { if (isMiss(e)) return null; throw e; } }
  async peek() { try { return (await this._c._cacheDo('GET', this._base))?.value; } catch(e) { if (isMiss(e)) return null; throw e; } }
}

/** Durable pub/sub channel with broadcast and consumer groups. */
class PubSubRef {
  constructor(cache, channel, opts) {
    this._c = cache._client;
    this._channel = channel;
    this._maxSize = opts.maxSize || 0;
    this._maxAgeSeconds = opts.maxAgeSeconds || 0;
    this._base = `${cache._base}/pubsub/${esc(channel)}`;
  }
  async publish(value) {
    const body = { value };
    if (this._maxSize > 0) body.max_size = this._maxSize;
    if (this._maxAgeSeconds > 0) body.max_age_seconds = this._maxAgeSeconds;
    return (await this._c._cacheDo('POST', `${this._base}/publish`, body))?.seq ?? 0;
  }
  async read(consumerId, count = 50) { return (await this._c._cacheDo('GET', `${this._base}/read?consumer=${esc(consumerId)}&count=${count}`))?.messages ?? []; }
  async createGroup(groupName) { return this._c._cacheDo('POST', `${this._base}/group/${esc(groupName)}`); }
  async claim(groupName, consumerId) { return (await this._c._cacheDo('POST', `${this._base}/group/${esc(groupName)}/claim?consumer=${esc(consumerId)}`))?.message; }
  async ack(groupName, seq) { return this._c._cacheDo('POST', `${this._base}/group/${esc(groupName)}/ack`, { seq }); }
  /**
   * Re-assign to consumerId the group's messages pending longer than
   * timeoutSeconds without an ack, and resolve to them.
   */
  async reclaim(groupName, consumerId, timeoutSeconds = 30) {
    const query = new URLSearchParams({ consumer: consumerId, timeout: String(timeoutSeconds) });
    return (await this._c._cacheDo('POST', `${this._base}/group/${esc(groupName)}/reclaim?${query}`))?.messages ?? [];
  }
  /** Remove messages older than maxAgeSeconds. Resolves to the number removed; a non-positive age rejects (400). */
  async trim(maxAgeSeconds) { return (await this._c._cacheDo('POST', `${this._base}/trim`, { max_age: maxAgeSeconds }))?.removed ?? 0; }
  async del() { return this._c._cacheDo('DELETE', this._base); }
  /** Describe the channel on the node asked: name, message_count, last_message_at, last_seq. */
  async info() { return this._c._cacheDo('GET', this._base); }
  /**
   * The newest message's sequence number on the node asked. Note it before
   * starting something whose outcome is published here, then
   * PubSubWS.watch after it, and the outcome cannot be missed.
   */
  async lastSeq() { return (await this.info())?.last_seq ?? 0; }
}

const WebSocket = require('ws');

const IDEMPOTENCY_KEY_HEADER = 'Idempotency-Key';

/** The header carrying an automation webhook request's signature. */
const WEBHOOK_SIGNATURE_HEADER = 'Localitas-Signature';

/**
 * The Localitas-Signature header value of `body` (the exact bytes or string
 * sent) at `at` (unix seconds, now by default) with the webhook's `secret`:
 * `t=<unix seconds>,v1=<hex HMAC-SHA256 of "<t>.<body>">`. The request needs
 * no token.
 */
function signWebhook(secret, body, at = Math.floor(Date.now() / 1000)) {
  const t = String(Math.floor(at));
  const mac = require('node:crypto').createHmac('sha256', secret);
  mac.update(`${t}.`);
  mac.update(body);
  return `t=${t},v1=${mac.digest('hex')}`;
}

/** The header carrying a webhook request's signature in GitHub's format, which core also takes. */
const GITHUB_SIGNATURE_HEADER = 'X-Hub-Signature-256';

/**
 * The X-Hub-Signature-256 value GitHub sends for `body` (the exact bytes or
 * string sent) signed with `secret`: `sha256=<hex HMAC-SHA256 of the body>`.
 * It has no timestamp, so core keys its run by the signature alone.
 */
function signWebhookGitHub(secret, body) {
  return `sha256=${require('node:crypto').createHmac('sha256', secret).update(body).digest('hex')}`;
}

/**
 * The request a run its webhook started carries as its `event_data`, and
 * its tasks read as `{{event.body.<field>}}` and `{{event.headers.<name>}}`:
 * `{ body, headers }`, the headers that say what the delivery is keyed in
 * lower case with - as _ (`x_github_event`, `x_github_delivery`, …), never
 * a signature, token or cookie. null for any other run.
 */
function webhookPayload(run) {
  if (!run || run.triggered_by !== 'webhook') return null;
  let data = run.event_data;
  if (typeof data === 'string') {
    try { data = JSON.parse(data); } catch { return null; }
  }
  if (!data || typeof data !== 'object' || !data.headers || typeof data.headers !== 'object') return null;
  return { body: data.body === undefined ? null : data.body, headers: data.headers };
}

function headerValue(headers, name) {
  if (typeof headers.get === 'function') return headers.get(name) || '';
  const want = name.toLowerCase();
  for (const key of Object.keys(headers)) {
    if (key.toLowerCase() !== want) continue;
    const v = headers[key];
    return String((Array.isArray(v) ? v[0] : v) ?? '');
  }
  return '';
}

/** The run ID and Idempotency-Key of an automation's async call, from the
 *  run ID itself, an incoming request (its .headers) or its headers. */
function asyncCall(runIdOrReq) {
  if (!runIdOrReq) return { runId: '', idempotencyKey: '' };
  if (typeof runIdOrReq === 'string') return { runId: runIdOrReq, idempotencyKey: '' };
  const headers = runIdOrReq.headers && typeof runIdOrReq.headers === 'object' ? runIdOrReq.headers : runIdOrReq;
  return {
    runId: headerValue(headers, AUTOMATION_RUN_ID_HEADER),
    idempotencyKey: headerValue(headers, IDEMPOTENCY_KEY_HEADER),
  };
}

class AutomationClient {
  constructor(client) {
    this._client = client;
  }

  /**
   * Create an automation and return it.
   * @param {CreateAutomationRequest|Object} request
   */
  async create(request) {
    return this._client._do('POST', '/apps/automation/api/automations', request);
  }

  /**
   * Trigger an automation and return the run. conf sets some of its params
   * (an object); core checks it against them (APIError 400 naming what is
   * wrong) and the run stores the params with their defaults under it, as
   * its event_data. idempotencyKey names the run: the same trigger sent
   * again makes no second run and returns the run the key made; the key
   * with another conf is APIError 409.
   */
  async trigger(automationId, { conf, idempotencyKey, triggerInfo } = {}) {
    let body = null;
    if (conf !== undefined || triggerInfo) {
      body = {};
      if (triggerInfo) body.trigger_info = triggerInfo;
      if (conf !== undefined) body.conf = conf;
    }
    const headers = idempotencyKey ? { [IDEMPOTENCY_KEY_HEADER]: idempotencyKey } : {};
    return this._client._do('POST', `/apps/automation/api/automations/${encodeURIComponent(automationId)}/trigger`, body, { headers });
  }

  /** Get a run by ID. */
  async getRun(runId) {
    return this._client._do('GET', `/apps/automation/api/runs/${runId}`);
  }

  /**
   * The automation's newest runs, at most limit (core's default when 0),
   * after skipping offset.
   */
  async listRuns(automationId, { limit = 0, offset = 0 } = {}) {
    const q = new URLSearchParams();
    if (limit > 0) q.set('limit', String(limit));
    if (offset > 0) q.set('offset', String(offset));
    const query = q.toString();
    const out = await this._client._do('GET', `/apps/automation/api/automations/${esc(automationId)}/runs${query ? '?' + query : ''}`);
    return (out && out.runs) || [];
  }

  /** Run a finished run again as its next try, from 'start' or 'failed'. */
  async rerun(runId, from = 'start') {
    return this._client._do('POST', `/apps/automation/api/runs/${esc(runId)}/rerun`, { from });
  }

  /**
   * End a run still going as state ('failed', to cancel it, or 'success'):
   * a running task ends in it (its call given up), a task waiting to start
   * is skipped, and the run's timeline records who did it and why. A
   * finished run is core's 409.
   */
  async setRunState(runId, state, reason = '') {
    return this._client._do('POST', `/apps/automation/api/runs/${esc(runId)}/state`, { state, reason });
  }

  /**
   * Mark task of the run 'success', 'failed' or 'skipped', with the tasks
   * after it (downstream) or before it (upstream); the run goes on from it,
   * or, finished, moves to its new end at the same try. A mapped task's
   * mark is each instance's, or with mapIndex the one instance's.
   */
  async setTaskState(runId, task, state, { downstream = false, upstream = false, reason = '', mapIndex } = {}) {
    const body = { state, downstream, upstream, reason };
    if (mapIndex !== undefined && mapIndex !== null) body.map_index = checkMapIndex(mapIndex);
    return this._client._do('POST', `/apps/automation/api/runs/${esc(runId)}/tasks/${esc(task)}/state`, body);
  }

  /**
   * Give each task selected its next try, with its retries again: tasks
   * (every task when empty), with the tasks after or before them, only the
   * failed ones, in this run and, with past or future, in the automation's
   * runs with an earlier or later logical time (within RFC 3339 start and
   * end). A cleared run keeps the version it ran; runOnLatest moves it onto
   * the automation's current version. Returns { run, cleared, other_runs,
   * truncated }.
   */
  async clear(runId, { tasks = [], downstream = false, upstream = false, onlyFailed = false, past = false, future = false, start = '', end = '', reason = '', runOnLatest = false, mapIndex } = {}) {
    const body = { tasks, downstream, upstream, only_failed: onlyFailed, past, future, reason, run_on_latest: runOnLatest };
    if (start) body.start = start;
    if (end) body.end = end;
    // One instance of the one mapped task named.
    if (mapIndex !== undefined && mapIndex !== null) body.map_index = checkMapIndex(mapIndex);
    return this._client._do('POST', `/apps/automation/api/runs/${esc(runId)}/clear`, body);
  }

  /**
   * The caller's variables and the cluster's: { variables, cluster }. A task's
   * settings read one as {{var.<name>}}: its automation's owner's, else the
   * cluster's of that name, when each try starts; one neither has fails it.
   */
  async listVariables() {
    return this._client._do('GET', '/apps/automation/api/variables');
  }

  /** A variable of the caller's or the cluster's; another person's is 404. */
  async getVariable(variableId) {
    return this._client._do('GET', `/apps/automation/api/variables/${esc(variableId)}`);
  }

  /**
   * Make a variable of the caller's, or with cluster the cluster's (admins).
   * A name they have is core's 409; a name that names a secret (password,
   * token, secret, api_key, ...) its 400: secrets go in the vault.
   */
  async setVariable(name, value, { description = '', cluster = false } = {}) {
    return this._client._do('POST', variablesPath(cluster), { name, value, description });
  }

  /** Rename a variable or change its value or description. */
  async updateVariable(variableId, name, value, { description = '', cluster = false } = {}) {
    return this._client._do('PUT', `${variablesPath(cluster)}/${esc(variableId)}`, { name, value, description });
  }

  /** Delete a variable of the caller's, or with cluster the cluster's. */
  async deleteVariable(variableId, { cluster = false } = {}) {
    await this._client._do('DELETE', `${variablesPath(cluster)}/${esc(variableId)}`);
  }

  /** The caller's assets: data automations run on (Airflow's assets). */
  async listAssets() {
    const out = await this._client._do('GET', '/apps/automation/api/assets');
    return (out && out.assets) || [];
  }

  /**
   * Make an asset: kind 'data' (the default), or 'file'/'folder' with refId
   * the managed file's or folder's ID, whose writes update it. A name the
   * caller has is core's 409.
   */
  async createAsset(name, { uri = '', kind = '', refId = '' } = {}) {
    const body = { name };
    if (uri) body.uri = uri;
    if (kind) body.kind = kind;
    if (refId) body.ref_id = refId;
    return this._client._do('POST', '/apps/automation/api/assets', body);
  }

  /** The caller's asset with its producers and consumers. */
  async getAsset(assetId) {
    return this._client._do('GET', `/apps/automation/api/assets/${esc(assetId)}`);
  }

  /** Delete the asset and its events; one an automation names is core's 409. */
  async deleteAsset(assetId) {
    await this._client._do('DELETE', `/apps/automation/api/assets/${esc(assetId)}`);
  }

  /**
   * Record an update of the asset with data (a JSON object), keyed by
   * idempotencyKey when given: the same key again returns the event it made,
   * the key with other data is core's 409. Automations on the asset run on it.
   */
  async emitAssetEvent(assetId, data = null, { idempotencyKey = '' } = {}) {
    const headers = idempotencyKey ? { [IDEMPOTENCY_KEY_HEADER]: idempotencyKey } : {};
    return this._client._do('POST', `/apps/automation/api/assets/${esc(assetId)}/events`, data === null ? {} : { data }, { headers });
  }

  /** The asset's events, newest first: at most limit, before the event before. */
  async listAssetEvents(assetId, { before = 0, limit = 0 } = {}) {
    const q = new URLSearchParams();
    if (before > 0) q.set('before', String(before));
    if (limit > 0) q.set('limit', String(limit));
    const query = q.toString();
    const out = await this._client._do('GET', `/apps/automation/api/assets/${esc(assetId)}/events${query ? '?' + query : ''}`);
    return (out && out.events) || [];
  }

  /**
   * The automation's versions, newest first: { current, versions: [{ id,
   * version, created_by, created_at, runs }] }. Each create or edit that
   * changed its DAG or trigger made the next one, and a run runs the
   * version it was created on for its whole life.
   */
  async versions(automationId) {
    return this._client._do('GET', `/apps/automation/api/automations/${esc(automationId)}/versions`);
  }

  /** One version with its dag_config and trigger_config: the code its runs ran. */
  async version(automationId, version) {
    return this._client._do('GET', `/apps/automation/api/automations/${esc(automationId)}/versions/${Number(version)}`);
  }

  /**
   * What changed from one version to another: nodes_added, nodes_removed,
   * nodes_changed (each field's path, before, after), trigger and dag
   * changes, and same.
   */
  async diffVersions(automationId, fromVersion, toVersion) {
    return this._client._do('GET', `/apps/automation/api/automations/${esc(automationId)}/versions/${Number(fromVersion)}/diff/${Number(toVersion)}`);
  }

  /** The automation as a YAML document, at version (0: as it is now): what importAutomation reads. */
  async exportAutomation(automationId, { version = 0 } = {}) {
    const path = `/apps/automation/api/automations/${esc(automationId)}/export${version ? `?version=${Number(version)}` : ''}`;
    return this._client._doText('GET', path);
  }

  /**
   * Create your automation from a YAML document as exportAutomation writes
   * it, or update yours of that name (one left unchanged gets no new
   * version); returns it at its current version.
   */
  async importAutomation(document) {
    return parseJSON(await this._client._doText('POST', '/apps/automation/api/automations/import', document, 'application/yaml'));
  }

  /**
   * Backfill a range of a periodic automation's schedule: every slot from
   * `from` to `to` (RFC 3339, both included, `to` not in the future) that has
   * no run gets one, as the scheduler would have made it. `reprocess`
   * 'failed' runs again the failed runs of the range, 'completed' every one
   * that ended ('none' by default). `maxActiveRuns` bounds how many of its
   * runs run at once, beside the automation's own (undefined: core's
   * default, 10; 0: no bound of its own); `reverse` runs the newest slot
   * first; `conf` is some of the automation's params, checked against them
   * (core's 400 naming what is wrong), stored on every run the backfill
   * makes and on each run it reprocesses; with none, new runs take the
   * defaults and reprocessed ones keep theirs. Resolves to the backfill with
   * its progress; a range that is not one rejects with core's 400, a second
   * backfill while one is open with its 409.
   */
  async createBackfill(automationId, from, to, { reprocess = '', maxActiveRuns, reverse = false, conf } = {}) {
    const body = { from, to, reverse };
    if (reprocess) body.reprocess = reprocess;
    if (maxActiveRuns !== undefined) body.max_active_runs = maxActiveRuns;
    if (conf !== undefined) body.conf = conf;
    return this._client._do('POST', `/apps/automation/api/automations/${esc(automationId)}/backfills`, body);
  }

  /**
   * What createBackfill with these arguments would do, making nothing
   * (Airflow's backfill dry run): { slots: [{ logical_time, node, action:
   * 'create' | 'reprocess', run_id }], total, skipped, ... }, in the order its
   * runs would be made. Refuses what a backfill refuses, but one already open.
   */
  async dryRunBackfill(automationId, from, to, { reprocess = '', maxActiveRuns, reverse = false, conf } = {}) {
    const body = { from, to, reverse };
    if (reprocess) body.reprocess = reprocess;
    if (maxActiveRuns !== undefined) body.max_active_runs = maxActiveRuns;
    if (conf !== undefined) body.conf = conf;
    return this._client._do('POST', `/apps/automation/api/automations/${esc(automationId)}/backfills/dry_run`, body);
  }

  /** The automation's newest backfills, each with its state and progress. */
  async listBackfills(automationId) {
    return (await this._client._do('GET', `/apps/automation/api/automations/${esc(automationId)}/backfills`)) || [];
  }

  /** A backfill with its state and progress. */
  async getBackfill(backfillId) {
    return this._client._do('GET', `/apps/automation/api/backfills/${esc(backfillId)}`);
  }

  /**
   * Cancel a backfill: no run of it starts after; each not started ends,
   * marked failed; each started finishes. One completed rejects with core's
   * 409.
   */
  async cancelBackfill(backfillId) {
    return this._client._do('POST', `/apps/automation/api/backfills/${esc(backfillId)}/cancel`);
  }

  /** Pause a backfill: no run of it starts until it is unpaused. */
  async pauseBackfill(backfillId) {
    return this._client._do('POST', `/apps/automation/api/backfills/${esc(backfillId)}/pause`);
  }

  /** Let a paused backfill's runs start again. */
  async unpauseBackfill(backfillId) {
    return this._client._do('POST', `/apps/automation/api/backfills/${esc(backfillId)}/unpause`);
  }

  /**
   * Share the automation with userId at level: 'read' sees it, its
   * versions and its runs; 'write' also runs, edits, clears and backfills
   * it; 'admin' also shares and deletes it (its owner is admin). A run of a
   * shared automation acts as its owner, whoever starts it. Replaces a level
   * the person had; resolves { automation_id, owner_id, shares }. Takes
   * admin on the automation; the cluster's own automations, the owner and
   * unknown people reject with core's 400.
   */
  async share(automationId, userId, level = SHARE_READ) {
    if (!SHARE_LEVELS.includes(level)) throw new Error(`a share's level is read, write or admin, not ${JSON.stringify(level)}`);
    if (!userId) throw new Error('a share names the person it is for');
    return this._client._do('POST', `/apps/automation/api/automations/${esc(automationId)}/shares`, { user_id: userId, level });
  }

  /**
   * Share the automation with the group groupId at level: everyone in it,
   * however deep, for as long as they are in it. A person's own grant and
   * their groups' add up (the strongest is theirs). Resolves the grants, as
   * share does; an unknown group rejects with core's 400.
   */
  async shareGroup(automationId, groupId, level = SHARE_READ) {
    if (!SHARE_LEVELS.includes(level)) throw new Error(`a share's level is read, write or admin, not ${JSON.stringify(level)}`);
    if (!groupId) throw new Error('a group share names the group it is for');
    return this._client._do('POST', `/apps/automation/api/automations/${esc(automationId)}/shares`, { group_id: groupId, level });
  }

  /** Stop sharing the automation with userId; none is no error. */
  async unshare(automationId, userId) {
    await this._client._do('DELETE', `/apps/automation/api/automations/${esc(automationId)}/shares/${esc(userId)}`);
  }

  /** Stop sharing the automation with the group groupId; none is no error. */
  async unshareGroup(automationId, groupId) {
    await this._client._do('DELETE', `/apps/automation/api/automations/${esc(automationId)}/shares/groups/${esc(groupId)}`);
  }

  /**
   * The automation's owner_id and its shares: each a person's (user_id,
   * email) or a group's (group_id), with its level, name, created_by and
   * created_at. Takes admin on the automation.
   */
  async shares(automationId) {
    return this._client._do('GET', `/apps/automation/api/automations/${esc(automationId)}/shares`);
  }

  /**
   * Hand the automation to userId, who owns it from then on: its runs act
   * as them, its grants stay, its webhook is turned off, and its previous
   * owner keeps no access unless a grant gives it. Resolves { automation_id,
   * owner_id, previous_owner_id }. Its owner transfers it, or an admin of
   * the cluster (recorded in the audit log, its owner told); anyone else
   * rejects with core's 403. A person whose account makes no automations
   * or who could not save it rejects with
   * core's 400, a run or backfill going or a name the new owner has with
   * core's 409.
   */
  async transfer(automationId, userId) {
    if (!userId) throw new Error('a transfer names the person it goes to');
    return this._client._do('POST', `/apps/automation/api/automations/${esc(automationId)}/transfer`, { user_id: userId });
  }

  /** The automations other people shared with you, each with your level on it (access). */
  async listShared() {
    const r = await this._client._do('GET', '/apps/automation/api/automations?source=shared');
    return (r && r.automations) || [];
  }

  /**
   * The automation, with your level on it (access) and, for an admin of
   * the cluster on another person's, admin_control: what they open and
   * change is recorded and its owner told.
   */
  async get(automationId) {
    return this._client._do('GET', `/apps/automation/api/automations/${esc(automationId)}`);
  }

  /**
   * Other people's automations you may read, each with its owner (id, name,
   * email, state: active, disabled or gone): every person's for an admin of
   * the cluster, what is shared with anyone else. awayOnly keeps those
   * whose owner is disabled or gone, for an admin to transfer or delete.
   */
  async listEveryones(awayOnly = false) {
    const r = await this._client._do('GET', `/apps/automation/api/automations?source=everyone${awayOnly ? '&owner=away' : ''}`);
    return (r && r.automations) || [];
  }

  /**
   * Turn the automation's webhook on (yours, with write scope). Resolves to
   * its `url` and `secret`, shown this once; one already on rejects with
   * core's 409: rotate it.
   */
  async enableWebhook(automationId) {
    return this._client._do('POST', `/apps/automation/api/automations/${esc(automationId)}/webhook`);
  }

  /**
   * Give the webhook a new `secret`, shown this once. Requests signed with
   * the old one are still accepted until the answer's
   * `previous_secret_expires_at` (core's webhook_rotation_overlap), so
   * senders can move to the new one; `{ expirePrevious: true }` refuses the
   * old one at once (a secret that leaked). One that is off rejects with
   * core's 409.
   */
  async rotateWebhook(automationId, { expirePrevious = false } = {}) {
    return this._client._do('POST', `/apps/automation/api/automations/${esc(automationId)}/webhook/rotate`,
      { expire_previous: Boolean(expirePrevious) });
  }

  /** Turn the webhook off: its secrets are deleted and every request refused. */
  async disableWebhook(automationId) {
    await this._client._do('DELETE', `/apps/automation/api/automations/${esc(automationId)}/webhook`);
  }

  /**
   * The webhook: `enabled`, its `url` and, while a rotated-out secret is
   * still accepted, `previous_secret_expires_at`; never a secret.
   */
  async webhook(automationId) {
    return this._client._do('GET', `/apps/automation/api/automations/${esc(automationId)}/webhook`);
  }

  /**
   * Answer task's approval in the run, through any node: { chosen: the
   * options (one unless it is multiple), params: its form's values }.
   * Resolves { run_id, task_id, try, output: { chosen, params,
   * responded_by, responded_at, timedout, follow } }. Only a user it is
   * assigned to, or the run's owner, may answer (core's 403); an answer it
   * refuses is its 400; one already answered (the first answer wins) or no
   * longer waiting its 409.
   */
  async respond(runId, task, { chosen, params } = {}) {
    if (!Array.isArray(chosen) || chosen.length === 0) throw new TypeError('respond needs chosen: the options you choose');
    const body = { chosen };
    if (params !== undefined) body.params = params;
    return this._client._do('POST', `/apps/automation/api/runs/${esc(runId)}/tasks/${esc(task)}/respond`, body);
  }

  /** The approvals waiting for your answer, across automations, oldest first. */
  async listPendingApprovals() {
    const out = await this._client._do('GET', '/apps/automation/api/approvals');
    return (out && out.approvals) || [];
  }

  /**
   * Signal async job completion. Called from inside the background job.
   * result is any JSON value (object, array, string, number).
   * idempotencyKey, the Idempotency-Key of the call this completes, restricts
   * the completion to that try.
   */
  async publishResult(runId, status = 'completed', result = {}, error = '', { idempotencyKey = '' } = {}) {
    const body = { status, result, error };
    if (idempotencyKey) body.idempotency_key = idempotencyKey;
    return this._client._do('POST', `/apps/automation/api/runs/${runId}/complete`, body);
  }

  /**
   * Run ``work`` in the background and publish its result back to the automation
   * run when done. ``work`` is an async function returning any JSON value
   * (object, array, string, number) or null; core times the run itself.
   * Pass the incoming request (or its headers): the run ID comes from its
   * Localitas-Automation-Run-ID header and its Idempotency-Key is echoed, so
   * the completion ends only the try that made the call. A run ID string
   * still works and completes the run's running tasks.
   * Returns true if the call was an automation's (so the handler should
   * respond 202 immediately), false otherwise — mirroring the Go RunAsync pattern.
   * @param {string|{headers: Object}|Headers|Object} runIdOrReq
   * @param {() => Promise<*>} work
   * @returns {boolean}
   */
  runAsync(runIdOrReq, work) {
    const { runId, idempotencyKey } = asyncCall(runIdOrReq);
    if (!runId) return false;
    const completer = this._jobAutomation(runIdOrReq);
    (async () => {
      let status = 'completed';
      let error = '';
      let result = null;
      try {
        result = await work();
      } catch (err) {
        status = 'failed';
        error = String(err && err.message ? err.message : err);
      }
      if (result === null || result === undefined) result = {};
      await completer.publishResult(runId, status, result, error, { idempotencyKey });
    })();
    return true;
  }

  /**
   * This client acting with the token core sent with the call (a request,
   * or its headers) when it is a job's token, minted for the try the call
   * is: it lasts as long as that try, a job of days included, and completes
   * it. Any other call is completed with the app's own token.
   * @returns {AutomationClient}
   */
  _jobAutomation(runIdOrReq) {
    const job = this._client.forJob(runIdOrReq);
    return job === this._client ? this : job.automation();
  }

  /**
   * Return the run once it has finished, without polling it.
   *
   * Asks core's wait for the run, a long poll any node answers from the
   * committed run: at once when the run has finished, else as soon as a
   * commit ends it, or after core's hold that it has not, when it asks
   * again. It depends on nothing being published: a node that records the
   * run's end and dies before telling anyone still leaves the end committed.
   * A core that cannot answer yet (503, or its process not there) is waited
   * for (waitReady) and asked again; a ready node's 503 (its store cannot
   * take the call now) after its Retry-After, within the timeout. A run that
   * does not exist, or is not the caller's, rejects with core's APIError;
   * the wait rejects with a timeout error after timeout ms.
   */
  async waitForRun(runId, { timeout = 3600000 } = {}) {
    const signal = AbortSignal.timeout(timeout);
    const deadline = Date.now() + timeout;
    for (;;) {
      const remaining = deadline - Date.now();
      if (remaining <= 0 || signal.aborted) throw new Error(`Timeout waiting for run ${runId}`);
      const holdMs = Math.min(RUN_WAIT_HOLD_S * 1000, remaining);
      let answer;
      try {
        answer = await this._client._do('GET', `/apps/automation/api/runs/${esc(runId)}/wait?timeout=${holdMs}ms`, null, { signal });
      } catch (e) {
        if (signal.aborted) throw new Error(`Timeout waiting for run ${runId}`);
        if (!notReady(e)) throw e;
        try {
          await this._client._waitToAskAgain(e, signal);
        } catch (err) {
          if (signal.aborted) throw new Error(`Timeout waiting for run ${runId}`);
          throw err;
        }
        continue;
      }
      if (answer && answer.finished) return answer.run;
    }
  }
}

/**
 * The close code of a socket core closed because the session or token it was
 * opened with has ended (signed out, revoked, its person disabled): sign in
 * again rather than connect again.
 */
const CLOSE_SIGNED_OUT = 4401;

/**
 * WebSocket-based real-time pub/sub client for Localitas DurablePubSub.
 *
 * Provides automatic reconnection with exponential backoff, cursor-based
 * message delivery (no missed messages), and consumer group support. Open
 * one through a cache, which builds its URL from the client's:
 *
 * @example
 *   const pubsub = LocalitasClient.default().cache('my-cache')
 *     .subscribe('notifications', 'worker-1', (msg) => console.log('Got:', msg.value));
 *
 *   pubsub.publish('events', '{"type":"click"}');
 *   pubsub.on('connected', () => console.log('connected'));
 */
class PubSubWS {
  /**
   * Create a new PubSubWS client. Connects automatically.
   *
   * @param {Object} opts - Connection options.
   * @param {string} opts.url - WebSocket URL (ws://host/apps/cache/ws/{cache}).
   * @param {string} opts.token - Bearer token for authentication.
   * @param {number} [opts.reconnectInterval=2000] - Base reconnect interval in ms.
   * @param {number} [opts.maxReconnectInterval=30000] - Maximum reconnect interval cap in ms.
   * @param {number} [opts.batchSize=50] - Messages the server reads per batch for a subscribe or watch.
   */
  constructor(opts) {
    this.url = opts.url;
    this.token = opts.token || '';
    this.reconnectInterval = opts.reconnectInterval || 2000;
    this.maxReconnectInterval = opts.maxReconnectInterval || 30000;
    this.batchSize = opts.batchSize || 50;

    /** @private */
    this._ws = null;
    /** @private */
    this._subscriptions = {};
    /** @private */
    this._listeners = {};
    /** @private */
    this._reconnectAttempts = 0;
    /** @private */
    this._intentionalClose = false;

    this._connect();
  }

  /**
   * Subscribe to a channel. The callback fires for each incoming message.
   * On reconnect, subscriptions are automatically re-established from the
   * server's last cursor position so no messages are missed.
   *
   * @param {string} channel - Channel name to subscribe to.
   * @param {string} consumer - Consumer ID for cursor tracking.
   * @param {Function} callback - Called with { seq, value, channel } for each message.
   */
  subscribe(channel, consumer, callback) {
    this._start(channel, { consumer, callback });
  }

  /**
   * Watch a channel: the callback fires for each message published after
   * afterSeq, as the server's node applies it. A watch keeps no cursor and
   * asks the cluster for nothing. To miss nothing a later action publishes,
   * note PubSubRef.lastSeq() before the action and watch after it. A
   * reconnect resumes after the last message delivered.
   *
   * @param {string} channel - Channel name to watch.
   * @param {number} afterSeq - Deliver messages after this sequence number.
   * @param {Function} callback - Called with { seq, value, channel } for each message.
   */
  watch(channel, afterSeq, callback) {
    this._start(channel, { callback, watch: true, after: afterSeq, fromLatest: false });
  }

  /**
   * watch from the channel's newest message when the watch starts.
   *
   * @param {string} channel - Channel name to watch.
   * @param {Function} callback - Called with { seq, value, channel } for each message.
   */
  watchLatest(channel, callback) {
    this._start(channel, { callback, watch: true, after: 0, fromLatest: true });
  }

  /** @private */
  _start(channel, sub) {
    this._subscriptions[channel] = sub;
    if (this._isConnected()) {
      this._send(this._request(channel, sub));
    }
  }

  /** @private */
  _request(channel, sub) {
    const count = this.batchSize;
    if (!sub.watch) return { action: 'subscribe', channel, consumer: sub.consumer, count };
    if (sub.fromLatest) return { action: 'watch', channel, from_latest: true, count };
    return { action: 'watch', channel, seq: sub.after, count };
  }

  /**
   * Unsubscribe from a channel.
   *
   * @param {string} channel - Channel name to unsubscribe from.
   */
  unsubscribe(channel) {
    delete this._subscriptions[channel];
    if (this._isConnected()) {
      this._send({ action: 'unsubscribe', channel });
    }
  }

  /**
   * Publish a message to a channel.
   *
   * @param {string} channel - Channel to publish to.
   * @param {string} value - Message value (typically JSON string).
   * @param {Object} [opts] - Publish options.
   * @param {number} [opts.maxSize] - Bound channel by message count.
   * @param {number} [opts.maxAgeSeconds] - Auto-expire messages older than this many seconds.
   */
  publish(channel, value, opts = {}) {
    texts('a message', [channel, value]);
    const msg = { action: 'publish', channel, value };
    if (opts.maxSize) msg.max_size = opts.maxSize;
    if (opts.maxAgeSeconds) msg.max_age_seconds = opts.maxAgeSeconds;
    this._send(msg);
  }

  /**
   * Acknowledge a consumer group message.
   *
   * @param {string} channel - Channel name.
   * @param {string} group - Consumer group name.
   * @param {number} seq - Sequence number to acknowledge.
   */
  ack(channel, group, seq) {
    this._send({ action: 'ack', channel, group, seq });
  }

  /**
   * Register an event listener.
   *
   * @param {string} event - Event name: 'connected', 'disconnected', 'error', 'reconnecting',
   *   or 'signed_out' ({code, reason}) when core closes the socket because the session or token
   *   it was opened with has ended (CLOSE_SIGNED_OUT): the client does not connect again.
   * @param {Function} callback - Event handler.
   */
  on(event, callback) {
    if (!this._listeners[event]) {
      this._listeners[event] = [];
    }
    this._listeners[event].push(callback);
  }

  /**
   * Remove an event listener.
   *
   * @param {string} event - Event name.
   * @param {Function} callback - Handler to remove.
   */
  off(event, callback) {
    if (this._listeners[event]) {
      this._listeners[event] = this._listeners[event].filter(cb => cb !== callback);
    }
  }

  /**
   * Intentionally close the connection. Does not auto-reconnect.
   */
  close() {
    this._intentionalClose = true;
    if (this._ws) {
      this._ws.close();
      this._ws = null;
    }
  }

  /** @private */
  _connect() {
    // The server authenticates the upgrade by its Authorization header (a
    // query token is not read), as the Go and Python clients send it.
    const headers = this.token ? { Authorization: `Bearer ${this.token}` } : {};
    this._ws = new WebSocket(this.url, { headers });

    this._ws.on('open', () => {
      this._reconnectAttempts = 0;
      this._emit('connected');

      for (const channel in this._subscriptions) {
        this._send(this._request(channel, this._subscriptions[channel]));
      }
    });

    this._ws.on('close', (code, reason) => {
      if (code === CLOSE_SIGNED_OUT) {
        // The session or token it was opened with has ended: connecting
        // again would be refused for as long as it tried.
        this._intentionalClose = true;
        this._emit('signed_out', { code, reason: reason ? reason.toString() : '' });
      }
      this._emit('disconnected');
      if (!this._intentionalClose) {
        this._reconnect();
      }
    });

    this._ws.on('error', (err) => {
      this._emit('error', err);
    });

    this._ws.on('message', (data) => {
      let msg;
      try {
        msg = JSON.parse(data.toString());
      } catch (_) {
        return;
      }
      this._handleMessage(msg);
    });
  }

  /** @private */
  _handleMessage(msg) {
    // The server's greeting is the socket opening, already emitted as
    // 'connected': a second one would run connect handlers twice.
    if (msg.type && msg.type !== 'connected') this._emit(msg.type, msg);
    if (msg.type === 'subscribed' && msg.channel) {
      const sub = this._subscriptions[msg.channel];
      if (sub && sub.watch && sub.fromLatest) {
        sub.after = msg.seq || 0;
        sub.fromLatest = false;
      }
    }
    if (msg.type === 'message' && msg.channel) {
      const sub = this._subscriptions[msg.channel];
      if (sub && sub.watch) {
        // A resumed watch may resend what came before the drop.
        if ((msg.seq || 0) <= sub.after) return;
        sub.after = msg.seq || 0;
      }
      if (sub && sub.callback) {
        sub.callback({ seq: msg.seq, value: msg.value, channel: msg.channel });
      }
    }
  }

  /** @private */
  _send(data) {
    if (this._isConnected()) {
      this._ws.send(JSON.stringify(data));
    }
  }

  /** @private */
  _isConnected() {
    return this._ws && this._ws.readyState === WebSocket.OPEN;
  }

  /** @private */
  _reconnect() {
    this._reconnectAttempts++;
    const delay = Math.min(
      this.reconnectInterval * Math.pow(1.5, this._reconnectAttempts - 1),
      this.maxReconnectInterval
    );
    if (delay >= this.maxReconnectInterval) {
      this._reconnectAttempts = 0;
    }
    this._emit('reconnecting', { attempt: this._reconnectAttempts, delay });
    setTimeout(() => this._connect(), delay);
  }

  /** @private */
  _emit(event, data) {
    if (this._listeners[event]) {
      this._listeners[event].forEach(cb => cb(data));
    }
  }
}

const { Database } = require('./dbapi');

const migrator = require('./migrator');
const crypto = require('./crypto');
const scope = require('./scope');
const automation = require('./automation');

module.exports = {
  LocalitasClient, Database, CacheRef, ListRef, SetRef, HashRef, SortedSetRef,
  QueueRef, StackRef, PubSubRef, PubSubWS, CLOSE_SIGNED_OUT, AutomationClient, AppFiles, APIError, TransportError, isRefused, Announcement, defaultToken,
  AppRef, ConfigError, InvalidCacheKeyError, NotTextError, cacheSocketUrl, coreUrlFromEnv,
  AUTOMATION_RUN_ID_HEADER, IDEMPOTENCY_KEY_HEADER, PHASE_RAFT_READY, PHASE_SERVING, PHASE_READY,
  SHARE_READ, SHARE_WRITE, SHARE_ADMIN,
  WEBHOOK_SIGNATURE_HEADER, signWebhook, GITHUB_SIGNATURE_HEADER, signWebhookGitHub, webhookPayload,
  ...automation,
  Migrator: migrator.Migrator,
  crypto,
  scope,
};
