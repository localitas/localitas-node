/**
 * Embedded-style SQL migration runner — mirrors the Go client's migrator.go.
 *
 * Loads `.sql` files from a directory, tracks applied versions in a
 * `schema_migrations` table, which reaches its current shape through
 * migrations of its own (bookkeeping.js), and applies pending migrations
 * idempotently.
 * Run at app startup and from your `POST /migrations/run` endpoint.
 *
 * Filenames must match `YYYYMMDD-HHMMSS-MMM-description.sql`
 * (or legacy `NNN_description.sql`).
 */

const fs = require('fs');
const path = require('path');
const {
  MIGRATIONS_TABLE_GENESIS,
  BOOKKEEPING_MIGRATIONS,
  RECORD_MIGRATION_ONCE,
  recordStatement,
} = require('./bookkeeping');

const TIMESTAMP_RE = /^(\d{8})-(\d{6})-(\d{3})-(.+)\.sql$/;
const LEGACY_RE = /^(\d+)_(.+)\.sql$/;
const VERSION_RECORDED = 'SELECT 1 FROM schema_migrations WHERE version = ?';

class Migrator {
  /**
   * @param {string} migrationsDir - directory of .sql files
   * @param {(sql: string, ...args) => Promise<any>} execSql - e.g. (s,...a) => client.sqlExec(dbId, s, ...a)
   * @param {(sql: string, ...args) => Promise<any>} querySql - e.g. (s,...a) => client.sqlQuery(dbId, s, ...a)
   * @param {(stmts: {sql: string, args: any[]}[], unlessExists: {sql: string, args: any[]}) => Promise<{skipped?: boolean}>} execTx
   *   - applies the statements as one transaction unless the query unlessExists returns a row, and
   *   resolves to a result whose `skipped` is true when it applied nothing for that reason, e.g.
   *   (stmts, unless) => client.sqlTransaction(dbId, stmts, unless). See Migrator.forDatabase.
   */
  constructor(migrationsDir, execSql, querySql, execTx) {
    this._exec = execSql;
    this._query = querySql;
    this._execTx = execTx;
    this._migrations = loadMigrations(migrationsDir);
  }

  /** A Migrator for database `dbId` through `client` (a LocalitasClient):
   *  each migration is one conditional transaction. */
  static forDatabase(migrationsDir, client, dbId) {
    return new Migrator(
      migrationsDir,
      (sql, ...args) => client.sqlExec(dbId, sql, ...args),
      (sql, ...args) => client.sqlQuery(dbId, sql, ...args),
      (stmts, unlessExists) => client.sqlTransaction(dbId, stmts, unlessExists),
    );
  }

  /** Apply every pending migration. Each is one transaction that records its
   *  version before its statements, so it applies whole or not at all, and of
   *  several instances migrating at once exactly one applies it. The
   *  transaction is conditional on the version not being recorded yet: core
   *  skips the others' transactions, which leaves no failed write in its
   *  replicated log. A core without conditional transactions fails them on
   *  the version's primary key instead: a migration whose transaction failed
   *  but whose version is then found recorded was applied by another
   *  instance. */
  async run() {
    await this._exec(MIGRATIONS_TABLE_GENESIS);

    const result = await this._query('SELECT version FROM schema_migrations');
    const applied = new Set((result?.rows || []).map((r) => r[0]));

    for (const m of this._migrations) {
      if (applied.has(m.version)) continue;
      try {
        if (await this._apply(m)) {
          console.info(`migration ${m.version}_${m.name} was applied by another node`);
        }
      } catch (err) {
        if (await this._recorded(m.version)) {
          console.info(`migration ${m.version}_${m.name} was applied by another node`);
          continue;
        }
        if (!isIdempotentError(err)) throw err;
        // The schema change is in place without its version row (a database
        // migrated before migrations were atomic).
        await this._repair(m);
      }
    }
  }

  /** Apply one migration; resolves true when it was skipped because its
   *  version was already recorded. */
  async _apply(m) {
    const result = await this._execTx([
      {
        sql: recordStatement(m.version),
        args: [m.version, m.name, Math.floor(Date.now() / 1000)],
      },
      ...splitSql(m.sql).map((sql) => ({ sql, args: [] })),
    ], { sql: VERSION_RECORDED, args: [m.version] });
    return Boolean(result && result.skipped);
  }

  async _repair(m) {
    for (const stmt of splitSql(m.sql)) {
      try {
        await this._exec(stmt);
      } catch (err) {
        if (!isIdempotentError(err)) throw err;
      }
    }
    await this._exec(RECORD_MIGRATION_ONCE, m.version, m.name, Math.floor(Date.now() / 1000));
  }

  /** Resolves true when `version` is recorded as applied. */
  async _recorded(version) {
    try {
      const result = await this._query(VERSION_RECORDED, version);
      return Boolean(result && result.rows && result.rows.length);
    } catch {
      return false;
    }
  }
}

function loadMigrations(dir) {
  const files = fs.readdirSync(dir).filter((f) => f.endsWith('.sql')).sort();
  const migrations = files.map((fname) => {
    const { version, name } = parseFilename(fname);
    return { version, name, sql: fs.readFileSync(path.join(dir, fname), 'utf8') };
  });
  migrations.sort((a, b) => (a.version < b.version ? -1 : a.version > b.version ? 1 : 0));
  return [...BOOKKEEPING_MIGRATIONS, ...migrations];
}

function parseFilename(fname) {
  let m = TIMESTAMP_RE.exec(fname);
  if (m) return { version: `${m[1]}-${m[2]}-${m[3]}`, name: m[4] };
  m = LEGACY_RE.exec(fname);
  if (m) return { version: m[1], name: m[2] };
  throw new Error(`migration filename ${fname} must match YYYYMMDD-HHMMSS-MMM-name.sql or NNN_name.sql`);
}

/** Split SQL into statements on top-level semicolons, respecting string
 *  literals, line comments, and BEGIN/END blocks (triggers). */
function splitSql(raw) {
  const stmts = [];
  let buf = '';
  let depth = 0;
  let inString = false;
  let stringChar = '';
  let i = 0;
  const n = raw.length;
  while (i < n) {
    const ch = raw[i];
    if (inString) {
      buf += ch;
      if (ch === stringChar) {
        if (i + 1 < n && raw[i + 1] === stringChar) {
          buf += raw[i + 1];
          i += 1;
        } else {
          inString = false;
        }
      }
      i += 1;
      continue;
    }
    if (ch === "'" || ch === '"') {
      inString = true;
      stringChar = ch;
      buf += ch;
      i += 1;
      continue;
    }
    if (ch === '-' && i + 1 < n && raw[i + 1] === '-') {
      while (i < n && raw[i] !== '\n') i += 1;
      buf += '\n';
      continue;
    }
    const upper = raw.slice(i).toUpperCase();
    if (upper.startsWith('BEGIN') && (i + 5 >= n || !isIdent(raw[i + 5]))) depth += 1;
    if (upper.startsWith('END') && (i + 3 >= n || !isIdent(raw[i + 3])) && depth > 0) depth -= 1;
    if (ch === ';' && depth === 0) {
      const s = buf.trim();
      if (s) stmts.push(s);
      buf = '';
      i += 1;
      continue;
    }
    buf += ch;
    i += 1;
  }
  const tail = buf.trim();
  if (tail) stmts.push(tail);
  return stmts;
}

function isIdent(ch) {
  return /[A-Za-z0-9_]/.test(ch);
}

function isIdempotentError(err) {
  const s = String(err && err.message ? err.message : err);
  return (
    s.includes('duplicate column name') ||
    (s.includes('table') && s.includes('already exists')) ||
    (s.includes('index') && s.includes('already exists'))
  );
}

module.exports = { Migrator, splitSql, parseFilename };
