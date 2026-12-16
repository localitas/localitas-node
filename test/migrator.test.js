const { describe, it, beforeEach } = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const { DatabaseSync } = require('node:sqlite');
const { Migrator } = require('../src/migrator');

const SEED = {
  '20260101-000000-000-tables.sql': 'CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT);',
  '20260102-000000-000-seed.sql': "INSERT INTO items (name) VALUES ('default');",
  '20260103-000000-000-column.sql': 'ALTER TABLE items ADD COLUMN color TEXT;',
};

function writeMigrations(files) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'migrations-'));
  for (const [name, sql] of Object.entries(files)) fs.writeFileSync(path.join(dir, name), sql);
  return dir;
}

// A Migrator whose callables run on their own connection to a real SQLite file.
// Its transactions honour unlessExists as core does: the query runs inside the
// transaction, first, and a row means nothing applies. conditional = false
// ignores it, as a core without conditional transactions would.
function sqliteMigrator(dir, dbPath, conditional = true) {
  const db = new DatabaseSync(dbPath);
  db.exec('PRAGMA busy_timeout = 10000');
  const migrator = new Migrator(
    dir,
    async (sql, ...args) => db.prepare(sql).run(...args),
    async (sql, ...args) => ({ rows: db.prepare(sql).all(...args).map((r) => Object.values(r)) }),
    async (stmts, unlessExists) => {
      db.exec('BEGIN IMMEDIATE');
      try {
        if (conditional && db.prepare(unlessExists.sql).get(...unlessExists.args) !== undefined) {
          db.exec('ROLLBACK');
          return { skipped: true };
        }
        for (const s of stmts) db.prepare(s.sql).run(...s.args);
      } catch (err) {
        db.exec('ROLLBACK');
        throw err;
      }
      db.exec('COMMIT');
      return { rows_affected: stmts.length };
    },
  );
  return { migrator, db };
}

function column(dbPath, sql) {
  const db = new DatabaseSync(dbPath);
  try {
    return db.prepare(sql).all().map((r) => Object.values(r)[0]);
  } finally {
    db.close();
  }
}

const BOOKKEEPING = '00000000-000000-000';
const CROCKFORD = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';

function columns(dbPath) {
  return column(dbPath, "SELECT name FROM pragma_table_info('schema_migrations') ORDER BY cid");
}

function migrationRecords(dbPath) {
  const db = new DatabaseSync(dbPath);
  try {
    return db.prepare('SELECT version, id, name, created_at FROM schema_migrations ORDER BY version').all()
      .map((r) => ({ version: r.version, id: r.id, name: r.name, created_at: r.created_at }));
  } finally {
    db.close();
  }
}

// The Unix millisecond a ULID was made at, or null for no ULID.
function ulidMillis(s) {
  if (s.length !== 26 || [...s].some((c) => !CROCKFORD.includes(c))) return null;
  let ms = 0;
  for (const c of s.slice(0, 10)) ms = ms * 32 + CROCKFORD.indexOf(c);
  return ms;
}

describe('Migrator', () => {
  let dbPath;
  beforeEach(() => {
    dbPath = path.join(fs.mkdtempSync(path.join(os.tmpdir(), 'db-')), 'app.sqlitedb');
  });

  it('applies every migration once', async () => {
    const { migrator } = sqliteMigrator(writeMigrations(SEED), dbPath);
    await migrator.run();
    await migrator.run();
    assert.deepStrictEqual(column(dbPath, 'SELECT name FROM items'), ['default']);
    assert.deepStrictEqual(column(dbPath, 'SELECT version FROM schema_migrations ORDER BY version'),
      [BOOKKEEPING, '20260101-000000-000', '20260102-000000-000', '20260103-000000-000']);
  });

  it('a stale instance is skipped on a migration another applied', async () => {
    const dir = writeMigrations(SEED);
    await sqliteMigrator(dir, dbPath).migrator.run();
    const stale = sqliteMigrator(dir, dbPath).migrator;
    for (const m of stale._migrations) {
      assert.strictEqual(await stale._apply(m), true, `${m.version} must be skipped, not failed`);
    }
    assert.deepStrictEqual(column(dbPath, 'SELECT name FROM items'), ['default']);
  });

  // Its transactions fail (on the version, or, for the bookkeeping migration,
  // on the shape the first instance gave the table), change nothing, and find
  // the migration recorded, which run treats as done.
  it('a stale instance on a core without conditions does not reapply', async () => {
    const dir = writeMigrations(SEED);
    await sqliteMigrator(dir, dbPath).migrator.run();
    const stale = sqliteMigrator(dir, dbPath, false).migrator;
    for (const m of stale._migrations) {
      await assert.rejects(stale._apply(m));
      assert.strictEqual(await stale._recorded(m.version), true, m.version);
    }
    await stale.run();
    assert.deepStrictEqual(column(dbPath, 'SELECT name FROM items'), ['default']);
  });

  // A database whose migrations were recorded before records had IDs is
  // brought to the new shape by a migration, recorded like any other: every
  // record keeps its version and name, is made when it was applied, with a
  // ULID of that moment, and no migration runs again.
  it('upgrades an old bookkeeping table through a migration', async () => {
    const db = new DatabaseSync(dbPath);
    db.exec(`
      CREATE TABLE schema_migrations (version TEXT PRIMARY KEY, name TEXT NOT NULL, applied_at INTEGER NOT NULL);
      CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, color TEXT);
      INSERT INTO items (name) VALUES ('default');
      INSERT INTO schema_migrations (version, name, applied_at) VALUES
        ('20260101-000000-000', 'tables', 1767225601), ('20260102-000000-000', 'seed', 1767312002),
        ('20260103-000000-000', 'column', 1767398403);
    `);
    db.close();

    const { migrator } = sqliteMigrator(writeMigrations(SEED), dbPath);
    await migrator.run();

    assert.deepStrictEqual(columns(dbPath), ['version', 'id', 'name', 'created_at']);
    assert.deepStrictEqual(column(dbPath, 'SELECT name FROM items'), ['default']);
    const records = migrationRecords(dbPath);
    assert.deepStrictEqual(records.map((r) => r.version),
      [BOOKKEEPING, '20260101-000000-000', '20260102-000000-000', '20260103-000000-000']);
    assert.strictEqual(records[0].name, 'schema_migrations_ids');
    const want = {
      '20260101-000000-000': ['tables', 1767225601],
      '20260102-000000-000': ['seed', 1767312002],
      '20260103-000000-000': ['column', 1767398403],
    };
    for (const r of records) {
      assert.notStrictEqual(ulidMillis(r.id), null, `${r.version}: ${r.id} is not a ULID`);
      if (want[r.version]) {
        assert.deepStrictEqual([r.name, r.created_at], want[r.version]);
        assert.strictEqual(ulidMillis(r.id), r.created_at * 1000);
      }
    }
    assert.strictEqual(new Set(records.map((r) => r.id)).size, records.length);

    await migrator.run();
    assert.deepStrictEqual(migrationRecords(dbPath), records);
  });

  // A new database gets the new shape through the same migration, applied
  // first, and every record has a ULID of the moment it was made.
  it('gives a new database the new shape through the migration', async () => {
    const { migrator } = sqliteMigrator(writeMigrations(SEED), dbPath);
    await migrator.run();
    assert.deepStrictEqual(columns(dbPath), ['version', 'id', 'name', 'created_at']);
    const records = migrationRecords(dbPath);
    assert.deepStrictEqual(records.map((r) => r.version),
      [BOOKKEEPING, '20260101-000000-000', '20260102-000000-000', '20260103-000000-000']);
    for (const r of records) {
      assert.ok(r.created_at > 0, r.version);
      assert.strictEqual(ulidMillis(r.id), r.created_at * 1000, r.version);
    }
  });

  it('a failed migration changes nothing', async () => {
    const { migrator } = sqliteMigrator(writeMigrations({
      '20260101-000000-000-tables.sql': 'CREATE TABLE items (id INTEGER PRIMARY KEY);',
      '20260102-000000-000-two.sql': 'ALTER TABLE items ADD COLUMN a TEXT; INSERT INTO missing VALUES (1);',
    }), dbPath);
    await assert.rejects(migrator.run(), /no such table: missing/);
    assert.deepStrictEqual(column(dbPath, "SELECT name FROM pragma_table_info('items')"), ['id']);
    assert.deepStrictEqual(column(dbPath, 'SELECT version FROM schema_migrations ORDER BY version'),
      [BOOKKEEPING, '20260101-000000-000']);
  });

  it('records a schema change already in place', async () => {
    const db = new DatabaseSync(dbPath);
    db.exec('CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, color TEXT)');
    db.close();
    const { migrator } = sqliteMigrator(writeMigrations({
      '20260101-000000-000-tables.sql': 'CREATE TABLE IF NOT EXISTS items (id INTEGER PRIMARY KEY, name TEXT);',
      '20260103-000000-000-column.sql': 'ALTER TABLE items ADD COLUMN color TEXT;',
    }), dbPath);
    await migrator.run();
    assert.deepStrictEqual(column(dbPath, 'SELECT version FROM schema_migrations ORDER BY version'),
      [BOOKKEEPING, '20260101-000000-000', '20260103-000000-000']);
  });

  it('reports bad SQL', async () => {
    const { migrator } = sqliteMigrator(writeMigrations({
      '20260101-000000-000-bad.sql': 'CREATE TABLEX items (id INTEGER);',
    }), dbPath);
    await assert.rejects(migrator.run(), /syntax error/);
  });
});
