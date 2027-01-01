/**
 * The cluster's backup keys through the Node SDK on the integration
 * cluster: an admin issues the emergency kit through one node (replacing
 * the one a run before issued, as a lost kit is replaced); a second kit that
 * names none is refused through the other, without the key; the key is in
 * no list. A passphrase slot is added and removed; a short one is refused;
 * a user who is not an admin reaches none of it. Run through core's make
 * test-localitas-node.
 */

const { describe, it } = require('node:test');
const assert = require('node:assert');
const { LocalitasClient, APIError } = require('../src/index.js');
const { integNodeURL } = require('./integ_env.js');

const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';
const BOB_TOKEN = 'lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222';

const refusedWith = (status) => (err) => err instanceof APIError && err.statusCode === status;

describe('the backup keys through the Node SDK', () => {
  const admin1 = new LocalitasClient(integNodeURL(1), INTEG_TOKEN);
  const admin2 = new LocalitasClient(integNodeURL(2), INTEG_TOKEN);
  const bob = new LocalitasClient(integNodeURL(1), BOB_TOKEN);

  it('shows the kit once, and adds and removes a passphrase slot', async () => {
    const before = await admin1.backupKeys();
    const old = before.slots.find((s) => s.kind === 'recovery');
    const issued = await admin1.issueBackupKit(old ? old.id : '');
    const key = issued.kit.recovery_key;
    assert.strictEqual(key.split('-').length, 11);
    assert.strictEqual(issued.kit.slot.kind, 'recovery');

    await assert.rejects(admin2.issueBackupKit(), (err) => refusedWith(409)(err) && !err.message.includes(key));
    const after = await admin2.backupKeys();
    assert.ok(after.kit_issued);
    const ids = after.slots.map((s) => s.id);
    assert.ok(ids.includes(issued.kit.slot.id));
    if (old) assert.ok(!ids.includes(old.id), 'the replaced kit\'s slot is gone');
    assert.ok(!JSON.stringify(after).includes(key), 'the key is in no list');

    const added = await admin2.addBackupPassphrase('a passphrase for the Node SDK');
    assert.strictEqual(added.slot.kind, 'passphrase');
    await assert.rejects(admin1.addBackupPassphrase('too short'), refusedWith(400));
    await admin1.removeBackupKey(added.slot.id);
    await assert.rejects(admin1.removeBackupKey(added.slot.id), refusedWith(404));

    await assert.rejects(bob.backupKeys(), refusedWith(403));
    await assert.rejects(bob.issueBackupKit(issued.kit.slot.id), refusedWith(403));
  });
});
