/**
 * Copying files and storage quotas through both nodes of the integration
 * cluster. Requires the integration cluster; core's make test-localitas-node
 * names its nodes (INTEG_NODE1_URL, INTEG_NODE2_URL).
 */

const { describe, it, after } = require('node:test');
const assert = require('node:assert');
const { LocalitasClient, APIError } = require('../src/index');
const { integNodeURL } = require('./integ_env.js');

// The integration cluster's seeded API tokens for alice@test.local, an
// admin (core seeds/005_integ_api_token.sql), and bob, the second test user
// (seeds/006_integ_api_token_bob.sql).
const INTEG_TOKEN = 'lt_integ_a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2';
const BOB_TOKEN = 'lt_integ_b0b2222222222222222222222222222222222222222222222222222222222222';
const BOB_ID = '01KCN0000000000000000000B2';

async function upload(nodeURL, token, name, body) {
  const q = new URLSearchParams({ name, parent_id: 'root' });
  const resp = await fetch(`${nodeURL}/apps/filesystem/api/nodes?${q}`, {
    method: 'POST', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/octet-stream' }, body,
  });
  assert.strictEqual(resp.status, 201, await resp.clone().text());
  return resp.json();
}

async function content(nodeURL, token, id) {
  const resp = await fetch(`${nodeURL}/apps/filesystem/api/nodes/${encodeURIComponent(id)}/content`, { headers: { Authorization: `Bearer ${token}` } });
  assert.strictEqual(resp.status, 200);
  return resp.text();
}

describe('copyNode', () => {
  it('copies through one node a file written through the other', async () => {
    const stamp = process.hrtime.bigint();
    const src = await upload(integNodeURL(1), INTEG_TOKEN, `sdk-node-copy-${stamp}.txt`, 'the original bytes');
    const other = await upload(integNodeURL(1), INTEG_TOKEN, `sdk-node-other-${stamp}.txt`, 'other bytes');
    const copier = new LocalitasClient(integNodeURL(2), INTEG_TOKEN);

    const cp = await copier.copyNode(src.id, { parentId: 'root', name: `sdk-node-copy-${stamp}-2.txt` });
    assert.notStrictEqual(cp.id, src.id);
    assert.deepStrictEqual([cp.size, cp.kind], [src.size, src.kind]);
    assert.strictEqual(await content(integNodeURL(1), INTEG_TOKEN, cp.id), 'the original bytes');

    await assert.rejects(copier.copyNode(src.id, { parentId: 'root', name: other.name }), (e) => e instanceof APIError && e.statusCode === 409);
    const replaced = await copier.copyNode(src.id, { parentId: 'root', name: other.name, replace: true });
    assert.strictEqual(replaced.id, other.id);
    assert.strictEqual(await content(integNodeURL(1), INTEG_TOKEN, other.id), 'the original bytes');
  });
});

describe('quota', () => {
  const admin = new LocalitasClient(integNodeURL(1), INTEG_TOKEN);
  after(async () => { await admin.setUserQuota(BOB_ID, null); });

  it('is set by an admin, read by the person, and refuses a copy past it', async () => {
    const bob = new LocalitasClient(integNodeURL(2), BOB_TOKEN);
    const before = await bob.quota();
    const data = 'q'.repeat(4096);
    const f = await upload(integNodeURL(2), BOB_TOKEN, `sdk-node-quota-${process.hrtime.bigint()}.bin`, data);
    const limit = before.used_bytes + data.length + 1024;
    const set = await admin.setUserQuota(BOB_ID, limit);
    assert.strictEqual(set.quota_set, true);
    assert.strictEqual(set.quota_bytes, limit);
    assert.ok(set.used_bytes >= before.used_bytes + data.length);
    assert.deepStrictEqual(await bob.quota(), set);
    assert.deepStrictEqual(await admin.userQuota(BOB_ID), set);

    await assert.rejects(bob.copyNode(f.id, { parentId: 'root', name: `${f.name}.copy` }), (e) => e instanceof APIError && e.statusCode === 507);
    assert.strictEqual((await admin.setUserQuota(BOB_ID, null)).quota_set, false);
  });
});

describe('shareItems', () => {
  it('shares items together or not at all', async () => {
    const stamp = process.hrtime.bigint();
    const alice = new LocalitasClient(integNodeURL(2), INTEG_TOKEN);
    const a = await upload(integNodeURL(1), INTEG_TOKEN, `sdk-node-share-a-${stamp}.txt`, 'a');
    const b = await upload(integNodeURL(1), INTEG_TOKEN, `sdk-node-share-b-${stamp}.txt`, 'b');
    assert.strictEqual(await alice.shareItems([a.id, b.id], 'read', { userId: BOB_ID }), 2);
    assert.strictEqual(await content(integNodeURL(1), BOB_TOKEN, b.id), 'b');
    const c = await upload(integNodeURL(1), INTEG_TOKEN, `sdk-node-share-c-${stamp}.txt`, 'c');
    const bobs = await upload(integNodeURL(1), BOB_TOKEN, `sdk-node-share-bobs-${stamp}.txt`, 'bob');
    await assert.rejects(alice.shareItems([c.id, bobs.id], 'read', { userId: BOB_ID }), (e) => e instanceof APIError && e.statusCode >= 400 && e.statusCode < 500);
    const resp = await fetch(`${integNodeURL(1)}/apps/filesystem/api/nodes/${encodeURIComponent(c.id)}/content`, { headers: { Authorization: `Bearer ${BOB_TOKEN}` } });
    assert.strictEqual(resp.status, 404);
  });

  it('lists a nested group whole', async () => {
    const ids = await new LocalitasClient(integNodeURL(1), INTEG_TOKEN).groupMemberIds('01KCN0000000000000000000V5');
    assert.deepStrictEqual(ids.sort(), ['01KCN0000000000000000000A1', '01KCN0000000000000000000B2', '01KCN0000000000000000000C3']);
  });
});

describe('addToMyFiles', () => {
  it('adds a share to bob\'s files, read through the link', async () => {
    const item = await upload(integNodeURL(1), INTEG_TOKEN, `sdk-node-add-${process.hrtime.bigint()}.txt`, 'shared bytes');
    await new LocalitasClient(integNodeURL(2), INTEG_TOKEN).shareItems([item.id], 'read', { userId: BOB_ID });
    const link = await new LocalitasClient(integNodeURL(1), BOB_TOKEN).addToMyFiles(item.id);
    assert.deepStrictEqual([link.kind, link.link_target_id, link.target_kind, link.name], ['link', item.id, 'file', item.name]);
    assert.strictEqual(await content(integNodeURL(2), BOB_TOKEN, link.id), 'shared bytes');
  });
});
