/** One test per validation row, plus budget and attempts. */

import * as path from 'node:path';
import test from 'node:test';
import assert from 'node:assert/strict';

import * as support from './support.ts';
import { job, makeBridge, makeTmp, receiptOf, settle } from './support.ts';

type Bridge = support.bridge_mod.Bridge;
type StubClient = support.StubClient;

async function send(bridge: Bridge, doc: unknown): Promise<void> {
  let payload: Uint8Array;
  if (typeof doc === 'string') payload = Buffer.from(doc, 'utf8');
  else if (doc instanceof Uint8Array) payload = doc;
  else payload = Buffer.from(JSON.stringify(doc), 'utf8');
  await bridge.handle_message(support.bridge_mod.JOB_TOPIC, payload);
}

function invalidReceipt(client: StubClient): Record<string, unknown> {
  const payloads = client.payloads('pi/results/invalid');
  return JSON.parse(payloads[payloads.length - 1].toString('utf8')) as Record<string, unknown>;
}

test('bad_json', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  await send(bridge, Buffer.from('{not json', 'utf8'));
  const receipt = invalidReceipt(client);
  assert.equal(receipt.state, 'error');
  assert.equal(receipt.reason, 'bad_json');
});

test('bad_json_array', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  await send(bridge, '[1,2,3]');
  assert.equal(invalidReceipt(client).reason, 'bad_json');
});

test('bad_version', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  const doc = job(undefined, 'proj', { v: 2 });
  await send(bridge, doc);
  assert.equal(receiptOf(client, String(doc.job_id)).reason, 'bad_version');
});

test('bad_job_id', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  const doc = job('not-a-uuid');
  await send(bridge, doc);
  assert.equal(receiptOf(client, String(doc.job_id)).reason, 'bad_job_id');
});

test('bad_project_missing_dir', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  const doc = job(undefined, 'absent');
  await send(bridge, doc);
  assert.equal(receiptOf(client, String(doc.job_id)).reason, 'bad_project');
});

test('nested_project_is_accepted', async () => {
  const { bridge, client, work } = makeBridge(makeTmp());
  const nested = path.join(work, 'kanban', 'workspaces', 't_probe1');
  await import('node:fs').then((fs) => fs.mkdirSync(nested, { recursive: true }));
  const doc = job(undefined, 'kanban/workspaces/t_probe1');
  await send(bridge, doc);
  const receipt = receiptOf(client, String(doc.job_id));
  assert.notEqual(receipt.reason, 'bad_project');
  await settle(bridge);
});

test('nested_project_escape_is_refused', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  for (const name of ['kanban/../..', 'kanban/workspaces/../../etc', '/etc/passwd']) {
    const doc = job(undefined, name);
    await send(bridge, doc);
    assert.equal(
      receiptOf(client, String(doc.job_id)).reason,
      'bad_project',
      name,
    );
  }
});

test('bad_project_traversal', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  const doc = job(undefined, '../proj');
  await send(bridge, doc);
  assert.equal(receiptOf(client, String(doc.job_id)).reason, 'bad_project');
});

test('bad_task_empty', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  const doc = job(undefined, 'proj', { task: '   ' });
  await send(bridge, doc);
  assert.equal(receiptOf(client, String(doc.job_id)).reason, 'bad_task');
});

test('bad_task_escape', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  const doc = job(undefined, 'proj', { task: '@../../etc/passwd' });
  await send(bridge, doc);
  assert.equal(receiptOf(client, String(doc.job_id)).reason, 'bad_task');
});

test('bad_timeout', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  const doc = job(undefined, 'proj', { timeout_s: 0 });
  await send(bridge, doc);
  assert.equal(receiptOf(client, String(doc.job_id)).reason, 'bad_timeout');
});

test('bad_cost_missing', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  // Partial models the malformed job this validation case is deliberately sending.
  const doc: Partial<support.JobDocument> = job();
  delete doc.max_cost_usd;
  await send(bridge, doc);
  assert.equal(receiptOf(client, String(doc.job_id)).reason, 'bad_cost');
});

test('bad_cost_negative', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  const doc = job(undefined, 'proj', { max_cost_usd: -1 });
  await send(bridge, doc);
  assert.equal(receiptOf(client, String(doc.job_id)).reason, 'bad_cost');
});

test('bad_tools', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  const doc = job(undefined, 'proj', { tools: 'read,edit' });
  await send(bridge, doc);
  assert.equal(receiptOf(client, String(doc.job_id)).reason, 'bad_tools');
});

test('unauthorized', async () => {
  const { bridge, client } = makeBridge(makeTmp(), {
    require_token: true,
    token: 's3cret',
  });
  const doc = job(undefined, 'proj', { token: 'wrong' });
  await send(bridge, doc);
  assert.equal(receiptOf(client, String(doc.job_id)).reason, 'unauthorized');
});

test('authorized', async () => {
  const { bridge, client } = makeBridge(makeTmp(), {
    require_token: true,
    token: 's3cret',
  });
  const doc = job(undefined, 'proj', { token: 's3cret' });
  await send(bridge, doc);
  assert.equal(receiptOf(client, String(doc.job_id)).state, 'claimed');
  await settle(bridge);
});

test('budget_refused_is_in_ledger', async () => {
  const { bridge, client } = makeBridge(makeTmp(), { daily_budget_usd: 1.0 });
  bridge.ledger.settle(0.0, 5.0); // spend today is already over the ceiling
  const doc = job(undefined, 'proj', { max_cost_usd: 1.0 });
  await send(bridge, doc);
  const receipt = receiptOf(client, String(doc.job_id));
  assert.equal(receipt.reason, 'budget_refused');
  const row = bridge.ledger.get(String(doc.job_id));
  assert.ok(row);
  assert.equal(row.state, 'error');
  assert.equal(row.reason, 'budget_refused');
  assert.ok(
    bridge.actions.some(([action, id]) => action === 'refused:budget_refused' && id === doc.job_id),
  );
  assert.equal(bridge.actions[bridge.actions.length - 1][0], 'receipt:error');
});

test('attempts_exhausted', async () => {
  const { bridge, client } = makeBridge(makeTmp(), { max_attempts: 2 });
  const doc = job();
  bridge.ledger.insert_queued(String(doc.job_id), doc, '.');
  bridge.ledger._db()
    .prepare('UPDATE jobs SET attempts = 2 WHERE job_id = ?')
    .run(doc.job_id);
  await send(bridge, doc);
  const receipt = receiptOf(client, String(doc.job_id));
  assert.equal(receipt.reason, 'attempts_exhausted');
  const row = bridge.ledger.get(String(doc.job_id));
  assert.equal(row?.state, 'dead');
  assert.equal(bridge.spawn_count, 0);
});
