/** Execution, duplicates, leases, cap, timeout, budget and the sweep. */

import * as fs from 'node:fs';
import * as path from 'node:path';
import { spawn } from 'node:child_process';
import test from 'node:test';
import assert from 'node:assert/strict';

import * as support from './support.ts';
import {
  job,
  makeBridge,
  makeTmp,
  receiptOf,
  receipts,
  settle,
  waitUntil,
} from './support.ts';

type Bridge = support.bridge_mod.Bridge;

async function send(bridge: Bridge, doc: unknown): Promise<void> {
  await bridge.handle_message(
    support.bridge_mod.JOB_TOPIC,
    Buffer.from(JSON.stringify(doc), 'utf8'),
  );
}

test('duplicate_while_running_is_claimed_once', async () => {
  const { bridge, client } = makeBridge(makeTmp(), { env_extra: { STUB_SLEEP: '0.6' } });
  const doc = job();
  await send(bridge, doc);
  assert.ok(await waitUntil(() => bridge.spawn_count === 1));
  await send(bridge, doc); // duplicate arrives while the stub sleeps
  const states = receipts(client, String(doc.job_id)).map((receipt) => receipt.state);
  assert.deepEqual(states, ['claimed', 'claimed']);
  await settle(bridge);
  assert.equal(bridge.spawn_count, 1);
  assert.equal(receiptOf(client, String(doc.job_id)).state, 'ok');
});

test('duplicate_after_completion_replays_stored_receipt', async () => {
  const { bridge, client } = makeBridge(makeTmp());
  const doc = job();
  await send(bridge, doc);
  await settle(bridge);
  const topic = support.bridge_mod.RESULT_PREFIX + String(doc.job_id);
  const stored = client.payloads(topic)[client.payloads(topic).length - 1];
  assert.equal(JSON.parse(stored.toString('utf8')).state, 'ok');
  await send(bridge, doc);
  const replayed = client.payloads(topic)[client.payloads(topic).length - 1];
  assert.deepEqual(replayed, stored);
  assert.equal(bridge.spawn_count, 1);
});

test('lease_expiry_requeues_then_runs', async () => {
  const { bridge, client, work } = makeBridge(makeTmp());
  const doc = job();
  const jobId = String(doc.job_id);
  bridge.ledger.insert_queued(jobId, doc, path.join(work, 'proj'));
  const now = Date.now() / 1000;
  bridge.ledger._db()
    .prepare(
      "UPDATE jobs SET state = 'running', attempts = 0, claimed_at = ?, " +
      'lease_expires_at = ?, message = ? WHERE job_id = ?',
    )
    .run(
      now - 100,
      now - 1,
      JSON.stringify({ job: doc, pid: 0 }),
      jobId,
    );

  await bridge.reconcile_once();
  assert.equal(bridge.ledger.get(jobId)?.state, 'queued');
  await bridge.drain_queued();
  await settle(bridge);
  const row = bridge.ledger.get(jobId);
  assert.equal(row?.state, 'ok');
  assert.equal(row?.attempts, 1);
  assert.equal(bridge.spawn_count, 1);
});

test('lease_expiry_at_max_attempts_is_dead', async () => {
  const { bridge, client, work } = makeBridge(makeTmp(), { max_attempts: 3 });
  const doc = job();
  const jobId = String(doc.job_id);
  bridge.ledger.insert_queued(jobId, doc, path.join(work, 'proj'));
  const now = Date.now() / 1000;
  bridge.ledger._db()
    .prepare(
      "UPDATE jobs SET state = 'running', attempts = 3, claimed_at = ?, " +
      'lease_expires_at = ?, message = ? WHERE job_id = ?',
    )
    .run(
      now - 100,
      now - 1,
      JSON.stringify({ job: doc, pid: 0 }),
      jobId,
    );

  await bridge.reconcile_once();
  const row = bridge.ledger.get(jobId);
  assert.equal(row?.state, 'dead');
  const receipt = receiptOf(client, jobId);
  assert.equal(receipt.state, 'error');
  assert.equal(receipt.reason, 'abandoned');
  assert.equal(bridge.spawn_count, 0);
});

test('cap_kill_books_real_cost', async () => {
  const { bridge, client } = makeBridge(makeTmp(), {
    env_extra: { STUB_MODE: 'cap', STUB_PEAK_COST: '1.5', STUB_COST: '1.7' },
  });
  const doc = job(undefined, 'proj', { max_cost_usd: 1.0 });
  await send(bridge, doc);
  await settle(bridge);
  const receipt = receiptOf(client, String(doc.job_id));
  assert.equal(receipt.state, 'error');
  assert.equal(receipt.reason, 'cap_killed');
  assert.equal(receipt.cost_usd, 1.7);
  const spend = bridge.ledger.spendToday();
  assert.equal(spend.spent_usd, 1.7);
  assert.equal(spend.reserved_usd, 0.0);
  assert.equal(bridge.action_count('cap_killed'), 1);
});

test('timeout_kill', async () => {
  const { bridge, client } = makeBridge(makeTmp(), {
    env_extra: { STUB_MODE: 'timeout' },
  });
  const doc = job(undefined, 'proj', { timeout_s: 1 });
  await send(bridge, doc);
  await settle(bridge);
  const receipt = receiptOf(client, String(doc.job_id));
  assert.equal(receipt.state, 'error');
  assert.equal(receipt.reason, 'timeout_killed');
  assert.equal(bridge.action_count('timeout_killed'), 1);
});

test('never_settling_stub_hits_deadline_not_a_hang', async () => {
  const { bridge, client } = makeBridge(makeTmp(), {
    env_extra: { STUB_MODE: 'never' },
  });
  const doc = job(undefined, 'proj', { timeout_s: 1 });
  const started = performance.now() / 1000;
  await send(bridge, doc);
  await settle(bridge, 10.0);
  const elapsed = performance.now() / 1000 - started;
  assert.ok(elapsed < 5.0);
  assert.equal(receiptOf(client, String(doc.job_id)).reason, 'timeout_killed');
});

test('daily_budget_refuses_second_job', async () => {
  const { bridge, client } = makeBridge(makeTmp(), {
    daily_budget_usd: 1.0,
    env_extra: { STUB_COST: '0.8' },
  });
  const first = job(undefined, 'proj', { max_cost_usd: 1.0 });
  await send(bridge, first);
  await settle(bridge);
  assert.equal(receiptOf(client, String(first.job_id)).state, 'ok');

  const second = job(undefined, 'proj', { max_cost_usd: 1.0 });
  await send(bridge, second);
  const receipt = receiptOf(client, String(second.job_id));
  assert.equal(receipt.state, 'error');
  assert.equal(receipt.reason, 'budget_refused');
  const row = bridge.ledger.get(String(second.job_id));
  assert.equal(row?.state, 'error');
  assert.equal(row?.reason, 'budget_refused');
  assert.equal(bridge.spawn_count, 1);
});

test('stale_lock_is_swept_and_fresh_is_kept', async () => {
  const { bridge, work } = makeBridge(makeTmp());
  const project = path.join(work, 'proj');
  fs.mkdirSync(project, { recursive: true });
  const lock = path.join(project, '.pi-run.lock');
  fs.mkdirSync(lock, { recursive: true });
  const old = Date.now() / 1000 - 5000;
  fs.utimesSync(lock, old, old);
  bridge._sweep_stale_lock(project, { job_id: 'j1', timeout_s: 900 });
  assert.equal(fs.existsSync(lock), false, 'an abandoned lock must be removed');
  fs.mkdirSync(lock);
  bridge._sweep_stale_lock(project, { job_id: 'j2', timeout_s: 900 });
  assert.equal(fs.existsSync(lock), true, 'a lock younger than the job limit must be left alone');
  assert.equal(bridge.actions.filter(([action]) => action === 'lock_swept').length, 1);
});

test('sweep_refuses_to_walk_from_pid1', async () => {
  const { bridge } = makeBridge(makeTmp());
  const victims = bridge.sweep(1);
  assert.deepEqual(victims, []);
  const refused = bridge.actions.filter(([action]) => action === 'sweep_refused');
  assert.ok(refused.length > 0);
  assert.equal(refused[refused.length - 1][2].reason, 'not_pid1');
});

test('sweep_reaps_a_live_descendant', async () => {
  const child = spawn(
    process.execPath,
    ['-e', 'setTimeout(() => {}, 60000)'],
    { detached: true, stdio: 'ignore' },
  );
  try {
    const { bridge } = makeBridge(makeTmp());
    bridge.sweep_filter = (pid) => pid === child.pid;
    const victims = bridge.sweep({ root_pid: process.pid });
    assert.ok(child.pid !== undefined && victims.includes(child.pid));
    assert.ok(await waitUntil(() => child.exitCode !== null || child.signalCode !== null));
    const reaped = bridge.actions.filter(([action]) => action === 'reaped');
    assert.ok(reaped.length > 0);
    assert.ok(Number(reaped[reaped.length - 1][2].count) >= 1);
  } finally {
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
  }
});
