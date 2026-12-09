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
  sleep,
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

test('terminal_receipt_waits_for_run_record_and_matches_it', async () => {
  // The engine sleeps for two seconds before writing its run record and exiting 0. No
  // terminal receipt may appear while it is still running, and the one that does appear
  // must be the run record's verdict, not a stopwatch or the wrapper's return code.
  const { bridge, client, work } = makeBridge(makeTmp(), {
    env_extra: { STUB_SLEEP: '2' },
  });
  const doc = job();
  const jobId = String(doc.job_id);
  const started = Date.now();
  await send(bridge, doc);
  assert.ok(await waitUntil(() => bridge.spawn_count === 1));

  await sleep(1.0);
  assert.deepEqual(
    receipts(client, jobId).filter((receipt) => receipt.state !== 'claimed'),
    [],
    'a terminal receipt was published before the engine exited',
  );

  await settle(bridge, 10.0);
  assert.ok(Date.now() - started >= 1900, 'the stub must have run for its full sleep');
  const terminal = receipts(client, jobId).filter((receipt) => receipt.state !== 'claimed');
  assert.equal(terminal.length, 1);
  assert.equal(terminal[0].state, 'ok');

  const logs = path.join(work, 'proj', 'logs');
  const runName = fs.readdirSync(logs).find((name) => name.endsWith('.run.json'));
  assert.ok(runName, 'the stub must have written a run record');
  const record = JSON.parse(fs.readFileSync(path.join(logs, runName), 'utf8'));
  assert.equal(terminal[0].exit, record.exit);
  assert.equal(terminal[0].stop_reason, record.stop_reason);
  assert.ok(Math.abs(Number(terminal[0].seconds) - Number(record.seconds)) <= 0.5);
});

test('gate_failure_is_error_even_when_record_exit_is_zero', async () => {
  // The wrapper's gate chain exits 8 after writing a clean run record with exit 0. The
  // wrapper's code decides the state; the record supplies the receipt's exit.
  const { bridge, client, work } = makeBridge(makeTmp(), {
    env_extra: { STUB_MODE: 'no_changes' },
  });
  const doc = job();
  const jobId = String(doc.job_id);
  await send(bridge, doc);
  await settle(bridge);

  const terminal = receipts(client, jobId).filter((receipt) => receipt.state !== 'claimed');
  assert.equal(terminal.length, 1);
  assert.equal(terminal[0].state, 'error');
  assert.equal(terminal[0].reason, 'no_changes');

  const logs = path.join(work, 'proj', 'logs');
  const runName = fs.readdirSync(logs).find((name) => name.endsWith('.run.json'));
  assert.ok(runName, 'the stub must have written a run record');
  const record = JSON.parse(fs.readFileSync(path.join(logs, runName), 'utf8'));
  assert.equal(record.exit, 0);
  assert.equal(terminal[0].exit, record.exit);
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

function cmdline(pid: number): string {
  try {
    return fs.readFileSync(`/proc/${pid}/cmdline`, 'utf8');
  } catch {
    return '';
  }
}

/** The process group of a pid, straight from /proc/<pid>/stat. */
function pgid(pid: number): number {
  const stat = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
  const fields = stat.slice(stat.lastIndexOf(')') + 2).split(' ');
  return Number(fields[2]);
}

/** Every process under a live job's wrapper: the wrapper, its worker, and their tools. */
function stubTree(bridge: Bridge, jobId: string): Set<number> {
  const pid = bridge.live.get(jobId);
  const tree = new Set<number>();
  if (pid === undefined) return tree;
  tree.add(pid);
  for (const kid of bridge.descendants(pid)) tree.add(kid);
  return tree;
}

test('sweep_spares_a_live_job_whose_worker_runs_in_its_own_session', async () => {
  // pi-run starts pi with start_new_session, so the job's work is in a second group. The
  // sweep shielded the wrapper pid and the wrapper's group, and pi's group was neither,
  // so a sweep triggered by a finishing sibling SIGKILLed a live job: exit 137, pi_exit.
  const { bridge, client } = makeBridge(makeTmp(), {
    env_extra: { STUB_MODE: 'nested', STUB_SLEEP: '1.0' },
  });
  const doc = job(undefined, 'proj', { timeout_s: 30 });
  const id = String(doc.job_id);
  await send(bridge, doc);
  assert.ok(await waitUntil(() => stubTree(bridge, id).size > 1));

  const tree = stubTree(bridge, id);
  const wrapper = bridge.live.get(id);
  const workers = [...tree].filter((pid) => pid !== wrapper);
  assert.ok(workers.length > 0, 'the stub must start its worker in a session of its own');
  assert.notEqual(
    pgid(workers[0]),
    pgid(wrapper as number),
    "the fixture must put the worker in a group the wrapper's pid does not name",
  );

  bridge.sweep_filter = (pid) => tree.has(pid);
  assert.deepEqual(bridge.sweep({ root_pid: process.pid }), []);
  for (const pid of workers) assert.ok(bridge.pid_alive(pid), 'the sweep killed a live job');

  await settle(bridge);
  const receipt = receiptOf(client, id);
  assert.equal(receipt.state, 'ok', JSON.stringify(receipt));
  assert.equal(receipt.reason ?? null, null);
});

test('two_jobs_published_back_to_back_both_finish_ok', async () => {
  // The first job to finish sweeps; the second is a live job and must survive it. Two jobs
  // at once is a supported shape, and the sweep is what made it look unsupported.
  const { bridge, client } = makeBridge(makeTmp(), { env_extra: { STUB_MODE: 'nested' } });
  // In production the bridge is pid 1 and its walk reaches the whole container; here the
  // same walk is rooted at the test process, narrowed to the stubs so nothing else under
  // the runner is a candidate.
  bridge.sweep_root = process.pid;
  bridge.sweep_filter = (pid) => cmdline(pid).includes('stubs/pi_run.js');
  const slow = job(undefined, 'proj', { task: 'take your time sleep=1.2' });
  const fast = job(undefined, 'proj', { task: 'be quick sleep=0.1' });
  await send(bridge, slow);
  assert.ok(await waitUntil(() => bridge.spawn_count === 1));
  await send(bridge, fast);
  await settle(bridge, 15.0);

  assert.equal(bridge.spawn_count, 2);
  assert.ok(bridge.action_count('reaped') >= 1, 'the fast job must have swept');
  for (const doc of [slow, fast]) {
    const receipt = receiptOf(client, String(doc.job_id));
    assert.equal(receipt.state, 'ok', JSON.stringify(receipt));
  }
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
