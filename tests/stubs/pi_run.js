#!/usr/bin/env node
/**
 * Stub pi-run for the offline suite: writes a status file, sleeps, exits on SIGTERM.
 *
 * Modes (STUB_MODE):
 *   ok       write status, sleep STUB_SLEEP, write run record, exit 0
 *   cap      write a status whose cost is over the cap, sleep; finalise on SIGTERM
 *   timeout  write status, sleep; finalise on SIGTERM
 *   never    ignore SIGTERM, sleep forever (the bridge must escalate to SIGKILL)
 *   fork     detach a grandchild, record its pid, exit 0
 *   nested   run the work in a session of its own and wait for it, like pi-run does
 *   no_changes  write a normal clean run record and exit 8, like pi-run's gate chain
 *
 * A task file containing `sleep=<seconds>` overrides STUB_SLEEP for that job, so one job
 * can outlive a sibling that finishes and sweeps.
 */

import * as fs from 'node:fs';
import * as path from 'node:path';
import { spawn } from 'node:child_process';

const MODE = process.env.STUB_MODE || 'ok';
const ENV_SLEEP = Number(process.env.STUB_SLEEP || '0.05');
const COST = Number(process.env.STUB_COST || '0.0');
const PEAK = Number(process.env.STUB_PEAK_COST || '0.0');

let argv = process.argv.slice(2);
if (argv[0] === 'run') argv = argv.slice(1);

function jobSleep() {
  const taskFile = argv[1];
  if (!taskFile) return ENV_SLEEP;
  try {
    const match = fs.readFileSync(taskFile, 'utf8').match(/sleep=([0-9.]+)/);
    return match ? Number(match[1]) : ENV_SLEEP;
  } catch {
    return ENV_SLEEP;
  }
}

const SLEEP = jobSleep();
const PROJECT = path.resolve(argv[0] || '.');
const LOGDIR = path.join(PROJECT, 'logs');
fs.mkdirSync(LOGDIR, { recursive: true });

const stampDate = new Date();
const pad = (value) => String(value).padStart(2, '0');
const STAMP =
  `${stampDate.getUTCFullYear()}${pad(stampDate.getUTCMonth() + 1)}${pad(stampDate.getUTCDate())}-` +
  `${pad(stampDate.getUTCHours())}${pad(stampDate.getUTCMinutes())}${pad(stampDate.getUTCSeconds())}-` +
  `${process.pid}`;
const STATUS = path.join(LOGDIR, `pi-${STAMP}.status.json`);
const RUN = path.join(LOGDIR, `pi-${STAMP}.run.json`);
const STARTED = Date.now() / 1000;

function writeJson(file, doc) {
  const tmp = file + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(doc) + '\n', 'utf8');
  fs.renameSync(tmp, file);
}

function writeStatus(cost) {
  writeJson(STATUS, {
    phase: 'running',
    model: 'stub/model',
    session_id: 'stub',
    session_mode: 'persist',
    started: STARTED,
    updated: Date.now() / 1000,
    elapsed_s: Math.round((Date.now() / 1000 - STARTED) * 10) / 10,
    turns: 1,
    tools: { read: 1 },
    last_tool: 'read',
    last_tool_ok: true,
    usage: { input: 100, output: 20, totalTokens: 120 },
    last_text: '',
    aborted: false,
    stop_reason: null,
    exit: null,
    cost,
  });
}

function writeRun(cost, exitCode) {
  writeJson(RUN, {
    model: 'stub/model',
    cwd: PROJECT,
    vcs: 'none',
    session_id: 'stub',
    session_mode: 'persist',
    started: STARTED,
    ended: Date.now() / 1000,
    seconds: Math.round((Date.now() / 1000 - STARTED) * 1000) / 1000,
    exit: exitCode,
    turns: 1,
    aborted: false,
    stop_reason: 'stop',
    verdict: 0,
    tools: { read: 1 },
    edited_paths: [],
    usage: {
      input: 100,
      output: 20,
      cacheRead: 0,
      cacheWrite: 0,
      reasoning: 0,
      totalTokens: 120,
    },
    cost,
    changed_paths: [],
    change_evidence: 'none',
  });
}

function onTerm() {
  writeStatus(COST);
  writeRun(COST, 143);
  process.exit(143);
}

if (MODE === 'never') {
  process.on('SIGTERM', () => {
    /* deliberately ignored: only SIGKILL ends this run */
  });
} else {
  process.on('SIGTERM', onTerm);
}

writeStatus(MODE === 'cap' ? PEAK : 0.0);

if (MODE === 'fork') {
  const pidfile = process.env.STUB_PIDFILE || '';
  const child = spawn(
    process.execPath,
    ['-e', 'setTimeout(() => {}, 30000)'],
    { detached: true, stdio: 'ignore' },
  );
  child.unref();
  if (pidfile) {
    fs.writeFileSync(pidfile, String(child.pid), 'utf8');
  }
  writeRun(0.0, 0);
  process.exit(0);
}

if (MODE === 'nested') {
  // pi-run starts pi with start_new_session=True, so the worker and its tools live in a
  // process group the wrapper's pid says nothing about. The wrapper waits for it and
  // carries its exit code, as the real wrapper does with the real pi.
  const kid = spawn(process.execPath, [process.argv[1], ...process.argv.slice(2)], {
    detached: true,
    stdio: 'ignore',
    env: { ...process.env, STUB_MODE: 'ok', STUB_SLEEP: String(SLEEP) },
  });
  kid.on('exit', (code, signal) => process.exit(code ?? (signal ? 137 : 1)));
} else if (MODE === 'never') {
  setTimeout(() => process.exit(0), 30_000);
} else if (MODE === 'cap' || MODE === 'timeout') {
  setTimeout(() => process.exit(143), 30_000);
} else {
  setTimeout(() => {
    writeStatus(COST);
    writeRun(COST, 0);
    process.exit(MODE === 'no_changes' ? 8 : 0);
  }, SLEEP * 1000);
}
