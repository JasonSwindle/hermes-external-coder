#!/usr/bin/env node
/**
 * pi-runner bridge: intake from ``pi/jobs``, run ``pi-run``, publish receipts.
 *
 * One job is one ``pi-run`` child in its own process group. The bridge is the only
 * decision-maker for time and money: it exports ``PI_TIMEOUT=0`` (pi-run's own timer is
 * deliberately disabled), signals the whole group when the deadline or cost cap is
 * reached, and lets the wrapper clean up.
 *
 * A job published while this process is down is lost. The caller republishes the same id
 * for a minute, and the ledger's dedupe on that id makes a repeat harmless.
 */

import * as fs from 'node:fs';
import * as path from 'node:path';
import * as crypto from 'node:crypto';
import { spawn as childSpawn, type ChildProcess } from 'node:child_process';
import { constants as osConstants } from 'node:os';
import { fileURLToPath } from 'node:url';

import {
  configFromEnv,
  localTs,
  log,
  parseArgv,
  setupLogging,
  UsageError,
  type Config,
  type Logger,
  type LogSink,
  type OptionSpec,
} from './config.ts';
import { jsonDumps } from './json.ts';
import { Ledger, TERMINAL, type JobRow } from './ledger.ts';
import type { Client, Message } from './mqtt.ts';
import { connect } from './mqtt.ts';

export const JOB_TOPIC = 'pi/jobs';
export const RESULT_PREFIX = 'pi/results/';
export const HEARTBEAT_TOPIC = 'pi/worker/status';
export const INVALID_TOPIC = RESULT_PREFIX + 'invalid';

export const PROJECT_RE = /^[a-z0-9][a-z0-9._-]{0,63}(?:\/[a-z0-9][a-z0-9._-]{0,63}){0,2}$/;
export const MAX_TIMEOUT_S = 1800;

export const INTAKE_REASONS = [
  'bad_json', 'bad_version', 'bad_job_id', 'bad_project', 'bad_task',
  'bad_timeout', 'bad_cost', 'bad_tools', 'unauthorized',
  'budget_refused', 'attempts_exhausted',
] as const;
export const RUN_REASONS = [
  'timeout_killed', 'cap_killed', 'pi_exit', 'empty_answer', 'no_changes',
  'spawn_failed', 'abandoned', 'bridge_error',
] as const;

const SIGNALS = osConstants.signals as Record<string, number>;

type JsonObject = Record<string, unknown>;

// ---------------------------------------------------------------------------
// Small process/path/json helpers


function asObject(value: unknown): JsonObject | null {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as JsonObject)
    : null;
}

function numberValue(value: unknown, fallback = 0): number {
  return typeof value === 'number' && !Number.isNaN(value) ? value : fallback;
}

function integerValue(value: unknown): number | null {
  return typeof value === 'number' && Number.isInteger(value) ? value : null;
}

function realpathMaybe(value: string): string {
  const absolute = path.resolve(value);
  try {
    return fs.realpathSync(absolute);
  } catch {
    const parent = path.dirname(absolute);
    if (parent === absolute) return absolute;
    return path.join(realpathMaybe(parent), path.basename(absolute));
  }
}

/** Python's ``os.path.commonpath`` containment, with symlinks resolved. */
function inside(root: string, candidate: string): boolean {
  try {
    const realRoot = realpathMaybe(root);
    const realCandidate = realpathMaybe(candidate);
    return realCandidate === realRoot || realCandidate.startsWith(realRoot + path.sep);
  } catch {
    return false;
  }
}

function canonicalUuid4(value: unknown): string | null {
  if (typeof value !== 'string' || value.length === 0) return null;
  let text = value.trim();
  text = text.replace(/^urn:uuid:/i, '');
  if (text.startsWith('{') && text.endsWith('}')) text = text.slice(1, -1);
  text = text.replace(/-/g, '').toLowerCase();
  if (!/^[0-9a-f]{32}$/.test(text)) return null;
  if (text[12] !== '4') return null;
  return (
    `${text.slice(0, 8)}-${text.slice(8, 12)}-${text.slice(12, 16)}-` +
    `${text.slice(16, 20)}-${text.slice(20)}`
  );
}

function isUuid4(value: unknown): boolean {
  return canonicalUuid4(value) !== null;
}

export function readJson(file: string): JsonObject | null {
  try {
    const parsed: unknown = JSON.parse(fs.readFileSync(file, 'utf8'));
    return asObject(parsed);
  } catch {
    return null;
  }
}

/** Async form for the job path: a status poll must not wait on the event loop. */
export async function readJsonAsync(file: string): Promise<JsonObject | null> {
  try {
    const parsed: unknown = JSON.parse(await fs.promises.readFile(file, 'utf8'));
    return asObject(parsed);
  } catch {
    return null;
  }
}

interface ProcStat {
  state: string;
  ppid: number;
  pgid: number;
}

function statFields(pid: number): string[] | null {
  try {
    const data = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
    const rparen = data.lastIndexOf(')');
    if (rparen < 0 || data.length <= rparen + 2) return null;
    return data.slice(rparen + 2).trim().split(/\s+/);
  } catch {
    return null;
  }
}

function procStat(pid: number): ProcStat | null {
  const fields = statFields(pid);
  if (fields === null || fields.length < 3) return null;
  const ppid = Number.parseInt(fields[1], 10);
  const pgid = Number.parseInt(fields[2], 10);
  if (!Number.isFinite(ppid) || !Number.isFinite(pgid)) return null;
  return { state: fields[0], ppid, pgid };
}

/** A zombie is not alive: it has already exited and cannot hold a lease. */
export function pidAlive(pid: number): boolean {
  const stat = procStat(pid);
  if (stat === null) return false;
  return !stat.state.startsWith('Z');
}

function processChildren(): Map<number, number[]> {
  const children = new Map<number, number[]>();
  let names: string[] = [];
  try {
    names = fs.readdirSync('/proc');
  } catch {
    return children;
  }
  for (const name of names) {
    if (!/^\d+$/.test(name)) continue;
    const pid = Number(name);
    const stat = procStat(pid);
    if (stat === null) continue;
    const siblings = children.get(stat.ppid);
    if (siblings === undefined) children.set(stat.ppid, [pid]);
    else siblings.push(pid);
  }
  return children;
}

export function descendants(root: number): number[] {
  const children = processChildren();
  const seen = new Set<number>();
  const found: number[] = [];
  let frontier = [root];
  while (frontier.length > 0) {
    const next: number[] = [];
    for (const parent of frontier) {
      for (const kid of children.get(parent) ?? []) {
        if (kid === root || seen.has(kid)) continue;
        seen.add(kid);
        found.push(kid);
        next.push(kid);
      }
    }
    frontier = next;
  }
  return found;
}

export function ancestors(pid: number): number[] {
  const chain: number[] = [];
  let current = pid;
  for (let i = 0; i < 64; i += 1) {
    const stat = procStat(current);
    if (stat === null) break;
    if (stat.ppid <= 1 || chain.includes(stat.ppid)) break;
    chain.push(stat.ppid);
    current = stat.ppid;
  }
  return chain;
}

function pgidOf(pid: number): number {
  return procStat(pid)?.pgid ?? pid;
}

export type SignalFn = (pgid: number, sig: NodeJS.Signals) => void;

export function defaultSignal(pgid: number, sig: NodeJS.Signals): void {
  try {
    process.kill(-pgid, sig);
  } catch {
    /* the group is already gone */
  }
}

function signalNumber(signal: NodeJS.Signals | null): number {
  if (signal === null) return 0;
  return SIGNALS[signal] ?? 0;
}

function hasExited(child: ChildProcess): boolean {
  return child.exitCode !== null || child.signalCode !== null;
}

function waitForExit(child: ChildProcess, timeoutMs: number): Promise<boolean> {
  if (hasExited(child)) return Promise.resolve(true);
  return new Promise<boolean>((resolve) => {
    let settled = false;
    const finish = (value: boolean): void => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      child.removeListener('exit', onExit);
      child.removeListener('close', onExit);
      resolve(value);
    };
    const onExit = (): void => finish(true);
    const timer = setTimeout(() => finish(false), Math.max(0, timeoutMs));
    child.once('exit', onExit);
    child.once('close', onExit);
  });
}

async function awaitExit(child: ChildProcess): Promise<void> {
  if (hasExited(child)) return;
  await new Promise<void>((resolve) => {
    let settled = false;
    const finish = (): void => {
      if (settled) return;
      settled = true;
      child.removeListener('exit', onExit);
      child.removeListener('close', onExit);
      resolve();
    };
    const onExit = (): void => finish();
    child.once('exit', onExit);
    child.once('close', onExit);
  });
}

// ---------------------------------------------------------------------------
// Job validation


export function validateJob(
  raw: string | Uint8Array,
  cfg: Config,
): [JsonObject | null, string | null, string] {
  let text: string;
  try {
    if (typeof raw === 'string') {
      text = raw;
    } else {
      text = new TextDecoder('utf-8', { fatal: true }).decode(raw);
    }
  } catch {
    return [null, 'bad_json', ''];
  }

  let data: unknown;
  try {
    data = JSON.parse(text);
  } catch {
    return [null, 'bad_json', ''];
  }
  const doc = asObject(data);
  if (doc === null) return [null, 'bad_json', ''];

  const jobId = typeof doc.job_id === 'string' ? doc.job_id : '';
  if (doc.v !== 1) return [null, 'bad_version', jobId];
  const canonical = canonicalUuid4(doc.job_id);
  if (canonical === null) return [null, 'bad_job_id', jobId];

  const project = doc.project;
  if (typeof project !== 'string' || !PROJECT_RE.test(project)) {
    return [null, 'bad_project', jobId];
  }
  const projectDir = path.resolve(cfg.work_root, project);
  let isDirectory = false;
  try {
    isDirectory = fs.statSync(projectDir).isDirectory();
  } catch {
    isDirectory = false;
  }
  if (!isDirectory || !inside(cfg.work_root, projectDir)) {
    return [null, 'bad_project', jobId];
  }

  const task = doc.task;
  if (typeof task !== 'string' || task.trim().length === 0) {
    return [null, 'bad_task', jobId];
  }
  let taskPath = '';
  if (task.startsWith('@')) {
    const rel = task.slice(1);
    if (rel.trim().length === 0) return [null, 'bad_task', jobId];
    // An @path is relative to the project, not the work root: the task file lives with
    // the code it describes.
    taskPath = realpathMaybe(path.resolve(projectDir, rel));
    if (!inside(projectDir, taskPath)) return [null, 'bad_task', jobId];
  }

  const timeout = doc.timeout_s;
  if (typeof timeout !== 'number' || !Number.isInteger(timeout)
      || timeout < 1 || timeout > MAX_TIMEOUT_S) {
    return [null, 'bad_timeout', jobId];
  }

  const cost = doc.max_cost_usd;
  if (typeof cost !== 'number' || !Number.isFinite(cost) || cost < 0
      || cost > cfg.max_job_cost_usd) {
    return [null, 'bad_cost', jobId];
  }

  let toolsRaw: unknown = doc.tools;
  if (toolsRaw === undefined || toolsRaw === null) toolsRaw = '';
  if (typeof toolsRaw !== 'string') return [null, 'bad_tools', jobId];
  const tools = toolsRaw.split(',').map((tool) => tool.trim()).filter((tool) => tool.length > 0);
  if (tools.some((tool) => !cfg.allowed_tools.includes(tool))) {
    return [null, 'bad_tools', jobId];
  }

  if (cfg.require_token) {
    const supplied = doc.token;
    if (typeof supplied !== 'string' || !safeEqual(supplied, cfg.token)) {
      return [null, 'unauthorized', jobId];
    }
  }

  const job: JsonObject = {
    v: 1,
    job_id: canonical,
    project,
    task,
    tools: tools.length > 0 ? tools.join(',') : cfg.allowed_tools.join(','),
    timeout_s: Math.trunc(timeout),
    max_cost_usd: cost,
    task_path: taskPath,
  };
  return [job, null, canonical];
}

function safeEqual(left: string, right: string): boolean {
  const a = Buffer.from(left, 'utf8');
  const b = Buffer.from(right, 'utf8');
  if (a.length !== b.length) return false;
  try {
    return crypto.timingSafeEqual(a, b);
  } catch {
    return false;
  }
}

// ---------------------------------------------------------------------------
// Receipts


export function makeReceipt(
  jobId: string,
  state: string,
  overrides: JsonObject = {},
): JsonObject {
  return {
    v: 1,
    job_id: jobId,
    state,
    reason: null,
    exit: 0,
    verdict: 0,
    seconds: 0.0,
    turns: 0,
    model: '',
    cost_usd: 0.0,
    tokens_in: 0,
    tokens_out: 0,
    attempt: 0,
    out: '',
    message: '',
    ...overrides,
  };
}

export function encodeReceipt(receipt: JsonObject): Buffer {
  return Buffer.from(jsonDumps(receipt), 'utf8');
}

export function refusalMessage(reason: string): string {
  const messages: Record<string, string> = {
    bad_json: 'payload is not a JSON object',
    bad_version: 'unsupported job version',
    bad_job_id: 'job_id is not a uuid4',
    bad_project: 'project is not a directory under the work root',
    bad_task: 'task is empty or escapes the work root',
    bad_timeout: 'timeout_s must be an integer in 1..1800',
    bad_cost: 'max_cost_usd missing, non-numeric, negative, or over the job cap',
    bad_tools: 'a requested tool is not allowed',
    unauthorized: 'token missing or wrong',
    budget_refused: 'daily budget cannot cover this job cap',
    attempts_exhausted: 'job id has used all attempts',
    timeout_killed: 'deadline passed; process group signalled',
    cap_killed: 'cost cap reached; process group signalled',
    pi_exit: 'pi-run returned nonzero',
    spawn_failed: 'pi-run could not be started',
    empty_answer: 'pi-run produced no assistant text',
    no_changes: 'pi-run succeeded but changed nothing',
    abandoned: 'lease expired and the run did not report',
    bridge_error: 'the bridge failed after claiming',
  };
  return messages[reason] ?? reason;
}

export function reasonMessage(reason: string | null, exitCode: number): string {
  if (reason === null) return 'completed';
  return `${refusalMessage(reason)} (exit ${exitCode})`;
}

// ---------------------------------------------------------------------------
// The bridge


export interface BridgeOptions {
  ledger?: Ledger;
  clock?: () => number;
  monotonic?: () => number;
  spawn?: (job: JsonObject, project: string, taskFile: string) => Promise<ChildProcess>;
  signal_fn?: SignalFn;
  signalFn?: SignalFn;
  pid_alive_fn?: (pid: number) => boolean;
  pidAlive?: (pid: number) => boolean;
  descendants_fn?: (pid: number) => number[];
  descendants?: (pid: number) => number[];
  sweep_filter?: ((pid: number) => boolean) | null;
  sweepFilter?: ((pid: number) => boolean) | null;
  sweep_root?: number;
  sweepRoot?: number;
  logger?: Logger;
}

export type Action = [string, string | null, JsonObject];

export interface SweepOptions {
  root_pid?: number;
  rootPid?: number;
  protected?: Set<number> | number[];
}

export class Bridge {
  cfg: Config;
  client: Client;
  ledger: Ledger;
  clock: () => number;
  monotonic: () => number;
  spawn: (job: JsonObject, project: string, taskFile: string) => Promise<ChildProcess>;
  signal_fn: SignalFn;
  pid_alive: (pid: number) => boolean;
  descendants: (pid: number) => number[];
  sweep_filter: ((pid: number) => boolean) | null;
  sweep_root: number;
  log: Logger;
  tasks = new Map<string, Promise<void>>();
  live = new Map<string, number>();
  actions: Action[] = [];
  spawn_count = 0;
  refused = false;
  #stderrHandles = new Map<string, number>();
  #stop = false;
  #stopPromise: Promise<void>;
  #stopResolve!: () => void;
  #loops: Promise<void>[] = [];

  constructor(client: Client, cfg?: Config | null, options: BridgeOptions = {}) {
    this.cfg = cfg ?? configFromEnv();
    this.client = client;
    this.clock = options.clock ?? (() => Date.now() / 1000);
    this.ledger = options.ledger ?? new Ledger(
      path.join(this.cfg.state_dir, 'ledger.db'),
      { clock: this.clock },
    );
    this.ledger.open();
    this.monotonic = options.monotonic ?? (() => performance.now() / 1000);
    this.spawn = options.spawn ?? this._spawn_default.bind(this);
    this.signal_fn = options.signal_fn ?? options.signalFn ?? defaultSignal;
    this.pid_alive = options.pid_alive_fn ?? options.pidAlive ?? pidAlive;
    this.descendants = options.descendants_fn ?? options.descendants ?? descendants;
    this.sweep_filter = options.sweep_filter ?? options.sweepFilter ?? null;
    this.sweep_root = options.sweep_root ?? options.sweepRoot ?? 1;
    this.log = options.logger ?? log;
    this.#stopPromise = new Promise<void>((resolve) => {
      this.#stopResolve = resolve;
    });
  }

  // -- logging -----------------------------------------------------------

  log_action(action: string, jobId: string | null = null, fields: JsonObject = {}): void {
    this.actions.push([action, jobId, { ...fields }]);
    if (this.log.style === 'json') {
      const payload: JsonObject = {
        level: 'info',
        ts: localTs(),
        event: action,
        job: jobId,
        ...fields,
      };
      if (this.log.enabled('INFO')) this.log.sink(JSON.stringify(payload));
      return;
    }
    const detail = Object.entries(fields)
      .map(([key, value]) => `${key}=${pythonValue(value)}`)
      .join(' ');
    this.log.info(`${action} job=${jobId || '-'}${detail ? ` ${detail}` : ''}`);
  }

  action_count(action: string): number {
    return this.actions.filter(([name]) => name === action).length;
  }

  // -- receipts ----------------------------------------------------------

  async publish_receipt(receipt: JsonObject): Promise<void> {
    const topic = RESULT_PREFIX + String(receipt.job_id || 'invalid');
    await this.client.publish(topic, encodeReceipt(receipt), { qos: 1, retain: true });
  }

  async _receipt_and_log(receipt: JsonObject): Promise<void> {
    await this.publish_receipt(receipt);
    this.log_action(
      `receipt:${String(receipt.state)}`,
      typeof receipt.job_id === 'string' && receipt.job_id ? receipt.job_id : null,
      { reason: receipt.reason },
    );
  }

  // -- intake ------------------------------------------------------------

  async handle_message(
    topic: string,
    payload: string | Uint8Array,
    retained = false,
    ack?: () => void,
  ): Promise<void> {
    let acknowledged = false;
    /*
     * A QoS 1 PUBACK must not escape before the job row can survive a power cut.
     *
     * It must escape before the first outbound publish, though: mqtt.js gates its packet
     * pump on this callback, so holding it while waiting for the receipt's PUBACK
     * deadlocks the connection. Acknowledge as soon as the row is durable, then replay
     * or admit — both of which publish.
     */
    const acknowledge = async (): Promise<void> => {
      if (ack === undefined || acknowledged) return;
      acknowledged = true;
      try {
        await this.ledger.syncAsync();
      } finally {
        ack();
      }
    };
    try {
      const [job, reason, jobId] = validateJob(payload, this.cfg);
      if (retained) {
        // A retained job would replay forever after every reconnect. The contract
        // publishes jobs without retain; treat one as stale noise.
        this.log_action('refused:retained_job', jobId || null);
        return;
      }
      if (reason !== null) {
        await acknowledge();
        await this.reject(jobId, reason);
        return;
      }
      if (job === null) return;
      const canonicalId = String(job.job_id);
      const workdir = path.resolve(this.cfg.work_root, String(job.project));
      const inserted = this.ledger.insert_queued(canonicalId, job, workdir);
      const row = this.ledger.get(canonicalId);
      if (row === null) return;
      await acknowledge();
      if (!inserted) {
        await this.replay(row);
        return;
      }
      const task = this.tasks.get(canonicalId);
      if (task !== undefined) return;
      await this.admit(job, row);
    } finally {
      await acknowledge();
    }
  }

  async reject(jobId: string, reason: string): Promise<void> {
    this.log_action(`refused:${reason}`, jobId || null);
    const receipt = makeReceipt(jobId, 'error', {
      reason,
      message: refusalMessage(reason),
    });
    if (jobId) {
      let row = this.ledger.get(jobId);
      if (row === null) {
        this.ledger.insert_queued(jobId, { v: 1, job_id: jobId, rejected: reason }, '');
        row = this.ledger.get(jobId);
      }
      if (row !== null && !(TERMINAL as readonly string[]).includes(String(row.state))) {
        this.ledger.finish(jobId, 'error', {
          reason,
          receipt: encodeReceipt(receipt).toString('utf8'),
          message: refusalMessage(reason),
        });
      } else if (row !== null && row.state === 'dead' && row.receipt) {
        // A dead row keeps its own receipt; a new refusal does not overwrite it.
        await this.publish_receipt(receipt);
        return;
      }
    }
    await this._receipt_and_log(receipt);
  }

  async replay(row: JobRow): Promise<void> {
    const jobId = row.job_id;
    const state = String(row.state);
    if (state === 'running') {
      const receipt = makeReceipt(jobId, 'claimed', {
        attempt: Math.trunc(Number(row.attempts) || 0),
        message: 'already running',
      });
      await this.publish_receipt(receipt);
      this.log_action('claimed', jobId, { duplicate: 'running' });
      return;
    }
    if ((TERMINAL as readonly string[]).includes(state)) {
      const stored = this.ledger.receipt_of(jobId);
      if (stored !== null) {
        await this.client.publish(
          RESULT_PREFIX + jobId,
          Buffer.from(stored).toString('utf8').trim(),
          { qos: 1, retain: true },
        );
      }
      this.log_action(`receipt:${state}`, jobId, { replayed: 'true' });
      return;
    }
    // queued: a crash between insert and claim, or a rebuild after reconcile.
    if (Math.trunc(Number(row.attempts) || 0) >= this.cfg.max_attempts) {
      const attempt = Math.trunc(Number(row.attempts) || 0);
      const receipt = makeReceipt(jobId, 'error', {
        reason: 'attempts_exhausted',
        attempt,
        message: refusalMessage('attempts_exhausted'),
      });
      this.ledger.finish(jobId, 'dead', {
        reason: 'attempts_exhausted',
        receipt: encodeReceipt(receipt).toString('utf8'),
        message: refusalMessage('attempts_exhausted'),
        cost_usd: Number(row.cost_usd) || 0,
        tokens_in: Math.trunc(Number(row.tokens_in) || 0),
        tokens_out: Math.trunc(Number(row.tokens_out) || 0),
      });
      this.log_action('refused:attempts_exhausted', jobId);
      await this._receipt_and_log(receipt);
      return;
    }
    const job = Ledger.jobOf(row);
    if (job !== null) await this.admit(job, row);
  }

  async admit(job: JsonObject, row: JobRow): Promise<void> {
    const jobId = String(job.job_id);
    const cap = Number(job.max_cost_usd);
    const [admitted, remaining] = this.ledger.reserve(
      cap,
      this.cfg.daily_budget_usd,
      this.clock(),
    );
    if (!admitted) {
      const message = `cap ${cap.toFixed(2)} exceeds remaining ${remaining.toFixed(2)}`;
      const receipt = makeReceipt(jobId, 'error', {
        reason: 'budget_refused',
        attempt: Math.trunc(Number(row.attempts) || 0),
        message,
      });
      this.ledger.finish(jobId, 'error', {
        reason: 'budget_refused',
        receipt: encodeReceipt(receipt).toString('utf8'),
        message,
      });
      this.log_action('refused:budget_refused', jobId, { cap, remaining });
      await this._receipt_and_log(receipt);
      return;
    }

    const lease = this.clock() + Number(job.timeout_s) + this.cfg.kill_margin_s + 60.0;
    const claimed = this.ledger.claim(jobId, lease, this.clock());
    if (claimed === null) {
      this.ledger.release(cap, this.clock());
      return;
    }
    const attempt = Math.trunc(Number(claimed.attempts) || 0);
    const receipt = makeReceipt(jobId, 'claimed', { attempt, message: 'claimed' });
    await this.publish_receipt(receipt);
    this.log_action('claimed', jobId, { attempt });
    const task = this.execute(job, cap)
      .catch(() => undefined)
      .finally(() => {
        this.tasks.delete(jobId);
      });
    this.tasks.set(jobId, task);
  }

  // -- execution ---------------------------------------------------------

  _task_file(job: JsonObject): string {
    if (job.task_path) return String(job.task_path);
    const directory = path.join(this.cfg.state_dir, 'tasks');
    fs.mkdirSync(directory, { recursive: true });
    const file = path.join(directory, `${String(job.job_id)}.md`);
    const tmp = `${file}.tmp`;
    const task = String(job.task);
    fs.writeFileSync(tmp, task.endsWith('\n') ? task : task + '\n', 'utf8');
    fs.renameSync(tmp, file);
    return file;
  }

  /** Async task-file write used by execute(); taskFile() keeps the sync surface. */
  async _task_file_async(job: JsonObject): Promise<string> {
    if (job.task_path) return String(job.task_path);
    const directory = path.join(this.cfg.state_dir, 'tasks');
    await fs.promises.mkdir(directory, { recursive: true });
    const file = path.join(directory, `${String(job.job_id)}.md`);
    const tmp = `${file}.tmp`;
    const task = String(job.task);
    await fs.promises.writeFile(tmp, task.endsWith('\n') ? task : task + '\n', 'utf8');
    await fs.promises.rename(tmp, file);
    return file;
  }

  _sweep_stale_lock(project: string, job: JsonObject): void {
    /**
     * Remove a lock left behind by a run that never cleaned up.
     *
     * pi-run takes a per-project lock directory and removes it in a finally, which a
     * SIGKILL skips. The lock records no owner, so age against the job's own limit is
     * the only evidence: a live child is necessarily younger than its deadline plus the
     * kill margin.
     */
    const lock = path.join(project, '.pi-run.lock');
    let mtime: number;
    try {
      mtime = fs.statSync(lock).mtimeMs / 1000;
    } catch {
      return;
    }
    const age = this.clock() - mtime;
    const limit = Math.max(this.cfg.stale_lock_s, (Number(job.timeout_s) || 0) + 120.0);
    if (age < limit) return;
    try {
      fs.rmdirSync(lock);
    } catch {
      return;
    }
    this.log_action('lock_swept', String(job.job_id ?? ''), {
      age: Math.round(age * 10) / 10,
    });
  }

  async _spawn_default(
    job: JsonObject,
    project: string,
    taskFile: string,
  ): Promise<ChildProcess> {
    const environment: NodeJS.ProcessEnv = { ...process.env, ...this.cfg.env_extra };
    environment.PI_TIMEOUT = '0'; // pi-run: <= 0 means no deadline; the bridge owns time
    environment.PI_TOOLS = String(job.tools ?? '');
    if (this.cfg.pi_bin) environment.PI_BIN = this.cfg.pi_bin;
    if (this.cfg.pi_model) environment.PI_MODEL = this.cfg.pi_model;
    delete environment.PI_REQUIRE_EDITS;

    const jobId = String(job.job_id ?? 'x');
    const errPath = path.join(this.cfg.state_dir, `pi-run-stderr-${jobId}.log`);
    let errFd: number | undefined;
    try {
      errFd = fs.openSync(errPath, 'w');
    } catch {
      errFd = undefined;
    }

    let child: ChildProcess;
    try {
      child = childSpawn(this.cfg.pi_run, ['run', project, taskFile], {
        cwd: project,
        env: environment,
        stdio: ['ignore', 'ignore', errFd ?? 'ignore'],
        detached: true,
      });
      await new Promise<void>((resolve, reject) => {
        child.once('spawn', () => resolve());
        child.once('error', (error: Error) => reject(error));
      });
    } catch (error) {
      if (errFd !== undefined) {
        try {
          fs.closeSync(errFd);
        } catch {
          /* ignore */
        }
      }
      throw error;
    }
    if (errFd !== undefined) this.#stderrHandles.set(jobId, errFd);
    return child;
  }

  _status_files(project: string): Set<string> {
    try {
      return new Set(
        fs.readdirSync(path.join(project, 'logs'))
          .filter((name) => name.startsWith('pi-') && name.endsWith('.status.json')),
      );
    } catch {
      return new Set();
    }
  }

  async _status_files_async(project: string): Promise<Set<string>> {
    try {
      return new Set(
        (await fs.promises.readdir(path.join(project, 'logs')))
          .filter((name) => name.startsWith('pi-') && name.endsWith('.status.json')),
      );
    } catch {
      return new Set();
    }
  }

  _find_status(project: string, before: Set<string>): string | null {
    const folder = path.join(project, 'logs');
    let latest: string | null = null;
    let latestMtime = -1.0;
    let names: string[] = [];
    try {
      names = fs.readdirSync(folder);
    } catch {
      return null;
    }
    for (const name of names) {
      if (before.has(name) || !name.startsWith('pi-') || !name.endsWith('.status.json')) {
        continue;
      }
      const file = path.join(folder, name);
      let mtime: number;
      try {
        mtime = fs.statSync(file).mtimeMs / 1000;
      } catch {
        continue;
      }
      if (mtime > latestMtime) {
        latest = file;
        latestMtime = mtime;
      }
    }
    return latest;
  }

  async _find_status_async(project: string, before: Set<string>): Promise<string | null> {
    const folder = path.join(project, 'logs');
    let names: string[];
    try {
      names = await fs.promises.readdir(folder);
    } catch {
      return null;
    }
    const found = await Promise.all(
      names
        .filter((name) => !before.has(name) && name.startsWith('pi-') && name.endsWith('.status.json'))
        .map(async (name) => {
          const file = path.join(folder, name);
          try {
            const stat = await fs.promises.stat(file);
            return { file, mtime: stat.mtimeMs / 1000 };
          } catch {
            return null;
          }
        }),
    );
    let latest: string | null = null;
    let latestMtime = -1.0;
    for (const entry of found) {
      if (entry !== null && entry.mtime > latestMtime) {
        latest = entry.file;
        latestMtime = entry.mtime;
      }
    }
    return latest;
  }

  static _status_cost(doc: JsonObject): number {
    const usage = asObject(doc.usage);
    for (const source of [doc, usage]) {
      if (source === null) continue;
      for (const key of ['cost_usd', 'cost']) {
        const value = source[key];
        if (typeof value === 'number' && !Number.isNaN(value)) {
          return Math.max(0.0, value);
        }
      }
    }
    return 0.0;
  }

  static _usage_tokens(doc: JsonObject): [number, number] {
    const usage = asObject(doc.usage) ?? {};
    const number = (key: string): number => {
      const value = usage[key];
      return typeof value === 'number' && Number.isFinite(value) ? Math.trunc(value) : 0;
    };
    return [number('input'), number('output')];
  }

  async _terminate(
    proc: ChildProcess,
    pgid: number,
    kind: string,
    jobId: string,
  ): Promise<void> {
    this.log_action(kind, jobId);
    let victims: number[] = [];
    try {
      victims = this.descendants(proc.pid ?? pgid);
    } catch {
      victims = [];
    }
    this.signal_fn(pgid, 'SIGTERM');
    for (const pid of victims) {
      try {
        process.kill(pid, 'SIGTERM');
      } catch {
        /* already gone */
      }
    }
    const exited = await waitForExit(proc, this.cfg.kill_margin_s * 1000);
    if (exited) return;
    this.signal_fn(pgid, 'SIGKILL');
    for (const pid of victims) {
      try {
        process.kill(pid, 'SIGKILL');
      } catch {
        /* already gone */
      }
    }
  }

  async _watch(
    proc: ChildProcess,
    pgid: number,
    project: string,
    before: Set<string>,
    job: JsonObject,
    cap: number,
    started: number,
  ): Promise<string | null> {
    const jobId = String(job.job_id);
    const deadline = started + Number(job.timeout_s);
    let statusPath: string | null = null;
    let cost = 0.0;
    while (!hasExited(proc)) {
      if (this.monotonic() >= deadline) {
        await this._terminate(proc, pgid, 'timeout_killed', jobId);
        return 'timeout_killed';
      }
      if (statusPath === null) statusPath = await this._find_status_async(project, before);
      if (statusPath !== null) {
        const doc = await readJsonAsync(statusPath);
        if (doc !== null) {
          cost = Bridge._status_cost(doc);
          const [tokensIn, tokensOut] = Bridge._usage_tokens(doc);
          this.ledger.progress(jobId, cost, tokensIn, tokensOut);
          if (cost >= cap) {
            await this._terminate(proc, pgid, 'cap_killed', jobId);
            return 'cap_killed';
          }
        }
      }
      await waitForExit(proc, this.cfg.poll_s * 1000);
    }
    return null;
  }

  async execute(job: JsonObject, cap: number): Promise<void> {
    const jobId = String(job.job_id);
    const project = path.resolve(this.cfg.work_root, String(job.project));
    const startedWall = this.clock();
    const started = this.monotonic();
    const before = await this._status_files_async(project);
    let proc: ChildProcess | null = null;
    let pgid = 0;
    let kind: string | null = null;
    try {
      const taskFile = await this._task_file_async(job);
      this._sweep_stale_lock(project, job);
      try {
        proc = await this.spawn(job, project, taskFile);
      } catch (error) {
        const detail = error instanceof Error
          ? `${error.constructor.name}: ${error.message}`
          : String(error);
        this.log.error(`spawn_failed job=${jobId} ${detail}`);
        const receipt = makeReceipt(jobId, 'error', {
          reason: 'spawn_failed',
          attempt: this._attempt(jobId),
          message: detail,
        });
        this.ledger.finish(jobId, 'error', {
          reason: 'spawn_failed',
          receipt: encodeReceipt(receipt).toString('utf8'),
          message: detail,
        });
        this.ledger.settle(cap, 0.0, this.clock());
        await this._receipt_and_log(receipt);
        return;
      }
      this.spawn_count += 1;
      const pid = proc.pid ?? 0;
      pgid = pid ? pgidOf(pid) : pid;
      this.ledger.set_pid(jobId, pid);
      this.live.set(jobId, pid);
      kind = await this._watch(proc, pgid, project, before, job, cap, started);
      await awaitExit(proc);
      await this.finish_run(job, cap, proc, project, before, kind, startedWall, started);
    } catch (error) {
      const detail = error instanceof Error
        ? `${error.constructor.name}: ${error.message}`
        : String(error);
      this.log.error(`bridge_error job=${jobId} ${detail}\n${error instanceof Error ? error.stack ?? '' : ''}`);
      const receipt = makeReceipt(jobId, 'error', {
        reason: 'bridge_error',
        attempt: this._attempt(jobId),
        message: detail,
      });
      this.ledger.finish(jobId, 'error', {
        reason: 'bridge_error',
        receipt: encodeReceipt(receipt).toString('utf8'),
        message: detail,
      });
      this.ledger.settle(cap, 0.0, this.clock());
      await this._receipt_and_log(receipt);
    } finally {
      if (proc !== null && pgid > 0) {
        try {
          if (!hasExited(proc)) this.signal_fn(pgid, 'SIGKILL');
        } catch {
          /* ignore */
        }
      }
      this.live.delete(jobId);
      const fd = this.#stderrHandles.get(jobId);
      if (fd !== undefined) {
        this.#stderrHandles.delete(jobId);
        try {
          fs.closeSync(fd);
        } catch {
          /* ignore */
        }
      }
      if (this.cfg.sweep) this.sweep();
    }
  }

  _attempt(jobId: string): number {
    const row = this.ledger.get(jobId);
    return row === null ? 0 : Math.trunc(Number(row.attempts) || 0);
  }

  _run_record(statusPath: string | null): JsonObject | null {
    if (!statusPath) return null;
    return readJson(statusPath.replace('.status.json', '.run.json'));
  }

  async _run_record_async(statusPath: string | null): Promise<JsonObject | null> {
    if (!statusPath) return null;
    return readJsonAsync(statusPath.replace('.status.json', '.run.json'));
  }

  async _job_status_record(
    jobId: string,
    project: string,
    before: Set<string>,
    proc: ChildProcess,
  ): Promise<[string | null, JsonObject | null]> {
    // pi-run names both files after its own pid, so an exact filename match is the
    // strongest evidence. A wrapper that starts its worker in a new session writes the
    // record under the worker's pid; when no exact record exists, take the newest new
    // run record. A new status with no record yet is returned as-is so finish_run can
    // wait for that record rather than publishing a receipt from a stopwatch.
    const folder = path.join(project, 'logs');
    let names: string[];
    try {
      names = await fs.promises.readdir(folder);
    } catch {
      return [null, null];
    }
    const pid = proc.pid;
    let exact: string | null = null;
    const candidates: { file: string; record: JsonObject; mtime: number }[] = [];
    for (const name of names) {
      if (before.has(name) || !name.startsWith('pi-') || !name.endsWith('.status.json')) {
        continue;
      }
      const file = path.join(folder, name);
      if (pid !== undefined && name.endsWith(`-${pid}.status.json`)) exact = file;
      const record = await this._run_record_async(file);
      if (record === null) continue;
      if (String(record.job_id ?? '') === jobId) return [file, record];
      let mtime = 0;
      try {
        mtime = (await fs.promises.stat(file)).mtimeMs;
      } catch {
        /* a file removed mid-scan is not a candidate */
      }
      candidates.push({ file, record, mtime });
    }
    if (exact !== null) {
      const record = await this._run_record_async(exact);
      if (record !== null) return [exact, record];
    }
    if (candidates.length > 0) {
      candidates.sort((left, right) => left.mtime - right.mtime);
      const latest = candidates[candidates.length - 1];
      return [latest.file, latest.record];
    }
    return [exact, null];
  }

  async finish_run(
    job: JsonObject,
    cap: number,
    proc: ChildProcess,
    project: string,
    before: Set<string>,
    kind: string | null,
    startedWall: number,
    started: number,
  ): Promise<void> {
    const jobId = String(job.job_id);
    const deadline = started + Number(job.timeout_s || 0) + this.cfg.kill_margin_s;
    let statusPath: string | null = null;
    let found: JsonObject | null = null;
    for (;;) {
      [statusPath, found] = await this._job_status_record(jobId, project, before, proc);
      if (found !== null) break;
      if (kind !== null) {
        // A forced kill can leave no record; the bridge's own verdict is the terminal
        // evidence in that case.
        found = {};
        break;
      }
      if (this.monotonic() >= deadline) {
        this.log.warning(`run_record_missing job=${jobId}; leaving the receipt claimed`);
        return;
      }
      await new Promise<void>((resolve) => {
        setTimeout(resolve, Math.min(this.cfg.poll_s, 0.25) * 1000);
      });
    }
    const record = found ?? {};
    const status = (statusPath ? await readJsonAsync(statusPath) : null) ?? {};
    const exitCodeRaw = proc.exitCode;
    let rc = exitCodeRaw !== null
      ? exitCodeRaw
      : proc.signalCode !== null
        ? -signalNumber(proc.signalCode)
        : -1;
    const recordExit = integerValue(record.exit);
    let exitCode = rc < 0 ? 128 + (-rc) : rc;

    let reason = kind;
    if (reason === null) {
      if (rc === 0) reason = null;
      else if (rc === 7) reason = 'empty_answer';
      else if (rc === 8) reason = 'no_changes';
      else reason = 'pi_exit';
    }
    const state = reason === null ? 'ok' : 'error';

    const row = this.ledger.get(jobId) ?? ({} as JobRow);
    const reportedCost = record.cost;
    const cost = typeof reportedCost === 'number'
      ? reportedCost
      : Number(row.cost_usd) || 0;
    const recordUsage = asObject(record.usage);
    const statusUsage = asObject(status.usage);
    const usage = recordUsage ?? statusUsage ?? {};
    const tokensIn = typeof usage.input === 'number' && Number.isFinite(usage.input)
      ? Math.trunc(usage.input)
      : 0;
    const tokensOut = typeof usage.output === 'number' && Number.isFinite(usage.output)
      ? Math.trunc(usage.output)
      : 0;
    const recordSeconds = record.seconds;
    const seconds = typeof recordSeconds === 'number'
      ? recordSeconds
      : Math.max(0.0, this.monotonic() - started);
    let out = '';
    if (statusPath) {
      out = path.join(
        'logs',
        path.basename(statusPath).replace('.status.json', '.out'),
      );
    }
    const attempt = Math.trunc(Number(row.attempts) || this._attempt(jobId));
    const model = String(record.model || status.model || '');
    const verdictValue = integerValue(record.verdict);
    const verdict = verdictValue ?? 0;
    if (recordExit !== null) exitCode = recordExit;
    const stopReason = record.stop_reason;
    let message = reasonMessage(reason, exitCode);
    if (stopReason !== undefined && stopReason !== null && stopReason !== '') {
      message = `${message}; stop_reason=${String(stopReason)}`;
    }

    const turnsValue = record.turns || status.turns || 0;
    const turns = Math.trunc(Number(turnsValue) || 0);
    const receipt = makeReceipt(jobId, state, {
      reason,
      exit: exitCode,
      verdict,
      seconds: Math.round(Number(seconds) * 1000) / 1000,
      turns,
      model,
      cost_usd: Math.round(Math.max(0.0, cost) * 1e8) / 1e8,
      tokens_in: tokensIn,
      tokens_out: tokensOut,
      attempt,
      out,
      message,
      stop_reason: stopReason ?? null,
    });

    this.ledger.finish(jobId, state, {
      reason,
      receipt: encodeReceipt(receipt).toString('utf8'),
      message,
      exit_code: exitCode,
      verdict,
      cost_usd: cost,
      tokens_in: tokensIn,
      tokens_out: tokensOut,
      now: this.clock(),
    });
    // Book the real cost, not the reservation: a cap-kill can overshoot by a few cents.
    this.ledger.settle(cap, cost, this.clock());
    await this._receipt_and_log(receipt);
  }

  // -- reconcile ---------------------------------------------------------

  async reconcile_once(): Promise<string[]> {
    const changed: string[] = [];
    const now = this.clock();
    for (const row of this.ledger.runningExpired(now)) {
      const jobId = row.job_id;
      const pid = Ledger.pidOf(row);
      if (pid && this.pid_alive(pid)) {
        // The lease is a hold, not a kill order: a live tree keeps its row.
        continue;
      }
      changed.push(jobId);
      if (Math.trunc(Number(row.attempts) || 0) >= this.cfg.max_attempts) {
        const attempt = Math.trunc(Number(row.attempts) || 0);
        const receipt = makeReceipt(jobId, 'error', {
          reason: 'abandoned',
          exit: 0,
          attempt,
          cost_usd: Number(row.cost_usd) || 0,
          tokens_in: Math.trunc(Number(row.tokens_in) || 0),
          tokens_out: Math.trunc(Number(row.tokens_out) || 0),
          message: reasonMessage('abandoned', 0),
        });
        this.ledger.finish(jobId, 'dead', {
          reason: 'abandoned',
          receipt: encodeReceipt(receipt).toString('utf8'),
          message: String(receipt.message),
          cost_usd: Number(row.cost_usd) || 0,
          tokens_in: Math.trunc(Number(row.tokens_in) || 0),
          tokens_out: Math.trunc(Number(row.tokens_out) || 0),
        });
        this.log_action('abandoned', jobId, { outcome: 'dead' });
        await this._receipt_and_log(receipt);
      } else {
        this.ledger.requeue(jobId);
        this.log_action('abandoned', jobId, { outcome: 'requeued' });
      }
    }
    return changed;
  }

  async drain_queued(): Promise<void> {
    for (const row of this.ledger.queued()) {
      const jobId = row.job_id;
      const task = this.tasks.get(jobId);
      if (task !== undefined) continue;
      const job = Ledger.jobOf(row);
      if (job === null) {
        const message = 'queued row has no job document';
        const receipt = makeReceipt(jobId, 'error', {
          reason: 'bridge_error',
          message,
        });
        this.ledger.finish(jobId, 'error', {
          reason: 'bridge_error',
          receipt: encodeReceipt(receipt).toString('utf8'),
          message,
        });
        await this._receipt_and_log(receipt);
        continue;
      }
      if (Math.trunc(Number(row.attempts) || 0) >= this.cfg.max_attempts) {
        await this.replay(row);
        continue;
      }
      await this.admit(job, row);
    }
  }

  // -- sweep -------------------------------------------------------------

  sweep(rootOrOptions: number | SweepOptions = {}, protectedSet?: Set<number>): number[] {
    let root: number;
    let protectedPids: Set<number> | number[] = protectedSet ?? [];
    if (typeof rootOrOptions === 'number') {
      root = rootOrOptions;
    } else {
      root = rootOrOptions.root_pid ?? rootOrOptions.rootPid ?? this.sweep_root;
      protectedPids = rootOrOptions.protected ?? protectedPids;
    }
    if (root === 1 && process.pid !== 1) {
      // In production the bridge IS pid 1, so a pid-1-rooted walk reaps exactly the
      // orphans it should. Anywhere else the same walk reaches the host's init and kills
      // every process beside it. Refuse loudly rather than silently no-op.
      this.log.warning(
        `refusing to sweep from pid 1: this process is ${process.pid}, not the container init; ` +
        'pass sweep_root=<pid> to sweep a subtree',
      );
      this.log_action('sweep_refused', null, { reason: 'not_pid1', root });
      return [];
    }

    const shield = new Set<number>(
      protectedPids instanceof Set ? [...protectedPids] : protectedPids,
    );
    shield.add(process.pid);
    for (const parent of ancestors(process.pid)) shield.add(parent);
    const livePids = new Set(this.live.values());
    for (const pid of livePids) shield.add(pid);
    // The wrapper starts the real worker with start_new_session=True (pi_run.py), so the
    // wrapper's group says nothing about where the job's processes live. Protect each live
    // job's tree: shielding only the recorded pid and its group classified a running job's
    // worker as an orphan, and any job that finished first SIGKILLed its sibling.
    const liveTree = new Set<number>();
    for (const pid of livePids) {
      try {
        for (const kid of this.descendants(pid)) liveTree.add(kid);
      } catch {
        /* a /proc race must not disarm the shield */
      }
    }
    for (const pid of liveTree) shield.add(pid);
    const liveGroups = new Set<number>();
    for (const pid of [...livePids, ...liveTree]) {
      try {
        liveGroups.add(pgidOf(pid));
      } catch {
        /* ignore */
      }
    }
    let ownGroup: number | null = null;
    try {
      ownGroup = pgidOf(process.pid);
    } catch {
      ownGroup = null;
    }

    const victims: number[] = [];
    for (const pid of this.descendants(root)) {
      if (pid === root || shield.has(pid)) continue;
      if (this.sweep_filter !== null && !this.sweep_filter(pid)) continue;
      let group: number;
      try {
        group = pgidOf(pid);
      } catch {
        continue;
      }
      if (liveGroups.has(group) || (ownGroup !== null && group === ownGroup)) continue;
      victims.push(pid);
    }
    for (const pid of victims) {
      try {
        process.kill(pid, 'SIGKILL');
      } catch {
        /* already gone */
      }
    }
    this.log_action('reaped', null, { count: victims.length });
    return victims;
  }

  // -- heartbeat / main loop --------------------------------------------

  async heartbeat_once(): Promise<void> {
    const busy = this.live.size > 0;
    const jobId = busy ? (this.live.keys().next().value ?? null) : null;
    const payload = {
      ts: this.clock(),
      state: busy ? 'busy' : 'idle',
      job_id: jobId,
      pid: process.pid,
    };
    await this.client.publish(HEARTBEAT_TOPIC, Buffer.from(jsonDumps(payload), 'utf8'), {
      qos: 1,
      retain: true,
    });
  }

  async heartbeat_loop(): Promise<void> {
    while (!this.#stop) {
      try {
        await this.heartbeat_once();
      } catch (error) {
        this.log.warning(`heartbeat failed: ${error instanceof Error ? error.message : String(error)}`);
      }
      if (await this.#waitStop(this.cfg.heartbeat_s)) return;
    }
  }

  async reconcile_loop(): Promise<void> {
    while (!this.#stop) {
      if (await this.#waitStop(this.cfg.reconcile_s)) return;
      await this.reconcile_once();
      await this.drain_queued();
    }
  }

  async check_incumbent(timeout = 1.0): Promise<boolean> {
    await this.client.subscribe(HEARTBEAT_TOPIC, 1);
    const message = await this.client.nextMessage(timeout * 1000);
    if (message === null) return false;
    try {
      if (message.topic !== HEARTBEAT_TOPIC || !message.retained) return false;
      let doc: JsonObject | null = null;
      try {
        doc = asObject(JSON.parse(Buffer.from(message.payload).toString('utf8')));
      } catch {
        return false;
      }
      if (doc === null) return false;
      const ts = Number(doc.ts);
      if (!Number.isFinite(ts)) return false;
      return this.clock() - ts < this.cfg.heartbeat_stale_s;
    } finally {
      this.client.ack(message);
    }
  }

  #waitStop(seconds: number): Promise<boolean> {
    if (this.#stop) return Promise.resolve(true);
    return new Promise<boolean>((resolve) => {
      let settled = false;
      const finish = (stopped: boolean): void => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve(stopped);
      };
      const timer = setTimeout(() => finish(false), Math.max(0, seconds * 1000));
      this.#stopPromise.then(() => finish(true));
    });
  }

  stop(): void {
    if (this.#stop) return;
    this.#stop = true;
    this.#stopResolve();
  }

  // -- camelCase spellings for the JS-facing surface ---------------------

  get spawnCount(): number {
    return this.spawn_count;
  }

  set spawnCount(value: number) {
    this.spawn_count = value;
  }

  get sweepFilter(): ((pid: number) => boolean) | null {
    return this.sweep_filter;
  }

  set sweepFilter(value: ((pid: number) => boolean) | null) {
    this.sweep_filter = value;
  }

  get sweepRoot(): number {
    return this.sweep_root;
  }

  set sweepRoot(value: number) {
    this.sweep_root = value;
  }

  get pidAlive(): (pid: number) => boolean {
    return this.pid_alive;
  }

  set pidAlive(value: (pid: number) => boolean) {
    this.pid_alive = value;
  }

  get signalFn(): SignalFn {
    return this.signal_fn;
  }

  set signalFn(value: SignalFn) {
    this.signal_fn = value;
  }

  get descendantsFn(): (pid: number) => number[] {
    return this.descendants;
  }

  set descendantsFn(value: (pid: number) => number[]) {
    this.descendants = value;
  }

  handleMessage(
    topic: string,
    payload: string | Uint8Array,
    retained = false,
    ack?: () => void,
  ): Promise<void> {
    return this.handle_message(topic, payload, retained, ack);
  }

  logAction(action: string, jobId: string | null = null, fields: JsonObject = {}): void {
    this.log_action(action, jobId, fields);
  }

  actionCount(action: string): number {
    return this.action_count(action);
  }

  publishReceipt(receipt: JsonObject): Promise<void> {
    return this.publish_receipt(receipt);
  }

  reconcileOnce(): Promise<string[]> {
    return this.reconcile_once();
  }

  drainQueued(): Promise<void> {
    return this.drain_queued();
  }

  heartbeatOnce(): Promise<void> {
    return this.heartbeat_once();
  }

  heartbeatLoop(): Promise<void> {
    return this.heartbeat_loop();
  }

  reconcileLoop(): Promise<void> {
    return this.reconcile_loop();
  }

  checkIncumbent(timeout = 1.0): Promise<boolean> {
    return this.check_incumbent(timeout);
  }

  sweepStaleLock(project: string, job: JsonObject): void {
    this._sweep_stale_lock(project, job);
  }

  taskFile(job: JsonObject): string {
    return this._task_file(job);
  }

  async run(options: { force?: boolean } | boolean = {}): Promise<number> {
    const force = typeof options === 'boolean' ? options : Boolean(options.force);
    await this.reconcile_once();
    let incumbent = false;
    try {
      incumbent = await this.check_incumbent();
    } catch (error) {
      this.log.warning(
        `heartbeat check failed: ${error instanceof Error ? error.message : String(error)}`,
      );
      incumbent = false;
    }
    if (incumbent && !force) {
      // A restart inherits the previous life's retained heartbeat. Wait the stale window
      // out instead of crash-looping: a real second owner keeps its heartbeat fresh and is
      // still refused, while a restart takes over once the old one has gone quiet.
      const deadline = this.clock() + this.cfg.heartbeat_stale_s + 10.0;
      while (incumbent && this.clock() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 2000));
        incumbent = await this.check_incumbent();
      }
      if (incumbent) {
        this.refused = true;
        this.log_action('refused:heartbeat', null);
        return 3;
      }
      this.log.warning('incumbent heartbeat went stale; taking over');
    }
    if (incumbent && force) {
      this.log.warning('starting over a fresh heartbeat (--force)');
    }

    await this.client.subscribe(JOB_TOPIC, 1);
    await this.heartbeat_once();
    await this.drain_queued();
    this.#loops = [this.heartbeat_loop(), this.reconcile_loop()];
    try {
      for await (const message of this.client.messages()) {
        if (message.topic !== JOB_TOPIC) {
          this.client.ack(message);
          continue;
        }
        await this.handle_message(
          message.topic,
          message.payload,
          message.retained,
          () => this.client.ack(message),
        );
      }
    } catch (error) {
      this.log.error(`session ended: ${error instanceof Error ? error.message : String(error)}`);
      return 4;
    } finally {
      this.stop();
      await Promise.allSettled(this.#loops);
      try {
        // Clear the retained heartbeat on the way out. Leaving it behind makes the next
        // start wait out the stale window while jobs published in between are lost.
        await this.client.publish(HEARTBEAT_TOPIC, new Uint8Array(), {
          qos: 1,
          retain: true,
        });
      } catch {
        /* the connection may already be gone */
      }
      try {
        await this.client.close();
      } catch {
        /* ignore */
      }
    }
    return 0;
  }
}

export const validate_job = validateJob;
export const make_receipt = makeReceipt;
export const encode_receipt = encodeReceipt;
export const refusal_message = refusalMessage;
export const reason_message = reasonMessage;

export const asyncMain = async_main;
export const buildParser = (): OptionSpec[] => BRIDGE_OPTIONS;

function pythonValue(value: unknown): string {
  if (value === null || value === undefined) return 'None';
  if (value === true) return 'True';
  if (value === false) return 'False';
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
}

// ---------------------------------------------------------------------------
// CLI


export const BRIDGE_OPTIONS: OptionSpec[] = [
  { name: 'force', type: 'flag', help: 'start even when a fresh heartbeat exists' },
  { name: 'work-root', type: 'string', help: 'directory holding the projects' },
  { name: 'state-dir', type: 'string', help: 'ledger and task files' },
  { name: 'host', type: 'string', help: 'broker host (default MQTT_HOST)' },
  { name: 'port', type: 'int', help: 'broker port (default MQTT_PORT)' },
  { name: 'no-sweep', type: 'flag', help: 'disable the orphan sweep after each job' },
  { name: 'log-level', type: 'string', help: 'logging level' },
  { name: 'log-format', type: 'string', help: 'access or json' },
];

export function usage(): string {
  return [
    'usage: bridge.ts [-h] [--force] [--work-root WORK_ROOT] [--state-dir STATE_DIR]',
    '                 [--host HOST] [--port PORT] [--no-sweep] [--log-level LOG_LEVEL]',
    '                 [--log-format LOG_FORMAT]',
    '',
    'Subscribe to pi/jobs, run pi-run, publish receipts.',
  ].join('\n');
}

export interface BridgeArgs {
  force?: boolean;
  work_root?: string;
  state_dir?: string;
  host?: string;
  port?: number;
  no_sweep?: boolean;
  log_level?: string;
  log_format?: string;
}

export interface BridgeDependencies {
  connect?: (options: { host?: string; port?: number }) => Promise<Client>;
  logger?: Logger;
}

export async function async_main(
  args: BridgeArgs,
  deps: BridgeDependencies = {},
): Promise<number> {
  const cfg = configFromEnv();
  if (args.work_root) cfg.work_root = args.work_root;
  if (args.state_dir) cfg.state_dir = args.state_dir;
  if (args.no_sweep) cfg.sweep = false;
  const [level, style] = setupLogging(args.log_level ?? '', args.log_format ?? '');
  log.info(`starting logs=${style} level=${level} work=${cfg.work_root} state=${cfg.state_dir}`);
  const connector = deps.connect ?? connect;
  const client = await connector({ host: args.host, port: args.port });
  const bridge = new Bridge(client, cfg, deps.logger ? { logger: deps.logger } : {});
  return bridge.run({ force: Boolean(args.force) });
}

export async function main(argv: string[] = process.argv.slice(2)): Promise<number> {
  let parsed;
  try {
    parsed = parseArgv(argv, BRIDGE_OPTIONS);
  } catch (error) {
    if (error instanceof UsageError) {
      process.stderr.write(`${usage()}\n${error.message}\n`);
      return 2;
    }
    throw error;
  }
  if (parsed.help) {
    process.stdout.write(`${usage()}\n`);
    return 0;
  }
  if (parsed.positionals.length > 0) {
    process.stderr.write(`${usage()}\nunrecognized arguments: ${parsed.positionals.join(' ')}\n`);
    return 2;
  }
  return async_main(parsed.values as BridgeArgs);
}

const invoked = process.argv[1] ? path.resolve(process.argv[1]) : '';
if (invoked !== '' && fileURLToPath(import.meta.url) === invoked) {
  main()
    .then((code) => {
      process.exitCode = code;
    })
    .catch((error) => {
      process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
      process.exitCode = 1;
    });
}
