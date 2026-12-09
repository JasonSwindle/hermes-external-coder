/**
 * SQLite ledger for the pi-runner bridge — the only writer of job state.
 *
 * One table (``jobs``) and one counter table (``spend``), WAL mode. Every mutation runs
 * inside ``BEGIN IMMEDIATE`` so admission (reserve), claim and settlement are serialised
 * even if a second bridge is started by mistake.
 *
 * The ledger stores the original job document in ``message`` while a row is queued or
 * running, because reconcile has to re-run a job after the original MQTT message is gone
 * (the client is clean-session only). On completion ``message`` becomes the human-readable
 * receipt message instead; a finished row never needs the job again.
 */

import * as fs from 'node:fs';
import * as path from 'node:path';
import { DatabaseSync } from 'node:sqlite';

import { DEFAULT_STATE_DIR, env } from './config.ts';
import { jsonDumps } from './json.ts';

export { DEFAULT_STATE_DIR };

export const SCHEMA = `
CREATE TABLE IF NOT EXISTS jobs (
  job_id TEXT PRIMARY KEY, state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
  created_at REAL NOT NULL, claimed_at REAL, lease_expires_at REAL, finished_at REAL,
  exit_code INTEGER, verdict INTEGER, cost_usd REAL DEFAULT 0, tokens_in INTEGER DEFAULT 0,
  tokens_out INTEGER DEFAULT 0, reason TEXT, workdir TEXT, message TEXT, receipt TEXT);
CREATE TABLE IF NOT EXISTS spend (day TEXT PRIMARY KEY, spent_usd REAL NOT NULL DEFAULT 0, reserved_usd REAL NOT NULL DEFAULT 0);
`;

export const STATES = ['queued', 'running', 'ok', 'error', 'dead'] as const;
export type JobState = (typeof STATES)[number];
export const TERMINAL = ['ok', 'error', 'dead'] as const;

export interface JobRow {
  // Rows come from ``SELECT *``; extra columns are tolerated by the row helpers.
  [key: string]: unknown;
  job_id: string;
  state: JobState | string;
  attempts: number;
  created_at: number;
  claimed_at: number | null;
  lease_expires_at: number | null;
  finished_at: number | null;
  exit_code: number | null;
  verdict: number | null;
  cost_usd: number | null;
  tokens_in: number | null;
  tokens_out: number | null;
  reason: string | null;
  workdir: string | null;
  message: string | null;
  receipt: string | null;
}

export interface SpendRow {
  // Rows come from ``SELECT *``; extra columns are tolerated by the row helpers.
  [key: string]: unknown;
  day: string;
  spent_usd: number;
  reserved_usd: number;
}

/** UTC calendar day, the spend table's primary key. */
export function dayKey(ts: number): string {
  return new Date(ts * 1000).toISOString().slice(0, 10);
}

export const day_key = dayKey;

export function stateDir(dir?: string | null): string {
  return dir || env('STATE_DIR') || DEFAULT_STATE_DIR;
}

export const state_dir = stateDir;

/** ``dict(row)``: the driver hands back null-prototype objects; make them ordinary. */
function plain<T extends Record<string, unknown>>(row: unknown): T {
  return { ...(row as T) };
}

export class Ledger {
  path: string;
  clock: () => number;
  conn: DatabaseSync | null = null;
  /** Set once the process asked for a sync; reused so backlogged writes cannot pile up. */
  #syncedAt = 0;

  constructor(file?: string | null, options: { clock?: () => number } = {}) {
    this.path = file || path.join(stateDir(), 'ledger.db');
    this.clock = options.clock ?? (() => Date.now() / 1000);
  }

  // -- lifecycle ---------------------------------------------------------

  open(): this {
    if (this.conn !== null) return this;
    if (this.path !== ':memory:') {
      const parent = path.dirname(path.resolve(this.path));
      if (parent) fs.mkdirSync(parent, { recursive: true });
    }
    const conn = new DatabaseSync(this.path);
    conn.exec('PRAGMA journal_mode=WAL');
    conn.exec('PRAGMA synchronous=NORMAL');
    conn.exec('PRAGMA busy_timeout=30000');
    conn.exec(SCHEMA);
    this.conn = conn;
    return this;
  }

  close(): void {
    if (this.conn !== null) {
      this.conn.close();
      this.conn = null;
    }
  }

  _db(): DatabaseSync {
    if (this.conn === null) this.open();
    return this.conn as DatabaseSync;
  }

  #tx<T>(fn: (db: DatabaseSync) => T): T {
    const db = this._db();
    db.exec('BEGIN IMMEDIATE');
    try {
      const result = fn(db);
      db.exec('COMMIT');
      return result;
    } catch (error) {
      try {
        db.exec('ROLLBACK');
      } catch {
        /* the transaction is already gone; the original error is the one that matters */
      }
      throw error;
    }
  }

  #now(now?: number | null): number {
    return Number(now === undefined || now === null ? this.clock() : now);
  }

  /**
   * Flush the database and its WAL to disk.
   *
   * ``synchronous=NORMAL`` is enough for crash safety but does not fsync on commit, and a
   * QoS 1 acknowledgement must not go out before the job row can survive a power cut: the
   * broker would drop the message and the caller would never learn the job existed.
   */
  sync(): void {
    const started = Date.now();
    if (this.path === ':memory:') return;
    for (const file of [this.path, `${this.path}-wal`]) {
      let fd: number | undefined;
      try {
        fd = fs.openSync(file, 'r');
        fs.fsyncSync(fd);
      } catch {
        /* a missing -wal is normal when nothing was written in this transaction */
      } finally {
        if (fd !== undefined) {
          try {
            fs.closeSync(fd);
          } catch {
            /* ignore */
          }
        }
      }
    }
    this.#syncedAt = started;
  }

  /**
   * Flush without occupying the MQTT event loop.
   *
   * fsync latency belongs to the storage, not to this code, so the acknowledgement path
   * awaits the filesystem instead of assuming it is fast.
   */
  async syncAsync(): Promise<void> {
    const started = Date.now();
    if (this.path === ':memory:') return;
    for (const file of [this.path, `${this.path}-wal`]) {
      try {
        const handle = await fs.promises.open(file, 'r');
        try {
          await handle.sync();
        } finally {
          await handle.close();
        }
      } catch {
        /* a missing -wal is normal when nothing was written in this transaction */
      }
    }
    this.#syncedAt = started;
  }

  // -- rows --------------------------------------------------------------

  get(jobId: string): JobRow | null {
    const row = this._db().prepare('SELECT * FROM jobs WHERE job_id = ?').get(jobId);
    return row === undefined ? null : plain<JobRow>(row);
  }

  rows(): JobRow[] {
    return this._db()
      .prepare('SELECT * FROM jobs ORDER BY created_at')
      .all()
      .map((row) => plain<JobRow>(row));
  }

  rows_in(...states: string[]): JobRow[] {
    return this.rowsIn(...states);
  }

  rowsIn(...states: string[]): JobRow[] {
    // A JSON array parameter keeps the statement static: nothing is interpolated into SQL,
    // so a state string can never become syntax.
    return this._db()
      .prepare(
        'SELECT * FROM jobs WHERE state IN (SELECT value FROM json_each(?)) ORDER BY created_at',
      )
      .all(JSON.stringify(states))
      .map((row) => plain<JobRow>(row));
  }

  receiptOf(jobId: string): Uint8Array | null {
    const row = this.get(jobId);
    if (row === null || !row.receipt) return null;
    return Buffer.from(String(row.receipt), 'utf8');
  }

  receipt_of(jobId: string): Uint8Array | null {
    return this.receiptOf(jobId);
  }

  /** The queued/running ``message`` holds the job document plus runtime metadata. */
  static message_meta(row: Partial<JobRow>): Record<string, unknown> {
    return Ledger.messageMeta(row);
  }

  static messageMeta(row: Partial<JobRow>): Record<string, unknown> {
    try {
      const doc: unknown = JSON.parse(row.message || '{}');
      return doc !== null && typeof doc === 'object' && !Array.isArray(doc)
        ? (doc as Record<string, unknown>)
        : {};
    } catch {
      return {};
    }
  }

  static job_of(row: Partial<JobRow>): Record<string, unknown> | null {
    return Ledger.jobOf(row);
  }

  static jobOf(row: Partial<JobRow>): Record<string, unknown> | null {
    const job = Ledger.messageMeta(row).job;
    return job !== null && typeof job === 'object' ? (job as Record<string, unknown>) : null;
  }

  static pid_of(row: Partial<JobRow>): number {
    return Ledger.pidOf(row);
  }

  static pidOf(row: Partial<JobRow>): number {
    const pid = Number(Ledger.messageMeta(row).pid ?? 0);
    return Number.isFinite(pid) ? Math.trunc(pid) : 0;
  }

  // -- intake ------------------------------------------------------------

  /** ``INSERT OR IGNORE`` by job_id; true means this call created the row. */
  insert_queued(
    jobId: string,
    job: Record<string, unknown>,
    workdir: string,
    now?: number | null,
  ): boolean {
    return this.insertQueued(jobId, job, workdir, now);
  }

  insertQueued(
    jobId: string,
    job: Record<string, unknown>,
    workdir: string,
    now?: number | null,
  ): boolean {
    const meta = jsonDumps({ job });
    const result = this._db()
      .prepare(
        'INSERT OR IGNORE INTO jobs (job_id, state, attempts, created_at, message, workdir) ' +
          "VALUES (?, 'queued', 0, ?, ?, ?)",
      )
      .run(jobId, this.#now(now), meta, workdir);
    return Number(result.changes) === 1;
  }

  // -- spend -------------------------------------------------------------

  #spendRow(db: DatabaseSync, day: string): SpendRow {
    db.prepare(
      'INSERT OR IGNORE INTO spend (day, spent_usd, reserved_usd) VALUES (?, 0, 0)',
    ).run(day);
    return plain<SpendRow>(db.prepare('SELECT * FROM spend WHERE day = ?').get(day));
  }

  remaining(budget: number, now?: number | null): number {
    const day = dayKey(this.#now(now));
    const raw = this._db().prepare('SELECT * FROM spend WHERE day = ?').get(day);
    const row = raw ? plain<SpendRow>(raw) : null;
    const spent = row ? Number(row.spent_usd) : 0.0;
    const reserved = row ? Number(row.reserved_usd) : 0.0;
    return Number(budget) - spent - reserved;
  }

  /** Reserve ``cap`` against today's budget. Returns ``[admitted, remaining_before]``. */
  reserve(cap: number, budget: number, now?: number | null): [boolean, number] {
    const ts = this.#now(now);
    const day = dayKey(ts);
    const amount = Number(cap);
    return this.#tx((db) => {
      const row = this.#spendRow(db, day);
      const remaining =
        Number(budget) - Number(row.spent_usd) - Number(row.reserved_usd);
      if (amount > remaining + 1e-9) return [false, remaining] as [boolean, number];
      db.prepare('UPDATE spend SET reserved_usd = reserved_usd + ? WHERE day = ?').run(
        amount,
        day,
      );
      return [true, remaining] as [boolean, number];
    });
  }

  /** Release the hold and book the real cost (which may exceed the cap slightly). */
  settle(cap: number, actual: number, now?: number | null): void {
    const day = dayKey(this.#now(now));
    const hold = Math.max(0.0, Number(cap));
    const booked = Math.max(0.0, Number(actual));
    this.#tx((db) => {
      this.#spendRow(db, day);
      db.prepare(
        'UPDATE spend SET reserved_usd = MAX(0, reserved_usd - ?), ' +
          'spent_usd = spent_usd + ? WHERE day = ?',
      ).run(hold, booked, day);
    });
  }

  /** Release a hold without booking spend (used when no run happened). */
  release(cap: number, now?: number | null): void {
    const day = dayKey(this.#now(now));
    this.#tx((db) => {
      this.#spendRow(db, day);
      db.prepare(
        'UPDATE spend SET reserved_usd = MAX(0, reserved_usd - ?) WHERE day = ?',
      ).run(Math.max(0.0, Number(cap)), day);
    });
  }

  spendToday(now?: number | null): SpendRow {
    const day = dayKey(this.#now(now));
    const row = this._db().prepare('SELECT * FROM spend WHERE day = ?').get(day);
    return row
      ? plain<SpendRow>(row)
      : { day, spent_usd: 0.0, reserved_usd: 0.0 };
  }

  spend_today(now?: number | null): SpendRow {
    return this.spendToday(now);
  }

  // -- job transitions ---------------------------------------------------

  /** queued -> running, attempts += 1, fresh lease. Clears any old receipt. */
  claim(
    jobId: string,
    leaseExpiresAt: number,
    now?: number | null,
  ): JobRow | null {
    const ts = this.#now(now);
    const claimed = this.#tx((db) => {
      const result = db
        .prepare(
          "UPDATE jobs SET state = 'running', attempts = attempts + 1, claimed_at = ?, " +
            'lease_expires_at = ?, finished_at = NULL, exit_code = NULL, verdict = NULL, ' +
            'reason = NULL, receipt = NULL, cost_usd = 0, tokens_in = 0, tokens_out = 0 ' +
            "WHERE job_id = ? AND state = 'queued'",
        )
        .run(ts, Number(leaseExpiresAt), jobId);
      return Number(result.changes) === 1;
    });
    return claimed ? this.get(jobId) : null;
  }

  /** Record the spawned process so reconcile can prove the tree is gone. */
  set_pid(jobId: string, pid: number): void {
    this.setPid(jobId, pid);
  }

  setPid(jobId: string, pid: number): void {
    this.#tx((db) => {
      const row = db.prepare('SELECT message FROM jobs WHERE job_id = ?').get(jobId) as
        | { message: string | null }
        | undefined;
      if (row === undefined) return;
      let meta: Record<string, unknown> = {};
      try {
        const parsed: unknown = JSON.parse(row.message || '{}');
        if (parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)) {
          meta = parsed as Record<string, unknown>;
        }
      } catch {
        meta = {};
      }
      meta.pid = Math.trunc(pid);
      db.prepare('UPDATE jobs SET message = ? WHERE job_id = ?').run(
        jsonDumps(meta),
        jobId,
      );
    });
  }

  progress(jobId: string, costUsd: number, tokensIn: number, tokensOut: number): void {
    this._db()
      .prepare(
        'UPDATE jobs SET cost_usd = ?, tokens_in = ?, tokens_out = ? WHERE job_id = ?',
      )
      .run(
        Math.max(0.0, Number(costUsd)),
        Math.trunc(tokensIn),
        Math.trunc(tokensOut),
        jobId,
      );
  }

  finish(
    jobId: string,
    state: JobState | string,
    options: {
      reason: string | null;
      receipt: string;
      message?: string;
      exit_code?: number | null;
      verdict?: number;
      cost_usd?: number;
      tokens_in?: number;
      tokens_out?: number;
      now?: number | null;
    },
  ): void {
    if (!(STATES as readonly string[]).includes(state)) {
      throw new Error(`unknown job state ${JSON.stringify(state)}`);
    }
    const ts = this.#now(options.now);
    this.#tx((db) => {
      db.prepare(
        'UPDATE jobs SET state = ?, reason = ?, receipt = ?, message = ?, ' +
          'finished_at = ?, exit_code = ?, verdict = ?, cost_usd = ?, ' +
          'tokens_in = ?, tokens_out = ?, lease_expires_at = NULL WHERE job_id = ?',
      ).run(
        state,
        options.reason,
        options.receipt,
        options.message ?? '',
        ts,
        options.exit_code ?? null,
        Math.trunc(options.verdict ?? 0),
        Math.max(0.0, Number(options.cost_usd ?? 0)),
        Math.trunc(options.tokens_in ?? 0),
        Math.trunc(options.tokens_out ?? 0),
        jobId,
      );
    });
  }

  /** running -> queued. Keeps attempts; claim() will increment on the retry. */
  requeue(jobId: string): void {
    this.#tx((db) => {
      db.prepare(
        "UPDATE jobs SET state = 'queued', claimed_at = NULL, lease_expires_at = NULL, " +
          'finished_at = NULL, exit_code = NULL, verdict = NULL, reason = NULL, ' +
          "receipt = NULL WHERE job_id = ? AND state = 'running'",
      ).run(jobId);
    });
  }

  running_expired(now?: number | null): JobRow[] {
    return this.runningExpired(now);
  }

  runningExpired(now?: number | null): JobRow[] {
    const ts = this.#now(now);
    return this._db()
      .prepare(
        "SELECT * FROM jobs WHERE state = 'running' AND lease_expires_at IS NOT NULL " +
          'AND lease_expires_at <= ? ORDER BY claimed_at',
      )
      .all(ts)
      .map((row) => plain<JobRow>(row));
  }

  queued(): JobRow[] {
    return this.rowsIn('queued');
  }
}
