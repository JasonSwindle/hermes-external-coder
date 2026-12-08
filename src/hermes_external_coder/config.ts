/**
 * Process-wide configuration, logging and argv handling.
 *
 * Everything here is environment-driven and validated at start, because a typo in a
 * compose file should fail loudly instead of being rounded away to a default. The knobs
 * are the same names the Python implementation read (bare, or prefixed with
 * ``PI_RUNNER_``), so an existing deployment needs no change to its environment.
 */

export const DEFAULT_STATE_DIR = '/opt/data/state/pi-runner';

// ---------------------------------------------------------------------------
// Logging
// ---------------------------------------------------------------------------

export const LOG_LEVELS = ['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'] as const;
export type LogLevel = (typeof LOG_LEVELS)[number];

export type LogFormat = 'access' | 'json';

const SEVERITY: Record<LogLevel, number> = {
  DEBUG: 10,
  INFO: 20,
  WARNING: 30,
  ERROR: 40,
  CRITICAL: 50,
};

/** Rendered like ``time.strftime("%Y-%m-%dT%H:%M:%S%z")``: local time, numeric offset. */
export function localTs(at: Date = new Date()): string {
  const pad = (value: number, width = 2): string =>
    String(Math.abs(value)).padStart(width, '0');
  const offset = -at.getTimezoneOffset();
  const sign = offset >= 0 ? '+' : '-';
  return (
    `${at.getFullYear()}-${pad(at.getMonth() + 1)}-${pad(at.getDate())}` +
    `T${pad(at.getHours())}:${pad(at.getMinutes())}:${pad(at.getSeconds())}` +
    `${sign}${pad(Math.trunc(Math.abs(offset) / 60))}${pad(Math.abs(offset) % 60)}`
  );
}

/** Python's ``f"{key}={value}"``: a plain scalar, not JS's ``true``/``null`` spelling. */
export function plainValue(value: unknown): string {
  if (value === null || value === undefined) return 'None';
  if (value === true) return 'True';
  if (value === false) return 'False';
  return String(value);
}

export type LogSink = (line: string) => void;

/**
 * The service logger.
 *
 * ``access`` keeps INFO bare and prefixes anything worse with its level, the way the
 * house's services read on a terminal. ``json`` emits one object per line — every line,
 * including warnings, because a log stream that is only sometimes JSON cannot be parsed.
 */
export class Logger {
  readonly name: string;
  level: LogLevel = 'INFO';
  style: LogFormat = 'access';
  sink: LogSink = (line: string) => {
    process.stdout.write(line + '\n');
  };

  constructor(name: string) {
    this.name = name;
  }

  setLevel(level: LogLevel): void {
    this.level = level;
  }

  enabled(level: LogLevel): boolean {
    return SEVERITY[level] >= SEVERITY[this.level];
  }

  #emit(level: LogLevel, message: string): void {
    if (!this.enabled(level)) return;
    if (this.style === 'json') {
      this.sink(
        JSON.stringify({ level: level.toLowerCase(), ts: localTs(), message }),
      );
      return;
    }
    this.sink(level === 'INFO' || level === 'DEBUG' ? message : `${level} ${message}`);
  }

  debug(message: string): void {
    this.#emit('DEBUG', message);
  }

  info(message: string): void {
    this.#emit('INFO', message);
  }

  warning(message: string): void {
    this.#emit('WARNING', message);
  }

  error(message: string): void {
    this.#emit('ERROR', message);
  }

  critical(message: string): void {
    this.#emit('CRITICAL', message);
  }
}

/** The bridge module logger, named as the Python one was. */
export const log = new Logger('pi-runner.bridge');

/** A configuration value that must stop the process (Python's ``SystemExit``). */
export class ConfigError extends Error {}

/**
 * Configure the logger from an explicit value or the environment.
 *
 * Returns ``[level, style]`` so a start-up line can report what it settled on.
 */
export function setupLogging(level = '', fmt = ''): [string, string] {
  const lvl = (level || (process.env.LOG_LEVEL ?? 'INFO')).toUpperCase();
  const style = (fmt || (process.env.LOG_FORMAT ?? 'access')).toLowerCase();
  if (!(LOG_LEVELS as readonly string[]).includes(lvl)) {
    throw new ConfigError(`LOG_LEVEL=${lvl} must be one of ${LOG_LEVELS.join(', ')}`);
  }
  if (style !== 'access' && style !== 'json') {
    throw new ConfigError("LOG_FORMAT must be 'access' or 'json'");
  }
  log.setLevel(lvl as LogLevel);
  log.style = style as LogFormat;
  return [lvl, style];
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/** Honour the bare name from the contract, then the prefixed spelling. */
export function env(name: string): string | undefined {
  return (process.env[name] || process.env[`PI_RUNNER_${name}`]) || undefined;
}

function envFloat(name: string, fallback: number): number {
  const value = Number(env(name) ?? fallback);
  return Number.isFinite(value) ? value : Number(fallback);
}

function envInt(name: string, fallback: number): number {
  const raw = env(name);
  if (raw === undefined) return Math.trunc(fallback);
  const value = Number(raw);
  return Number.isFinite(value) && Number.isInteger(value) ? value : Math.trunc(fallback);
}

function envFlag(name: string, fallback = false): boolean {
  const raw = env(name);
  if (raw === undefined) return fallback;
  return ['1', 'true', 'yes', 'on'].includes(raw.trim().toLowerCase());
}

export interface Config {
  work_root: string;
  state_dir: string;
  allowed_tools: string[];
  max_job_cost_usd: number;
  daily_budget_usd: number;
  max_attempts: number;
  require_token: boolean;
  token: string;
  poll_s: number;
  kill_margin_s: number;
  reconcile_s: number;
  heartbeat_s: number;
  heartbeat_stale_s: number;
  stale_lock_s: number;
  pi_run: string;
  pi_bin: string;
  pi_model: string;
  env_extra: Record<string, string>;
  sweep: boolean;
}

export function defaultConfig(): Config {
  return {
    work_root: '/opt/data/work',
    state_dir: DEFAULT_STATE_DIR,
    allowed_tools: ['read', 'bash'],
    max_job_cost_usd: 10.0,
    daily_budget_usd: 20.0,
    max_attempts: 3,
    require_token: false,
    token: '',
    poll_s: 2.0,
    kill_margin_s: 30.0,
    reconcile_s: 30.0,
    heartbeat_s: 15.0,
    heartbeat_stale_s: 45.0,
    stale_lock_s: 900.0,
    pi_run: '/opt/data/scripts/pi-run',
    pi_bin: '',
    pi_model: '',
    env_extra: {},
    sweep: true,
  };
}

export function configFromEnv(): Config {
  const tools = String(env('ALLOWED_TOOLS') ?? 'read,bash')
    .split(',')
    .map((tool) => tool.trim())
    .filter((tool) => tool.length > 0);
  return {
    work_root: String(env('WORK_ROOT') ?? '/opt/data/work'),
    state_dir: String(env('STATE_DIR') ?? DEFAULT_STATE_DIR),
    allowed_tools: tools.length > 0 ? tools : ['read', 'bash'],
    max_job_cost_usd: envFloat('MAX_JOB_COST_USD', 10.0),
    daily_budget_usd: envFloat('DAILY_BUDGET_USD', 20.0),
    max_attempts: envInt('MAX_ATTEMPTS', 3),
    require_token: envFlag('REQUIRE_TOKEN', false),
    token: String(env('TOKEN') ?? ''),
    poll_s: envFloat('POLL_INTERVAL_S', 2.0),
    kill_margin_s: envFloat('KILL_MARGIN_S', 30.0),
    reconcile_s: envFloat('RECONCILE_INTERVAL_S', 30.0),
    heartbeat_s: envFloat('HEARTBEAT_INTERVAL_S', 15.0),
    heartbeat_stale_s: envFloat('HEARTBEAT_STALE_S', 45.0),
    stale_lock_s: envFloat('STALE_LOCK_S', 900.0),
    pi_run: String(env('PI_RUN') ?? '/opt/data/scripts/pi-run'),
    pi_bin: String(env('PI_BIN') ?? ''),
    pi_model: String(env('PI_MODEL') ?? ''),
    env_extra: {},
    sweep: envFlag('SWEEP', true),
  };
}

// ---------------------------------------------------------------------------
// argv
// ---------------------------------------------------------------------------

export class UsageError extends Error {}

export interface OptionSpec {
  /** Long spelling without the leading dashes. */
  name: string;
  /** ``flag`` takes no value; the others consume (and validate) one. */
  type: 'flag' | 'string' | 'int' | 'float';
  /** Key the parsed value lands under; defaults to ``name`` with dashes replaced. */
  dest?: string;
  help?: string;
}

export interface ParsedArgv {
  values: Record<string, unknown>;
  positionals: string[];
  help: boolean;
}

/**
 * Parse the small subset of ``argparse`` these two entry points use.
 *
 * Supports ``--opt value``, ``--opt=value``, ``-h/--help`` and positionals. Anything
 * else is a usage error, reported the way argparse words it, so the exit code stays 2.
 */
export function parseArgv(argv: string[], options: OptionSpec[]): ParsedArgv {
  const byName = new Map(options.map((option) => [option.name, option]));
  const values: Record<string, unknown> = {};
  const positionals: string[] = [];
  let help = false;

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--') {
      positionals.push(...argv.slice(i + 1));
      break;
    }
    if (arg === '-h' || arg === '--help') {
      help = true;
      continue;
    }
    if (!arg.startsWith('-') || arg === '-') {
      positionals.push(arg);
      continue;
    }
    const eq = arg.indexOf('=');
    const name = arg.replace(/^--?/, '').split('=')[0];
    const inline = eq >= 0 ? arg.slice(eq + 1) : undefined;
    const option = byName.get(name);
    if (!option) throw new UsageError(`unrecognized arguments: ${arg}`);
    const dest = option.dest ?? name.replace(/-/g, '_');
    if (option.type === 'flag') {
      if (inline !== undefined) {
        throw new UsageError(`argument --${name}: ignored explicit argument '${inline}'`);
      }
      values[dest] = true;
      continue;
    }
    let raw = inline;
    if (raw === undefined) {
      if (i + 1 >= argv.length) {
        throw new UsageError(`argument --${name}: expected one argument`);
      }
      i += 1;
      raw = argv[i];
    }
    if (option.type === 'int') {
      if (!/^[+-]?\d+$/.test(raw)) {
        throw new UsageError(`argument --${name}: invalid int value: '${raw}'`);
      }
      values[dest] = Number.parseInt(raw, 10);
    } else if (option.type === 'float') {
      const parsed = Number(raw);
      if (raw.trim() === '' || !Number.isFinite(parsed)) {
        throw new UsageError(`argument --${name}: invalid float value: '${raw}'`);
      }
      values[dest] = parsed;
    } else {
      values[dest] = raw;
    }
  }
  return { values, positionals, help };
}
