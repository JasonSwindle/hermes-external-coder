#!/usr/bin/env node
/**
 * ``mqtt-req``: submit one pi job and wait for its retained receipt.
 *
 * Subscribe first, wait for the SUBACK, then publish: a receipt cannot be missed between
 * the publish and the subscription. On a terminal receipt the caller clears the retained
 * topic so the next job with the same id starts clean.
 */

import * as fs from 'node:fs';
import * as path from 'node:path';
import * as crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';

import { parseArgv, UsageError, type OptionSpec } from './config.ts';
import { jsonDumps } from './json.ts';
import type { Client, Message } from './mqtt.ts';
import { connect } from './mqtt.ts';

export const JOB_TOPIC = 'pi/jobs';
export const RESULT_PREFIX = 'pi/results/';
export const DEFAULT_GRACE_S = 60.0;
export const MAX_TIMEOUT_S = 1800;

type JsonObject = Record<string, unknown>;

export interface Writer {
  write(chunk: string): unknown;
}

function grace(): number {
  const raw = process.env.PI_RUNNER_CALLER_GRACE_S;
  if (raw === undefined) return DEFAULT_GRACE_S;
  const value = Number(raw);
  return Number.isFinite(value) ? value : DEFAULT_GRACE_S;
}

export interface CallerArgs {
  job_file?: string;
  project?: string;
  task?: string;
  tools?: string;
  timeout?: number;
  max_cost?: number;
  token?: string;
  quiet_claimed?: boolean;
  host?: string;
  port?: number;
}

export function build_job(args: CallerArgs, base: JsonObject = {}): JsonObject {
  const job: JsonObject = { ...base };
  if (args.project !== undefined && args.project !== null) job.project = args.project;
  if (args.task !== undefined && args.task !== null) job.task = args.task;
  if (args.tools !== undefined && args.tools !== null) job.tools = args.tools;
  if (args.timeout !== undefined && args.timeout !== null) job.timeout_s = args.timeout;
  if (args.max_cost !== undefined && args.max_cost !== null) job.max_cost_usd = args.max_cost;
  if (args.token !== undefined && args.token !== null) job.token = args.token;
  if (!('v' in job)) job.v = 1;
  if (!('job_id' in job)) job.job_id = crypto.randomUUID();
  if (!('tools' in job)) job.tools = 'read,bash';
  if (!('timeout_s' in job)) job.timeout_s = 900;
  if (!('max_cost_usd' in job)) job.max_cost_usd = 3.0;
  return job;
}

export const CALLER_OPTIONS: OptionSpec[] = [
  { name: 'project', type: 'string', help: 'project directory name under the work root' },
  { name: 'task', type: 'string', help: 'task text, or @relative path under the project' },
  { name: 'tools', type: 'string', help: 'comma-separated tool allowlist' },
  { name: 'timeout', type: 'int', help: 'job timeout in seconds (1..1800)' },
  { name: 'max-cost', type: 'float', dest: 'max_cost', help: 'cost cap in USD' },
  { name: 'token', type: 'string', help: 'shared secret when the bridge requires one' },
  { name: 'quiet-claimed', type: 'flag', help: 'do not print the claimed receipt' },
  { name: 'host', type: 'string', help: 'broker host (default MQTT_HOST)' },
  { name: 'port', type: 'int', help: 'broker port (default MQTT_PORT)' },
];

export function usage(): string {
  return [
    'usage: mqtt-req [-h] [--project PROJECT] [--task TASK] [--tools TOOLS]',
    '                 [--timeout TIMEOUT] [--max-cost MAX_COST] [--token TOKEN]',
    '                 [--quiet-claimed] [--host HOST] [--port PORT]',
    '                 [JOB.json]',
    '',
    'Submit a job to pi/jobs and wait for its receipt on pi/results/<job_id>.',
  ].join('\n');
}

function writeLine(out: Writer, text: string): void {
  out.write(text.endsWith('\n') ? text : `${text}\n`);
}

export interface RequestOptions {
  timeout_s?: number | null;
  grace_s?: number | null;
  quiet_claimed?: boolean;
  out?: Writer;
  clock?: () => number;
}

/**
 * Submit, wait, clear and print. Returns the process exit code.
 *
 * A refused publish propagates: it is not a receipt and waiting for one would hang until
 * the caller's deadline. ``async_main`` turns that into exit 4.
 */
export async function request(
  client: Client,
  job: JsonObject,
  options: RequestOptions = {},
): Promise<number> {
  const out = options.out ?? process.stdout;
  const clock = options.clock ?? (() => Date.now() / 1000);
  const topic = RESULT_PREFIX + String(job.job_id);
  const graceSeconds = options.grace_s !== undefined && options.grace_s !== null
    ? Number(options.grace_s)
    : grace();
  const limit = options.timeout_s !== undefined && options.timeout_s !== null
    ? Number(options.timeout_s)
    : Number(job.timeout_s ?? 900);

  // 1. Subscribe and let subscribe() await the SUBACK.
  await client.subscribe(topic, 1);
  // 2. Only now is a publish safe: no receipt can land before the subscription.
  const body = Buffer.from(jsonDumps(job), 'utf8');
  await client.publish(JOB_TOPIC, body, { qos: 1, retain: false });

  const deadline = clock() + limit + graceSeconds;
  const flags = { claimed: false, done: false, stopped: false };
  let republishTimer: ReturnType<typeof setTimeout> | null = null;
  let reattempts = 0;

  const scheduleRepublish = (): void => {
    if (flags.claimed || flags.done || flags.stopped || reattempts >= 6) return;
    republishTimer = setTimeout(async () => {
      reattempts += 1;
      if (flags.claimed || flags.done || flags.stopped) return;
      try {
        await client.publish(JOB_TOPIC, body, { qos: 1, retain: false });
      } catch {
        // A failed republish is not fatal; the deadline is still the authority.
      }
      scheduleRepublish();
    }, 10_000);
  };
  scheduleRepublish();

  const stopRepublishing = (): void => {
    flags.stopped = true;
    if (republishTimer !== null) {
      clearTimeout(republishTimer);
      republishTimer = null;
    }
  };

  try {
    while (true) {
      const remaining = deadline - clock();
      if (remaining <= 0) break;
      const message = await client.nextMessage(Math.max(0, remaining * 1000));
      if (message === null) continue; // a short poll, not the deadline
      try {
        if (message.topic !== topic) continue;
        let receipt: JsonObject | null = null;
        try {
          const parsed: unknown = JSON.parse(Buffer.from(message.payload).toString('utf8'));
          receipt = parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)
            ? (parsed as JsonObject)
            : null;
        } catch {
          continue;
        }
        if (receipt === null) continue;
        const state = receipt.state;
        if (state === 'claimed') {
          flags.claimed = true;
          if (!options.quiet_claimed) writeLine(out, jsonDumps(receipt));
          continue;
        }
        if (state === 'ok' || state === 'error') {
          flags.done = true;
          stopRepublishing();
          await client.publish(topic, new Uint8Array(), { qos: 1, retain: true });
          writeLine(out, jsonDumps(receipt, { indent: 2 }));
          return state === 'ok' ? 0 : 1;
        }
        // Unknown state: keep waiting; the deadline is the authority.
      } finally {
        client.ack(message);
      }
    }
    writeLine(out, `no receipt ${String(job.job_id)}`);
    return 3;
  } finally {
    stopRepublishing();
  }
}

export interface CallerDependencies {
  connect?: (options: { host?: string; port?: number }) => Promise<Client>;
}

export async function async_main(
  args: CallerArgs,
  deps: CallerDependencies = {},
): Promise<number> {
  let base: JsonObject | null = null;
  if (args.job_file) {
    try {
      const parsed: unknown = JSON.parse(fs.readFileSync(args.job_file, 'utf8'));
      if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
        process.stderr.write(`mqtt-req: ${args.job_file} is not a JSON object\n`);
        return 2;
      }
      base = parsed as JsonObject;
    } catch (error) {
      process.stderr.write(
        `mqtt-req: cannot read ${args.job_file}: ${error instanceof Error ? error.message : String(error)}\n`,
      );
      return 2;
    }
  } else if (args.project === undefined || args.task === undefined) {
    process.stderr.write('mqtt-req: give a job file or both --project and --task\n');
    return 2;
  }

  const job = build_job(args, base ?? {});
  if (!job.project || !job.task) {
    process.stderr.write('mqtt-req: project and task are required\n');
    return 2;
  }

  const connector = deps.connect ?? connect;
  let client: Client;
  try {
    client = await connector({ host: args.host, port: args.port });
  } catch (error) {
    process.stderr.write(
      `mqtt-req: cannot connect: ${error instanceof Error ? error.message : String(error)}\n`,
    );
    return 4;
  }

  try {
    return await request(client, job, {
      timeout_s: typeof job.timeout_s === 'number' ? job.timeout_s : null,
      quiet_claimed: Boolean(args.quiet_claimed),
    });
  } catch (error) {
    process.stderr.write(`mqtt-req: ${error instanceof Error ? error.message : String(error)}\n`);
    return 4;
  } finally {
    try {
      await client.close();
    } catch {
      /* ignore */
    }
  }
}

export async function main(argv: string[] = process.argv.slice(2)): Promise<number> {
  let parsed;
  try {
    parsed = parseArgv(argv, CALLER_OPTIONS);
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
  const args = { ...(parsed.values as CallerArgs) };
  if (parsed.positionals.length > 0) args.job_file = parsed.positionals[0];
  if (parsed.positionals.length > 1) {
    process.stderr.write(`${usage()}\nunrecognized arguments: ${parsed.positionals.slice(1).join(' ')}\n`);
    return 2;
  }
  return async_main(args);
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
