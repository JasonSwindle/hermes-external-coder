/** Offline test doubles: an in-memory MQTT client and a bridge factory. */

import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import * as crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';

import * as bridge_mod from '../src/hermes_external_coder/bridge.ts';
import { defaultConfig, type Config } from '../src/hermes_external_coder/config.ts';
import { Ledger } from '../src/hermes_external_coder/ledger.ts';
import { MessageQueue, type Client, type Message, type OutgoingOptions } from '../src/hermes_external_coder/mqtt.ts';

export { bridge_mod };

export const STUB = path.join(
  path.dirname(fileURLToPath(import.meta.url)),
  'stubs',
  'pi_run.js',
);
try {
  fs.chmodSync(STUB, 0o755);
} catch {
  /* the test user may not own the file */
}

type Call = [string, ...unknown[]];

export class StubClient implements Client {
  calls: Call[] = [];
  queue = new MessageQueue();
  retained = new Map<string, Buffer>();
  closed = false;
  acked = 0;

  async publish(
    topic: string,
    payload: Uint8Array | string = new Uint8Array(),
    options: OutgoingOptions = {},
  ): Promise<void> {
    const body = typeof payload === 'string' ? Buffer.from(payload, 'utf8') : Buffer.from(payload);
    const qos = options.qos ?? 1;
    const retain = options.retain ?? false;
    this.calls.push(['publish', topic, body, qos, retain]);
    if (retain) {
      if (body.length > 0) this.retained.set(topic, body);
      else this.retained.delete(topic);
    }
  }

  async subscribe(topic: string, qos: 0 | 1 | 2 = 1): Promise<void> {
    this.calls.push(['subscribe', topic, qos]);
  }

  messages(): AsyncIterableIterator<Message> {
    return this.queue.iterator();
  }

  nextMessage(timeoutMs: number): Promise<Message | null> {
    return this.queue.next(timeoutMs);
  }

  ack(message: Message): void {
    this.acked += 1;
    message.ack();
  }

  async close(): Promise<void> {
    this.closed = true;
    this.queue.end(null);
  }

  async aclose(): Promise<void> {
    await this.close();
  }

  deliver(topic: string, payload: unknown = new Uint8Array(), retained = false): void {
    let body: Buffer;
    if (typeof payload === 'string') body = Buffer.from(payload, 'utf8');
    else if (payload instanceof Uint8Array) body = Buffer.from(payload);
    else body = Buffer.from(JSON.stringify(payload), 'utf8');
    this.queue.push({
      topic,
      payload: new Uint8Array(body),
      retained,
      ack: () => {
        /* the stub has no broker to acknowledge */
      },
    });
  }

  publications(topic?: string): Call[] {
    return this.calls.filter(
      (call) => call[0] === 'publish' && (topic === undefined || call[1] === topic),
    );
  }

  payloads(topic: string): Buffer[] {
    return this.publications(topic).map((call) => call[2] as Buffer);
  }
}

export interface JobDocument {
  v: number;
  job_id: string;
  project: string;
  task: string;
  tools: string;
  timeout_s: number;
  max_cost_usd: number;
  [key: string]: unknown;
}

export function job(jobId?: string, project = 'proj', over: Record<string, unknown> = {}): JobDocument {
  return {
    v: 1,
    job_id: jobId ?? crypto.randomUUID(),
    project,
    task: 'do the thing',
    tools: 'read,bash',
    timeout_s: 30,
    max_cost_usd: 1.0,
    ...over,
  } as JobDocument;
}

export function makeWorkspace(tmp: string): { work: string; state: string } {
  const work = path.join(tmp, 'work');
  const state = path.join(tmp, 'state');
  fs.mkdirSync(path.join(work, 'proj', 'logs'), { recursive: true });
  fs.mkdirSync(state, { recursive: true });
  return { work, state };
}

export interface MakeBridgeOptions extends Partial<Config> {
  client?: StubClient;
  work?: string;
  state?: string;
}

export function makeBridge(tmp: string, overrides: MakeBridgeOptions = {}): {
  bridge: bridge_mod.Bridge;
  client: StubClient;
  work: string;
  state: string;
} {
  const { client: suppliedClient, work: workOverride, state: stateOverride, ...cfgOverrides } = overrides;
  const workspace = makeWorkspace(tmp);
  const work = workOverride ?? workspace.work;
  const state = stateOverride ?? workspace.state;
  const cfg: Config = {
    ...defaultConfig(),
    work_root: work,
    state_dir: state,
    poll_s: 0.02,
    kill_margin_s: 0.25,
    reconcile_s: 0.05,
    heartbeat_s: 0.1,
    pi_run: STUB,
    env_extra: {},
  };
  Object.assign(cfg, cfgOverrides);
  if (cfgOverrides.env_extra !== undefined) cfg.env_extra = { ...cfgOverrides.env_extra };
  const client = suppliedClient ?? new StubClient();
  const bridge = new bridge_mod.Bridge(client, cfg);
  return { bridge, client, work, state };
}

export function makeTmp(prefix = 'pi-ts-'): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

export function sleep(seconds: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, seconds * 1000));
}

export async function waitUntil(
  predicate: () => boolean,
  timeout = 5.0,
  interval = 0.01,
): Promise<boolean> {
  const deadline = Date.now() + timeout * 1000;
  while (Date.now() < deadline) {
    if (predicate()) return true;
    await sleep(interval);
  }
  return false;
}

/** Wait for every job task the bridge created (including tasks created by tasks). */
export async function settle(bridge: bridge_mod.Bridge, timeout = 8.0): Promise<void> {
  const deadline = Date.now() + timeout * 1000;
  while (Date.now() < deadline) {
    const pending = [...bridge.tasks.values()];
    if (pending.length === 0) return;
    await Promise.allSettled(pending);
  }
  throw new Error('bridge jobs did not settle');
}

export function receiptOf(client: StubClient, jobId: string): Record<string, unknown> {
  const topic = bridge_mod.RESULT_PREFIX + jobId;
  const payloads = client.payloads(topic);
  if (payloads.length === 0) throw new Error(`no receipt published on ${topic}`);
  const doc: unknown = JSON.parse(payloads[payloads.length - 1].toString('utf8'));
  if (doc === null || typeof doc !== 'object' || Array.isArray(doc)) {
    throw new Error(`receipt on ${topic} is not an object`);
  }
  return doc as Record<string, unknown>;
}

export function receipts(client: StubClient, jobId: string): Record<string, unknown>[] {
  return client.payloads(bridge_mod.RESULT_PREFIX + jobId)
    .map((payload) => JSON.parse(payload.toString('utf8')) as Record<string, unknown>);
}

export function ledgerOf(bridge: bridge_mod.Bridge): Ledger {
  return bridge.ledger;
}
