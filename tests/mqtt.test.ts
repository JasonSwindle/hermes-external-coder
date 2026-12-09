/** Real-socket MQTT behaviour: reconnects on a drop, stops only on credential refusal. */

import net from 'node:net';
import type { AddressInfo } from 'node:net';
import test from 'node:test';
import assert from 'node:assert/strict';

import { Aedes, type Client as BrokerClient } from 'aedes';

import {
  connect,
  fatalConnackReason,
  restoreSubscriptions,
  type Client,
} from '../src/hermes_external_coder/mqtt.ts';
import { Logger, log } from '../src/hermes_external_coder/config.ts';
import * as support from './support.ts';
import { job, makeTmp, sleep, waitUntil } from './support.ts';

interface StartedBroker {
  broker: Aedes;
  server: net.Server;
  port: number;
  readyClients: BrokerClient[];
  subscriptions: Map<string, number>;
  /** Topics each broker-side client subscribed to, keyed by that connection. */
  subscriptionsByClient: Map<BrokerClient, Set<string>>;
  published: Map<string, number>;
  /** PINGREQ timestamps, one entry per packet the broker actually received. */
  pings: number[];
  close(): Promise<void>;
}

async function startBroker(
  options: ConstructorParameters<typeof Aedes>[0] = {},
): Promise<StartedBroker> {
  const broker = await Aedes.createBroker(options);
  const server = net.createServer(broker.handle);
  await new Promise<void>((resolve, reject) => {
    const onError = (error: Error): void => {
      server.off('listening', onListening);
      reject(error);
    };
    const onListening = (): void => {
      server.off('error', onError);
      resolve();
    };
    server.once('error', onError);
    server.once('listening', onListening);
    server.listen(0, '127.0.0.1');
  });
  const port = (server.address() as AddressInfo).port;
  const readyClients: BrokerClient[] = [];
  const subscriptions = new Map<string, number>();
  const subscriptionsByClient = new Map<BrokerClient, Set<string>>();
  const published = new Map<string, number>();
  const pings: number[] = [];
  broker.on('clientReady', (client) => {
    readyClients.push(client);
    subscriptionsByClient.set(client, new Set());
  });
  broker.on('ping', () => {
    pings.push(Date.now());
  });
  broker.on('subscribe', (subs, client) => {
    const perClient = subscriptionsByClient.get(client) ?? new Set<string>();
    subscriptionsByClient.set(client, perClient);
    for (const sub of subs) {
      subscriptions.set(sub.topic, (subscriptions.get(sub.topic) ?? 0) + 1);
      perClient.add(sub.topic);
    }
  });
  broker.on('publish', (packet) => {
    published.set(packet.topic, (published.get(packet.topic) ?? 0) + 1);
  });
  return {
    broker,
    server,
    port,
    readyClients,
    subscriptions,
    subscriptionsByClient,
    published,
    pings,
    async close() {
      await new Promise<void>((resolve) => broker.close(() => resolve()));
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

function captureLog(): { lines: string[]; restore: () => void } {
  const lines: string[] = [];
  const previousSink = log.sink;
  const previousStyle = log.style;
  const previousLevel = log.level;
  log.sink = (line) => lines.push(line);
  log.style = 'access';
  log.setLevel('DEBUG');
  return {
    lines,
    restore() {
      log.sink = previousSink;
      log.style = previousStyle;
      log.setLevel(previousLevel);
    },
  };
}

async function nextReceipt(client: Client, jobId: string, timeoutMs = 8000): Promise<Record<string, unknown> | null> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const message = await client.nextMessage(Math.max(1, deadline - Date.now()));
    if (message === null) return null;
    client.ack(message);
    const receipt = JSON.parse(Buffer.from(message.payload).toString('utf8')) as Record<string, unknown>;
    if (receipt.job_id === jobId && (receipt.state === 'ok' || receipt.state === 'error')) {
      return receipt;
    }
  }
  return null;
}

test('transport_drop_reconnects_and_a_job_published_after_it_runs', async () => {
  const broker = await startBroker();
  const captured = captureLog();
  const tmp = makeTmp();
  let bridgeClient: Client | null = null;
  let publisher: Client | null = null;
  let bridge: support.bridge_mod.Bridge | null = null;
  let run: Promise<number> | null = null;
  const connections = (): number =>
    captured.lines.filter((line) => line.includes('mqtt connected')).length;
  try {
    bridgeClient = await connect({
      host: '127.0.0.1',
      port: broker.port,
      reconnectBaseMs: 25,
      reconnectMaxMs: 100,
      protocolVersion: 4,
    });
    bridge = support.makeBridge(tmp, {
      client: bridgeClient as unknown as support.StubClient,
      env_extra: {},
    }).bridge;
    run = bridge.run({ force: true });

    // Wait for the bridge's *main* consume loop, not just its first subscribe: run()
    // subscribes the job topic before it publishes a heartbeat and starts the loop. A
    // drop in that gap would hit a half-started bridge, which is not what this test is
    // about. The second heartbeat means heartbeat_loop() is running, so the consume loop
    // has been entered as well.
    const bridgeReady = await waitUntil(
      () =>
        broker.subscriptions.get(support.bridge_mod.JOB_TOPIC) === 1 &&
        (broker.published.get(support.bridge_mod.HEARTBEAT_TOPIC) ?? 0) >= 2,
    );
    assert.ok(
      bridgeReady,
      'bridge readiness: the job subscription or the second heartbeat never happened before the drop',
    );
    assert.equal(connections(), 1, 'bridge readiness: the first connect event never happened');

    // Step 1: force a plain transport drop. The broker stays up; only this socket closes.
    for (const client of [...broker.readyClients]) client.close();
    const dropObserved = await waitUntil(() =>
      captured.lines.some((line) => line.includes('mqtt connection lost')),
    );
    assert.ok(
      dropObserved,
      'forced drop: the transport drop was never observed (no "mqtt connection lost" log line)',
    );

    // Step 2: the wrapper must reconnect and emit a second connect.
    const secondConnect = await waitUntil(() => connections() >= 2);
    assert.ok(
      secondConnect,
      'second connect: the reconnect after the forced drop never produced another connect event',
    );
    const resubscribed = await waitUntil(
      () =>
        broker.subscriptions.get(support.bridge_mod.JOB_TOPIC) === 2 &&
        broker.subscriptionsByClient
          .get(broker.readyClients[broker.readyClients.length - 1])
          ?.has(support.bridge_mod.JOB_TOPIC) === true,
    );
    assert.ok(
      resubscribed,
      'second connect: the job subscription was not restored on the new connection',
    );

    // Step 3: a job published after the reconnect must be consumed and receipted.
    publisher = await connect({ host: '127.0.0.1', port: broker.port, protocolVersion: 4 });
    const doc = job();
    const jobId = String(doc.job_id);
    await publisher.subscribe(support.bridge_mod.RESULT_PREFIX + jobId, 1);
    try {
      await publisher.publish(
        support.bridge_mod.JOB_TOPIC,
        Buffer.from(JSON.stringify(doc), 'utf8'),
        { qos: 1 },
      );
    } catch (error) {
      throw new Error(
        `publish after reconnect: the job could not be published (${error instanceof Error ? error.message : String(error)})`,
      );
    }
    const receipt = await nextReceipt(publisher, jobId);
    assert.ok(
      receipt !== null,
      'receipt after reconnect: the job published after the second connect never produced a receipt',
    );
    assert.equal(receipt.state, 'ok', JSON.stringify(receipt));
    assert.ok(!captured.lines.some((line) => line.includes('session ended')));

    bridge.stop();
    await bridgeClient.close();
    assert.equal(await run, 0);
  } finally {
    bridge?.stop();
    if (publisher !== null) await publisher.close().catch(() => undefined);
    if (bridgeClient !== null) await bridgeClient.close().catch(() => undefined);
    if (run !== null) await run.catch(() => undefined);
    captured.restore();
    await broker.close();
  }
});

test('keepalive_pingreq_reaches_the_broker_within_the_keepalive_window', async () => {
  const keepaliveSeconds = 1;
  const broker = await startBroker();
  const captured = captureLog();
  let client: Client | null = null;
  try {
    client = await connect({
      host: '127.0.0.1',
      port: broker.port,
      protocolVersion: 4,
      keepalive: keepaliveSeconds,
      reconnectBaseMs: 25,
      reconnectMaxMs: 100,
    });
    const connectedAt = Date.now();
    const pinged = await waitUntil(() => broker.pings.length > 0, keepaliveSeconds * 2.5);
    assert.ok(
      pinged,
      `no PINGREQ reached the broker within ${keepaliveSeconds * 2.5}s of a ${keepaliveSeconds}s keepalive`,
    );
    const elapsed = broker.pings[0] - connectedAt;
    assert.ok(
      elapsed <= keepaliveSeconds * 1000 + 750,
      `first PINGREQ arrived ${elapsed}ms after CONNACK; the keepalive window is ${keepaliveSeconds}s`,
    );
    assert.equal(broker.readyClients.length, 1, 'the ping must not be caused by a reconnect');
    assert.ok(
      !captured.lines.some((line) => line.includes('mqtt connection lost')),
      'the client dropped its connection while waiting for the keepalive ping',
    );
  } finally {
    captured.restore();
    if (client !== null) await client.close().catch(() => undefined);
    await broker.close();
  }
});

test('bridge_keepalive_survives_a_job_that_outlives_the_window', async () => {
  // The measured failure mode: a QoS 1 PUBLISH whose handler callback is held gates
  // mqtt.js's packet pump, so PINGRESP cannot be parsed and the client kills itself at
  // 1.5 times the keepalive. The bridge must therefore acknowledge from its durable
  // queue, not after the engine run.
  const keepaliveSeconds = 1;
  const broker = await startBroker();
  const captured = captureLog();
  const tmp = makeTmp();
  let bridgeClient: Client | null = null;
  let publisher: Client | null = null;
  let bridge: support.bridge_mod.Bridge | null = null;
  let run: Promise<number> | null = null;
  try {
    bridgeClient = await connect({
      host: '127.0.0.1',
      port: broker.port,
      protocolVersion: 4,
      keepalive: keepaliveSeconds,
      reconnectBaseMs: 25,
      reconnectMaxMs: 100,
    });
    const runningBridge = support.makeBridge(tmp, {
      client: bridgeClient as unknown as support.StubClient,
      heartbeat_s: 5.0,
      env_extra: {},
    }).bridge;
    bridge = runningBridge;
    run = runningBridge.run({ force: true });
    const bridgeReady = await waitUntil(
      () =>
        broker.subscriptions.get(support.bridge_mod.JOB_TOPIC) === 1 &&
        (broker.published.get(support.bridge_mod.HEARTBEAT_TOPIC) ?? 0) >= 1,
    );
    assert.ok(bridgeReady, 'bridge readiness: the job subscription never happened');

    publisher = await connect({ host: '127.0.0.1', port: broker.port, protocolVersion: 4 });
    const doc = job(undefined, 'proj', { task: 'sleep=3', timeout_s: 10 });
    const jobId = String(doc.job_id);
    await publisher.subscribe(support.bridge_mod.RESULT_PREFIX + jobId, 1);
    await publisher.publish(
      support.bridge_mod.JOB_TOPIC,
      Buffer.from(JSON.stringify(doc), 'utf8'),
      { qos: 1 },
    );
    const started = await waitUntil(() => runningBridge.tasks.size > 0, 2.0);
    assert.ok(started, 'the job never entered the engine');
    const pingsBefore = broker.pings.length;

    // 1.7s is past 1.5 x keepalive but before the 3s engine run finishes. If the PUBACK
    // waited for the engine, the unparsed PINGRESP would have killed this connection.
    await sleep(1.7);
    assert.ok(runningBridge.tasks.size > 0, 'the 3s engine run must still be in flight');
    assert.ok(
      broker.pings.length > pingsBefore,
      'the broker received no PINGREQ while the unacknowledged job was running',
    );
    assert.equal(
      captured.lines.filter((line) => line.includes('mqtt connection lost')).length,
      0,
      'the client self-killed during the job instead of acknowledging from its durable queue',
    );
    assert.equal(broker.readyClients.length, 2, 'the bridge socket must not have reconnected');

    const receipt = await nextReceipt(publisher, jobId, 8000);
    assert.ok(receipt !== null, 'the long job never produced a receipt');
    assert.equal(receipt.state, 'ok', JSON.stringify(receipt));

    bridge.stop();
    await bridgeClient.close();
    assert.equal(await run, 0);
  } finally {
    bridge?.stop();
    if (publisher !== null) await publisher.close().catch(() => undefined);
    if (bridgeClient !== null) await bridgeClient.close().catch(() => undefined);
    if (run !== null) await run.catch(() => undefined);
    captured.restore();
    await broker.close();
  }
});

test('credential_refusal_is_fatal_and_not_retried', async () => {
  let attempts = 0;
  const broker = await startBroker({
    authenticate: (_client, _username, _password, done) => {
      attempts += 1;
      done(null, false);
    },
  });
  const captured = captureLog();
  try {
    await assert.rejects(
      connect({
        host: '127.0.0.1',
        port: broker.port,
        reconnectBaseMs: 10,
        reconnectMaxMs: 20,
        protocolVersion: 4,
      }),
      /not authorized/i,
    );
    // Give a retry loop every chance to prove it is not running.
    await sleep(0.25);
    assert.equal(attempts, 1, 'credentials are not worth retrying');
    assert.ok(
      captured.lines.some(
        (line) => line.includes('connection refused by broker') && line.includes('not authorized'),
      ),
    );
  } finally {
    captured.restore();
    await broker.close();
  }
});

test('resubscribe_never_issues_subscribe_on_a_connection_that_is_not_connected', async () => {
  const logger = new Logger('mqtt-test');
  const warnings: string[] = [];
  logger.sink = (line) => warnings.push(line);
  const subscriptions = new Map<string, 0 | 1 | 2>([
    ['pi/jobs', 1],
    ['pi/worker/status', 1],
  ]);

  const sent: string[] = [];
  let ended = false;
  let rearmed = false;
  let connected = true;
  const client = {
    get connected(): boolean {
      return connected;
    },
    disconnecting: false,
    reconnecting: false,
    stream: { destroyed: false },
    async subscribeAsync(topic: string): Promise<void> {
      sent.push(topic);
      // The socket closes after the first SUBACK, before the second topic.
      connected = false;
    },
    end(): void {
      ended = true;
    },
    reschedulePing(): void {
      rearmed = true;
    },
  };

  const restored = await restoreSubscriptions(client, subscriptions, logger);
  assert.equal(restored, false);
  assert.deepEqual(sent, ['pi/jobs'], 'a closed connection must not receive another SUBSCRIBE');
  assert.equal(ended, false, 'an already-closing connection must not be ended again');
  assert.equal(rearmed, false, 'a closed connection has no ping timer to re-arm');
  assert.ok(warnings.some((line) => line.includes('connection closed before subscribing')));

  // Starting from an already closed connection: subscribeAsync is never called at all.
  connected = false;
  sent.length = 0;
  warnings.length = 0;
  const skipped = await restoreSubscriptions(client, subscriptions, logger);
  assert.equal(skipped, false);
  assert.equal(sent.length, 0, 'no SUBSCRIBE may be issued while the client is not connected');
  assert.ok(warnings.some((line) => line.includes('resubscribe skipped')));

  // A usable connection restores every subscription and re-arms the ping timer.
  connected = true;
  rearmed = false;
  const healthy = {
    connected: true,
    disconnecting: false,
    reconnecting: false,
    stream: { destroyed: false },
    async subscribeAsync(topic: string, opts: { qos: 0 | 1 | 2 }): Promise<void> {
      sent.push(`${topic}:${opts.qos}`);
    },
    end(): void {
      ended = true;
    },
    reschedulePing(): void {
      rearmed = true;
    },
  };
  assert.equal(await restoreSubscriptions(healthy, subscriptions, logger), true);
  assert.deepEqual(sent, ['pi/jobs:1', 'pi/worker/status:1']);
  assert.equal(rearmed, true, 'a restored connection must have its keepalive timer re-armed');
});

test('fatal_connack_codes_are_named_explicitly', () => {
  for (const code of [0x85, 0x86, 0x87, 4, 5]) {
    assert.ok(fatalConnackReason(code) !== null, `0x${code.toString(16)} must be fatal`);
  }
  for (const code of [0, 1, 2, 3, 0x80, 0x88, 129]) {
    assert.equal(fatalConnackReason(code), null, `0x${code.toString(16)} must not be fatal`);
  }
});
