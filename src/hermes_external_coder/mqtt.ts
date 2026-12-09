/**
 * The house MQTT client — the wrapper that replaces ``house.py``.
 *
 * The broker contract is deliberately small: clean start, QoS 0/1, retain. Nothing above
 * this module may assume a durable subscription, because a job published while the bridge
 * is down is simply lost.
 *
 * Two things ``mqtt.js`` gets wrong by default, and this file fixes them:
 *
 * 1. ``protocolVersion`` defaults to 4, where a session expiry does not exist. It is set
 *    to 5 explicitly, and the session expiry to 0 so the clean-session promise holds.
 * 2. The library acknowledges a QoS 1 PUBLISH before an async handler has finished. With
 *    ``customHandleAcks`` the acknowledgement is captured instead, and only sent when the
 *    consumer calls ``ack()`` — the bridge does that after its ledger write is fsynced.
 */

import {
  connect as mqttConnect,
  ReasonCodes,
  type IClientOptions,
  type IConnackPacket,
  type MqttClient,
} from 'mqtt';

import { log, type Logger } from './config.ts';
import { jsonDumps } from './json.ts';

export const DEFAULT_TIMEOUT_S = 10.0;

export interface OutgoingOptions {
  qos?: 0 | 1 | 2;
  retain?: boolean;
}

/** One inbound PUBLISH, still unacknowledged. */
export interface Message {
  topic: string;
  payload: Uint8Array;
  /** True when the broker replayed this from its retained store. */
  retained: boolean;
  /** Send the PUBACK. Idempotent; a second call does nothing. */
  ack: () => void;
}

/** The surface the bridge and the caller use; a stub implements the same thing offline. */
export interface Client {
  publish(topic: string, payload?: Uint8Array | string, options?: OutgoingOptions): Promise<void>;
  /** Resolves only after the SUBACK, which is what makes publish-after-subscribe safe. */
  subscribe(topic: string, qos?: 0 | 1 | 2): Promise<void>;
  messages(): AsyncIterableIterator<Message>;
  /** One message, or null when ``timeoutMs`` passes first. */
  nextMessage(timeoutMs: number): Promise<Message | null>;
  /** Acknowledge an inbound QoS 1 message (a no-op for QoS 0 and for the stub). */
  ack(message: Message): void;
  close(): Promise<void>;
}

/**
 * An unbounded FIFO with one shared consumer.
 *
 * The bridge reads a message in two places — the heartbeat probe takes one, then the main
 * loop takes the rest — so the iterator is shared rather than created per call. A pull
 * that times out returns ``null`` and consumes nothing, which is why the probe cannot
 * swallow the first job that arrives a millisecond later.
 */
export class MessageQueue {
  #items: Message[] = [];
  #signal: { promise: Promise<void>; resolve: () => void } | null = null;
  #ended = false;
  #error: Error | null = null;
  #iterator: AsyncIterableIterator<Message> | null = null;

  push(message: Message): void {
    this.#items.push(message);
    this.#wake();
  }

  /** End the stream; an error makes the consumer's ``for await`` reject. */
  end(error?: Error | null): void {
    this.#ended = true;
    this.#error = error ?? null;
    this.#wake();
  }

  get ended(): boolean {
    return this.#ended;
  }

  #wake(): void {
    const signal = this.#signal;
    if (signal !== null) {
      this.#signal = null;
      signal.resolve();
    }
  }

  async next(timeoutMs?: number): Promise<Message | null> {
    const deadline = timeoutMs === undefined ? Number.POSITIVE_INFINITY : Date.now() + timeoutMs;
    for (;;) {
      const item = this.#items.shift();
      if (item !== undefined) return item;
      if (this.#ended) {
        if (this.#error !== null) throw this.#error;
        return null;
      }
      if (Date.now() >= deadline) return null;
      this.#signal ??= (() => {
        let resolve!: () => void;
        const promise = new Promise<void>((settle) => {
          resolve = settle;
        });
        return { promise, resolve };
      })();
      const signal = this.#signal;
      if (deadline === Number.POSITIVE_INFINITY) {
        await signal.promise;
        continue;
      }
      let timer: ReturnType<typeof setTimeout> | undefined;
      const timedOut = await Promise.race([
        signal.promise.then(() => false),
        new Promise<boolean>((resolve) => {
          timer = setTimeout(() => resolve(true), Math.max(0, deadline - Date.now()));
        }),
      ]);
      if (timer !== undefined) clearTimeout(timer);
      if (timedOut) {
        // Leave the queue untouched; waking the shared signal keeps other waiters honest.
        this.#wake();
        return null;
      }
    }
  }

  iterator(): AsyncIterableIterator<Message> {
    if (this.#iterator === null) {
      const queue = this;
      this.#iterator = {
        next: async () => {
          const message = await queue.next();
          return message === null
            ? { value: undefined, done: true }
            : { value: message, done: false };
        },
        return: async () => ({ value: undefined, done: true }),
        throw: async (error: unknown) => {
          throw error;
        },
        [Symbol.asyncIterator]() {
          return this;
        },
      } as AsyncIterableIterator<Message>;
    }
    return this.#iterator;
  }
}

export interface ConnectOptions {
  host?: string;
  port?: number;
  /** Connection timeout in seconds. */
  timeout?: number;
  /** First reconnect delay; doubled per failed attempt. Tests set it short. */
  reconnectBaseMs?: number;
  /** Reconnect delay ceiling; jitter is applied below it. */
  reconnectMaxMs?: number;
  /** The module logger by default; injectable so a test can read the close line. */
  logger?: Logger;
  /** Protocol version; production is 5, the offline broker fixture uses 4. */
  protocolVersion?: 4 | 5;
  /** Keepalive in seconds, sent to the broker and to mqtt.js's ping timer. */
  keepalive?: number;
}

/**
 * CONNACK reason codes that mean the broker refused the credentials (or refused to
 * accept this client id), rather than the transport failing. Only these stop the bridge.
 * The 4/5 entries are the MQTT 3.1.1 spellings, kept for completeness even though this
 * module asks for protocol 5.
 */
export const FATAL_CONNACK_CODES: ReadonlyMap<number, string> = new Map([
  [0x85, 'client identifier not valid'],
  [0x86, 'bad user name or password'],
  [0x87, 'not authorized'],
  [4, 'bad user name or password (MQTT 3.1.1)'],
  [5, 'not authorized (MQTT 3.1.1)'],
]);

/** The named fatal meaning of a CONNACK code, or null when it is not credentials. */
export function fatalConnackReason(code: unknown): string | null {
  return typeof code === 'number' ? (FATAL_CONNACK_CODES.get(code) ?? null) : null;
}

function errorCode(error: unknown): number | null {
  if (error === null || typeof error !== 'object') return null;
  const code = (error as { code?: unknown }).code;
  return typeof code === 'number' ? code : null;
}

function codeLabel(code: number): string {
  const name = (ReasonCodes as Record<number, string>)[code];
  return `0x${code.toString(16)}${name ? ` (${name})` : ''}`;
}

function safeJson(value: unknown): string {
  try {
    return jsonDumps(value ?? {});
  } catch {
    return '{}';
  }
}

/**
 * The narrow client surface the reconnect loop needs. Keeping it structural lets the
 * subscription restoration be unit-tested without opening a socket.
 */
interface SubscriptionTarget {
  connected: boolean;
  disconnecting?: boolean;
  reconnecting?: boolean;
  stream?: { destroyed?: boolean } | null;
  subscribeAsync(topic: string, opts: { qos: 0 | 1 | 2 }): Promise<unknown>;
  end(force?: boolean): unknown;
  reschedulePing?: (force?: boolean) => void;
}

function sessionUsable(client: SubscriptionTarget): boolean {
  return (
    client.connected &&
    client.disconnecting !== true &&
    client.reconnecting !== true &&
    client.stream?.destroyed !== true
  );
}

/**
 * Re-arm mqtt.js's keepalive timer after a (re)connect.
 *
 * mqtt.js arms it on CONNACK, but reconnecting must not inherit a timer that the old
 * session stopped. An explicit reschedule also gives a freshly restored subscription the
 * full keepalive window before the first PINGREQ.
 */
export function rearmKeepalive(client: SubscriptionTarget): void {
  if (sessionUsable(client)) client.reschedulePing?.(true);
}

/**
 * Restore the caller's subscriptions on a new connection.
 *
 * A closed socket is not a subscription failure: SUBSCRIBE on a connection that is
 * already gone either queues forever or fails with "Connection closed", and treating
 * that as if the session were live is how a bridge ends up connected with no
 * subscription. Skip closed connections, let the reconnect loop try the next one, and
 * never send SUBSCRIBE except while the socket is actually usable.
 */
export async function restoreSubscriptions(
  client: SubscriptionTarget,
  subscriptions: ReadonlyMap<string, 0 | 1 | 2>,
  logger: Logger,
): Promise<boolean> {
  if (!sessionUsable(client)) {
    logger.warning('mqtt resubscribe skipped: connection is already closing');
    return false;
  }
  try {
    for (const [topic, qos] of subscriptions) {
      if (!sessionUsable(client)) {
        logger.warning(
          `mqtt resubscribe interrupted: connection closed before subscribing to ${topic}`,
        );
        return false;
      }
      await client.subscribeAsync(topic, { qos });
    }
    rearmKeepalive(client);
    return true;
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    if (sessionUsable(client)) {
      logger.warning(`mqtt resubscribe failed: ${detail}; dropping this connection`);
      client.end(true);
    } else {
      logger.warning(
        `mqtt resubscribe interrupted: ${detail}; connection is already closing`,
      );
    }
    return false;
  }
}

function peerDescription(client: MqttClient, host: string, port: number): string {
  const stream = client.stream as unknown as {
    remoteAddress?: string;
    remotePort?: number;
    socket?: { remoteAddress?: string; remotePort?: number };
  };
  const socket = stream?.socket ?? stream;
  const address = socket?.remoteAddress;
  const remotePort = socket?.remotePort;
  if (typeof address === 'string' && address.length > 0) {
    return `${host}:${port} via ${address}:${remotePort ?? port}`;
  }
  return `${host}:${port}`;
}

interface Session {
  client: MqttClient;
  closed: Promise<void>;
  closeReason: () => string;
}

interface SessionFlag {
  current: boolean;
}

/**
 * Open a clean-session connection to the house broker.
 *
 * A transport drop is not fatal. After the first successful CONNACK the wrapper keeps one
 * consumer queue open and reconnects with jittered exponential backoff, restoring every
 * subscription the caller registered. Only an explicit CONNACK refusal of the credentials
 * ends the queue with an error (and therefore the bridge). A clean session means a job
 * published in the gap is still lost; the caller's republish loop is the recovery for it.
 */
export async function connect(options: ConnectOptions = {}): Promise<Client> {
  const host = options.host || process.env.MQTT_HOST || '127.0.0.1';
  const port = Number(options.port || process.env.MQTT_PORT || 1883);
  const timeoutMs = (options.timeout ?? DEFAULT_TIMEOUT_S) * 1000;
  const logger = options.logger ?? log;
  const reconnectBaseMs = Math.max(1, options.reconnectBaseMs ?? 500);
  const reconnectMaxMs = Math.max(reconnectBaseMs, options.reconnectMaxMs ?? 30_000);
  const queue = new MessageQueue();
  const subscriptions = new Map<string, 0 | 1 | 2>();
  let closing = false;
  let active: MqttClient | null = null;
  let pending: MqttClient | null = null;
  let retryTimer: ReturnType<typeof setTimeout> | null = null;
  let retryResolve: (() => void) | null = null;
  let attempt = 0;
  let everConnected = false;
  let firstPending = true;
  let resolveFirst!: () => void;
  let rejectFirst!: (error: Error) => void;
  const firstConnection = new Promise<void>((resolve, reject) => {
    resolveFirst = resolve;
    rejectFirst = reject;
  });

  /*
   * Put an inbound PUBLISH on the consumer queue and hold the library's completion
   * callback until ``ack()``. The callback gates mqtt.js's packet pump, so a deferred
   * acknowledgement also pauses *incoming* packets: not just the job's own PUBACK, but
   * every PINGRESP behind it. Holding one until an engine run ends therefore makes the
   * client kill a healthy connection at 1.5x the keepalive. The bridge must acknowledge
   * as soon as the job row is durably enqueued, before the engine starts.
   */
  const enqueue = (
    session: SessionFlag,
    topic: string,
    payload: Uint8Array | string,
    retained: boolean,
    send: () => void,
  ): void => {
    let acknowledged = false;
    const body = typeof payload === 'string'
      ? new Uint8Array(Buffer.from(payload, 'utf8'))
      : new Uint8Array(payload);
    queue.push({
      topic,
      payload: body,
      retained,
      ack: () => {
        if (acknowledged) return;
        acknowledged = true;
        if (!session.current) {
          logger.warning(`mqtt dropping ack for ${topic}: the message belongs to a closed session`);
          return;
        }
        send();
      },
    });
  };

  const settingsFor = (session: SessionFlag): IClientOptions => ({
    host,
    port,
    protocol: 'mqtt',
    // mqtt.js defaults to 4. Session expiry only exists in 5, and the contract says a
    // dropped session is not resumed — so ask for 5 and then throw the session away.
    protocolVersion: options.protocolVersion ?? 5,
    clean: true,
    ...(options.protocolVersion === 4 ? {} : { properties: { sessionExpiryInterval: 0 } }),
    // The wrapper owns reconnection so it can name the reason and apply real backoff.
    reconnectPeriod: 0,
    connectTimeout: timeoutMs,
    keepalive: options.keepalive ?? 60,
    clientId: process.env.PI_RUNNER_MQTT_CLIENT_ID || '',
    username: process.env.MQTT_USERNAME || '',
    password: process.env.MQTT_PASSWORD || '',
    /*
     * mqtt.js acknowledges a QoS 1 PUBLISH from inside its own handler. Capture the
     * acknowledgement instead; the consumer sends it with ``ack()`` once the work the
     * message caused is durable.
     *
     * The session flag is the session boundary: an ack for a message from a connection
     * that has since closed is dropped instead of being sent down the new socket. A
     * redelivered job on the new connection is a new PUBLISH with its own ack closure.
     */
    customHandleAcks: (topic, payload, packet, done) => {
      enqueue(session, topic, payload, Boolean(packet.retain), () => {
        // The library treats a numeric first argument as the PUBACK reason code.
        done(0);
      });
    },
  });

  const openSession = (): Promise<Session> => {
    const flag: SessionFlag = { current: false };
    const client = mqttConnect(settingsFor(flag));
    /*
     * mqtt.js only honours ``customHandleAcks`` for protocol 5. The offline broker
     * fixture speaks 3.1.1, so give that path the same deferred acknowledgement by
     * taking over ``handleMessage`` (the callback mqtt.js uses for the PUBACK). Without
     * this a protocol-4 session accepts the subscription and then never delivers a
     * message to the consumer queue.
     */
    if ((options.protocolVersion ?? 5) === 4) {
      const protocol4 = client as unknown as {
        handleMessage: (
          packet: { topic: string; payload: Buffer | string; retain?: boolean },
          callback: (error?: Error) => void,
        ) => void;
      };
      protocol4.handleMessage = (packet, callback) => {
        enqueue(flag, packet.topic, packet.payload, Boolean(packet.retain), () => callback());
      };
    }
    pending = client;
    let settled = false;
    let lastError: Error | null = null;
    let disconnectReason: string | null = null;
    let resolveClosed!: () => void;
    const closed = new Promise<void>((resolve) => {
      resolveClosed = resolve;
    });
    let resolveReady!: (session: Session) => void;
    let rejectReady!: (error: Error) => void;
    const ready = new Promise<Session>((resolve, reject) => {
      resolveReady = resolve;
      rejectReady = reject;
    });

    client.on('error', (error: Error) => {
      // Keep the error as the close reason; the connection loop decides whether a
      // CONNACK refusal is fatal and names the code in one place.
      lastError = error;
    });
    client.on('disconnect', (packet: { reasonCode?: number; properties?: unknown }) => {
      const code = Number(packet.reasonCode ?? 0);
      disconnectReason =
        `broker sent DISCONNECT reason=${codeLabel(code)} properties=${safeJson(packet.properties)}`;
    });
    client.on('close', () => {
      flag.current = false;
      if (pending === client) pending = null;
      resolveClosed();
      if (settled) return;
      settled = true;
      rejectReady(lastError ?? new Error('connection closed before CONNACK'));
    });
    client.once('connect', (packet: IConnackPacket) => {
      if (settled) return;
      settled = true;
      flag.current = true;
      const code = Number(
        packet.reasonCode ?? (packet as unknown as { returnCode?: number }).returnCode ?? 0,
      );
      logger.info(
        `mqtt connected peer=${peerDescription(client, host, port)} ` +
          `connack=${codeLabel(code)} properties=${safeJson(packet.properties)}`,
      );
      resolveReady({
        client,
        closed,
        closeReason: () => {
          if (disconnectReason !== null) return disconnectReason;
          if (lastError !== null) return lastError.message;
          return 'socket closed without a protocol reason';
        },
      });
    });
    return ready;
  };

  const waitRetry = (delayMs: number): Promise<boolean> => {
    if (closing) return Promise.resolve(true);
    return new Promise<boolean>((resolve) => {
      retryResolve = () => {
        retryResolve = null;
        resolve(true);
      };
      retryTimer = setTimeout(() => {
        retryTimer = null;
        retryResolve = null;
        resolve(closing);
      }, delayMs);
    });
  };

  const stopRetry = (): void => {
    if (retryTimer !== null) {
      clearTimeout(retryTimer);
      retryTimer = null;
    }
    const wake = retryResolve;
    retryResolve = null;
    if (wake !== null) wake();
  };

  const nextDelay = (): number => {
    const exponential = Math.min(reconnectMaxMs, reconnectBaseMs * 2 ** attempt);
    attempt += 1;
    // Jitter keeps a fleet of bridges from reconnecting in lockstep after a broker restart.
    return Math.max(1, Math.round(exponential * (0.75 + Math.random() * 0.5)));
  };

  const connectionLoop = async (): Promise<void> => {
    while (!closing) {
      let session: Session;
      try {
        session = await openSession();
      } catch (error) {
        const failure = error instanceof Error ? error : new Error(String(error));
        const refused = errorCode(failure);
        const fatal = fatalConnackReason(refused);
        if (fatal !== null) {
          logger.warning(
            `mqtt connection refused by broker reason=${codeLabel(refused as number)}: ${fatal}; not retrying`,
          );
          if (firstPending) {
            firstPending = false;
            rejectFirst(failure);
          } else if (!queue.ended) {
            // A refused credential after a good connection must end the consumer, not
            // loop forever: the bridge maps a rejected queue to exit 4.
            queue.end(failure);
          }
          return;
        }
        if (!everConnected) {
          // A startup failure still fails fast: the caller's contract is exit 4, and a
          // bridge that has never owned the subscription has no state worth preserving.
          if (firstPending) {
            firstPending = false;
            rejectFirst(failure);
          }
          return;
        }
        if (closing) return;
        const delay = nextDelay();
        logger.warning(`mqtt reconnect failed: ${failure.message}; retrying in ${delay}ms`);
        if (await waitRetry(delay)) return;
        continue;
      }

      active = session.client;
      everConnected = true;
      attempt = 0; // a successful CONNACK resets the backoff
      rearmKeepalive(session.client);
      await restoreSubscriptions(session.client, subscriptions, logger);
      if (firstPending) {
        firstPending = false;
        resolveFirst();
      }

      await session.closed;
      if (active === session.client) active = null;
      if (closing) return;
      const reason = session.closeReason();
      const delay = nextDelay();
      logger.warning(
        `mqtt connection lost peer=${host}:${port} reason=${reason}; ` +
          `reconnecting in ${delay}ms (attempt ${attempt})`,
      );
      if (await waitRetry(delay)) return;
    }
  };

  const loop = connectionLoop();
  await firstConnection;

  return {
    async publish(topic, payload = new Uint8Array(), options = {}) {
      const client = active;
      if (client === null || !client.connected) throw new Error('not connected to the broker');
      // publishAsync accepts string | Buffer; normalise the wrapper's Uint8Array too.
      const body = typeof payload === 'string' ? Buffer.from(payload, 'utf8') : Buffer.from(payload);
      await client.publishAsync(topic, body, {
        qos: options.qos ?? 1,
        retain: options.retain ?? false,
      });
    },
    async subscribe(topic, qos = 1) {
      subscriptions.set(topic, qos);
      const client = active;
      if (client === null || !client.connected) throw new Error('not connected to the broker');
      await client.subscribeAsync(topic, { qos });
    },
    messages() {
      return queue.iterator();
    },
    nextMessage(timeoutMs: number) {
      return queue.next(timeoutMs);
    },
    ack(message: Message) {
      message.ack();
    },
    async close() {
      if (closing) {
        await loop.catch(() => undefined);
        return;
      }
      closing = true;
      stopRetry();
      // There can briefly be two clients during a reconnect: the established one and the
      // one whose CONNACK is pending. End both, otherwise the survivor keeps a socket or
      // reconnect timer alive after close() returns.
      const clients = new Set<MqttClient>();
      if (active !== null) clients.add(active);
      if (pending !== null) clients.add(pending);
      await Promise.all(
        [...clients].map(async (client) => {
          try {
            await (client.connected ? client.endAsync(false) : client.endAsync(true));
          } catch {
            /* the socket may already be gone */
          }
        }),
      );
      queue.end(null);
      await loop.catch(() => undefined);
      // Retry can only have been armed before `closing` was set; clear it once more so a
      // successful close() never leaves a reconnect timer holding the event loop open.
      stopRetry();
    },
  };
}
