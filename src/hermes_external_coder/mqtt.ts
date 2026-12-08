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

import { connect as mqttConnect, type IClientOptions, type MqttClient } from 'mqtt';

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
}

/**
 * Open a clean-session connection to the house broker.
 *
 * Credentials come from the environment the compose service already sets. Reconnect is
 * off: the bridge treats a dropped session as fatal (exit 4) rather than pretending a job
 * published in the gap still exists.
 */
export async function connect(options: ConnectOptions = {}): Promise<Client> {
  const host = options.host || process.env.MQTT_HOST || '127.0.0.1';
  const port = Number(options.port || process.env.MQTT_PORT || 1883);
  const timeoutMs = (options.timeout ?? DEFAULT_TIMEOUT_S) * 1000;
  const queue = new MessageQueue();
  let closing = false;

  const client = await new Promise<MqttClient>((resolve, reject) => {
    const settings: IClientOptions = {
      host,
      port,
      protocol: 'mqtt',
      // mqtt.js defaults to 4. Session expiry only exists in 5, and the contract says a
      // dropped session is not resumed — so ask for 5 and then throw the session away.
      protocolVersion: 5,
      clean: true,
      properties: { sessionExpiryInterval: 0 },
      reconnectPeriod: 0,
      connectTimeout: timeoutMs,
      keepalive: 60,
      clientId: process.env.PI_RUNNER_MQTT_CLIENT_ID || '',
      username: process.env.MQTT_USERNAME || '',
      password: process.env.MQTT_PASSWORD || '',
      /*
       * mqtt.js acknowledges a QoS 1 PUBLISH from inside its own handler. Capture the
       * acknowledgement instead; the consumer sends it with ``ack()`` once the work the
       * message caused is durable.
       */
      customHandleAcks: (topic, payload, packet, done) => {
        let acknowledged = false;
        queue.push({
          topic,
          payload: new Uint8Array(payload),
          retained: Boolean(packet.retain),
          ack: () => {
            if (acknowledged) return;
            acknowledged = true;
            // The library treats a numeric first argument as the PUBACK reason code.
            done(0);
          },
        });
      },
    };

    const connected = mqttConnect(settings);
    connected.once('connect', () => resolve(connected));
    connected.once('error', (error: Error) => {
      if (connected.connected || closing) {
        queue.end(error);
        return;
      }
      connected.end(true);
      reject(error);
    });
    connected.on('close', () => {
      if (!closing) queue.end(null);
    });
  });

  return {
    async publish(topic, payload = new Uint8Array(), options = {}) {
      if (!client.connected) throw new Error('not connected to the broker');
      // publishAsync accepts string | Buffer; normalise the wrapper's Uint8Array too.
      const body = typeof payload === 'string' ? Buffer.from(payload, 'utf8') : Buffer.from(payload);
      await client.publishAsync(topic, body, {
        qos: options.qos ?? 1,
        retain: options.retain ?? false,
      });
    },
    async subscribe(topic, qos = 1) {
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
      closing = true;
      await client.endAsync(false);
      queue.end(null);
    },
  };
}
