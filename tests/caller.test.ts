/** A publish the broker refuses is exit 4, not a wait for a receipt that cannot come. */

import test from 'node:test';
import assert from 'node:assert/strict';

import { async_main } from '../src/hermes_external_coder/caller.ts';
import { MessageQueue, type Client, type Message, type OutgoingOptions } from '../src/hermes_external_coder/mqtt.ts';

class RefusingClient implements Client {
  queue = new MessageQueue();
  closed = false;

  async publish(
    _topic: string,
    _payload: Uint8Array | string = new Uint8Array(),
    _options: OutgoingOptions = {},
  ): Promise<void> {
    throw new Error('not authorised');
  }

  async subscribe(_topic: string, _qos: 0 | 1 | 2 = 1): Promise<void> {
    /* the subscription itself succeeds; the publish is what the broker refuses */
  }

  messages(): AsyncIterableIterator<Message> {
    return this.queue.iterator();
  }

  nextMessage(timeoutMs: number): Promise<Message | null> {
    return this.queue.next(timeoutMs);
  }

  ack(message: Message): void {
    message.ack();
  }

  async close(): Promise<void> {
    this.closed = true;
    this.queue.end(null);
  }
}

test('broker_refusal_exits_4', async () => {
  const client = new RefusingClient();
  const code = await async_main(
    { project: 'proj', task: 'do the thing', timeout: 1 },
    { connect: async () => client },
  );
  assert.equal(code, 4);
  assert.equal(client.closed, true);
});
