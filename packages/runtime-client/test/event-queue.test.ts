// The client's event queue is bounded, and says where events were lost. No daemon: an in-memory
// Duplex stands in for the connection and injects events and lag notices.

import { test } from "node:test";
import assert from "node:assert/strict";
import { Duplex } from "node:stream";
import type { Buffer } from "node:buffer";
import { setImmediate as tick } from "node:timers/promises";

import { EventsLaggedError, SealantClient } from "@sealant/runtime-client";
import {
  create,
  encodeFrame,
  encodeServer,
  ServerMessageSchema,
  type EventsLagged,
} from "@sealant/runtime-protocol";

class MockConn extends Duplex {
  _read(): void {}
  _write(_chunk: Buffer, _enc: BufferEncoding, cb: (e?: Error | null) => void): void {
    cb();
  }
  event(sequence: number, critical = false, output = 0): void {
    const payload = critical
      ? { case: "processExited" as const, value: { exitCode: 0 } }
      : output > 0
        ? { case: "ioChunk" as const, value: { content: new Uint8Array(output) } }
        : { case: "runtimeHeartbeat" as const, value: {} };
    const message = create(ServerMessageSchema, {
      message: {
        case: "event",
        value: {
          schemaVersion: 1,
          eventId: `evt_${sequence}`,
          runtimeId: "rt_test",
          sequence: BigInt(sequence),
          payload,
        },
      },
    });
    this.push(encodeFrame(encodeServer(message)));
  }
  lagged(value: Partial<EventsLagged>): void {
    const message = create(ServerMessageSchema, {
      message: { case: "eventsLagged", value },
    });
    this.push(encodeFrame(encodeServer(message)));
  }
}

async function read(iterator: AsyncIterator<{ sequence: bigint }>, count: number): Promise<bigint[]> {
  const sequences: bigint[] = [];
  for (let i = 0; i < count; i++) {
    const next = await iterator.next();
    assert.equal(next.done, false);
    sequences.push(next.value.sequence);
  }
  return sequences;
}

test("events nobody reads stop at the bound, and the iterator throws where they were dropped", async () => {
  const conn = new MockConn();
  const client = SealantClient.fromStream(conn, { maxQueuedEvents: 3 });
  for (let seq = 1; seq <= 5; seq++) conn.event(seq);
  await tick();

  const events = client.events();
  assert.deepEqual(await read(events, 3), [1n, 2n, 3n]);
  await assert.rejects(events.next(), (error: unknown) => {
    assert.ok(error instanceof EventsLaggedError);
    assert.equal(error.source, "client");
    assert.equal(error.missed, 2n);
    assert.equal(error.afterSequence, 3n);
    return true;
  });
  // Reading on starts after the gap.
  conn.event(6);
  assert.deepEqual(await read(client.events(), 1), [6n]);
  client.close();
});

test("a lag notice after which every critical event was re-sent is read past", async () => {
  const conn = new MockConn();
  const notices: EventsLagged[] = [];
  const client = SealantClient.fromStream(conn, { onEventsLagged: (lag) => notices.push(lag) });
  conn.event(1);
  conn.lagged({ missed: 40n, afterSequence: 1n, resent: 1n, resentAllCritical: true });
  conn.event(9, true);
  conn.event(42);
  await tick();
  assert.deepEqual(await read(client.events(), 3), [1n, 9n, 42n]);
  assert.equal(notices.length, 1);
  assert.equal(notices[0]?.missed, 40n);
  client.close();
});

test("a lag that may have lost a critical event throws at that point, also to a waiting reader", async () => {
  const conn = new MockConn();
  const client = SealantClient.fromStream(conn);
  const events = client.events();
  conn.event(1);
  assert.deepEqual(await read(events, 1), [1n]);

  // The reader is waiting when the notice arrives.
  const waiting = events.next();
  conn.lagged({ missed: 7n, afterSequence: 1n, resent: 0n, resentAllCritical: false });
  await assert.rejects(waiting, (error: unknown) => {
    assert.ok(error instanceof EventsLaggedError);
    assert.equal(error.source, "daemon");
    assert.equal(error.missed, 7n);
    assert.equal(error.afterSequence, 1n);
    return true;
  });

  // Queued behind events: the events come first.
  conn.event(9);
  conn.lagged({ missed: 3n, afterSequence: 9n, resentAllCritical: false });
  conn.event(13);
  await tick();
  assert.deepEqual(await read(events, 1), [9n]);
  await assert.rejects(events.next(), EventsLaggedError);
  assert.deepEqual(await read(client.events(), 1), [13n]);
  client.close();
});

test("unread events stop at the byte bound too, however few they are", async () => {
  const conn = new MockConn();
  // Room for two 4 KiB chunks of output, though the count bound allows thousands.
  const client = SealantClient.fromStream(conn, { maxQueuedEventBytes: 10 * 1024 });
  for (let seq = 1; seq <= 5; seq++) conn.event(seq, false, 4096);
  await tick();

  const events = client.events();
  assert.deepEqual(await read(events, 2), [1n, 2n]);
  await assert.rejects(events.next(), (error: unknown) => {
    assert.ok(error instanceof EventsLaggedError);
    assert.equal(error.source, "client");
    assert.equal(error.missed, 3n);
    return true;
  });
  // Reading frees the room again.
  conn.event(6, false, 4096);
  assert.deepEqual(await read(client.events(), 1), [6n]);
  client.close();
});

test("a bound that is not a positive integer is refused", () => {
  const conn = new MockConn();
  assert.throws(() => SealantClient.fromStream(conn, { maxQueuedEvents: 0 }), RangeError);
  assert.throws(() => SealantClient.fromStream(conn, { maxQueuedEventBytes: 0 }), RangeError);
});

test("an iterator returned while it waits leaves the next event and gap to another reader", async () => {
  const conn = new MockConn();
  const client = SealantClient.fromStream(conn, { livenessIntervalMs: Infinity });

  const stopped = client.events();
  const waiting = stopped.next();
  await stopped.return?.();
  assert.deepEqual(await waiting, { value: undefined, done: true });
  assert.deepEqual(await stopped.next(), { value: undefined, done: true });

  conn.event(1);
  conn.lagged({ missed: 2n, afterSequence: 1n, resentAllCritical: false });
  await tick();
  const events = client.events();
  assert.deepEqual(await read(events, 1), [1n]);
  await assert.rejects(events.next(), EventsLaggedError);
  client.close();
});
