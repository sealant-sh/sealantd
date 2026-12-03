// A spool claim's backlog can be far larger than the client's event queue. The client pauses the
// connection while the claim's events wait to be read, so a slow consumer gets every one, and an
// answer the consumer awaits mid-replay still comes. No daemon: a Duplex stands in that, as
// sealantd does, sends only as fast as the connection is read.

import { test } from "node:test";
import assert from "node:assert/strict";
import { Duplex } from "node:stream";
import type { Buffer } from "node:buffer";
import { setTimeout as sleep } from "node:timers/promises";

import { fromBinary } from "@bufbuild/protobuf";

import { SealantClient } from "@sealant/runtime-client";
import {
  ClientMessageSchema,
  ServerMessageSchema,
  create,
  encodeFrame,
  encodeServer,
  type ControlRequest,
} from "@sealant/runtime-protocol";

/** sealantd's per-connection outbound queue: what it holds ahead of the socket. */
const OUTBOUND = 256;

/**
 * Answers `events.claimSpooled` by sending `backlog` events, then the answer; answers anything
 * else at once, behind what its outbound queue already holds. It sends only while the client
 * reads, as sealantd's writer does.
 */
class SpoolingDaemon extends Duplex {
  readonly commands: string[] = [];
  #out: Uint8Array[] = [];
  #replay: { next: number; last: number; requestId: string } | undefined;
  #wanted = false;
  readonly #backlog: number;

  constructor(backlog: number) {
    super({ readableHighWaterMark: 64 * 1024 });
    this.#backlog = backlog;
  }

  _read(): void {
    this.#wanted = true;
    this.#pump();
  }

  _write(chunk: Buffer, _enc: BufferEncoding, cb: (e?: Error | null) => void): void {
    let rest = chunk;
    while (rest.length >= 4) {
      const len = rest.readUInt32BE(0);
      const msg = fromBinary(ClientMessageSchema, rest.subarray(4, 4 + len));
      rest = rest.subarray(4 + len);
      if (msg.message.case === "request") this.#request(msg.message.value);
    }
    this.#pump();
    cb();
  }

  #request(request: ControlRequest): void {
    const command = String(request.command?.command.case);
    this.commands.push(command);
    if (command === "eventsClaimSpooled") {
      this.#replay = { next: 1, last: this.#backlog, requestId: request.requestId };
    } else {
      this.#out.push(this.#answer(request.requestId, { case: undefined }));
    }
  }

  #pump(): void {
    while (this.#wanted) {
      while (this.#replay && this.#out.length < OUTBOUND) {
        const replay = this.#replay;
        if (replay.next <= replay.last) {
          this.#out.push(event(replay.next));
          replay.next += 1;
        } else {
          const events = BigInt(replay.last);
          this.#out.push(this.#answer(replay.requestId, { case: "spooledEventsReplayed", value: { events } }));
          this.#replay = undefined;
        }
      }
      const frame = this.#out.shift();
      if (frame === undefined) return;
      this.#wanted = this.push(frame);
    }
  }

  #answer(requestId: string, result: { case: undefined } | { case: "spooledEventsReplayed"; value: { events: bigint } }) {
    return encodeFrame(
      encodeServer(
        create(ServerMessageSchema, {
          message: {
            case: "response",
            value: { requestId, outcome: { outcome: { case: "ok", value: { result } } } },
          },
        }),
      ),
    );
  }
}

function event(sequence: number): Uint8Array {
  return encodeFrame(
    encodeServer(
      create(ServerMessageSchema, {
        message: {
          case: "event",
          value: {
            schemaVersion: 1,
            eventId: `evt_${sequence}`,
            runtimeId: "rt_earlier",
            sequence: BigInt(sequence),
            payload: { case: "ioChunk", value: { content: new Uint8Array(100) } },
          },
        },
      }),
    ),
  );
}

/** Read `count` events, a millisecond's pause every hundred, calling `at` after each. */
async function readSlowly(
  client: SealantClient,
  count: number,
  at: (read: number) => Promise<void> = async () => {},
): Promise<bigint[]> {
  const events = client.events();
  const sequences: bigint[] = [];
  while (sequences.length < count) {
    const next = await events.next();
    assert.equal(next.done, false);
    sequences.push(next.value.sequence);
    if (sequences.length % 100 === 0) await sleep(1);
    await at(sequences.length);
  }
  return sequences;
}

const BACKLOG = 12_000;
const inOrder = Array.from({ length: BACKLOG }, (_, i) => BigInt(i + 1));

test("a backlog larger than the event queue reaches a slow reader whole and in order", { timeout: 30000 }, async () => {
  const daemon = new SpoolingDaemon(BACKLOG);
  const client = SealantClient.fromStream(daemon);
  const claimed = client.claimSpooledEvents();
  const sequences = await readSlowly(client, BACKLOG);
  assert.equal(await claimed, BACKLOG);
  assert.deepEqual(sequences, inOrder);
  client.close();
});

test("an answer the reader awaits in the middle of a backlog still comes", { timeout: 30000 }, async () => {
  const daemon = new SpoolingDaemon(BACKLOG);
  const client = SealantClient.fromStream(daemon);
  const claimed = client.claimSpooledEvents();
  // As the ingester does: it acks a stored batch before it reads on.
  const sequences = await readSlowly(client, BACKLOG, async (read) => {
    if (read % 3000 === 0) await client.ackLiveEvents(BigInt(read));
  });
  assert.equal(await claimed, BACKLOG);
  assert.deepEqual(sequences, inOrder);
  assert.equal(daemon.commands.filter((c) => c === "eventsAckLive").length, 4);
  client.close();
});
