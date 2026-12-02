// `events.live-ack.v1`: what the client sends when it claims as a live sink and acknowledges live
// events. No daemon: an in-memory Duplex records the requests, answers them, and injects lag.

import { test } from "node:test";
import assert from "node:assert/strict";
import { Duplex } from "node:stream";
import type { Buffer } from "node:buffer";
import { setImmediate as tick } from "node:timers/promises";

import { fromBinary } from "@bufbuild/protobuf";

import { SealantClient } from "@sealant/runtime-client";
import {
  ClientMessageSchema,
  ServerMessageSchema,
  create,
  encodeFrame,
  encodeServer,
  type ControlRequest,
  type EventsLagged,
} from "@sealant/runtime-protocol";

class FakeDaemon extends Duplex {
  readonly requests: ControlRequest[] = [];
  _read(): void {}
  _write(chunk: Buffer, _enc: BufferEncoding, cb: (e?: Error | null) => void): void {
    const msg = fromBinary(ClientMessageSchema, chunk.subarray(4, 4 + chunk.readUInt32BE(0)));
    if (msg.message.case === "request") {
      const request = msg.message.value;
      this.requests.push(request);
      const result =
        request.command?.command.case === "eventsClaimSpooled"
          ? { case: "spooledEventsReplayed" as const, value: { events: 0n } }
          : { case: undefined };
      const response = create(ServerMessageSchema, {
        message: {
          case: "response",
          value: {
            schemaVersion: request.schemaVersion,
            requestId: request.requestId,
            outcome: { outcome: { case: "ok", value: { result } } },
          },
        },
      });
      queueMicrotask(() => this.push(encodeFrame(encodeServer(response))));
    }
    cb();
  }
  lagged(value: Partial<EventsLagged>): void {
    this.push(
      encodeFrame(encodeServer(create(ServerMessageSchema, { message: { case: "eventsLagged", value } }))),
    );
  }
  /** The `lost` flag of each `events.ackLive` sent, in order. */
  acks(): Array<[bigint, boolean]> {
    return this.requests.flatMap((r) =>
      r.command?.command.case === "eventsAckLive"
        ? [[r.command.command.value.throughSequence, r.command.command.value.lost] as [bigint, boolean]]
        : [],
    );
  }
}

test("a live claim says so, and an ack after lost events says it lost some, once", async () => {
  const daemon = new FakeDaemon();
  const client = SealantClient.fromStream(daemon);
  try {
    await client.claimSpooledEvents({ liveAck: true });
    const claim = daemon.requests[0]?.command?.command;
    assert.equal(claim?.case, "eventsClaimSpooled");
    assert.equal(claim.value.liveAck, true);

    await client.ackLiveEvents(4n);
    // sealantd fell behind and re-sent every critical event: other events were still lost.
    daemon.lagged({ missed: 3n, afterSequence: 4n, resent: 0n, resentAllCritical: true });
    await tick();
    await client.ackLiveEvents(9n);
    await client.ackLiveEvents(12n);
    assert.deepEqual(daemon.acks(), [
      [4n, false],
      [9n, true],
      [12n, false],
    ]);
  } finally {
    client.close();
  }
});
