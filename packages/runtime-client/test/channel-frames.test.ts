// A channel's frames keep the sequence sealantd stamped on them, and a channel whose reader stops
// holds a bounded number of bytes: past its cap it fails with ChannelOverflowError and the client
// asks sealantd to stop sending, instead of growing without bound. No daemon: an in-memory Duplex
// answers the requests and injects the frames.

import { test } from "node:test";
import assert from "node:assert/strict";
import { Duplex } from "node:stream";
import { Buffer } from "node:buffer";
import { setImmediate as tick } from "node:timers/promises";

import { fromBinary } from "@bufbuild/protobuf";

import { ChannelOverflowError, SealantClient, type ChannelFrame } from "@sealant/runtime-client";
import {
  create,
  encodeFrame,
  encodeServer,
  ClientMessageSchema,
  ServerMessageSchema,
  type ControlRequest,
} from "@sealant/runtime-protocol";

const CHANNEL = "chan_s";

/** Answers `attachSession` with {@link CHANNEL} and every other request with `accepted`. */
class Daemon extends Duplex {
  readonly requests: ControlRequest[] = [];
  _read(): void {}
  _write(chunk: Buffer, _enc: BufferEncoding, cb: (e?: Error | null) => void): void {
    let rest = chunk;
    while (rest.length >= 4) {
      const len = rest.readUInt32BE(0);
      const msg = fromBinary(ClientMessageSchema, rest.subarray(4, 4 + len));
      rest = rest.subarray(4 + len);
      if (msg.message.case !== "request") continue;
      const request = msg.message.value;
      this.requests.push(request);
      const result =
        request.command?.command.case === "attachSession"
          ? ({
              case: "streamAttached",
              value: {
                channelId: CHANNEL,
                startSequence: 40n,
                firstAvailableSequence: 40n,
                nextSequence: 43n,
              },
            } as const)
          : ({ case: "accepted", value: {} } as const);
      const response = create(ServerMessageSchema, {
        message: {
          case: "response",
          value: { requestId: request.requestId, outcome: { outcome: { case: "ok", value: { result } } } },
        },
      });
      queueMicrotask(() => this.push(encodeFrame(encodeServer(response))));
    }
    cb();
  }
  data(seq: bigint, bytes: number): void {
    this.push(
      encodeFrame(
        encodeServer(
          create(ServerMessageSchema, {
            message: {
              case: "stream",
              value: {
                channelId: CHANNEL,
                seq,
                payload: { case: "data", value: new Uint8Array(bytes).fill(Number(seq % 256n)) },
              },
            },
          }),
        ),
      ),
    );
  }
  commands(): string[] {
    return this.requests.map((r) => String(r.command?.command.case));
  }
}

async function frames(iterator: AsyncIterator<ChannelFrame>, n: number): Promise<ChannelFrame[]> {
  const read: ChannelFrame[] = [];
  for (let i = 0; i < n; i++) {
    const next = await iterator.next();
    assert.equal(next.done, false);
    read.push(next.value);
  }
  return read;
}

test("frames keep their wire sequence, across a rotation gap and frames that came before the answer", async () => {
  const daemon = new Daemon();
  const client = SealantClient.fromStream(daemon);
  // Asked for 10; the journal had rotated up to 40 away.
  const attaching = client.attachSession("sess", { fromSequence: 10n });
  // Replay frames can arrive before the answer that names their channel.
  daemon.data(40n, 3);
  daemon.data(41n, 3);
  const { result, channel } = await attaching;
  assert.equal(result.startSequence, 40n);
  assert.equal(result.firstAvailableSequence, 40n);
  // A live frame after a gap the journal left.
  daemon.data(57n, 2);

  const read = await frames(channel.frames()[Symbol.asyncIterator](), 3);
  assert.deepEqual(
    read.map((f) => [f.seq, f.data.byteLength]),
    [
      [40n, 3],
      [41n, 3],
      [57n, 2],
    ],
  );
  // Plain iteration still yields the bytes alone.
  daemon.data(58n, 1);
  const bytes = await channel[Symbol.asyncIterator]().next();
  assert.deepEqual([...(bytes.value as Uint8Array)], [58]);
  client.close();
});

test("a reader that keeps up passes many times the cap through one channel", async () => {
  const daemon = new Daemon();
  const client = SealantClient.fromStream(daemon, { maxChannelInboundBytes: 1024 });
  const { channel } = await client.attachSession("sess");
  const iterator = channel.frames();
  for (let seq = 0n; seq < 40n; seq++) {
    daemon.data(seq, 512);
    daemon.data(seq + 1000n, 512);
    await tick();
    assert.ok(channel.queuedBytes <= 1024, `${channel.queuedBytes} queued`);
    await frames(iterator, 2);
  }
  assert.equal(channel.isClosed, false);
  assert.deepEqual(daemon.commands(), ["attachSession"]);
  client.close();
});

test("a reader that stops: the channel holds no more than its cap, then fails and is detached", async () => {
  const daemon = new Daemon();
  const client = SealantClient.fromStream(daemon, { maxChannelInboundBytes: 1024 });
  const { channel } = await client.attachSession("sess");
  // A noisy terminal nobody reads.
  for (let seq = 0n; seq < 64n; seq++) {
    daemon.data(seq, 256);
    await tick();
    assert.ok(channel.queuedBytes <= 1024, `${channel.queuedBytes} queued`);
  }
  const cause = await channel.closed;
  assert.equal(cause.kind, "error");
  assert.ok(cause.kind === "error" && cause.error instanceof ChannelOverflowError);
  assert.equal(channel.queuedBytes, 0, "what it held is let go");
  // The reader is told, not handed a stream that looks complete.
  await assert.rejects(channel.frames().next(), ChannelOverflowError);
  assert.deepEqual(await channel.frames().next(), { value: undefined, done: true });
  // sealantd is asked to stop sending on it.
  await tick();
  assert.deepEqual(daemon.commands(), ["attachSession", "detachSession"]);
  const detach = daemon.requests[1]!.command!.command as { value: { channelId: string } };
  assert.equal(detach.value.channelId, CHANNEL);

  // The connection works on: other requests and channels are unaffected.
  await client.closeSession("sess");
  client.close();
});

test("more frames before the answer than a channel may hold open it failed", async () => {
  const daemon = new Daemon();
  const client = SealantClient.fromStream(daemon, { maxChannelInboundBytes: 1024 });
  const attaching = client.attachSession("sess", { fromSequence: 0n });
  for (let seq = 0n; seq < 8n; seq++) daemon.data(seq, 256);
  const { channel } = await attaching;
  const cause = await channel.closed;
  assert.ok(cause.kind === "error" && cause.error instanceof ChannelOverflowError);
  await assert.rejects(channel[Symbol.asyncIterator]().next(), ChannelOverflowError);
  client.close();
});
