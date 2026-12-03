// The frame decoder holds one partial frame between reads: what it keeps is the leftover's own
// bytes, never a view that pins the read (or the leftover-plus-read concatenation) it came from.
// Decoding is the same however the reads split the frames. No daemon: frames are built in memory.

import { test } from "node:test";
import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { setImmediate as tick } from "node:timers/promises";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";

import {
  FrameDecoder,
  create,
  encodeFrame,
  encodeServer,
  ServerMessageSchema,
  type ServerMessage,
} from "@sealant/runtime-protocol";

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;

/** A framed `stream` message carrying `size` bytes of data, each byte `fill`. */
function frame(channelId: string, seq: number, size: number, fill = seq & 0xff): Buffer {
  const message = create(ServerMessageSchema, {
    message: {
      case: "stream",
      value: { channelId, seq: BigInt(seq), payload: { case: "data", value: new Uint8Array(size).fill(fill) } },
    },
  });
  return encodeFrame(encodeServer(message));
}

/** The channel, seq and data of each decoded stream message, for comparing decodes. */
function summary(messages: ServerMessage[]): Array<[string, bigint, Buffer]> {
  return messages.map((message) => {
    assert.equal(message.message.case, "stream");
    const value = message.message.value;
    assert.equal(value.payload.case, "data");
    return [value.channelId, value.seq, Buffer.from(value.payload.value)];
  });
}

/** Feed `chunks` to a fresh decoder and summarise everything it decodes. */
function decodeAll(chunks: Buffer[]): Array<[string, bigint, Buffer]> {
  const decoder = new FrameDecoder();
  return chunks.flatMap((chunk) => summary(decoder.push(chunk)));
}

/** A chunk with its own ArrayBuffer, the way a socket read arrives: not a slice of the pool. */
function own(bytes: Buffer): Buffer {
  const copy = Buffer.allocUnsafeSlow(bytes.length);
  bytes.copy(copy);
  return copy;
}

async function collect(): Promise<void> {
  // A WeakRef's target survives until the job that made it ends, so let that job end first.
  await tick();
  gc();
  await tick();
  gc();
}

const FRAME = 64 * 1024;

test("decodes frames split across two reads, at every kind of boundary", () => {
  const a = frame("c", 1, 300);
  const b = frame("c", 2, 500);
  const expected = decodeAll([Buffer.concat([a, b])]);
  assert.equal(expected.length, 2);
  // Inside the first header, at its end, inside the body, on the frame boundary, inside the second header.
  for (const at of [1, 3, 4, 5, 150, a.length - 1, a.length, a.length + 2, a.length + 4]) {
    const whole = Buffer.concat([a, b]);
    assert.deepEqual(decodeAll([whole.subarray(0, at), whole.subarray(at)]), expected, `split at ${at}`);
  }
});

test("decodes many frames in one read", () => {
  const frames = Array.from({ length: 50 }, (_, i) => frame(`c${i % 3}`, i, 10 + i * 37));
  const decoded = decodeAll([Buffer.concat(frames)]);
  assert.equal(decoded.length, 50);
  decoded.forEach(([channelId, seq, data], i) => {
    assert.equal(channelId, `c${i % 3}`);
    assert.equal(seq, BigInt(i));
    assert.equal(data.length, 10 + i * 37);
  });
});

test("decodes a frame split across three reads, and one fed a byte at a time", () => {
  const big = frame("c", 7, FRAME);
  const expected = decodeAll([big]);
  const third = Math.floor(big.length / 3);
  assert.deepEqual(
    decodeAll([big.subarray(0, third), big.subarray(third, 2 * third), big.subarray(2 * third)]),
    expected,
  );
  const small = Buffer.concat([frame("c", 1, 20), frame("d", 2, 0), frame("c", 3, 5)]);
  const bytes = Array.from({ length: small.length }, (_, i) => small.subarray(i, i + 1));
  assert.deepEqual(decodeAll(bytes), decodeAll([small]));
});

test("decodes on after a read that ends exactly on a frame boundary", () => {
  const decoder = new FrameDecoder();
  const first = Buffer.concat([frame("c", 1, 100), frame("c", 2, 100)]);
  assert.equal(decoder.push(first).length, 2);
  const third = frame("c", 3, 100);
  assert.equal(decoder.push(third.subarray(0, 50)).length, 0);
  assert.deepEqual(summary(decoder.push(third.subarray(50))), decodeAll([third]));
  assert.deepEqual(decoder.push(Buffer.alloc(0)), []);
});

test("decodes the same however reads split the stream", () => {
  // Small, empty and multi-read frames, cut at random points (a fixed seed, so a failure repeats).
  let seed = 0x1422;
  const random = (n: number): number => {
    seed = (seed * 1103515245 + 12345) & 0x7fffffff;
    return seed % n;
  };
  const sizes = [0, 1, 3, 200, 5000, FRAME, 17, 0, 0, 70_000, 4, 1000];
  const stream = Buffer.concat(sizes.map((size, i) => frame(`c${i}`, i, size)));
  const expected = decodeAll([stream]);
  assert.equal(expected.length, sizes.length);
  for (let round = 0; round < 200; round++) {
    const cuts = new Set<number>();
    const count = 1 + random(40);
    // Mostly small reads in some rounds, to cut headers and short frames up.
    const span = round % 2 === 0 ? stream.length : 64;
    let at = 0;
    for (let i = 0; i < count; i++) cuts.add(round % 2 === 0 ? random(span) : (at += 1 + random(span)));
    const points = [0, ...[...cuts].filter((c) => c > 0 && c < stream.length).sort((x, y) => x - y), stream.length];
    const chunks = points.slice(1).map((end, i) => stream.subarray(points[i], end));
    // An empty read in the middle changes nothing either.
    chunks.splice(random(chunks.length), 0, Buffer.alloc(0));
    assert.deepEqual(decodeAll(chunks), expected, `round ${round}, cuts ${points.join(",")}`);
  }
});

test("still refuses a frame longer than its maximum, whole or with its header split", () => {
  const decoder = new FrameDecoder(1024);
  assert.throws(() => decoder.push(frame("c", 1, 2048).subarray(0, 4)), /exceeds maximum 1024/);
  const split = new FrameDecoder(1024);
  const ok = frame("c", 1, 10);
  const big = frame("c", 2, 2048);
  assert.equal(split.push(Buffer.concat([ok, big.subarray(0, 2)])).length, 1);
  assert.throws(() => split.push(big.subarray(2, 6)), /exceeds maximum 1024/);
});

test("keeps no read alive once the read is decoded, whole or with a leftover", async () => {
  const decoders: FrameDecoder[] = [];
  const reads: Array<{ label: string; ref: WeakRef<ArrayBufferLike> }> = [];
  const feed = (label: string, read: Buffer): void => {
    const decoder = new FrameDecoder();
    decoder.push(read);
    decoders.push(decoder);
    reads.push({ label, ref: new WeakRef(read.buffer) });
  };
  // Consumed whole: nothing is left over, and nothing of the read should be kept.
  feed("whole", own(Buffer.concat([frame("c", 1, FRAME), frame("c", 2, FRAME)])));
  // A frame and a 10-byte start of the next: only those 10 bytes should be kept.
  feed("leftover", own(Buffer.concat([frame("c", 1, FRAME), frame("c", 2, FRAME).subarray(0, 10)])));
  // A read that completes nothing: the decoder should not keep the whole read buffer it came in.
  feed("no frame done", own(Buffer.concat([frame("c", 1, FRAME), Buffer.alloc(FRAME)])).subarray(0, 100));
  await collect();
  for (const { label, ref } of reads) {
    assert.equal(ref.deref(), undefined, `${label}: the decoder still holds the read it was fed`);
  }
  assert.equal(decoders.length, 3);
});

test("holds one partial frame across reads, not the read and its leftover together", async () => {
  // The state the forward memory test caught: a leftover half frame is joined with the next read,
  // that read completes frames and ends 100 bytes into another. The decoder should then hold those
  // 100 bytes, where a view of the joined buffer holds about two frames.
  const COUNT = 16;
  const TAIL = 100;
  let decoders: FrameDecoder[] | undefined = ((): FrameDecoder[] => {
    const f2 = frame("c", 2, FRAME);
    const half = Math.floor(f2.length / 2);
    return Array.from({ length: COUNT }, () => {
      const decoder = new FrameDecoder();
      assert.equal(decoder.push(own(Buffer.concat([frame("c", 1, FRAME), f2.subarray(0, half)]))).length, 1);
      const next = own(Buffer.concat([f2.subarray(half), frame("c", 3, FRAME), frame("c", 4, FRAME).subarray(0, TAIL)]));
      assert.equal(decoder.push(next).length, 2);
      return decoder;
    });
  })();
  // What the decoders hold is what is freed when they go: measured that way, other garbage the
  // process collects meanwhile does not count.
  await collect();
  const held = process.memoryUsage().arrayBuffers;
  assert.equal(decoders.length, COUNT);
  decoders = undefined;
  await collect();
  const perDecoder = (held - process.memoryUsage().arrayBuffers) / COUNT;
  // One partial frame here is 100 bytes; a view of the joined read holds about two 64 KiB frames.
  assert.ok(perDecoder < FRAME / 4, `each decoder holds about ${Math.round(perDecoder)} bytes, for a ${TAIL}-byte leftover`);
});
