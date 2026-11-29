// A request that gets no answer gives up after its timeout or when its signal aborts. No daemon:
// an in-memory Duplex answers only the requests a test tells it to.

import { test } from "node:test";
import assert from "node:assert/strict";
import { Duplex } from "node:stream";
import type { Buffer } from "node:buffer";

import { fromBinary } from "@bufbuild/protobuf";

import { RequestTimeoutError, SealantClient } from "@sealant/runtime-client";
import {
  create,
  encodeFrame,
  encodeServer,
  ClientMessageSchema,
  ServerMessageSchema,
} from "@sealant/runtime-protocol";

/** Records each request it is sent, and answers one only when `answer` is called. */
class QuietConn extends Duplex {
  readonly requestIds: string[] = [];
  _read(): void {}
  _write(chunk: Buffer, _enc: BufferEncoding, cb: (e?: Error | null) => void): void {
    const msg = fromBinary(ClientMessageSchema, chunk.subarray(4, 4 + chunk.readUInt32BE(0)));
    if (msg.message.case === "request") this.requestIds.push(msg.message.value.requestId);
    cb();
  }
  answer(requestId: string): void {
    const response = create(ServerMessageSchema, {
      message: {
        case: "response",
        value: {
          schemaVersion: 1,
          requestId,
          outcome: { outcome: { case: "ok", value: { result: { case: "accepted", value: {} } } } },
        },
      },
    });
    this.push(encodeFrame(encodeServer(response)));
  }
}

test("a request with no answer rejects at its timeout, and a late answer changes nothing", async () => {
  const conn = new QuietConn();
  const client = SealantClient.fromStream(conn, { requestTimeoutMs: 20 });
  await assert.rejects(client.signalProcess("proc_1", 15), (error: unknown) => {
    assert.ok(error instanceof RequestTimeoutError);
    assert.equal(error.command, "signalProcess");
    assert.equal(error.timeoutMs, 20);
    return true;
  });
  conn.answer(conn.requestIds[0]!);

  // The connection still works, and one request can wait longer than the client's default.
  const next = client.request(
    { case: "signalProcess", value: { processId: "proc_1", signal: 15 } },
    { timeoutMs: 60_000 },
  );
  await new Promise((resolve) => setTimeout(resolve, 40));
  conn.answer(conn.requestIds[1]!);
  const response = await next;
  assert.equal(response.requestId, conn.requestIds[1]);
  client.close();
});

test("an aborted request rejects with the signal's reason, and one aborted first is not sent", async () => {
  const conn = new QuietConn();
  const client = SealantClient.fromStream(conn);
  const controller = new AbortController();
  const pending = client.request(
    { case: "runtimeHealth", value: {} },
    { signal: controller.signal },
  );
  controller.abort(new Error("caller gave up"));
  await assert.rejects(pending, { message: "caller gave up" });
  assert.equal(conn.requestIds.length, 1);

  await assert.rejects(
    client.request({ case: "runtimeHealth", value: {} }, { signal: controller.signal }),
    { message: "caller gave up" },
  );
  assert.equal(conn.requestIds.length, 1, "nothing more was sent");
  client.close();
});

test("a timeout that is not a positive integer or Infinity is refused", async () => {
  const conn = new QuietConn();
  assert.throws(() => SealantClient.fromStream(conn, { requestTimeoutMs: 0 }), RangeError);
  const client = SealantClient.fromStream(conn, { requestTimeoutMs: Infinity });
  await assert.rejects(
    client.request({ case: "runtimeHealth", value: {} }, { timeoutMs: -1 }),
    RangeError,
  );
  client.close();
});
