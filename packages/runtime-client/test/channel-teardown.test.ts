// What happens to a channel once the client is done with it: frames sealantd still sends for it
// are dropped rather than held for the life of the client, sealantd is told to stop, and an
// attached exec takes input only when sealantd feeds it to stdin. Also how the client notices a
// connection that went silent. No daemon: an in-memory Duplex answers the requests.

import { test } from "node:test";
import assert from "node:assert/strict";
import { Duplex } from "node:stream";
import { Buffer } from "node:buffer";
import { setImmediate as tick, setTimeout as sleep } from "node:timers/promises";

import { fromBinary } from "@bufbuild/protobuf";

import {
  ConnectionLostError,
  EXEC_ATTACH_STDIN_CAPABILITY,
  RequestTimeoutError,
  SealantClient,
} from "@sealant/runtime-client";
import {
  create,
  encodeFrame,
  encodeServer,
  ClientMessageSchema,
  ServerMessageSchema,
  type ClientMessage,
  type ControlRequest,
} from "@sealant/runtime-protocol";

type Result = NonNullable<
  NonNullable<NonNullable<Parameters<typeof create<typeof ServerMessageSchema>>[1]>["message"]>
>;

/**
 * Answers each request: `attachSession` with the channel named in {@link Daemon.channel},
 * `exec` with an attached process on it, `runtimeGetCapabilities` with {@link Daemon.supports},
 * the rest `accepted`. `silent` answers nothing; `held` keeps answers back until released.
 */
class Daemon extends Duplex {
  readonly requests: ControlRequest[] = [];
  readonly streams: ClientMessage[] = [];
  channel = "chan_a";
  supports: string[] = [];
  silent = false;
  held: Array<() => void> | undefined;
  _read(): void {}
  _write(chunk: Buffer, _enc: BufferEncoding, cb: (e?: Error | null) => void): void {
    let rest = chunk;
    while (rest.length >= 4) {
      const len = rest.readUInt32BE(0);
      const msg = fromBinary(ClientMessageSchema, rest.subarray(4, 4 + len));
      rest = rest.subarray(4 + len);
      if (msg.message.case !== "request") {
        this.streams.push(msg);
        continue;
      }
      const request = msg.message.value;
      this.requests.push(request);
      if (this.silent) continue;
      const answer = () => this.push(encodeFrame(encodeServer(this.#answer(request))));
      if (this.held) this.held.push(answer);
      else queueMicrotask(answer);
    }
    cb();
  }
  #answer(request: ControlRequest) {
    const command = request.command?.command.case;
    const channelId = this.channel;
    const result =
      command === "attachSession"
        ? ({ case: "streamAttached", value: { channelId } } as const)
        : command === "exec"
          ? ({ case: "processAttached", value: { processId: "proc_1", pid: 7, pgid: 7, channelId } } as const)
          : command === "openForward"
            ? ({ case: "forwardOpened", value: { channelId } } as const)
          : command === "runtimeGetCapabilities"
            ? ({ case: "capabilities", value: { supports: this.supports } } as const)
            : ({ case: "accepted", value: {} } as const);
    return create(ServerMessageSchema, {
      message: {
        case: "response",
        value: { requestId: request.requestId, outcome: { outcome: { case: "ok", value: { result } } } },
      },
    } as { message: Result });
  }
  release(): void {
    for (const answer of this.held?.splice(0) ?? []) answer();
    this.held = undefined;
  }
  data(channelId: string, seq: bigint, bytes = 4): void {
    this.push(
      encodeFrame(
        encodeServer(
          create(ServerMessageSchema, {
            message: {
              case: "stream",
              value: { channelId, seq, payload: { case: "data", value: new Uint8Array(bytes) } },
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

/** Whether a channel opened now for `channelId` is handed any frame that came before it. */
async function heldFor(client: SealantClient, channelId: string): Promise<boolean> {
  const channel = client.openChannel(channelId);
  const next = channel.frames().next();
  const first = await Promise.race([next.then(() => true), sleep(20).then(() => false)]);
  channel.destroy();
  return first;
}

test("a channel destroyed here is detached on sealantd once, and what it still sends is dropped", async () => {
  const daemon = new Daemon();
  const client = SealantClient.fromStream(daemon);
  const { channel } = await client.attachSession("sess");
  channel.destroy();
  // Output already on its way when the client let the channel go, ahead of the detach's answer.
  daemon.data("chan_a", 1n, 1024);
  daemon.data("chan_a", 2n, 1024);
  await tick();
  assert.deepEqual(daemon.commands(), ["attachSession", "detachSession"]);
  assert.equal(await heldFor(client, "chan_a"), false, "late frames were kept for an opener");
  client.close();
});

test("a forward sealantd ended is still closed there, once", async () => {
  const daemon = new Daemon();
  daemon.channel = "chan_fwd";
  const client = SealantClient.fromStream(daemon);
  const { channel } = await client.openForward({ host: "127.0.0.1", port: 80, protocol: "tcp" });
  // The target closed first: sealantd sends the End. An older sealantd then keeps the forward,
  // and its socket, until the client closes it.
  daemon.push(
    encodeFrame(
      encodeServer(
        create(ServerMessageSchema, {
          message: { case: "stream", value: { channelId: "chan_fwd", seq: 0n, payload: { case: "end", value: {} } } },
        }),
      ),
    ),
  );
  const cause = await channel.closed;
  assert.equal(cause.kind, "remote");
  await tick();
  assert.deepEqual(daemon.commands(), ["openForward", "closeForward"]);
  client.close();
});

test("detachSession detaches once, though it also tears the channel down here", async () => {
  const daemon = new Daemon();
  const client = SealantClient.fromStream(daemon);
  const { result } = await client.attachSession("sess");
  await client.detachSession(result.channelId);
  await tick();
  assert.deepEqual(daemon.commands(), ["attachSession", "detachSession"]);
  client.close();
});

test("a channel sealantd opens after its request gave up is closed, and its frames dropped", async () => {
  const daemon = new Daemon();
  const client = SealantClient.fromStream(daemon);
  daemon.held = [];
  await assert.rejects(
    client.request({ case: "attachSession", value: { sessionId: "sess" } }, { timeoutMs: 10 }),
    RequestTimeoutError,
  );
  // sealantd accepts late, with replay ahead of its answer.
  daemon.data("chan_a", 0n, 1024);
  daemon.release();
  await tick();
  await tick();
  assert.deepEqual(daemon.commands(), ["attachSession", "detachSession"]);
  daemon.data("chan_a", 1n, 1024);
  await tick();
  assert.equal(await heldFor(client, "chan_a"), false, "the orphan's frames were kept");
  client.close();
});

test("frames for channels nobody opens are held for a bounded number of channels", async () => {
  const daemon = new Daemon();
  const client = SealantClient.fromStream(daemon);
  for (let i = 0; i < 300; i++) daemon.data(`chan_${i}`, 0n);
  await tick();
  // The oldest were let go; the newest still wait for their opener.
  assert.equal(await heldFor(client, "chan_0"), false);
  assert.equal(await heldFor(client, "chan_299"), true);
  client.close();
});

test("an attached exec without stdin takes no input, rather than drop it", async () => {
  const daemon = new Daemon();
  const client = SealantClient.fromStream(daemon);
  const { channel } = await client.execAttached({ executable: "cat" });
  assert.throws(() => channel.write(new Uint8Array([1])), /takes no input/);
  channel.end();
  assert.equal(daemon.streams.length, 0, "nothing went out on the channel");
  client.close();
});

test("an attached exec with stdin is written to only when sealantd feeds the channel to it", async () => {
  const daemon = new Daemon();
  const older = SealantClient.fromStream(daemon);
  const { channel: unfed } = await older.execAttached({ executable: "cat", stdin: true });
  assert.throws(() => unfed.write(new Uint8Array([1])), /takes no input/);
  older.close();

  const current = new Daemon();
  current.supports = [EXEC_ATTACH_STDIN_CAPABILITY];
  const client = SealantClient.fromStream(current);
  const { channel } = await client.execAttached({ executable: "cat", stdin: true });
  channel.write(new Uint8Array([1, 2]));
  channel.end();
  assert.deepEqual(
    current.streams.map((m) => (m.message.case === "stream" ? m.message.value.payload.case : "")),
    ["data", "end"],
  );
  client.close();
});

test("a connection that goes silent and answers no health check fails what waits on it", async () => {
  const daemon = new Daemon();
  daemon.silent = true;
  const client = SealantClient.fromStream(daemon, { livenessIntervalMs: 40 });
  const started = Date.now();
  await assert.rejects(client.health(), ConnectionLostError);
  assert.ok(Date.now() - started < 1000, `took ${Date.now() - started} ms`);
  assert.ok(daemon.commands().filter((c) => c === "runtimeHealth").length >= 2, "it was asked");
});

test("a quiet connection that answers its health check stays open", async () => {
  const daemon = new Daemon();
  const client = SealantClient.fromStream(daemon, { livenessIntervalMs: 40 });
  await sleep(300);
  assert.ok(daemon.commands().includes("runtimeHealth"), "a quiet connection is checked");
  await client.request({ case: "runtimeHealth", value: {} });
  client.close();
});
