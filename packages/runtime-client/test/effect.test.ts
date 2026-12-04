// `@sealant/runtime-client/effect`: the layer's connection lives as long as its scope, requests
// carry the calling fiber's span unless it disabled propagation, interrupting a fiber aborts its
// request, channels close with their scope, and failures arrive as typed errors.

import { test } from "node:test";
import assert from "node:assert/strict";
import net from "node:net";
import { rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Duplex } from "node:stream";
import { Buffer } from "node:buffer";

import { fromBinary, type MessageInitShape } from "@bufbuild/protobuf";
import { Effect, Fiber, Stream, Tracer } from "effect";

import { SealantClient, SealantError } from "@sealant/runtime-client";
import {
  SealantRuntimeClient,
  layer,
  layerFromClient,
} from "@sealant/runtime-client/effect";
import {
  ClientMessageSchema,
  ControlErrorCode,
  ServerMessageSchema,
  create,
  encodeFrame,
  encodeServer,
  type ClientMessage,
  type ControlRequest,
  type StreamFrame,
} from "@sealant/runtime-protocol";

type ServerInit = MessageInitShape<typeof ServerMessageSchema>;
type ResultInit = Extract<
  NonNullable<ServerInit["message"]>,
  { case: "response" }
>["value"]["outcome"];
type Command = NonNullable<ControlRequest["command"]>["command"]["case"];

/** What the stand-in answers a command with: an outcome, or nothing until {@link FakeDaemon.release}. */
type Answer = ResultInit | "hold";

const OK_HEALTH: ResultInit = { outcome: { case: "ok", value: { result: { case: "health", value: {} } } } };

/** A daemon stand-in that reads whole frames however they are split, records what the client
 * sends, and answers each request with `answer`. */
class FakeDaemon extends Duplex {
  readonly requests: ControlRequest[] = [];
  readonly frames: StreamFrame[] = [];
  readonly #held = new Map<Command, () => void>();
  readonly #waiters: Array<() => void> = [];
  #buffer = Buffer.alloc(0);
  readonly answer: (request: ControlRequest) => Answer;
  constructor(answer: (request: ControlRequest) => Answer = () => OK_HEALTH) {
    super();
    this.answer = answer;
  }
  _read(): void {}
  _write(chunk: Buffer, _enc: BufferEncoding, cb: (e?: Error | null) => void): void {
    this.#buffer = Buffer.concat([this.#buffer, chunk]);
    while (this.#buffer.length >= 4 && this.#buffer.length >= 4 + this.#buffer.readUInt32BE(0)) {
      const length = this.#buffer.readUInt32BE(0);
      this.#receive(fromBinary(ClientMessageSchema, this.#buffer.subarray(4, 4 + length)));
      this.#buffer = this.#buffer.subarray(4 + length);
    }
    cb();
  }
  #receive(message: ClientMessage): void {
    if (message.message.case === "stream") this.frames.push(message.message.value);
    if (message.message.case === "request") {
      const request = message.message.value;
      this.requests.push(request);
      const answer = this.answer(request);
      const respond = (outcome: ResultInit) =>
        this.send({
          message: {
            case: "response",
            value: { schemaVersion: request.schemaVersion, requestId: request.requestId, outcome },
          },
        });
      const kase = request.command?.command.case;
      if (answer === "hold") {
        if (kase !== undefined) this.#held.set(kase, () => respond(this.heldAnswer(request)));
      } else {
        queueMicrotask(() => respond(answer));
      }
    }
    for (const wake of this.#waiters.splice(0)) wake();
  }
  /** The answer a held request gets once released. */
  heldAnswer(request: ControlRequest): ResultInit {
    const command = request.command?.command;
    if (command?.case === "attachSession") {
      return { outcome: { case: "ok", value: { result: { case: "streamAttached", value: { channelId: "ch_1" } } } } };
    }
    if (command?.case === "exec") {
      return {
        outcome: {
          case: "ok",
          value: {
            result: {
              case: "processAttached",
              value: { processId: "proc_1", channelId: "ch_1", stderrChannelId: "ch_2" },
            },
          },
        },
      };
    }
    return OK_HEALTH;
  }
  send(message: ServerInit): void {
    this.push(encodeFrame(encodeServer(create(ServerMessageSchema, message))));
  }
  /** Answer the held request for `command`. */
  release(command: Command): void {
    this.#held.get(command)?.();
    this.#held.delete(command);
  }
  /** Resolves once `found` finds something in what the client sent. */
  async waitFor<A>(found: () => A | undefined): Promise<A> {
    for (;;) {
      const value = found();
      if (value !== undefined) return value;
      await new Promise<void>((resolve) => this.#waiters.push(resolve));
    }
  }
  /** Resolves with the first request for `command`. */
  received(command: Command): Promise<ControlRequest> {
    return this.waitFor(() => this.requests.find((r) => r.command?.command.case === command));
  }
}

const client = (daemon: FakeDaemon, options: { requestTimeoutMs?: number } = {}) =>
  SealantClient.fromStream(daemon, { livenessIntervalMs: Infinity, ...options });

test("layer connects for its scope and closes the connection after", async () => {
  const socketPath = join(tmpdir(), `sealantd-effect-${process.pid}-${Date.now()}.sock`);
  const ended: Array<Promise<void>> = [];
  const server = net.createServer((socket) => {
    const daemon = new FakeDaemon();
    socket.pipe(daemon).pipe(socket);
    ended.push(new Promise((resolve) => socket.once("end", () => resolve())));
  });
  await new Promise<void>((resolve) => server.listen(socketPath, resolve));
  try {
    const report = await Effect.runPromise(
      Effect.gen(function* () {
        const runtime = yield* SealantRuntimeClient;
        return yield* runtime.health();
      }).pipe(Effect.provide(layer({ socketPath, livenessIntervalMs: Infinity }))),
    );
    assert.ok(report);
    assert.equal(ended.length, 1, "one connection");
    // Released with the layer: the client ends its side of the connection.
    await ended[0];
  } finally {
    server.close();
    rmSync(socketPath, { force: true });
  }
});

test("a layer that cannot connect fails with SealantClientError", async () => {
  const socketPath = join(tmpdir(), `sealantd-effect-missing-${process.pid}.sock`);
  const error = await Effect.runPromise(
    Effect.flip(
      Effect.gen(function* () {
        yield* SealantRuntimeClient;
      }).pipe(Effect.provide(layer({ socketPath, retries: 1, delayMs: 1 }))),
    ),
  );
  assert.equal(error._tag, "SealantClientError");
  assert.match(error.message, /could not connect to sealantd at .*ENOENT/);
});

test("a request carries the fiber's span, and nothing while propagation is disabled", async () => {
  const daemon = new FakeDaemon();
  // The client has no trace hook: the service sends the context itself.
  const sealant = client(daemon);
  try {
    const outer = await Effect.runPromise(
      Effect.gen(function* () {
        const runtime = yield* SealantRuntimeClient;
        const span = yield* Effect.currentSpan;
        yield* runtime.health();
        yield* runtime.health().pipe(Effect.provideService(Tracer.DisablePropagation, true));
        return span;
      }).pipe(Effect.withSpan("test.outer"), Effect.provide(layerFromClient(sealant))),
    );
    const [traced, disabled] = daemon.requests;
    // The parent is the method's own span, `SealantRuntimeClient.health`, in the caller's trace.
    const traceparent = traced?.trace?.traceparent ?? "";
    assert.match(traceparent, new RegExp(`^00-${outer.traceId}-[0-9a-f]{16}-01$`));
    assert.notEqual(traceparent, `00-${outer.traceId}-${outer.spanId}-01`);
    assert.equal(disabled?.trace, undefined);
  } finally {
    sealant.close();
  }
});

test("interrupting an attach aborts it, and its late channel is detached", { timeout: 5000 }, async () => {
  const daemon = new FakeDaemon((r) => (r.command?.command.case === "attachSession" ? "hold" : OK_HEALTH));
  const sealant = client(daemon);
  try {
    await Effect.runPromise(
      Effect.gen(function* () {
        const runtime = yield* SealantRuntimeClient;
        const fiber = yield* Effect.forkChild(Effect.scoped(runtime.attachSession("sess_1")));
        yield* Effect.promise(() => daemon.received("attachSession"));
        yield* Fiber.interrupt(fiber);
      }).pipe(Effect.provide(layerFromClient(sealant))),
    );
    // Only a request that gave up leaves its answer unclaimed; an unaborted one would open the
    // channel and keep it.
    daemon.release("attachSession");
    const detach = (await daemon.received("detachSession")).command?.command;
    assert.equal(detach?.case === "detachSession" && detach.value.channelId, "ch_1");
  } finally {
    sealant.close();
  }
});

test("interrupting an attached exec aborts it, and lifts its late channels' windows", { timeout: 5000 }, async () => {
  const daemon = new FakeDaemon((r) => (r.command?.command.case === "exec" ? "hold" : OK_HEALTH));
  const sealant = client(daemon);
  try {
    await Effect.runPromise(
      Effect.gen(function* () {
        const runtime = yield* SealantRuntimeClient;
        const exec = runtime.execAttached({ executable: "/bin/cat", separateStderr: true });
        const fiber = yield* Effect.forkChild(Effect.scoped(exec));
        yield* Effect.promise(() => daemon.received("exec"));
        yield* Fiber.interrupt(fiber);
      }).pipe(Effect.provide(layerFromClient(sealant))),
    );
    daemon.release("exec");
    // sealantd would hold a windowed process for credits nobody grants: the client grants all.
    const granted = await daemon.waitFor(() => {
      const ids = daemon.frames
        .filter((f) => f.payload.case === "windowUpdate" && f.payload.value.credits >= 1n << 62n)
        .map((f) => f.channelId);
      return ids.length === 2 ? ids.sort() : undefined;
    });
    assert.deepEqual(granted, ["ch_1", "ch_2"]);
  } finally {
    sealant.close();
  }
});

test("an attached session's channel is detached when its scope closes", async () => {
  const daemon = new FakeDaemon((r) =>
    r.command?.command.case === "attachSession" ? daemon.heldAnswer(r) : OK_HEALTH,
  );
  const sealant = client(daemon);
  try {
    const channel = await Effect.runPromise(
      Effect.gen(function* () {
        const runtime = yield* SealantRuntimeClient;
        const { channel } = yield* runtime.attachSession("sess_1");
        assert.equal(channel.isClosed, false);
        return channel;
      }).pipe(Effect.scoped, Effect.provide(layerFromClient(sealant))),
    );
    assert.equal(channel.isClosed, true);
    const detach = (await daemon.received("detachSession")).command?.command;
    assert.equal(detach?.case === "detachSession" && detach.value.channelId, "ch_1");
  } finally {
    sealant.close();
  }
});

test("failures arrive as typed errors that keep the client's", async () => {
  const daemon = new FakeDaemon((r) => {
    const kase = r.command?.command.case;
    if (kase === "exec") {
      return {
        outcome: {
          case: "error",
          value: {
            code: ControlErrorCode.PROCESS_START_FAILED,
            message: "no such file",
            detailJson: '{"path":"/nope"}',
          },
        },
      };
    }
    return kase === "listSessions" ? "hold" : OK_HEALTH;
  });
  const sealant = client(daemon, { requestTimeoutMs: 20 });
  try {
    const [daemonError, timeout, closed] = await Effect.runPromise(
      Effect.gen(function* () {
        const runtime = yield* SealantRuntimeClient;
        const daemonError = yield* Effect.flip(runtime.exec({ executable: "/nope" }));
        const timeout = yield* Effect.flip(runtime.listSessions());
        sealant.close();
        const closed = yield* Effect.flip(runtime.health());
        return [daemonError, timeout, closed] as const;
      }).pipe(Effect.provide(layerFromClient(sealant))),
    );
    assert.equal(daemonError._tag, "SealantDaemonError");
    if (daemonError._tag === "SealantDaemonError") {
      assert.equal(daemonError.code, ControlErrorCode.PROCESS_START_FAILED);
      assert.equal(daemonError.message, "no such file");
      assert.equal(daemonError.detailJson, '{"path":"/nope"}');
      assert.ok(daemonError.cause instanceof SealantError);
    }
    assert.equal(timeout._tag, "SealantTimeoutError");
    if (timeout._tag === "SealantTimeoutError") {
      assert.equal(timeout.command, "listSessions");
      assert.equal(timeout.timeoutMs, 20);
    }
    // A request on a closed connection fails without an answer, with the client's error kept.
    assert.equal(closed._tag, "SealantClientError");
    assert.ok(closed.cause instanceof Error);
    assert.equal(closed.message, closed.cause.message);
  } finally {
    sealant.close();
  }
});

test("events stream, and a gap fails with SealantEventsLaggedError", async () => {
  const daemon = new FakeDaemon();
  const sealant = client(daemon);
  try {
    const [first, gap] = await Effect.runPromise(
      Effect.gen(function* () {
        const runtime = yield* SealantRuntimeClient;
        daemon.send({ message: { case: "event", value: { eventId: "evt_1", sequence: 1n } } });
        const first = yield* runtime.events.pipe(Stream.take(1), Stream.runCollect);
        daemon.send({
          message: {
            case: "eventsLagged",
            value: { missed: 3n, afterSequence: 1n, resentAllCritical: false },
          },
        });
        const gap = yield* Effect.flip(Stream.runDrain(runtime.events));
        return [Array.from(first), gap] as const;
      }).pipe(Effect.provide(layerFromClient(sealant))),
    );
    assert.deepEqual(
      first.map((e) => e.eventId),
      ["evt_1"],
    );
    assert.equal(gap._tag, "SealantEventsLaggedError");
    if (gap._tag === "SealantEventsLaggedError") {
      assert.equal(gap.source, "daemon");
      assert.equal(gap.missed, 3n);
      assert.equal(gap.afterSequence, 1n);
    }
  } finally {
    sealant.close();
  }
});
