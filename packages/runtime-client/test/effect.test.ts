// `@sealant/runtime-client/effect`: the layer's connection lives as long as its scope and connecting
// stops when interrupted, requests carry the calling fiber's span unless it disabled propagation,
// interrupting a fiber aborts its request, channels close with their scope however the
// interruption lands, an interrupted event reader takes nothing from the next, and failures arrive
// as typed errors.

import { test } from "node:test";
import assert from "node:assert/strict";
import net from "node:net";
import { rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Buffer } from "node:buffer";

import { fromBinary } from "@bufbuild/protobuf";
import {
  Config,
  ConfigProvider,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Schema,
  type Scope,
  Stream,
  Tracer,
} from "effect";

import { SealantError } from "@sealant/runtime-client";
import {
  SealantDaemonError,
  SealantRuntimeClient,
  SealantRuntimeEvents,
  SealantRuntimeTest,
  layer,
  layerConfig,
  layerTest,
  layerTestWith,
  type TestOutcome,
} from "@sealant/runtime-client/effect";
import {
  ClientMessageSchema,
  ControlErrorCode,
  ServerMessageSchema,
  create,
  encodeFrame,
  encodeServer,
} from "@sealant/runtime-protocol";

type TestServices = SealantRuntimeClient | SealantRuntimeEvents | SealantRuntimeTest;

/** Run `effect` in a scope, over `services` (a stand-in sealantd by default). */
const run = <A, E>(
  effect: Effect.Effect<A, E, TestServices | Scope.Scope>,
  services: Layer.Layer<TestServices> = layerTest,
): Promise<A> => Effect.runPromise(effect.pipe(Effect.provide(services), Effect.scoped));

const attached = (channelId: string): TestOutcome => ({
  outcome: { case: "ok", value: { result: { case: "streamAttached", value: { channelId } } } },
});

const detachedChannel = Effect.gen(function* () {
  const sealantd = yield* SealantRuntimeTest;
  const detach = (yield* sealantd.received("detachSession")).command?.command;
  return detach?.case === "detachSession" ? detach.value.channelId : undefined;
});

// ===================== connecting =====================

/** A socket that answers every request with a health report, removed with the scope. Resolves
 * with a `Deferred` per connection, done when the client ends it. */
const healthSocket = Effect.acquireRelease(
  Effect.callback<{ socketPath: string; ended: Array<Deferred.Deferred<void>>; server: net.Server }>(
    (resume) => {
      const socketPath = join(tmpdir(), `sealantd-effect-${process.pid}-${Date.now()}.sock`);
      const ended: Array<Deferred.Deferred<void>> = [];
      const server = net.createServer((socket) => {
        const done = Deferred.makeUnsafe<void>();
        ended.push(done);
        socket.once("end", () => {
          Deferred.doneUnsafe(done, Effect.void);
          socket.end();
        });
        let buffer = Buffer.alloc(0);
        socket.on("data", (chunk: Buffer) => {
          buffer = Buffer.concat([buffer, chunk]);
          while (buffer.length >= 4 && buffer.length >= 4 + buffer.readUInt32BE(0)) {
            const length = buffer.readUInt32BE(0);
            const message = fromBinary(ClientMessageSchema, buffer.subarray(4, 4 + length));
            buffer = buffer.subarray(4 + length);
            if (message.message.case !== "request") continue;
            const { schemaVersion, requestId } = message.message.value;
            const outcome = { case: "ok" as const, value: { result: { case: "health" as const, value: {} } } };
            socket.write(
              encodeFrame(
                encodeServer(
                  create(ServerMessageSchema, {
                    message: { case: "response", value: { schemaVersion, requestId, outcome: { outcome } } },
                  }),
                ),
              ),
            );
          }
        });
      });
      server.listen(socketPath, () => resume(Effect.succeed({ socketPath, ended, server })));
    },
  ),
  ({ server, socketPath }) =>
    Effect.sync(() => {
      server.close();
      rmSync(socketPath, { force: true });
    }),
);

const missingSocket = join(tmpdir(), `sealantd-effect-missing-${process.pid}.sock`);

test("layer connects for its scope and closes the connection after", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const { socketPath, ended } = yield* healthSocket;
      const report = yield* Effect.gen(function* () {
        return yield* (yield* SealantRuntimeClient).health();
      }).pipe(Effect.provide(layer({ socketPath, livenessIntervalMs: Infinity })));
      assert.ok(report);
      assert.equal(ended.length, 1, "one connection");
      // Released with the layer: the client ends its side of the connection.
      yield* Deferred.await(ended[0]!);
    }).pipe(Effect.scoped),
  );
});

test("layerConfig reads its options through Config", async () => {
  await Effect.runPromise(
    Effect.gen(function* () {
      const { socketPath, ended } = yield* healthSocket;
      yield* Effect.gen(function* () {
        yield* (yield* SealantRuntimeClient).health();
      }).pipe(
        Effect.provide(
          layerConfig({
            socketPath: Config.String("SEALANTD_SOCKET"),
            livenessIntervalMs: Config.succeed(Infinity),
          }).pipe(
            Layer.provide(ConfigProvider.layer(ConfigProvider.fromUnknown({ SEALANTD_SOCKET: socketPath }))),
          ),
        ),
      );
      assert.equal(ended.length, 1);

      const missing = yield* Effect.flip(
        Layer.build(layerConfig({ socketPath: Config.String("SEALANTD_SOCKET") })).pipe(
          Effect.provide(ConfigProvider.layer(ConfigProvider.fromUnknown({}))),
        ),
      );
      assert.equal(missing._tag, "ConfigError");
    }).pipe(Effect.scoped),
  );
});

test("a layer that cannot connect retries, then fails with SealantClientError", async () => {
  const error = await Effect.runPromise(
    Effect.flip(Layer.build(layer({ socketPath: missingSocket, retries: 3, delayMs: 1 })).pipe(Effect.scoped)),
  );
  assert.equal(error._tag, "SealantClientError");
  assert.match(error.message, /could not connect to sealantd at .*ENOENT/);
});

test("interrupting the layer while it connects stops at once", { timeout: 5000 }, async () => {
  // A minute between tries: an interruption that waited for them would time the test out.
  const exit = await Effect.runPromise(
    Effect.gen(function* () {
      const connecting = yield* Effect.forkChild(
        Layer.build(layer({ socketPath: missingSocket, retries: 3, delayMs: 60_000 })).pipe(Effect.scoped),
        { startImmediately: true },
      );
      yield* Fiber.interrupt(connecting);
      return yield* Fiber.await(connecting);
    }),
  );
  assert.ok(Exit.hasInterrupts(exit));
});

// ===================== tracing =====================

const HOOK_TRACE = `00-${"a".repeat(32)}-${"b".repeat(16)}-01`;
// The client's own hook would send HOOK_TRACE: the service's requests must not.
const layerWithTraceHook = layerTestWith({ traceContext: () => HOOK_TRACE });

test("a request carries the fiber's span, and nothing while propagation is disabled, whatever the client's own hook", async () => {
  const [outer, traced, disabled] = await run(
    Effect.gen(function* () {
      const runtime = yield* SealantRuntimeClient;
      const sealantd = yield* SealantRuntimeTest;
      const span = yield* Effect.currentSpan;
      yield* runtime.health();
      yield* runtime.health().pipe(Effect.provideService(Tracer.DisablePropagation, true));
      const { requests } = yield* sealantd.sent;
      return [span, requests[0], requests[1]] as const;
    }).pipe(Effect.withSpan("test.outer")),
    layerWithTraceHook,
  );
  // The parent is the method's own span, `SealantRuntimeClient.health`, in the caller's trace.
  const traceparent = traced?.trace?.traceparent ?? "";
  assert.match(traceparent, new RegExp(`^00-${outer.traceId}-[0-9a-f]{16}-01$`));
  assert.notEqual(traceparent, `00-${outer.traceId}-${outer.spanId}-01`);
  assert.equal(disabled?.command?.command.case, "runtimeHealth");
  assert.equal(disabled?.trace, undefined);
});

// ===================== channels =====================

test("interrupting an attach aborts it, and its late channel is detached", { timeout: 5000 }, async () => {
  const channelId = await run(
    Effect.gen(function* () {
      const runtime = yield* SealantRuntimeClient;
      const sealantd = yield* SealantRuntimeTest;
      yield* sealantd.answer("attachSession", "hold");
      const attach = yield* Effect.forkChild(Effect.scoped(runtime.attachSession("sess_1")));
      yield* sealantd.received("attachSession");
      yield* Fiber.interrupt(attach);
      // Only a request that gave up leaves its answer unclaimed; an unaborted one would open the
      // channel and keep it.
      yield* sealantd.release("attachSession", attached("ch_1"));
      return yield* detachedChannel;
    }),
  );
  assert.equal(channelId, "ch_1");
});

test("an attach interrupted as its answer arrives detaches the channel it opened", { timeout: 5000 }, async () => {
  const channelId = await run(
    Effect.gen(function* () {
      const runtime = yield* SealantRuntimeClient;
      const sealantd = yield* SealantRuntimeTest;
      yield* sealantd.answer("attachSession", "hold");
      const attach = yield* Effect.forkChild(Effect.scoped(runtime.attachSession("sess_1")));
      yield* sealantd.received("attachSession");
      // The answer reaches the client, and the request takes it, before the fiber sees the
      // interruption: the channel is opened for a fiber that is gone.
      yield* sealantd.release("attachSession", attached("ch_1"));
      yield* Fiber.interrupt(attach);
      return yield* detachedChannel;
    }),
  );
  assert.equal(channelId, "ch_1");
});

test("interrupting an attached exec aborts it, and lifts its late channels' windows", { timeout: 5000 }, async () => {
  const granted = await run(
    Effect.gen(function* () {
      const runtime = yield* SealantRuntimeClient;
      const sealantd = yield* SealantRuntimeTest;
      yield* sealantd.answer("exec", "hold");
      const exec = runtime.execAttached({ executable: "/bin/cat", separateStderr: true });
      const fiber = yield* Effect.forkChild(Effect.scoped(exec));
      yield* sealantd.received("exec");
      yield* Fiber.interrupt(fiber);
      yield* sealantd.release("exec", {
        outcome: {
          case: "ok",
          value: {
            result: {
              case: "processAttached",
              value: { processId: "proc_1", channelId: "ch_1", stderrChannelId: "ch_2" },
            },
          },
        },
      });
      // sealantd would hold a windowed process for credits nobody grants: the client grants all.
      return yield* sealantd.waitFor(({ frames }) => {
        const ids = frames
          .filter((f) => f.payload.case === "windowUpdate" && f.payload.value.credits >= 1n << 62n)
          .map((f) => f.channelId);
        return ids.length === 2 ? ids.sort() : undefined;
      });
    }),
  );
  assert.deepEqual(granted, ["ch_1", "ch_2"]);
});

test("an attached session's channel is detached when its scope closes", async () => {
  const [closedAfter, channelId] = await run(
    Effect.gen(function* () {
      const runtime = yield* SealantRuntimeClient;
      const sealantd = yield* SealantRuntimeTest;
      yield* sealantd.answer("attachSession", attached("ch_1"));
      const { channel } = yield* Effect.scoped(
        Effect.gen(function* () {
          const attachment = yield* runtime.attachSession("sess_1");
          assert.equal(attachment.channel.isClosed, false);
          return attachment;
        }),
      );
      return [channel.isClosed, yield* detachedChannel] as const;
    }),
  );
  assert.equal(closedAfter, true);
  assert.equal(channelId, "ch_1");
});

// ===================== errors =====================

const layerWithShortTimeout = layerTestWith({ requestTimeoutMs: 20 });

test("failures arrive as typed errors that keep the client's", async () => {
  const [daemonError, timeout, closed] = await run(
    Effect.gen(function* () {
      const runtime = yield* SealantRuntimeClient;
      const sealantd = yield* SealantRuntimeTest;
      yield* sealantd.answer("exec", {
        outcome: {
          case: "error",
          value: {
            code: ControlErrorCode.PROCESS_START_FAILED,
            message: "no such file",
            detailJson: '{"path":"/nope"}',
          },
        },
      });
      yield* sealantd.answer("listSessions", "hold");
      const daemonError = yield* Effect.flip(runtime.exec({ executable: "/nope" }));
      const timeout = yield* Effect.flip(runtime.listSessions());
      yield* sealantd.disconnect();
      const closed = yield* Effect.flip(runtime.health());
      return [daemonError, timeout, closed] as const;
    }),
    layerWithShortTimeout,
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
});

test("an error code the client does not name arrives as its number, and encodes", async () => {
  const error = await run(
    Effect.gen(function* () {
      const runtime = yield* SealantRuntimeClient;
      const sealantd = yield* SealantRuntimeTest;
      yield* sealantd.answer("exec", {
        outcome: { case: "error", value: { code: 9999 as ControlErrorCode, message: "from the future" } },
      });
      return yield* Effect.flip(runtime.exec({ executable: "/bin/true" }));
    }),
  );
  assert.equal(error._tag, "SealantDaemonError");
  if (error._tag !== "SealantDaemonError") return;
  assert.equal(error.code, 9999);
  const encoded = Schema.encodeUnknownSync(SealantDaemonError)(error) as { code: number };
  assert.equal(encoded.code, 9999);
});

test("request sends any command and fails with the daemon's error", async () => {
  const [result, error] = await run(
    Effect.gen(function* () {
      const runtime = yield* SealantRuntimeClient;
      const result = yield* runtime.request({ case: "runtimeHealth", value: {} });
      // The stand-in answers a command it was given no answer for with UNKNOWN_COMMAND.
      const error = yield* Effect.flip(
        runtime.request({ case: "closeStdin", value: { processId: "proc_1" } }),
      );
      return [result, error] as const;
    }),
  );
  assert.equal(result.case, "health");
  assert.equal(error._tag, "SealantDaemonError");
  if (error._tag === "SealantDaemonError") assert.equal(error.code, ControlErrorCode.UNKNOWN_COMMAND);
});

// ===================== events =====================

const event = (eventId: string, sequence: bigint) =>
  ({ message: { case: "event", value: { eventId, sequence } } }) as const;
const lagged = (missed: bigint, afterSequence: bigint) =>
  ({
    message: { case: "eventsLagged", value: { missed, afterSequence, resentAllCritical: false } },
  }) as const;

test("events stream, and a gap fails with SealantEventsLaggedError", async () => {
  const [first, gap] = await run(
    Effect.gen(function* () {
      const { events } = yield* SealantRuntimeEvents;
      const sealantd = yield* SealantRuntimeTest;
      yield* sealantd.send(event("evt_1", 1n));
      const first = yield* events.pipe(Stream.take(1), Stream.runCollect);
      yield* sealantd.send(lagged(3n, 1n));
      const gap = yield* Effect.flip(Stream.runDrain(events));
      return [Array.from(first), gap] as const;
    }),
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
});

test("an interrupted event reader leaves the next event and gap to the next reader", { timeout: 5000 }, async () => {
  const [next, gap] = await run(
    Effect.gen(function* () {
      const { events } = yield* SealantRuntimeEvents;
      const sealantd = yield* SealantRuntimeTest;
      // Started at once, so it is waiting for an event when it is interrupted.
      const reader = yield* Effect.forkChild(Stream.runHead(events), { startImmediately: true });
      yield* Fiber.interrupt(reader);
      yield* sealantd.send(event("evt_1", 1n));
      yield* sealantd.send(lagged(3n, 1n));
      const next = yield* events.pipe(Stream.take(1), Stream.runCollect);
      const gap = yield* Effect.flip(Stream.runDrain(events));
      return [Array.from(next), gap] as const;
    }),
  );
  assert.deepEqual(
    next.map((e) => e.eventId),
    ["evt_1"],
  );
  assert.equal(gap._tag, "SealantEventsLaggedError");
});
