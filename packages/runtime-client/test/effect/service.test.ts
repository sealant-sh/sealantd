// `@sealant/runtime-client/effect`: the layer's connection lives as long as its scope, connecting
// retries only while sealantd cannot be reached and stops when interrupted, bad options open no
// socket, requests carry the calling fiber's span unless it disabled propagation or tracing,
// interrupting a fiber aborts its request, channels close with their scope however the
// interruption lands, `request` opens no channel, an interrupted event reader takes nothing from
// the next, and failures arrive as typed errors.

import net from "node:net";
import { rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Buffer } from "node:buffer";
import { setImmediate } from "node:timers/promises";

import { fromBinary } from "@bufbuild/protobuf";
import { afterEach, assert, expect, it, vi } from "@effect/vitest";
import {
  Cause,
  Config,
  ConfigProvider,
  Context,
  Deferred,
  Effect,
  Exit,
  Fiber,
  Layer,
  Logger,
  References,
  Schema,
  Stream,
  Tracer,
} from "effect";
import { TestClock } from "effect/testing";

import { SealantError, type Channel, type SealantClient } from "@sealant/runtime-client";
import {
  SealantDaemonError,
  SealantRuntimeClient,
  SealantRuntimeEvents,
  effectTraceContext,
  fromClient,
  layer,
  layerConfig,
} from "@sealant/runtime-client/effect";
import {
  SealantRuntimeTest,
  layerTest,
  layerTestWith,
  type TestOutcome,
} from "@sealant/runtime-client/effect/test";
import {
  ClientMessageSchema,
  ControlErrorCode,
  ServerMessageSchema,
  create,
  encodeFrame,
  encodeServer,
} from "@sealant/runtime-protocol";

afterEach(() => {
  vi.restoreAllMocks();
});

const attached = (channelId: string): TestOutcome => ({
  outcome: { case: "ok", value: { result: { case: "streamAttached", value: { channelId } } } },
});

const detachedChannel = Effect.gen(function* () {
  const sealantd = yield* SealantRuntimeTest;
  const detach = (yield* sealantd.received("detachSession")).command?.command;
  return detach?.case === "detachSession" ? detach.value.channelId : undefined;
});

/** One turn of Node's event loop: lets socket I/O settle without reading any clock. */
const nextTurn = Effect.promise(() => setImmediate());

// ===================== connecting =====================

/** A socket that answers every request with a health report, removed with the scope. Resolves
 * with a `Deferred` per connection, done when the client ends it. With `holdOpen`, it never ends
 * its side: only the client can close the connection, by destroying it. */
const healthSocketWith = ({ holdOpen = false }: { holdOpen?: boolean } = {}) => Effect.acquireRelease(
  Effect.callback<{
    socketPath: string;
    ended: Array<Deferred.Deferred<void>>;
    server: net.Server;
  }>(
    (resume) => {
      const socketPath = join(tmpdir(), `sealantd-effect-${process.pid}-${Date.now()}-${Math.random()}.sock`);
      const ended: Array<Deferred.Deferred<void>> = [];
      const server = net.createServer({ allowHalfOpen: holdOpen }, (socket) => {
        const done = Deferred.makeUnsafe<void>();
        ended.push(done);
        socket.once("end", () => {
          Deferred.doneUnsafe(done, Effect.void);
          if (!holdOpen) socket.end();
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

const healthSocket = healthSocketWith();

/** How many connections `server` holds open now. */
const openConnections = (server: net.Server) =>
  Effect.callback<number>((resume) => {
    server.getConnections((error, count) => resume(error ? Effect.die(error) : Effect.succeed(count)));
  });

const missingSocket = join(tmpdir(), `sealantd-effect-missing-${process.pid}.sock`);

it.effect("layer connects for its scope, and the connection has closed when the scope has", () =>
  Effect.gen(function* () {
    const { socketPath, ended } = yield* healthSocket;
    const dial = vi.spyOn(net, "createConnection");
    const report = yield* Effect.gen(function* () {
      return yield* (yield* SealantRuntimeClient).health();
    }).pipe(Effect.provide(layer({ socketPath, livenessIntervalMs: Infinity })));
    assert.ok(report);
    assert.strictEqual(ended.length, 1, "one connection");
    // No wait: releasing the layer waited for the socket to close, which it does only after
    // sealantd has seen the client's end and ended its own side.
    const socket = dial.mock.results[0]?.value as net.Socket;
    assert.strictEqual(socket.closed, true);
    assert.strictEqual(yield* Deferred.isDone(ended[0]!), true);
  }),
);

it.live("a peer that holds the connection open has it destroyed, and the scope still closes", () =>
  Effect.gen(function* () {
    const { socketPath, ended } = yield* healthSocketWith({ holdOpen: true });
    const dial = vi.spyOn(net, "createConnection");
    yield* Effect.gen(function* () {
      yield* (yield* SealantRuntimeClient).health();
    }).pipe(Effect.provide(layer({ socketPath, livenessIntervalMs: Infinity })));
    // Ended, but the peer never answered with its own end: the client destroyed the socket.
    const socket = dial.mock.results[0]?.value as net.Socket;
    assert.strictEqual(socket.destroyed, true);
    assert.strictEqual(socket.closed, true);
    assert.strictEqual(yield* Deferred.isDone(ended[0]!), true);
  }),
);

it.effect("layerConfig reads its options through Config", () =>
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
    assert.strictEqual(ended.length, 1);

    const missing = yield* Effect.flip(
      Layer.build(layerConfig({ socketPath: Config.String("SEALANTD_SOCKET") })).pipe(
        Effect.provide(ConfigProvider.layer(ConfigProvider.fromUnknown({}))),
      ),
    );
    assert.strictEqual(missing._tag, "ConfigError");
  }),
);

it.effect("a layer that cannot reach sealantd tries again only as the clock moves, then fails", () =>
  Effect.gen(function* () {
    const dial = vi.spyOn(net, "createConnection");
    const delayMs = 60_000;
    const connecting = yield* Effect.forkChild(
      Layer.build(layer({ socketPath: missingSocket, retries: 3, delayMs })).pipe(Effect.scoped),
      { startImmediately: true },
    );
    // Move the clock one delay at a time until the layer gives up. A try that did not wait for
    // the clock would run ahead of the moves.
    let moves = 0;
    while (connecting.pollUnsafe() === undefined) {
      assert.ok(moves < 1000, "the layer gave up");
      yield* nextTurn;
      assert.ok(dial.mock.calls.length <= moves + 1, `${dial.mock.calls.length} tries after ${moves} delays`);
      yield* TestClock.adjust(delayMs);
      moves++;
    }
    const error = yield* Effect.flip(Fiber.join(connecting));
    assert.strictEqual(dial.mock.calls.length, 3);
    assert.strictEqual(error._tag, "SealantClientError");
    assert.match(error.message, /could not connect to sealantd at .*ENOENT/);
  }),
);

it.effect("with retries of 0, or below, or NaN, the layer makes no try, as SealantClient.connect does", () =>
  Effect.gen(function* () {
    // sealantd is listening: a single try would connect.
    const { socketPath, server } = yield* healthSocket;
    const dial = vi.spyOn(net, "createConnection");
    for (const retries of [0, -1, Number.NaN]) {
      const error = yield* Effect.flip(Layer.build(layer({ socketPath, retries })));
      assert.strictEqual(error._tag, "SealantClientError");
      assert.include(error.message, `could not connect to sealantd at ${socketPath}: retries is ${retries}`);
    }
    assert.strictEqual(dial.mock.calls.length, 0);
    yield* nextTurn;
    assert.strictEqual(yield* openConnections(server), 0);
  }),
);

it.effect("options out of range fail at once, with no socket opened and no try again", () =>
  Effect.gen(function* () {
    const { socketPath, server } = yield* healthSocket;
    const dial = vi.spyOn(net, "createConnection");
    // Under the test clock a retry would wait forever: the test would time out.
    const error = yield* Effect.flip(
      Layer.build(layer({ socketPath, maxQueuedEvents: 0, retries: 100, delayMs: 60_000 })),
    );
    assert.strictEqual(error._tag, "SealantClientError");
    assert.match(error.message, /could not start a client for sealantd at .*maxQueuedEvents must be a positive integer, got 0/);
    assert.ok(error.cause instanceof RangeError);
    assert.strictEqual(dial.mock.calls.length, 0);
    yield* nextTurn;
    assert.strictEqual(yield* openConnections(server), 0);
  }),
);

it.effect("interrupting the layer while it connects stops at once", () =>
  Effect.gen(function* () {
    // A minute between tries on the test clock, which never moves: only an interruption that
    // stops the wait ends it.
    const connecting = yield* Effect.forkChild(
      Layer.build(layer({ socketPath: missingSocket, retries: 3, delayMs: 60_000 })).pipe(Effect.scoped),
      { startImmediately: true },
    );
    yield* Fiber.interrupt(connecting);
    const exit = yield* Fiber.await(connecting);
    assert.ok(Exit.hasInterrupts(exit));
  }),
);

// ===================== tracing =====================

const HOOK_TRACE = `00-${"a".repeat(32)}-${"b".repeat(16)}-01`;
// The client's own hook would send HOOK_TRACE: the service's requests must not.
const layerWithTraceHook = layerTestWith({ traceContext: () => HOOK_TRACE });

it.effect("a request carries the fiber's span, and nothing while propagation is disabled, whatever the client's own hook", () =>
  Effect.gen(function* () {
    const runtime = yield* SealantRuntimeClient;
    const sealantd = yield* SealantRuntimeTest;
    const outer = yield* Effect.currentSpan;
    yield* runtime.health();
    yield* runtime.health().pipe(Effect.provideService(Tracer.DisablePropagation, true));
    const [traced, disabled] = (yield* sealantd.sent).requests;
    // The parent is the method's own span, `SealantRuntimeClient.health`, in the caller's trace.
    const traceparent = traced?.trace?.traceparent ?? "";
    assert.match(traceparent, new RegExp(`^00-${outer.traceId}-[0-9a-f]{16}-01$`));
    assert.notStrictEqual(traceparent, `00-${outer.traceId}-${outer.spanId}-01`);
    assert.strictEqual(disabled?.command?.command.case, "runtimeHealth");
    assert.strictEqual(disabled?.trace, undefined);
  }).pipe(Effect.withSpan("test.outer"), Effect.provide(layerWithTraceHook)),
);

it.effect("with tracing turned off there is no trace context, and requests carry none, whatever the client's own hook", () =>
  Effect.gen(function* () {
    const runtime = yield* SealantRuntimeClient;
    const sealantd = yield* SealantRuntimeTest;
    // Effect's no-op span, whose ids read "noop".
    const span = yield* Effect.currentSpan;
    assert.strictEqual(span.traceId, "noop");
    assert.strictEqual(effectTraceContext(), undefined);
    yield* runtime.health();
    yield* runtime.health().pipe(Effect.provideService(Tracer.DisablePropagation, true));
    const [untraced, disabled] = (yield* sealantd.sent).requests;
    assert.strictEqual(untraced?.command?.command.case, "runtimeHealth");
    assert.strictEqual(untraced?.trace, undefined);
    assert.strictEqual(disabled?.command?.command.case, "runtimeHealth");
    assert.strictEqual(disabled?.trace, undefined);
  }).pipe(
    Effect.withSpan("test.untraced"),
    Effect.provideService(References.TracerEnabled, false),
    Effect.provide(layerWithTraceHook),
  ),
);

// ===================== channels =====================

it.effect("interrupting an attach aborts it, and its late channel is detached", () =>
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
    assert.strictEqual(yield* detachedChannel, "ch_1");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("an attach interrupted as its answer arrives detaches the channel it opened", () =>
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
    assert.strictEqual(yield* detachedChannel, "ch_1");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("interrupting an attached exec aborts it, and lifts its late channels' windows", () =>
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
    const granted = yield* sealantd.waitFor(({ frames }) => {
      const ids = frames
        .filter((f) => f.payload.case === "windowUpdate" && f.payload.value.credits >= 1n << 62n)
        .map((f) => f.channelId);
      return ids.length === 2 ? ids.sort() : undefined;
    });
    assert.deepStrictEqual(granted, ["ch_1", "ch_2"]);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("an attached session's channel is detached when its scope closes", () =>
  Effect.gen(function* () {
    const runtime = yield* SealantRuntimeClient;
    const sealantd = yield* SealantRuntimeTest;
    yield* sealantd.answer("attachSession", attached("ch_1"));
    const { channel } = yield* Effect.scoped(
      Effect.gen(function* () {
        const attachment = yield* runtime.attachSession("sess_1");
        assert.strictEqual(attachment.channel.isClosed, false);
        return attachment;
      }),
    );
    assert.strictEqual(channel.isClosed, true);
    assert.strictEqual(yield* detachedChannel, "ch_1");
  }).pipe(Effect.provide(layerTest)),
);

const processAttached: TestOutcome = {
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

it.effect("an attached exec's stderr channel closes with its scope even when closing stdout throws", () =>
  Effect.gen(function* () {
    const runtime = yield* SealantRuntimeClient;
    const sealantd = yield* SealantRuntimeTest;
    yield* sealantd.answer("exec", processAttached);
    const broken = new Error("stdout would not close");
    let stderr: Channel | undefined;
    const exit = yield* Effect.exit(
      Effect.scoped(
        Effect.gen(function* () {
          const attachment = yield* runtime.execAttached({ executable: "/bin/cat", separateStderr: true });
          stderr = attachment.stderrChannel;
          vi.spyOn(attachment.channel, "destroy").mockImplementation(() => {
            throw broken;
          });
        }),
      ),
    );
    assert.strictEqual(stderr?.isClosed, true);
    // Still reported: the scope's close fails with stdout's error.
    assert.ok(Exit.isFailure(exit));
    if (Exit.isFailure(exit)) assert.strictEqual(Cause.squash(exit.cause), broken);
  }).pipe(Effect.provide(layerTest)),
);

/** What the logger the late-release test installs has seen. */
const warnings: Array<Logger.Options<unknown>> = [];

it.effect("a late channel that will not close is logged as a warning, not an unhandled rejection", () =>
  Effect.gen(function* () {
    const unhandled: Array<unknown> = [];
    const onUnhandled = (reason: unknown) => unhandled.push(reason);
    process.on("unhandledRejection", onUnhandled);
    yield* Effect.addFinalizer(() => Effect.sync(() => process.off("unhandledRejection", onUnhandled)));

    // A client whose attach answers only after the fiber gave up on it, with a channel that throws
    // when it is closed.
    const broken = new Error("the channel would not close");
    let answer!: (attachment: unknown) => void;
    const answered = new Promise((resolve) => (answer = resolve));
    const client = { attachSession: () => answered } as unknown as SealantClient;
    const runtime = Context.get(fromClient(client), SealantRuntimeClient);

    const attach = yield* Effect.forkChild(Effect.scoped(runtime.attachSession("sess_1")), {
      startImmediately: true,
    });
    yield* Fiber.interrupt(attach);
    answer({
      channel: {
        destroy: () => {
          throw broken;
        },
      },
    });

    for (let turns = 0; warnings.length === 0; turns++) {
      assert.ok(turns < 100, "the failed release was logged");
      yield* nextTurn;
    }
    const warning = warnings[0]!;
    assert.strictEqual(warning.logLevel, "Warn");
    assert.include(String((warning.message as Array<unknown>)[0]), "could not release");
    assert.strictEqual(Cause.squash(warning.cause), broken);
    // A turn more for a rejection to be reported, were there one.
    yield* nextTurn;
    assert.deepStrictEqual(unhandled, []);
  }).pipe(Effect.provide(Logger.layer([Logger.make((options) => warnings.push(options))])), Effect.scoped),
);

// ===================== errors =====================

const layerWithShortTimeout = layerTestWith({ requestTimeoutMs: 20 });

it.effect("failures arrive as typed errors that keep the client's", () =>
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
    // The client's own timer, not Effect's clock, times the request out.
    const timeout = yield* Effect.flip(runtime.listSessions());
    yield* sealantd.disconnect();
    const closed = yield* Effect.flip(runtime.health());

    assert.strictEqual(daemonError._tag, "SealantDaemonError");
    if (daemonError._tag === "SealantDaemonError") {
      assert.strictEqual(daemonError.code, ControlErrorCode.PROCESS_START_FAILED);
      assert.strictEqual(daemonError.message, "no such file");
      assert.strictEqual(daemonError.detailJson, '{"path":"/nope"}');
      assert.ok(daemonError.cause instanceof SealantError);
    }
    assert.strictEqual(timeout._tag, "SealantTimeoutError");
    if (timeout._tag === "SealantTimeoutError") {
      assert.strictEqual(timeout.command, "listSessions");
      assert.strictEqual(timeout.timeoutMs, 20);
    }
    // A request on a closed connection fails without an answer, with the client's error kept.
    assert.strictEqual(closed._tag, "SealantClientError");
    assert.ok(closed.cause instanceof Error);
    assert.strictEqual(closed.message, closed.cause.message);
  }).pipe(Effect.provide(layerWithShortTimeout)),
);

it.effect("an error code the client does not name arrives as its number, and encodes", () =>
  Effect.gen(function* () {
    const runtime = yield* SealantRuntimeClient;
    const sealantd = yield* SealantRuntimeTest;
    yield* sealantd.answer("exec", {
      outcome: { case: "error", value: { code: 9999 as ControlErrorCode, message: "from the future" } },
    });
    const error = yield* Effect.flip(runtime.exec({ executable: "/bin/true" }));
    assert.strictEqual(error._tag, "SealantDaemonError");
    if (error._tag !== "SealantDaemonError") return;
    assert.strictEqual(error.code, 9999);
    const encoded = Schema.encodeUnknownSync(SealantDaemonError)(error) as { code: number };
    assert.strictEqual(encoded.code, 9999);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("request sends any command and fails with the daemon's error", () =>
  Effect.gen(function* () {
    const runtime = yield* SealantRuntimeClient;
    const result = yield* runtime.request({ case: "runtimeHealth", value: {} });
    // The stand-in answers a command it was given no answer for with UNKNOWN_COMMAND.
    const error = yield* Effect.flip(runtime.request({ case: "closeStdin", value: { processId: "proc_1" } }));
    assert.strictEqual(result.case, "health");
    assert.strictEqual(error._tag, "SealantDaemonError");
    if (error._tag === "SealantDaemonError") assert.strictEqual(error.code, ControlErrorCode.UNKNOWN_COMMAND);
  }).pipe(Effect.provide(layerTest)),
);

it.effect("request takes no command that opens a channel, even cast past its type", () =>
  Effect.gen(function* () {
    const runtime = yield* SealantRuntimeClient;
    const sealantd = yield* SealantRuntimeTest;
    yield* sealantd.answer("exec", {
      outcome: { case: "ok", value: { result: { case: "execAccepted", value: { processId: "proc_1" } } } },
    });
    // Unattached exec is still a request.
    const accepted = yield* runtime.request({ case: "exec", value: { executable: "/bin/true", attach: false } });
    assert.strictEqual(accepted.case, "execAccepted");

    // @ts-expect-error: an attached exec opens a channel; `execAttached` scopes it.
    const exec = yield* Effect.flip(runtime.request({ case: "exec", value: { executable: "/bin/cat", attach: true } }));
    // @ts-expect-error: `attachSession` scopes the channel.
    const attach = yield* Effect.flip(runtime.request({ case: "attachSession", value: { sessionId: "sess_1" } }));
    // @ts-expect-error: `openForward` scopes the channel.
    const forward = yield* Effect.flip(runtime.request({ case: "openForward", value: {} }));
    // @ts-expect-error: `openSftp` scopes the channel.
    const sftp = yield* Effect.flip(runtime.request({ case: "openSftp", value: {} }));

    for (const [error, method] of [
      [exec, "execAttached"],
      [attach, "attachSession"],
      [forward, "openForward"],
      [sftp, "openSftp"],
    ] as const) {
      assert.strictEqual(error._tag, "SealantClientError");
      assert.include(error.message, `use ${method}`);
    }
    // Only the unattached exec reached sealantd.
    const { requests } = yield* sealantd.sent;
    assert.deepStrictEqual(
      requests.map((r) => r.command?.command.case),
      ["exec"],
    );
  }).pipe(Effect.provide(layerTest)),
);

// ===================== events =====================

const event = (eventId: string, sequence: bigint) =>
  ({ message: { case: "event", value: { eventId, sequence } } }) as const;
const lagged = (missed: bigint, afterSequence: bigint) =>
  ({
    message: { case: "eventsLagged", value: { missed, afterSequence, resentAllCritical: false } },
  }) as const;

it.effect("events stream, and a gap fails with SealantEventsLaggedError", () =>
  Effect.gen(function* () {
    const { events } = yield* SealantRuntimeEvents;
    const sealantd = yield* SealantRuntimeTest;
    yield* sealantd.send(event("evt_1", 1n));
    const first = yield* events.pipe(Stream.take(1), Stream.runCollect);
    yield* sealantd.send(lagged(3n, 1n));
    const gap = yield* Effect.flip(Stream.runDrain(events));
    expect(Array.from(first).map((e) => e.eventId)).toEqual(["evt_1"]);
    assert.strictEqual(gap._tag, "SealantEventsLaggedError");
    if (gap._tag === "SealantEventsLaggedError") {
      assert.strictEqual(gap.source, "daemon");
      assert.strictEqual(gap.missed, 3n);
      assert.strictEqual(gap.afterSequence, 1n);
    }
  }).pipe(Effect.provide(layerTest)),
);

it.effect("an interrupted event reader leaves the next event and gap to the next reader", () =>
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
    expect(Array.from(next).map((e) => e.eventId)).toEqual(["evt_1"]);
    assert.strictEqual(gap._tag, "SealantEventsLaggedError");
  }).pipe(Effect.provide(layerTest)),
);
