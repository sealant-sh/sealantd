// The services over a `SealantClient`: connecting with retries the fiber can interrupt, wrapping a
// client someone else owns, and the layers for both.

import { Config, Context, Duration, Effect, Layer, Schedule, type Scope, Stream } from "effect";

import type { Signal } from "@sealant/runtime-protocol";

import type { Channel } from "../channel.js";
import {
  EventsLaggedError,
  RequestTimeoutError,
  SealantClient,
  type AttachSessionOptions,
  type ExecOptions,
  type OpenSessionOptions,
  type OpenSftpOptions,
  type RequestOptions,
} from "../client.js";
import { okResult, SealantError, type OpenForwardOptions } from "../wire.js";
import {
  SealantClientError,
  SealantDaemonError,
  SealantEventsLaggedError,
  SealantRuntimeClient,
  SealantRuntimeEvents,
  SealantTimeoutError,
  type ConnectOptions,
  type RequestCommand,
  type RuntimeClientError,
} from "./service.js";
import { effectTraceContext } from "./trace.js";

// ===================== errors =====================

const messageOf = (cause: unknown): string =>
  cause instanceof Error ? cause.message : String(cause);

function requestError(cause: unknown): RuntimeClientError {
  if (cause instanceof SealantError) {
    return new SealantDaemonError({
      code: cause.code,
      message: cause.message,
      detailJson: cause.detailJson,
      cause,
    });
  }
  if (cause instanceof RequestTimeoutError) {
    return new SealantTimeoutError({
      command: cause.command,
      timeoutMs: cause.timeoutMs,
      message: cause.message,
      cause,
    });
  }
  return new SealantClientError({ message: messageOf(cause), cause });
}

function eventsError(cause: unknown): SealantEventsLaggedError | SealantClientError {
  if (cause instanceof EventsLaggedError) {
    return new SealantEventsLaggedError({
      source: cause.source,
      missed: cause.missed,
      afterSequence: cause.afterSequence,
      message: cause.message,
      cause,
    });
  }
  return new SealantClientError({ message: messageOf(cause), cause });
}

// ===================== requests =====================

/** Send a request with the fiber's abort signal and its span as the trace context. */
const send = <A>(f: (options: RequestOptions) => Promise<A>): Effect.Effect<A, RuntimeClientError> =>
  Effect.tryPromise({
    // Runs on the calling fiber, so the trace context is that fiber's, or `null` when it has none
    // to send (propagation or tracing turned off): never the client's own hook.
    try: (signal) => f({ signal, trace: effectTraceContext() ?? null }),
    catch: requestError,
  });

/**
 * Start `start` and wait for it while the fiber may be interrupted; `release` what it acquired when
 * the scope closes. Interrupting the wait aborts `start`'s signal and returns at once. Should
 * `start` still produce a value, because it had one before the abort or between the abort and its
 * answer reaching the fiber, that value is released then: nothing it opens is left open. That
 * release runs with the interrupted fiber's services, and a failure in it is logged there as a
 * warning, since no scope is left to report it to.
 */
const acquireAborting = <A, E>(
  start: (signal: AbortSignal) => Promise<A>,
  onError: (cause: unknown) => E,
  release: (value: A) => Effect.Effect<void>,
): Effect.Effect<A, E, Scope.Scope> =>
  Effect.uninterruptibleMask((restore) =>
    Effect.suspend(() => {
      const controller = new AbortController();
      let started: Promise<A>;
      try {
        started = start(controller.signal);
      } catch (cause) {
        // A synchronous throw acquired nothing: it is a failure like a rejection.
        return Effect.fail(onError(cause));
      }
      return restore(Effect.tryPromise({ try: () => started, catch: onError })).pipe(
        Effect.onInterrupt(() =>
          Effect.gen(function* () {
            const context = yield* Effect.context<never>();
            controller.abort();
            started.then(
              (value) => {
                // Neither a failing release nor a broken logger may become an unhandled rejection.
                try {
                  Effect.runForkWith(context)(
                    release(value).pipe(
                      Effect.catchCause((cause) =>
                        Effect.logWarning(
                          "sealantd runtime client: could not release what an interrupted request opened",
                          cause,
                        ),
                      ),
                    ),
                  );
                } catch {}
              },
              () => {},
            );
          }),
        ),
        Effect.tap((value) => Effect.addFinalizer(() => release(value))),
      );
    }),
  );

/** Destroy every channel, each whatever the others throw, then throw what they threw. */
const destroyChannels = (channels: ReadonlyArray<Channel | undefined>): Effect.Effect<void> =>
  Effect.sync(() => {
    const errors: Array<unknown> = [];
    for (const channel of channels) {
      try {
        channel?.destroy();
      } catch (error) {
        errors.push(error);
      }
    }
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) throw new AggregateError(errors, "could not destroy the channels");
  });

/** {@link send} for a channel opener: the channels close when the scope does, and a channel that
 * opens as the fiber is interrupted is closed at once. */
const open = <A extends { readonly channel: Channel; readonly stderrChannel?: Channel }>(
  f: (options: RequestOptions) => Promise<A>,
): Effect.Effect<A, RuntimeClientError, Scope.Scope> =>
  acquireAborting(
    // Called on the calling fiber, inside its span; `null` keeps the client's own hook out, as in
    // `send`.
    (signal) => f({ signal, trace: effectTraceContext() ?? null }),
    requestError,
    ({ channel, stderrChannel }) => destroyChannels([channel, stderrChannel]),
  );

// ===================== the services over a client =====================

/** The method to use for a command that opens a channel, or undefined when it opens none. */
function channelOpener(command: RequestCommand): string | undefined {
  // Widened: a caller may have cast past `RequestCommand`.
  const { case: name, value } = command as { case: string | undefined; value?: { attach?: boolean } };
  switch (name) {
    case "attachSession":
      return "attachSession";
    case "openForward":
      return "openForward";
    case "openSftp":
      return "openSftp";
    case "exec":
      return value?.attach === true ? "execAttached" : undefined;
    default:
      return undefined;
  }
}

/** {@link SealantRuntimeClient} over `client`. */
function makeClient(client: SealantClient): SealantRuntimeClient["Service"] {
  const request = Effect.fn("SealantRuntimeClient.request")(function* (command: RequestCommand) {
    // The type keeps channel openers out; this keeps out a caller who casts past it.
    const opener = channelOpener(command);
    if (opener !== undefined) {
      return yield* new SealantClientError({
        message: `request does not send ${command.case}, which opens a channel: use ${opener}, which closes it with its scope`,
        cause: undefined,
      });
    }
    return yield* send(async (options) => okResult(await client.request(command, options)).result);
  });
  const health = Effect.fn("SealantRuntimeClient.health")(function* () {
    return yield* send((options) => client.health(options));
  });
  const getCapabilities = Effect.fn("SealantRuntimeClient.getCapabilities")(function* () {
    return yield* send((options) => client.getCapabilities(options));
  });
  const getMetrics = Effect.fn("SealantRuntimeClient.getMetrics")(function* () {
    return yield* send((options) => client.getMetrics(options));
  });
  const shutdown = Effect.fn("SealantRuntimeClient.shutdown")(function* (graceMillis?: number) {
    return yield* send((options) => client.shutdown(graceMillis, options));
  });
  const bindMount = Effect.fn("SealantRuntimeClient.bindMount")(function* (
    mountPath: string,
    subpath: string,
  ) {
    return yield* send((options) => client.bindMount(mountPath, subpath, options));
  });
  const listProcesses = Effect.fn("SealantRuntimeClient.listProcesses")(function* (
    executionId?: string,
  ) {
    return yield* send((options) => client.listProcesses(executionId, options));
  });
  const exec = Effect.fn("SealantRuntimeClient.exec")(function* (exec: ExecOptions) {
    return yield* send((options) => client.exec(exec, options));
  });
  const execAttached = Effect.fn("SealantRuntimeClient.execAttached")(function* (
    exec: ExecOptions,
  ) {
    return yield* open((options) => client.execAttached(exec, options));
  });
  const writeStdin = Effect.fn("SealantRuntimeClient.writeStdin")(function* (
    target: string | { processId: string } | { sessionId: string },
    data: Uint8Array,
  ) {
    return yield* send((options) => client.writeStdin(target, data, options));
  });
  const signalProcess = Effect.fn("SealantRuntimeClient.signalProcess")(function* (
    processId: string,
    signal: number,
  ) {
    return yield* send((options) => client.signalProcess(processId, signal, options));
  });
  const openSession = Effect.fn("SealantRuntimeClient.openSession")(function* (
    session: OpenSessionOptions,
  ) {
    return yield* send((options) => client.openSession(session, options));
  });
  const attachSession = Effect.fn("SealantRuntimeClient.attachSession")(function* (
    sessionId: string,
    attach?: AttachSessionOptions,
  ) {
    return yield* open((options) => client.attachSession(sessionId, attach, options));
  });
  const closeSession = Effect.fn("SealantRuntimeClient.closeSession")(function* (
    sessionId: string,
  ) {
    return yield* send((options) => client.closeSession(sessionId, options));
  });
  const resizePty = Effect.fn("SealantRuntimeClient.resizePty")(function* (
    sessionId: string,
    cols: number,
    rows: number,
  ) {
    return yield* send((options) => client.resizePty(sessionId, cols, rows, options));
  });
  const listSessions = Effect.fn("SealantRuntimeClient.listSessions")(function* () {
    return yield* send((options) => client.listSessions(options));
  });
  const signalSession = Effect.fn("SealantRuntimeClient.signalSession")(function* (
    sessionId: string,
    signal: Signal,
  ) {
    return yield* send((options) => client.signalSession(sessionId, signal, options));
  });
  const readSessionOutput = Effect.fn("SealantRuntimeClient.readSessionOutput")(function* (
    sessionId: string,
    fromSequence: number | bigint,
    maxBytes?: number | bigint,
  ) {
    return yield* send((options) =>
      client.readSessionOutput(sessionId, fromSequence, maxBytes, options),
    );
  });
  const openSftp = Effect.fn("SealantRuntimeClient.openSftp")(function* (
    sftp?: OpenSftpOptions,
  ) {
    return yield* open((options) => client.openSftp(sftp, options));
  });
  const openForward = Effect.fn("SealantRuntimeClient.openForward")(function* (
    forward: OpenForwardOptions,
  ) {
    return yield* open((options) => client.openForward(forward, options));
  });

  return SealantRuntimeClient.of({
    request,
    health,
    getCapabilities,
    getMetrics,
    shutdown,
    bindMount,
    listProcesses,
    exec,
    execAttached,
    writeStdin,
    signalProcess,
    openSession,
    attachSession,
    closeSession,
    resizePty,
    listSessions,
    signalSession,
    readSessionOutput,
    openSftp,
    openForward,
  });
}

/** {@link SealantRuntimeEvents} over `client`. */
function makeEvents(client: SealantClient): SealantRuntimeEvents["Service"] {
  // Each run takes a new iterator, and the stream returns it when the run ends or is interrupted.
  const events = Stream.fromAsyncIterable(
    { [Symbol.asyncIterator]: () => client.events() },
    eventsError,
  );
  const replaySpooledEvents = Effect.fn("SealantRuntimeEvents.replaySpooledEvents")(function* () {
    return yield* send((options) => client.replaySpooledEvents(options));
  });
  const claimSpooledEvents = Effect.fn("SealantRuntimeEvents.claimSpooledEvents")(function* (
    claim?: { readonly liveAck?: boolean },
  ) {
    return yield* send((options) => client.claimSpooledEvents({ ...options, liveAck: claim?.liveAck }));
  });
  const ackLiveEvents = Effect.fn("SealantRuntimeEvents.ackLiveEvents")(function* (
    throughSequence: bigint,
  ) {
    return yield* send((options) => client.ackLiveEvents(throughSequence, options));
  });
  const ackSpooledEvents = Effect.fn("SealantRuntimeEvents.ackSpooledEvents")(function* () {
    return yield* send((options) => client.ackSpooledEvents(options));
  });
  const muteEvents = Effect.fn("SealantRuntimeEvents.muteEvents")(function* () {
    return yield* send((options) => client.muteEvents(options));
  });

  return SealantRuntimeEvents.of({
    events,
    replaySpooledEvents,
    claimSpooledEvents,
    ackLiveEvents,
    ackSpooledEvents,
    muteEvents,
  });
}

/**
 * Both services over a client someone else owns: closing the client stays theirs. Requests carry
 * the calling fiber's span, or none while it disabled propagation, whatever the client's own
 * `traceContext`.
 */
export function fromClient(
  client: SealantClient,
): Context.Context<SealantRuntimeClient | SealantRuntimeEvents> {
  return Context.make(SealantRuntimeClient, makeClient(client)).pipe(
    Context.add(SealantRuntimeEvents, makeEvents(client)),
  );
}

// ===================== connecting =====================

/** Node's error for a socket it could not reach (none there yet, or nothing listening): another
 * try may succeed. Anything else, such as an option out of range, fails the same way every time. */
const isDialError = (cause: unknown): boolean =>
  cause instanceof Error && (cause as NodeJS.ErrnoException).syscall === "connect";

/**
 * Connect to sealantd, trying up to `retries` times `delayMs` apart while its socket cannot be
 * reached, and close the connection when the scope closes: the scope finishes closing once the
 * socket has closed, or once a peer that held it open has had it destroyed
 * ({@link SealantClient.closeAndWait}). Options out of range, and `retries` of
 * 0 or below, fail at once, before any socket opens. Interrupting it stops at once, between tries or during one; a
 * connection made as it is interrupted is closed. The client takes {@link effectTraceContext} as
 * its `traceContext` unless the options name another.
 */
export const connect: (
  options: ConnectOptions,
) => Effect.Effect<
  Context.Context<SealantRuntimeClient | SealantRuntimeEvents>,
  SealantClientError,
  Scope.Scope
> = Effect.fn("SealantRuntimeClient.connect")(function* (options: ConnectOptions) {
  const { socketPath, retries = 100, delayMs = 20, ...clientOptions } = options;
  // `retries` counts every try, the first included, as in `SealantClient.connect`: none at all
  // (0, below, or NaN) makes no try.
  if (!(retries > 0)) {
    return yield* new SealantClientError({
      message: `could not connect to sealantd at ${socketPath}: retries is ${retries}, so it made no try`,
      cause: undefined,
    });
  }
  const attempt: Effect.Effect<SealantClient, SealantClientError, Scope.Scope> = acquireAborting(
    (signal) =>
      SealantClient.connect(socketPath, {
        ...clientOptions,
        traceContext: clientOptions.traceContext ?? effectTraceContext,
        retries: 1,
        signal,
      }),
    (cause) =>
      new SealantClientError({
        message: isDialError(cause)
          ? `could not connect to sealantd at ${socketPath}: ${messageOf(cause)}`
          : `could not start a client for sealantd at ${socketPath}: ${messageOf(cause)}`,
        cause,
      }),
    // The scope closes once the socket has, or once a peer that holds it open has had it destroyed.
    (client) => Effect.promise(() => client.closeAndWait()),
  );
  const client = yield* attempt.pipe(
    Effect.retry({
      schedule: Schedule.spaced(Duration.millis(delayMs)).pipe(
        Schedule.upTo({ times: Math.max(0, retries - 1) }),
      ),
      while: (error) => isDialError(error.cause),
    }),
  );
  return fromClient(client);
});

// ===================== layers =====================

/** Both services over a new connection to sealantd, closed when the layer is released. */
export const layer = (
  options: ConnectOptions,
): Layer.Layer<SealantRuntimeClient | SealantRuntimeEvents, SealantClientError> =>
  Layer.effectContext(connect(options));

/**
 * {@link layer} with its options read through `Config`:
 *
 *   layerConfig({ socketPath: Config.String("SEALANTD_SOCKET") })
 */
export const layerConfig = (
  config: Config.Wrap<ConnectOptions>,
): Layer.Layer<
  SealantRuntimeClient | SealantRuntimeEvents,
  SealantClientError | Config.ConfigError
> =>
  Layer.effectContext(
    Effect.gen(function* () {
      return yield* connect(yield* Config.unwrap(config));
    }),
  );

/** Both services over a client someone else owns and closes ({@link fromClient}). */
export const layerFromClient = (
  client: SealantClient,
): Layer.Layer<SealantRuntimeClient | SealantRuntimeEvents> =>
  Layer.succeedContext(fromClient(client));
