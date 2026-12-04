// @sealant/runtime-client/effect
//
// The client for Effect v4 callers: a `SealantRuntimeClient` service whose layer connects to
// sealantd and closes the connection with its scope, typed errors, and requests that an
// interrupted fiber cancels.
//
//   const program = Effect.gen(function* () {
//     const runtime = yield* SealantRuntimeClient;
//     const { processId } = yield* runtime.exec({ executable: "/bin/true" });
//   }).pipe(Effect.provide(layer({ socketPath })));
//
// Each request carries the calling fiber's span as its trace context, unless the fiber turned
// propagation off with `Tracer.DisablePropagation`. A client built outside Effect takes the same
// trace context through `effectTraceContext`:
//
//   SealantClient.fromStream(duplex, { traceContext: effectTraceContext })
//
// `effect` is an optional peer dependency: only this entry point imports it.

import { Context, Effect, Fiber, Layer, Schema, type Scope, Stream, Tracer } from "effect";
import {
  ControlErrorCode,
  type Capabilities,
  type EventEnvelope,
  type ExecAccepted,
  type ForwardOpened,
  type HealthReport,
  type ProcessAttached,
  type ProcessList,
  type SessionList,
  type SessionOpened,
  type SessionOutput,
  type SftpOpened,
  type Signal,
  type StreamAttached,
} from "@sealant/runtime-protocol";

import type { Channel } from "./channel.js";
import {
  EventsLaggedError,
  RequestTimeoutError,
  SealantClient,
  type AttachSessionOptions,
  type ClientOptions,
  type ExecOptions,
  type OpenSessionOptions,
  type OpenSftpOptions,
  type RequestOptions,
} from "./client.js";
import { SealantError, type OpenForwardOptions, type TraceInput } from "./wire.js";

/**
 * The current fiber's span as a W3C trace context, or undefined when no fiber is running, it is in
 * no span, or it turned propagation off with `Tracer.DisablePropagation`.
 */
export function effectTraceContext(): TraceInput | undefined {
  const fiber = Fiber.getCurrent();
  if (fiber === undefined || fiber.getRef(Tracer.DisablePropagation)) return undefined;
  const span = Context.getOrUndefined(fiber.context, Tracer.ParentSpan);
  if (span === undefined) return undefined;
  return `00-${span.traceId}-${span.spanId}-${span.sampled ? "01" : "00"}`;
}

// ===================== errors =====================

/** sealantd answered the request with an error. */
export class SealantDaemonError extends Schema.TaggedError<SealantDaemonError>()(
  "SealantDaemonError",
  {
    /** sealantd's error code, e.g. `ControlErrorCode.PROCESS_START_FAILED`. */
    code: Schema.Enum(ControlErrorCode),
    message: Schema.String,
    /** Machine-readable detail, as JSON, when sealantd sent any. */
    detailJson: Schema.optional(Schema.String),
    /** The client's {@link SealantError}. */
    cause: Schema.Defect(),
  },
) {}

/** The request got no answer within its timeout. sealantd may still carry it out. */
export class SealantTimeoutError extends Schema.TaggedError<SealantTimeoutError>()(
  "SealantTimeoutError",
  {
    /** The command that was sent, e.g. `exec`. */
    command: Schema.String,
    timeoutMs: Schema.Number,
    message: Schema.String,
    /** The client's {@link RequestTimeoutError}. */
    cause: Schema.Defect(),
  },
) {}

/**
 * The request failed without an answer from sealantd: the connection could not be made, closed or
 * was lost, the client was closed, or sealantd lacks a capability the call needs.
 */
export class SealantClientError extends Schema.TaggedError<SealantClientError>()(
  "SealantClientError",
  {
    message: Schema.String,
    cause: Schema.Defect(),
  },
) {}

/**
 * Events were lost at this point of {@link SealantRuntimeClientService.events}, and a critical one
 * may be among them. Running the stream again (`Stream.retry`) reads on from after the gap; a
 * caller waiting for one event asks for the state instead (`listProcesses`, `listSessions`).
 */
export class SealantEventsLaggedError extends Schema.TaggedError<SealantEventsLaggedError>()(
  "SealantEventsLaggedError",
  {
    /** `daemon`: this connection fell behind sealantd. `client`: the events went unread. */
    source: Schema.Literals(["daemon", "client"]),
    missed: Schema.BigInt,
    afterSequence: Schema.optional(Schema.BigInt),
    message: Schema.String,
    /** The client's {@link EventsLaggedError}. */
    cause: Schema.Defect(),
  },
) {}

/** Every way a request can fail. */
export const RuntimeClientError = Schema.Union([
  SealantDaemonError,
  SealantTimeoutError,
  SealantClientError,
]);
export type RuntimeClientError = typeof RuntimeClientError.Type;

const messageOf = (cause: unknown): string =>
  cause instanceof Error ? cause.message : String(cause);

function requestError(cause: unknown): RuntimeClientError {
  if (cause instanceof SealantError) {
    // The code is checked against the enum the client was built with; a newer sealantd may send
    // one it does not name, which is still its answer, not a defect.
    return new SealantDaemonError(
      { code: cause.code, message: cause.message, detailJson: cause.detailJson, cause },
      { disableChecks: true },
    );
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

// ===================== the service =====================

/** An attached session's channel, closed (detached on sealantd) when its scope closes. */
export interface SessionAttachment {
  readonly result: StreamAttached;
  readonly channel: Channel;
}

/** An attached exec's channels. Closing its scope closes them here and lets the process finish
 * unread, as {@link SealantClient.execAttached} describes. */
export interface ExecAttachment {
  readonly result: ProcessAttached;
  readonly channel: Channel;
  readonly stderrChannel?: Channel;
}

/** A forward's channel, closed on sealantd when its scope closes. */
export interface ForwardAttachment {
  readonly result: ForwardOpened;
  readonly channel: Channel;
}

/** An SFTP channel, closed on sealantd when its scope closes. */
export interface SftpAttachment {
  readonly result: SftpOpened;
  readonly channel: Channel;
}

/**
 * {@link SealantClient}'s requests as effects. Interrupting the fiber aborts the request: it stops
 * waiting, and a channel opener's channel is closed. sealantd may still carry out a request
 * already sent. Each method documents its counterpart on {@link SealantClient}.
 */
export interface SealantRuntimeClientService {
  /** The client underneath, for what this service does not wrap (spool claims, `bindMount`). */
  readonly client: SealantClient;
  readonly health: () => Effect.Effect<HealthReport, RuntimeClientError>;
  readonly getCapabilities: () => Effect.Effect<Capabilities, RuntimeClientError>;
  readonly listProcesses: (executionId?: string) => Effect.Effect<ProcessList, RuntimeClientError>;
  readonly exec: (options: ExecOptions) => Effect.Effect<ExecAccepted, RuntimeClientError>;
  /** An attached exec, its channels closed with the scope. */
  readonly execAttached: (
    options: ExecOptions,
  ) => Effect.Effect<ExecAttachment, RuntimeClientError, Scope.Scope>;
  readonly writeStdin: (
    target: string | { processId: string } | { sessionId: string },
    data: Uint8Array,
  ) => Effect.Effect<void, RuntimeClientError>;
  readonly signalProcess: (
    processId: string,
    signal: number,
  ) => Effect.Effect<void, RuntimeClientError>;
  readonly openSession: (
    options: OpenSessionOptions,
  ) => Effect.Effect<SessionOpened, RuntimeClientError>;
  /** An attachment to a session, detached with the scope. The session itself runs on. */
  readonly attachSession: (
    sessionId: string,
    options?: AttachSessionOptions,
  ) => Effect.Effect<SessionAttachment, RuntimeClientError, Scope.Scope>;
  readonly closeSession: (sessionId: string) => Effect.Effect<void, RuntimeClientError>;
  readonly resizePty: (
    sessionId: string,
    cols: number,
    rows: number,
  ) => Effect.Effect<void, RuntimeClientError>;
  readonly listSessions: () => Effect.Effect<SessionList, RuntimeClientError>;
  readonly signalSession: (
    sessionId: string,
    signal: Signal,
  ) => Effect.Effect<void, RuntimeClientError>;
  readonly readSessionOutput: (
    sessionId: string,
    fromSequence: number | bigint,
    maxBytes?: number | bigint,
  ) => Effect.Effect<SessionOutput, RuntimeClientError>;
  /** An SFTP channel, closed with the scope. */
  readonly openSftp: (
    options?: OpenSftpOptions,
  ) => Effect.Effect<SftpAttachment, RuntimeClientError, Scope.Scope>;
  /** A forward, closed with the scope. */
  readonly openForward: (
    options: OpenForwardOptions,
  ) => Effect.Effect<ForwardAttachment, RuntimeClientError, Scope.Scope>;
  /**
   * The connection's events, as {@link SealantClient.events}: each run reads on from where the
   * last one stopped, and runs at once share the events between them. Fails with
   * {@link SealantEventsLaggedError} where events were lost; ends when the connection closes.
   */
  readonly events: Stream.Stream<EventEnvelope, SealantEventsLaggedError | SealantClientError>;
}

export class SealantRuntimeClient extends Context.Service<
  SealantRuntimeClient,
  SealantRuntimeClientService
>()("@sealant/runtime-client/effect/SealantRuntimeClient") {}

/** Send a request with the fiber's abort signal and its span as the trace context. */
const send = <A>(f: (options: RequestOptions) => Promise<A>): Effect.Effect<A, RuntimeClientError> =>
  Effect.tryPromise({
    // Runs on the calling fiber, so the trace context is that fiber's.
    try: (signal) => f({ signal, trace: effectTraceContext() }),
    catch: requestError,
  });

/** {@link send} for a channel opener: the channels close when the scope does. The request stays
 * interruptible; an answer that comes after it gave up has its channel closed by the client. */
const open = <A extends { readonly channel: Channel; readonly stderrChannel?: Channel }>(
  f: (options: RequestOptions) => Promise<A>,
): Effect.Effect<A, RuntimeClientError, Scope.Scope> =>
  Effect.acquireRelease(
    send(f),
    ({ channel, stderrChannel }) =>
      Effect.sync(() => {
        channel.destroy();
        stderrChannel?.destroy();
      }),
    { interruptible: true },
  );

/**
 * The service over a client someone else owns: closing the client stays theirs. Requests carry the
 * calling fiber's span whatever the client's own `traceContext`.
 */
export function fromClient(client: SealantClient): SealantRuntimeClientService {
  const health = Effect.fn("SealantRuntimeClient.health")(function* () {
    return yield* send((request) => client.health(request));
  });
  const getCapabilities = Effect.fn("SealantRuntimeClient.getCapabilities")(function* () {
    return yield* send((request) => client.getCapabilities(request));
  });
  const listProcesses = Effect.fn("SealantRuntimeClient.listProcesses")(function* (
    executionId?: string,
  ) {
    return yield* send((request) => client.listProcesses(executionId, request));
  });
  const exec = Effect.fn("SealantRuntimeClient.exec")(function* (options: ExecOptions) {
    return yield* send((request) => client.exec(options, request));
  });
  const execAttached = Effect.fn("SealantRuntimeClient.execAttached")(function* (
    options: ExecOptions,
  ) {
    return yield* open((request) => client.execAttached(options, request));
  });
  const writeStdin = Effect.fn("SealantRuntimeClient.writeStdin")(function* (
    target: string | { processId: string } | { sessionId: string },
    data: Uint8Array,
  ) {
    return yield* send((request) => client.writeStdin(target, data, request));
  });
  const signalProcess = Effect.fn("SealantRuntimeClient.signalProcess")(function* (
    processId: string,
    signal: number,
  ) {
    return yield* send((request) => client.signalProcess(processId, signal, request));
  });
  const openSession = Effect.fn("SealantRuntimeClient.openSession")(function* (
    options: OpenSessionOptions,
  ) {
    return yield* send((request) => client.openSession(options, request));
  });
  const attachSession = Effect.fn("SealantRuntimeClient.attachSession")(function* (
    sessionId: string,
    options?: AttachSessionOptions,
  ) {
    return yield* open((request) => client.attachSession(sessionId, options, request));
  });
  const closeSession = Effect.fn("SealantRuntimeClient.closeSession")(function* (
    sessionId: string,
  ) {
    return yield* send((request) => client.closeSession(sessionId, request));
  });
  const resizePty = Effect.fn("SealantRuntimeClient.resizePty")(function* (
    sessionId: string,
    cols: number,
    rows: number,
  ) {
    return yield* send((request) => client.resizePty(sessionId, cols, rows, request));
  });
  const listSessions = Effect.fn("SealantRuntimeClient.listSessions")(function* () {
    return yield* send((request) => client.listSessions(request));
  });
  const signalSession = Effect.fn("SealantRuntimeClient.signalSession")(function* (
    sessionId: string,
    signal: Signal,
  ) {
    return yield* send((request) => client.signalSession(sessionId, signal, request));
  });
  const readSessionOutput = Effect.fn("SealantRuntimeClient.readSessionOutput")(function* (
    sessionId: string,
    fromSequence: number | bigint,
    maxBytes?: number | bigint,
  ) {
    return yield* send((request) =>
      client.readSessionOutput(sessionId, fromSequence, maxBytes, request),
    );
  });
  const openSftp = Effect.fn("SealantRuntimeClient.openSftp")(function* (
    options?: OpenSftpOptions,
  ) {
    return yield* open((request) => client.openSftp(options, request));
  });
  const openForward = Effect.fn("SealantRuntimeClient.openForward")(function* (
    options: OpenForwardOptions,
  ) {
    return yield* open((request) => client.openForward(options, request));
  });
  const events = Stream.fromAsyncIterable(
    { [Symbol.asyncIterator]: () => client.events() },
    eventsError,
  );

  return SealantRuntimeClient.of({
    client,
    health,
    getCapabilities,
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
    events,
  });
}

/** Where and how to connect: {@link SealantClient.connect}'s socket path and options. */
export interface ConnectOptions extends ClientOptions {
  readonly socketPath: string;
  /** How many times to try connecting (default 100). */
  readonly retries?: number;
  /** How long to wait between tries, in ms (default 20). */
  readonly delayMs?: number;
}

/**
 * Connect to sealantd and close the connection when the scope closes. The client takes
 * {@link effectTraceContext} as its `traceContext` unless the options name another.
 */
export const make = (
  options: ConnectOptions,
): Effect.Effect<SealantRuntimeClient["Service"], SealantClientError, Scope.Scope> =>
  Effect.acquireRelease(
    Effect.tryPromise({
      try: () =>
        SealantClient.connect(options.socketPath, {
          ...options,
          traceContext: options.traceContext ?? effectTraceContext,
        }),
      catch: (cause) =>
        new SealantClientError({
          message: `could not connect to sealantd at ${options.socketPath}: ${messageOf(cause)}`,
          cause,
        }),
    }),
    (client) => Effect.sync(() => client.close()),
  ).pipe(Effect.map(fromClient));

/** The service over a new connection to sealantd, closed when the layer is released. */
export const layer = (
  options: ConnectOptions,
): Layer.Layer<SealantRuntimeClient, SealantClientError> =>
  Layer.effect(SealantRuntimeClient, make(options));

/** The service over a client someone else owns and closes ({@link fromClient}). */
export const layerFromClient = (client: SealantClient): Layer.Layer<SealantRuntimeClient> =>
  Layer.succeed(SealantRuntimeClient, fromClient(client));
