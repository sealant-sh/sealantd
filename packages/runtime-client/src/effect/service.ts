// The services' shapes, tags and errors. Nothing here connects or wraps a client: that is
// `layer.ts`.

import { Context, type Effect, Schema, type Scope, type Stream } from "effect";
import {
  ControlErrorCode,
  type Capabilities,
  type CommandResult,
  type EventEnvelope,
  type ExecAccepted,
  type ForwardOpened,
  type HealthReport,
  type ProcessAttached,
  type ProcessList,
  type RuntimeMetrics,
  type SessionList,
  type SessionOpened,
  type SessionOutput,
  type SftpOpened,
  type Signal,
  type StreamAttached,
} from "@sealant/runtime-protocol";

import type { Channel } from "../channel.js";
import type {
  AttachSessionOptions,
  ClientOptions,
  ExecOptions,
  OpenSessionOptions,
  OpenSftpOptions,
} from "../client.js";
import type { CommandInit, OpenForwardOptions } from "../wire.js";

// ===================== errors =====================

/** sealantd answered the request with an error. */
export class SealantDaemonError extends Schema.TaggedError<SealantDaemonError>()(
  "SealantDaemonError",
  {
    /**
     * sealantd's error code, e.g. `ControlErrorCode.PROCESS_START_FAILED`. A newer sealantd may
     * send one this client does not name: it is still its answer, and arrives as its number.
     */
    code: Schema.Union([Schema.Enum(ControlErrorCode), Schema.Number]),
    message: Schema.String,
    /** Machine-readable detail, as JSON, when sealantd sent any. */
    detailJson: Schema.optional(Schema.String),
    /** The client's `SealantError`. */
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
    /** The client's `RequestTimeoutError`. */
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
 * Events were lost at this point of {@link SealantRuntimeEventsService.events}, and a critical one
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
    /** The client's `EventsLaggedError`. */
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

// ===================== requests =====================

type Command = NonNullable<CommandInit>;

/** A command that opens a channel. Each has its own method, which closes the channel with its
 * scope: `attachSession`, `openForward`, `openSftp`, and `execAttached` for an attached `exec`. */
type ChannelOpenerCase = "attachSession" | "openForward" | "openSftp";

/**
 * What {@link SealantRuntimeClientService.request} sends: any command but the ones that open a
 * channel, and `exec` only unattached. A channel opened through `request` would have no scope to
 * close it.
 */
export type RequestCommand =
  | Exclude<Command, { case: ChannelOpenerCase | "exec" | undefined }>
  | {
      readonly case: "exec";
      readonly value: Extract<Command, { case: "exec" }>["value"] & { readonly attach?: false };
    };

// ===================== attachments =====================

/** An attached session's channel, closed (detached on sealantd) when its scope closes. */
export interface SessionAttachment {
  readonly result: StreamAttached;
  readonly channel: Channel;
}

/** An attached exec's channels. Closing its scope closes them here and lets the process finish
 * unread, as `SealantClient.execAttached` describes. */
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

// ===================== the services =====================

/**
 * sealantd's requests as effects, each named after its counterpart on `SealantClient`, which
 * documents it. Interrupting the fiber aborts the request: it stops waiting, and a channel
 * opener's channel is closed. sealantd may still carry out a request already sent. Each request
 * carries the calling fiber's span as its trace context, and none while the fiber has
 * `Tracer.DisablePropagation` set.
 */
export interface SealantRuntimeClientService {
  /**
   * Send any command and answer its result, for commands with no method of their own
   * (`captureStatus`, `dotfilesApply`, `closeStdin`, ...). A control error fails with
   * {@link SealantDaemonError}. It takes no command that opens a channel ({@link RequestCommand}):
   * use the method that scopes it, such as `attachSession` or `openForward`.
   */
  readonly request: (
    command: RequestCommand,
  ) => Effect.Effect<CommandResult["result"], RuntimeClientError>;
  readonly health: () => Effect.Effect<HealthReport, RuntimeClientError>;
  readonly getCapabilities: () => Effect.Effect<Capabilities, RuntimeClientError>;
  readonly getMetrics: () => Effect.Effect<RuntimeMetrics, RuntimeClientError>;
  readonly shutdown: (graceMillis?: number) => Effect.Effect<void, RuntimeClientError>;
  readonly bindMount: (
    mountPath: string,
    subpath: string,
  ) => Effect.Effect<void, RuntimeClientError>;
  readonly listProcesses: (executionId?: string) => Effect.Effect<ProcessList, RuntimeClientError>;
  readonly exec: (options: ExecOptions) => Effect.Effect<ExecAccepted, RuntimeClientError>;
  /** An attached exec, its channels closed with the scope. */
  readonly execAttached: (
    options: ExecOptions,
  ) => Effect.Effect<ExecAttachment, RuntimeClientError, Scope.Scope>;
  /** Write to a process's stdin (a bare id or `{ processId }`) or a session's input
   * (`{ sessionId }`). */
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
}

/** sealantd's requests over one connection. */
export class SealantRuntimeClient extends Context.Service<
  SealantRuntimeClient,
  SealantRuntimeClientService
>()("@sealant/runtime-client/effect/SealantRuntimeClient") {}

/**
 * The same connection's events, and the spool that holds them for a consumer that must store them
 * ({@link SealantRuntimeEventsService.claimSpooledEvents}). Each method is named after its
 * counterpart on `SealantClient`, which documents it, and is traced and interrupted as
 * {@link SealantRuntimeClientService}'s are.
 */
export interface SealantRuntimeEventsService {
  /**
   * The connection's events, as `SealantClient.events`: each run reads on from where the last one
   * stopped, and runs at once share the events between them. Fails with
   * {@link SealantEventsLaggedError} where events were lost; ends when the connection closes. A
   * run that is interrupted takes nothing more: the next event goes to the next run.
   */
  readonly events: Stream.Stream<EventEnvelope, SealantEventsLaggedError | SealantClientError>;
  /** Send this connection the spooled events no client received; answers how many. */
  readonly replaySpooledEvents: () => Effect.Effect<number, RuntimeClientError>;
  /** `replaySpooledEvents`, kept spooled until {@link ackSpooledEvents}; `liveAck` makes this
   * connection a live sink acknowledged with {@link ackLiveEvents}. */
  readonly claimSpooledEvents: (options?: {
    readonly liveAck?: boolean;
  }) => Effect.Effect<number, RuntimeClientError>;
  readonly ackLiveEvents: (throughSequence: bigint) => Effect.Effect<void, RuntimeClientError>;
  readonly ackSpooledEvents: () => Effect.Effect<void, RuntimeClientError>;
  /** Read no more events on this connection; answers whether sealantd stopped sending them. */
  readonly muteEvents: () => Effect.Effect<boolean, RuntimeClientError>;
}

/** sealantd's events over the same connection as {@link SealantRuntimeClient}. */
export class SealantRuntimeEvents extends Context.Service<
  SealantRuntimeEvents,
  SealantRuntimeEventsService
>()("@sealant/runtime-client/effect/SealantRuntimeEvents") {}

// ===================== options =====================

/** Where and how to connect: the socket path, `SealantClient`'s options, and how to retry. */
export interface ConnectOptions extends ClientOptions {
  readonly socketPath: string;
  /** How many times to try connecting, the first try included (default 100). 0 makes no try. */
  readonly retries?: number;
  /** How long to wait between tries, in ms (default 20). */
  readonly delayMs?: number;
}
