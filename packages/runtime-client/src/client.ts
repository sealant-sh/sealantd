// @sealant/runtime-client
//
// Ergonomic, typed TypeScript client for sealantd over the Protobuf wire (ADR-0012). Uses IPC (a Unix
// domain socket) as the language boundary — never in-process FFI (plan §19). Built on the
// Buf-generated protobuf-es types from @sealant/runtime-protocol, so commands, responses, and events
// are fully typed (discriminated unions + TS enums).

import net from "node:net";
import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { Buffer } from "node:buffer";
import { setTimeout as delay } from "node:timers/promises";
import type { Duplex } from "node:stream";

import { toBinary } from "@bufbuild/protobuf";
import {
  CommandSchema,
  create,
  EventEnvelopeSchema,
  FrameDecoder,
  AttachMode,
  SessionMode,
  type Capabilities,
  type ControlResponse,
  type EventEnvelope,
  type EventsLagged,
  type ExecAccepted,
  type ForwardOpened,
  type HealthReport,
  type ProcessAttached,
  type ProcessList,
  type RuntimeMetrics,
  type ServerMessage,
  type SessionList,
  type SessionOpened,
  type SessionOutput,
  type SftpOpened,
  type Signal,
  type StreamAttached,
  type StreamFrame,
} from "@sealant/runtime-protocol";

import {
  Channel,
  DEFAULT_MAX_CHANNEL_INBOUND_BYTES,
  type ChannelTransport,
} from "./channel.js";
import { Drain } from "./drain.js";
import {
  okResult,
  openForwardCommand,
  requestFrame,
  resultValue,
  streamFrame,
  wireTrace,
  type CommandInit,
  type OpenForwardOptions,
  type StreamPayload,
  type TraceInput,
} from "./wire.js";

export {
  Channel,
  ChannelOverflowError,
  CHANNEL_FRAME_COST,
  DEFAULT_MAX_CHANNEL_INBOUND_BYTES,
} from "./channel.js";
export type { ChannelTransport, ChannelClose, ChannelFrame, ChannelOptions } from "./channel.js";
export { SealantError, type OpenForwardOptions, type TraceInput } from "./wire.js";

type Pending = {
  resolve: (response: ControlResponse) => void;
  reject: (error: unknown) => void;
};

/** One entry of the client's event queue: an event and its encoded size, or the place where
 * events were lost. */
type Queued =
  | { kind: "event"; event: EventEnvelope; bytes: number }
  | { kind: "gap"; error: EventsLaggedError };

type EventWaiter = {
  resolve: (result: IteratorResult<EventEnvelope>) => void;
  reject: (error: EventsLaggedError) => void;
};

/** How many events {@link SealantClient.events} holds unread, by default. */
export const DEFAULT_MAX_QUEUED_EVENTS = 8192;

/** How many bytes of events {@link SealantClient.events} holds unread, by default: 16 MiB. */
export const DEFAULT_MAX_QUEUED_EVENT_BYTES = 16 * 1024 * 1024;

/**
 * How long a connection may send nothing before the client checks it is alive, by default:
 * 30 seconds. sealantd sends a heartbeat event every 15 seconds, so an ordinary connection is
 * never checked.
 */
export const DEFAULT_LIVENESS_INTERVAL_MS = 30 * 1000;

/**
 * How long the client keeps the connection paused for a spool claim's events while nobody takes
 * one off its queue: 30 seconds. Past it the client reads on, as it does when no claim runs, and
 * drops what the queue cannot hold.
 */
const CLAIM_PAUSE_STALL_MS = 30 * 1000;

/**
 * How long {@link SealantClient.closeAndWait} waits for the connection to close before destroying
 * it: 1 second. sealantd closes its side as soon as the client ends its own.
 */
export const DEFAULT_CLOSE_TIMEOUT_MS = 1000;

/** How long a request waits for its answer, by default: 10 minutes. */
export const DEFAULT_REQUEST_TIMEOUT_MS = 10 * 60 * 1000;

/**
 * Events were lost at this point of {@link SealantClient.events}, and a critical one (a
 * `process.exited`, a state change) may be among them. Thrown by the iterator's `next()` once
 * every event before the gap has been read; calling `events()` again reads on from after it. A
 * caller waiting for one event asks for the state instead (`listProcesses`, `listSessions`).
 */
export class EventsLaggedError extends Error {
  /** How many events were lost. */
  readonly missed: bigint;
  /** The sequence of the last event before the gap, when known. */
  readonly afterSequence: bigint | undefined;
  /**
   * `daemon`: the connection fell behind sealantd's event stream and it could not re-send every
   * critical event missed. `client`: the caller left more than `maxQueuedEvents`, or
   * `maxQueuedEventBytes`, unread, and the client dropped the newest.
   */
  readonly source: "daemon" | "client";
  constructor(source: "daemon" | "client", missed: bigint, afterSequence: bigint | undefined) {
    super(
      source === "daemon"
        ? `fell behind sealantd's events: ${missed} missed, critical ones among them`
        : `more than the queue holds went unread: ${missed} events dropped`,
    );
    this.name = "EventsLaggedError";
    this.source = source;
    this.missed = missed;
    this.afterSequence = afterSequence;
  }
}

/**
 * The connection sent nothing for {@link ClientOptions.livenessIntervalMs}, and then did not
 * answer a health check within as long again: the client closed it. Every request waiting on it
 * and every open channel fails with this.
 */
export class ConnectionLostError extends Error {
  /** How long the connection had been silent. */
  readonly silentMs: number;
  constructor(silentMs: number) {
    super(`sealantd sent nothing for ${silentMs} ms and did not answer a health check`);
    this.name = "ConnectionLostError";
    this.silentMs = silentMs;
  }
}

/** A request got no answer within its timeout. sealantd may still carry it out. */
export class RequestTimeoutError extends Error {
  /** The command that was sent, e.g. `exec`. */
  readonly command: string;
  readonly timeoutMs: number;
  constructor(command: string, timeoutMs: number) {
    super(`${command} got no answer from sealantd within ${timeoutMs} ms`);
    this.name = "RequestTimeoutError";
    this.command = command;
    this.timeoutMs = timeoutMs;
  }
}

/** `promise`, or `RequestTimeoutError` for `command` after `timeoutMs`, or the abort's reason. */
function within<T>(
  promise: Promise<T>,
  command: string,
  timeoutMs: number,
  signal: AbortSignal | undefined,
): Promise<T> {
  if (signal?.aborted) return Promise.reject(signal.reason);
  if (timeoutMs === Infinity && signal === undefined) return promise;
  return new Promise((resolve, reject) => {
    const settle = (then: () => void) => {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
      then();
    };
    const onAbort = () => settle(() => reject(signal?.reason));
    const timer =
      timeoutMs === Infinity
        ? undefined
        : setTimeout(() => settle(() => reject(new RequestTimeoutError(command, timeoutMs))), timeoutMs);
    signal?.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => settle(() => resolve(value)),
      (error: unknown) => settle(() => reject(error)),
    );
  });
}

function checkTimeout(timeoutMs: number, name: string): number {
  if (timeoutMs !== Infinity && !(Number.isSafeInteger(timeoutMs) && timeoutMs > 0)) {
    throw new RangeError(`${name} must be a positive integer or Infinity, got ${timeoutMs}`);
  }
  return timeoutMs;
}

/** Options for {@link SealantClient.openSession} (a subset of the wire `OpenSessionArgs`). */
export interface OpenSessionOptions {
  /** Shell/command to run; defaults to the daemon's configured default shell. */
  shell?: string;
  /** Arguments to the shell/command. */
  args?: string[];
  /** Working directory (defaults to the workspace root). */
  cwd?: string;
  /** Environment overlay entries. */
  env?: Array<{ key: string; value: string }>;
  /** Variables for the leader only, as {@link ExecOptions.secretEnv}. */
  secretEnv?: Array<{ key: string; value: string }>;
  /** Initial terminal columns. */
  cols: number;
  /** Initial terminal rows. */
  rows: number;
  /** `TERM` to advertise (defaults daemon-side). */
  term?: string;
  /** Execution to associate the session with. */
  executionId?: string;
  /** Run the leader as this user, a login name or a decimal uid (a daemon whose capabilities name
   * `exec.user`; an older one ignores it). */
  user?: string;
  /**
   * How the leader is wired. `PTY` (default) allocates a pseudoterminal — interactive shells and
   * TUIs. `PIPE` gives the leader plain stdio pipes and no tty — the shape for processes that
   * speak a byte protocol over stdin/stdout (JSON-RPC / NDJSON servers): stdout is the journaled,
   * attachable output, stderr is recorded as telemetry only, `writeSessionInput` feeds stdin, and
   * `resizePty` is rejected. `cols`/`rows` are ignored in pipe mode.
   */
  mode?: SessionMode;
  /**
   * Pace a PTY session's output by its slowest attachment, for a session one reader owns, such
   * as an SSH terminal: sealantd stops reading the terminal while that attachment is a bounded
   * amount behind, so the command waits in its writes and the attachment never falls behind the
   * journal. Output written before the first attach waits for it. The session belongs to this
   * connection: sealantd closes it when the connection ends. Leave it off for a shared session,
   * or one viewer holds up the rest. Refused for `PIPE`. Needs a daemon that names
   * {@link SESSION_PACE_OUTPUT_CAPABILITY}; an older one ignores it.
   */
  paceOutput?: boolean;
}

/** Options for {@link SealantClient.attachSession}. */
export interface AttachSessionOptions {
  /** Consumption mode (interactive by default). */
  mode?: AttachMode;
  /**
   * Replay the durable output journal from this sequence (0 = full retained scrollback) before
   * live frames; data-frame `seq` values are journal sequences. Omit for a live tail only.
   */
  fromSequence?: number | bigint;
  /** This channel's output window, in place of {@link ClientOptions.outputWindowBytes} (`0` for
   * none). Only the subscription waits for it: the session and its journal never do, unless the
   * session was opened with {@link OpenSessionOptions.paceOutput}. */
  outputWindowBytes?: number;
}

/** Options for {@link SealantClient.exec} (a subset of the wire `ExecArgs`). */
export interface ExecOptions {
  executable: string;
  args?: string[];
  executionId?: string;
  sessionId?: string;
  cwd?: string;
  /** Environment overlay entries, recorded as given (secrets go in {@link secretEnv}). */
  env?: Array<{ key: string; value: string }>;
  /** Run as this user, a login name or a decimal uid (a daemon whose capabilities name
   * `exec.user`; an older one ignores it). */
  user?: string;
  stdin?: boolean;
  timeoutMillis?: number;
  background?: boolean;
  /**
   * For {@link SealantClient.execAttached}: stream stderr on a channel of its own
   * (`stderrChannel`) instead of mixing it into the output channel. A daemon whose capabilities
   * lack {@link EXEC_ATTACH_STDERR_CAPABILITY} ignores it and mixes them, and `stderrChannel` is
   * then absent.
   */
  separateStderr?: boolean;
  /**
   * Variables for this process only, each value masked in everything the daemon records of it.
   * Sent only to a daemon that names {@link SECRET_ENV_CAPABILITY} on this connection (an older
   * one would ignore the field): otherwise the call throws and nothing is sent. {@link
   * SealantClient.request} applies the same check to any `exec` or `openSession` it sends.
   */
  secretEnv?: Array<{ key: string; value: string }>;
  /**
   * For {@link SealantClient.execAttached}: the output window of its channel and of
   * `stderrChannel` each, in place of {@link ClientOptions.outputWindowBytes} (`0` for none).
   */
  outputWindowBytes?: number;
}

/** Options for {@link SealantClient.openSftp}. */
export interface OpenSftpOptions {
  executionId?: string;
  cwd?: string;
  /** Run the sftp-server as this user (a daemon whose capabilities name `sftp.user`; an older
   * one ignores it). */
  user?: string;
  /** This channel's output window, in place of {@link ClientOptions.outputWindowBytes} (`0` for
   * none). */
  outputWindowBytes?: number;
}

/** Options every way of building a {@link SealantClient} takes. */
export interface ClientOptions {
  /**
   * The caller's current trace context, read once as each request starts, so the daemon's span for
   * it joins the caller's trace. Called synchronously from inside the method that sends the
   * request, so a hook that reads ambient state (an Effect fiber's span, an OpenTelemetry context)
   * sees the caller's. Return undefined outside a trace, or `null` where the caller turned
   * propagation off. A throw or a malformed value only leaves the request untraced.
   * `@sealant/runtime-client/effect` has one for Effect callers.
   */
  traceContext?: () => TraceInput | null | undefined;
  /**
   * The most events {@link SealantClient.events} holds unread (default
   * {@link DEFAULT_MAX_QUEUED_EVENTS}). The client reads the connection whether or not anyone
   * iterates the events, so past this it drops the newest and the iterator throws
   * {@link EventsLaggedError} where they were dropped. While a spool claim or replay waits for
   * its answer, the client instead pauses the connection once half of this is unread, so the
   * backlog it sends reaches a slow reader whole.
   */
  maxQueuedEvents?: number;
  /**
   * The most bytes of events {@link SealantClient.events} holds unread, each event counted at
   * its encoded size (default {@link DEFAULT_MAX_QUEUED_EVENT_BYTES}). Past it, as past
   * `maxQueuedEvents`, the client drops the newest and the iterator throws
   * {@link EventsLaggedError} where they were dropped.
   */
  maxQueuedEventBytes?: number;
  /**
   * How long the connection may send nothing before the client checks that sealantd is still
   * there (default {@link DEFAULT_LIVENESS_INTERVAL_MS}; `Infinity` never checks). The check is a
   * health request; when nothing at all arrives within as long again, the client closes the
   * connection and what waits on it fails with {@link ConnectionLostError}, rather than hang on
   * a connection whose far end is gone.
   */
  livenessIntervalMs?: number;
  /**
   * How long each request waits for its answer before it rejects with {@link RequestTimeoutError}
   * (default {@link DEFAULT_REQUEST_TIMEOUT_MS}; `Infinity` waits for as long as the connection
   * lives). {@link RequestOptions.timeoutMs} sets it for one request.
   */
  requestTimeoutMs?: number;
  /**
   * Called for each notice that this connection fell behind sealantd's event stream, including
   * the ones after which sealantd re-sent every critical event missed (which
   * {@link SealantClient.events} reads on past).
   */
  onEventsLagged?: (lagged: EventsLagged) => void;
  /**
   * The most bytes each channel holds unread (default {@link DEFAULT_MAX_CHANNEL_INBOUND_BYTES}).
   * The client reads the connection whether or not anyone reads a channel, since responses and
   * events share it, so a channel whose reader falls this far behind fails with
   * {@link ChannelOverflowError} and the client asks sealantd to stop sending on it.
   */
  maxChannelInboundBytes?: number;
  /**
   * Open every output channel (an attached session, an attached exec and its stderr, a forward,
   * SFTP) with an output window of this many bytes, on a daemon that names
   * {@link CHANNEL_OUTPUT_WINDOW_CAPABILITY}: sealantd sends no more than this, plus one frame,
   * ahead of the channel's reader, and the channel grants it back as it is read. A slow reader
   * then holds back only its own channel, never the connection, and never overflows
   * {@link maxChannelInboundBytes}. Each opener takes its own in place of this one. Omit (or `0`)
   * for none, as on a daemon without the capability: the channel is then bounded by
   * {@link maxChannelInboundBytes} alone.
   */
  outputWindowBytes?: number;
  /**
   * Read no events on this connection: {@link SealantClient.muteEvents} is called once it opens.
   * For a connection that only carries requests and channels (an SSH gateway).
   */
  muteEvents?: boolean;
}

/**
 * Options for {@link SealantClient.request}, which every method that sends a request takes last.
 * Aborting a channel opener's signal before its answer comes closes the channel it opened.
 */
export interface RequestOptions {
  /**
   * This request's trace context, in place of the client's {@link ClientOptions.traceContext}.
   * `null` sends none, whatever that hook returns; omitted (or `undefined`) asks the hook.
   */
  trace?: TraceInput | null;
  /** This request's timeout, in place of the client's {@link ClientOptions.requestTimeoutMs}. */
  timeoutMs?: number;
  /**
   * Stop waiting for the answer when this aborts: the request rejects with the signal's reason.
   * One already aborted is not sent. sealantd may still carry out one already sent.
   */
  signal?: AbortSignal;
}

/** The capability a daemon names when it honours `secretEnv` on exec and both session shapes. */
export const SECRET_ENV_CAPABILITY = "process.secret-env.v1";

/** Credits that lift a channel's output window for good: more than any output could use. */
const UNLIMITED_CREDITS = 1n << 62n;

/** The capability a daemon names when it takes `events.claimSpooled` and `events.ackSpooled`. */
export const SPOOL_ACK_CAPABILITY = "events.spool-ack.v1";

/**
 * The capability a daemon names when {@link SealantClient.claimSpooledEvents} takes `liveAck` and
 * it takes {@link SealantClient.ackLiveEvents}. Named only while it spools events.
 */
export const LIVE_ACK_CAPABILITY = "events.live-ack.v1";

/** Options for {@link SealantClient.claimSpooledEvents}. */
export interface ClaimSpooledOptions extends RequestOptions {
  /**
   * Make this connection a live sink: a live event sealantd sends it stays spooled until
   * {@link SealantClient.ackLiveEvents} says it is stored, and goes to the next claim if the
   * connection closes first. Needs a daemon whose capabilities name {@link LIVE_ACK_CAPABILITY};
   * an older one ignores it and counts each event delivered once it is sent.
   */
  liveAck?: boolean;
}

/** The capability a daemon names when an attached exec with `stdin` reads it from its channel. */
export const EXEC_ATTACH_STDIN_CAPABILITY = "exec.attach-stdin.v1";

/**
 * The capability a daemon names when it paces an attached exec's stdin with credits: the
 * channel's `write` returns `false` past them and `drained()` waits for more, and the process is
 * never closed for leaving its input unread. The channel switches to credits by itself.
 */
export const EXEC_ATTACH_STDIN_WINDOW_CAPABILITY = "exec.attach-stdin-window.v1";

/** The capability a daemon names when it takes {@link ExecOptions.separateStderr}. */
export const EXEC_ATTACH_STDERR_CAPABILITY = "exec.attach-stderr.v1";

/**
 * The capability a daemon names when output channels take an output window
 * ({@link ClientOptions.outputWindowBytes}): what it sends on one is paced by the channel's reader.
 */
export const CHANNEL_OUTPUT_WINDOW_CAPABILITY = "channel.output-window.v1";

/** The capability a daemon names when it takes `events.mute` ({@link SealantClient.muteEvents}). */
export const EVENTS_MUTE_CAPABILITY = "events.mute.v1";

/** The capability a daemon names when it takes {@link OpenSessionOptions.paceOutput}. */
export const SESSION_PACE_OUTPUT_CAPABILITY = "session.pace-output.v1";

/** The largest output window the wire carries (a `uint32`). */
const MAX_OUTPUT_WINDOW_BYTES = 2 ** 32 - 1;

function checkOutputWindow(bytes: number, name: string): number {
  if (!(Number.isSafeInteger(bytes) && bytes >= 0 && bytes <= MAX_OUTPUT_WINDOW_BYTES)) {
    throw new RangeError(`${name} must be an integer from 0 to ${MAX_OUTPUT_WINDOW_BYTES}, got ${bytes}`);
  }
  return bytes;
}

/** {@link ClientOptions}' limits, with their defaults, once checked. */
interface CheckedClientOptions {
  readonly maxQueuedEvents: number;
  readonly maxQueuedEventBytes: number;
  readonly livenessIntervalMs: number;
  readonly requestTimeoutMs: number;
  readonly maxChannelInboundBytes: number;
  readonly outputWindowBytes: number;
}

/** Check `options`' limits, throwing a `RangeError` for the first one out of range. */
function checkClientOptions(options: ClientOptions): CheckedClientOptions {
  const positive = (value: number, name: string): number => {
    if (!(Number.isSafeInteger(value) && value > 0)) {
      throw new RangeError(`${name} must be a positive integer, got ${value}`);
    }
    return value;
  };
  return {
    maxQueuedEvents: positive(options.maxQueuedEvents ?? DEFAULT_MAX_QUEUED_EVENTS, "maxQueuedEvents"),
    maxQueuedEventBytes: positive(
      options.maxQueuedEventBytes ?? DEFAULT_MAX_QUEUED_EVENT_BYTES,
      "maxQueuedEventBytes",
    ),
    livenessIntervalMs: checkTimeout(
      options.livenessIntervalMs ?? DEFAULT_LIVENESS_INTERVAL_MS,
      "livenessIntervalMs",
    ),
    requestTimeoutMs: checkTimeout(
      options.requestTimeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS,
      "requestTimeoutMs",
    ),
    maxChannelInboundBytes: positive(
      options.maxChannelInboundBytes ?? DEFAULT_MAX_CHANNEL_INBOUND_BYTES,
      "maxChannelInboundBytes",
    ),
    outputWindowBytes: checkOutputWindow(options.outputWindowBytes ?? 0, "outputWindowBytes"),
  };
}

/** A connected, typed control client for one sealantd instance. */
export class SealantClient {
  #stream: Duplex;
  #decoder: FrameDecoder = new FrameDecoder();
  #pending: Map<string, Pending> = new Map();
  #counter = 0;
  #closed = false;
  /** Unread events, and where some were lost. Holds at most `#maxQueuedEvents` events. */
  #eventQueue: Queued[] = [];
  /** Whether events were lost since the last {@link SealantClient.ackLiveEvents}. */
  #lostSinceLiveAck = false;
  #queuedEvents = 0;
  #queuedEventBytes = 0;
  #eventWaiters: EventWaiter[] = [];
  #maxQueuedEvents: number;
  #maxQueuedEventBytes: number;
  #requestTimeoutMs: number;
  #onEventsLagged: ((lagged: EventsLagged) => void) | undefined;
  /** The sequence of the last event read off the connection. */
  #lastSequence: bigint | undefined;
  /** Demux table: channel_id → open `Channel`. Inbound `ServerMessage::Stream` frames route here. */
  #channels: Map<string, Channel> = new Map();
  /**
   * Frames that arrived for a channel the caller has not registered yet. The daemon may write
   * channel frames BEFORE the response that carries the channel id reaches the caller (journal
   * replay on `attachSession({fromSequence})` does this by design; a fast exec-attach can too), so
   * they are buffered here and flushed by {@link SealantClient.openChannel}. Bounded per channel,
   * in all, in how many channels and in how long one waits; cleared on connection close.
   */
  #pendingFrames: Map<string, PendingFrames> = new Map();
  /** The data bytes held in {@link SealantClient.#pendingFrames}, across channels. */
  #pendingBytes = 0;
  /** How each opener's channel is closed on sealantd, once it is closed or overflows here. */
  #closers: Map<string, CommandInit> = new Map();
  /** Attached execs' channels opened with an output window. An exec has no close: one closed
   * here lifts its window instead ({@link SealantClient.#liftWindow}). */
  #windowedExecs: Set<string> = new Set();
  /**
   * Channels closed here before sealantd ended them (torn down, overflowed, or opened for a
   * request that had given up): frames still in flight for them are dropped until their `End`.
   * Oldest first, and bounded.
   */
  #discarding: Set<string> = new Set();
  /** When the connection last sent anything, by `Date.now()`. */
  #lastHeard = Date.now();
  #liveness: NodeJS.Timeout | undefined;
  #probing = false;
  /** Why the client closed the connection itself, when it did. */
  #lost: Error | undefined;
  /** sealantd's capabilities, asked once. */
  #capabilities: Promise<Capabilities> | undefined;
  /** Spool claims and replays waiting for their answer. While one does, the events it sends are
   * paced by pausing the connection ({@link SealantClient.#applyEventPressure}). */
  #claims = 0;
  /** The connection is paused for a claim's events. */
  #paused = false;
  /** Fires when nobody took an event off the queue for {@link CLAIM_PAUSE_STALL_MS} while paused. */
  #pauseStall: NodeJS.Timeout | undefined;
  /** Nobody took the claim's events while the connection was paused: read on until the claims
   * end, as without one. */
  #pauseGaveUp = false;
  #maxChannelInboundBytes: number;
  /** The output window channels open with by default; 0 for none. */
  #outputWindowBytes: number;
  /** Events are muted: what still arrives is dropped unread. */
  #eventsMuted = false;
  #transport: ChannelTransport;
  #drain: Drain;
  #traceContext: (() => TraceInput | null | undefined) | undefined;

  constructor(stream: Duplex, options: ClientOptions = {}) {
    const checked = checkClientOptions(options);
    this.#stream = stream;
    this.#traceContext = options.traceContext;
    this.#maxQueuedEvents = checked.maxQueuedEvents;
    this.#maxQueuedEventBytes = checked.maxQueuedEventBytes;
    const liveness = checked.livenessIntervalMs;
    this.#requestTimeoutMs = checked.requestTimeoutMs;
    this.#onEventsLagged = options.onEventsLagged;
    this.#maxChannelInboundBytes = checked.maxChannelInboundBytes;
    this.#outputWindowBytes = checked.outputWindowBytes;
    this.#drain = new Drain(stream);
    // The transport every Channel uses to mux outbound frames back over this one connection.
    this.#transport = {
      sendData: (channelId, data) => this.#sendStream(channelId, { case: "data", value: data }),
      sendEnd: (channelId, end) => {
        this.#sendStream(channelId, { case: "end", value: end ?? {} });
      },
      sendWindow: (channelId, credits) => {
        this.#sendStream(channelId, { case: "windowUpdate", value: { credits: BigInt(credits) } });
      },
      drained: () => this.#drain.wait(),
      // The connection is shared: pausing it for one slow channel would hold back every other
      // channel, the events and the responses its reader may be waiting on. Each channel's own
      // cap bounds what it holds instead.
      inboundQueued: () => {},
      release: (channelId) => this.#release(channelId),
      overflowed: (channelId) => this.#stopOverflowed(channelId),
    };
    this.#attach(stream);
    if (options.muteEvents) this.muteEvents().catch(() => {});
    if (liveness !== Infinity) {
      this.#liveness = setInterval(() => this.#checkAlive(liveness), Math.ceil(liveness / 2));
      this.#liveness.unref();
    }
  }

  /** The connection has been silent for `intervalMs`: ask sealantd for its health, and close a
   * connection that still sends nothing within as long again. */
  #checkAlive(intervalMs: number): void {
    if (this.#closed || this.#probing || Date.now() - this.#lastHeard < intervalMs) return;
    this.#probing = true;
    this.request({ case: "runtimeHealth", value: {} }, { timeoutMs: intervalMs }).then(
      () => {
        this.#probing = false;
      },
      () => {
        this.#probing = false;
        const silent = Date.now() - this.#lastHeard;
        // Anything at all that arrived meanwhile shows the connection lives.
        if (this.#closed || silent < intervalMs) return;
        this.#lost = new ConnectionLostError(silent);
        this.#stream.destroy(this.#lost);
      },
    );
  }

  /** Wire a transport stream's data/close/end/error events into the client. */
  #attach(stream: Duplex): void {
    stream.on("data", (chunk: Buffer) => this.#onData(chunk));
    stream.on("close", () => this.#onClose());
    // A `docker exec -i` stdio Duplex emits "end" (not always "close"); #onClose is idempotent.
    stream.on("end", () => this.#onClose());
    stream.on("error", () => {});
  }

  /**
   * Build a client over an arbitrary Node Duplex — e.g. a `docker exec -i` stdio pipe bridged to the
   * daemon's Unix socket. The framing/protocol is transport-agnostic, so this drives the same
   * request/response/event machinery as {@link SealantClient.connect}.
   */
  static fromStream(stream: Duplex, options: ClientOptions = {}): SealantClient {
    return new SealantClient(stream, options);
  }

  /**
   * Connect to sealantd's socket, trying `retries` times (default 100) `delayMs` apart (default
   * 20), and reject with the last try's error. Aborting `signal` stops at once: a connection in
   * progress is dropped and the promise rejects with the signal's reason.
   */
  static async connect(
    socketPath: string,
    options: ClientOptions & { retries?: number; delayMs?: number; signal?: AbortSignal } = {},
  ): Promise<SealantClient> {
    const { retries = 100, delayMs = 20, signal, ...clientOptions } = options;
    // Bad options reject before any socket opens: no try could fix them.
    checkClientOptions(clientOptions);
    let lastError: unknown = new Error("connection failed");
    for (let attempt = 0; attempt < retries; attempt++) {
      // The wait rejects only when the signal aborts: reject with its reason, as a try does.
      if (attempt > 0) await delay(delayMs, undefined, { signal }).catch(() => Promise.reject(signal?.reason));
      let socket: net.Socket;
      try {
        socket = await connectOnce(socketPath, signal);
      } catch (error) {
        if (signal?.aborted) throw signal.reason;
        lastError = error;
        continue;
      }
      // The socket is ours until a client takes it: one that fails to build closes it, and is not
      // tried again.
      try {
        return new SealantClient(socket, clientOptions);
      } catch (error) {
        socket.destroy();
        throw error;
      }
    }
    throw lastError instanceof Error ? lastError : new Error(String(lastError));
  }

  static async spawn(options: ClientOptions & {
    binPath: string;
    socketPath: string;
    workspace?: string;
    workspaceId?: string;
    executionId?: string;
    spoolDir?: string;
    watchFilesystem?: boolean;
    networkProxy?: boolean;
    logLevel?: string;
  }): Promise<{ client: SealantClient; child: ChildProcess }> {
    const args = ["--socket", options.socketPath, "--log-level", options.logLevel ?? "off"];
    if (options.workspace) args.push("--workspace", options.workspace);
    if (options.workspaceId) args.push("--workspace-id", options.workspaceId);
    if (options.executionId) args.push("--execution-id", options.executionId);
    if (options.spoolDir) args.push("--spool-dir", options.spoolDir);
    if (options.watchFilesystem) args.push("--watch-filesystem");
    if (options.networkProxy) args.push("--network-proxy");
    const child = spawn(options.binPath, args, { stdio: ["ignore", "ignore", "inherit"] });
    try {
      return {
        client: await SealantClient.connect(options.socketPath, {
          traceContext: options.traceContext,
          maxQueuedEvents: options.maxQueuedEvents,
          maxQueuedEventBytes: options.maxQueuedEventBytes,
          livenessIntervalMs: options.livenessIntervalMs,
          requestTimeoutMs: options.requestTimeoutMs,
          onEventsLagged: options.onEventsLagged,
          maxChannelInboundBytes: options.maxChannelInboundBytes,
          outputWindowBytes: options.outputWindowBytes,
          muteEvents: options.muteEvents,
        }),
        child,
      };
    } catch (error) {
      child.kill("SIGKILL");
      throw error;
    }
  }

  /**
   * Send a command oneof case and await its single (typed) response. Rejects with
   * {@link RequestTimeoutError} when no answer comes within the timeout, and with the signal's
   * reason when {@link RequestOptions.signal} aborts first.
   */
  request(command: CommandInit, options: RequestOptions = {}): Promise<ControlResponse> {
    if (this.#closed) {
      return Promise.reject(new Error("client is closed"));
    }
    let timeoutMs: number;
    try {
      timeoutMs = checkTimeout(options.timeoutMs ?? this.#requestTimeoutMs, "timeoutMs");
    } catch (error) {
      return Promise.reject(error);
    }
    const { signal } = options;
    if (signal?.aborted) return Promise.reject(signal.reason);
    const requestId = `req_client_${++this.#counter}`;
    // Read now, while the caller's context is the current one: a secret-env request sends later.
    const trace = wireTrace(options.trace === undefined ? this.#currentTrace() : options.trace);
    // Encoded now, so the command sent is the one asked for, whatever its options become.
    const frame = requestFrame(requestId, command, trace);
    const sent = create(CommandSchema, { command }).command;
    const secret =
      (sent.case === "exec" || sent.case === "openSession") && sent.value.secretEnv.length > 0;
    const name = String(sent.case);
    if (!secret) return this.#send(requestId, frame, name, timeoutMs, signal);
    // A daemon without the capability would drop `secretEnv` and start the process without it.
    // Its capabilities are asked once per client, as for every other capability check.
    const started = Date.now();
    return within(this.#knownCapabilities(), name, timeoutMs, signal)
      .then(({ supports }) => {
        if (!supports.includes(SECRET_ENV_CAPABILITY)) {
          throw new Error(`the daemon does not support ${SECRET_ENV_CAPABILITY}: secretEnv not sent`);
        }
        if (this.#closed) throw new Error("client is closed");
        if (signal?.aborted) throw signal.reason;
        // One timeout covers both requests.
        const left = timeoutMs === Infinity ? Infinity : timeoutMs - (Date.now() - started);
        if (left <= 0) throw new RequestTimeoutError(name, timeoutMs);
        return this.#send(requestId, frame, name, left === Infinity ? left : Math.ceil(left), signal);
      });
  }

  #currentTrace(): TraceInput | null | undefined {
    try {
      return this.#traceContext?.();
    } catch {
      return undefined;
    }
  }

  #send(
    requestId: string,
    frame: Uint8Array,
    command: string,
    timeoutMs: number,
    signal: AbortSignal | undefined,
  ): Promise<ControlResponse> {
    return new Promise((resolve, reject) => {
      let timer: NodeJS.Timeout | undefined;
      const onAbort = () => fail(signal?.reason);
      // Settles once: an answer, a write error, the timeout, the abort or the close.
      const settle = () => {
        if (!this.#pending.delete(requestId)) return false;
        clearTimeout(timer);
        signal?.removeEventListener("abort", onAbort);
        return true;
      };
      const fail = (error: unknown) => {
        if (settle()) reject(error);
      };
      this.#pending.set(requestId, {
        resolve: (response) => {
          if (settle()) resolve(response);
        },
        reject: fail,
      });
      if (timeoutMs !== Infinity) {
        timer = setTimeout(() => fail(new RequestTimeoutError(command, timeoutMs)), timeoutMs);
      }
      signal?.addEventListener("abort", onAbort, { once: true });
      // A request waits on an answer behind the events: never paused while it does.
      this.#applyEventPressure();
      this.#stream.write(frame, (error) => {
        if (error) fail(error);
      });
    });
  }

  /** Mux one outbound `ClientMessage::Stream` frame onto the shared connection. */
  #sendStream(channelId: string, payload: StreamPayload): boolean {
    if (this.#closed) throw new Error("client is closed");
    return this.#stream.write(streamFrame(channelId, payload));
  }

  /**
   * Register a {@link Channel} for `channelId` so inbound `ServerMessage::Stream` frames demux into
   * it and writes mux back out. Low-level: the high-level openers ({@link SealantClient.attachSession},
   * {@link SealantClient.openForward}, {@link SealantClient.openSftp}, {@link SealantClient.execAttached})
   * call this with the daemon-allocated id from their result. A multiplexing consumer (the gateway)
   * can also call it directly when it already holds a channel id. A channel opened here has no
   * output window: for a paced exec, call {@link SealantClient.execAttached} instead.
   */
  openChannel(channelId: string): Channel {
    return this.#openChannel(channelId, undefined);
  }

  /** {@link openChannel}, noting how sealantd closes the channel should it overflow, and the
   * output window it was opened with. */
  #openChannel(
    channelId: string,
    close: CommandInit | undefined,
    writable = true,
    outputWindowBytes?: number,
  ): Channel {
    const existing = this.#channels.get(channelId);
    if (existing) return existing;
    const channel = new Channel(channelId, this.#transport, {
      maxInboundBytes: this.#maxChannelInboundBytes,
      writable,
      outputWindowBytes,
    });
    this.#channels.set(channelId, channel);
    this.#discarding.delete(channelId);
    if (close) this.#closers.set(channelId, close);
    else if (outputWindowBytes !== undefined) this.#windowedExecs.add(channelId);
    // Flush any frames that raced ahead of the response carrying this channel id.
    const pending = this.#pendingFrames.get(channelId);
    if (pending) {
      this.#dropPending(channelId);
      for (const frame of pending.frames) this.#deliverFrame(channel, frame);
      if (pending.overflowed) channel.overflow();
    }
    return channel;
  }

  /** A channel overflowed: drop what is still in flight for it, and stop sealantd sending. */
  #stopOverflowed(channelId: string): void {
    const close = this.#closers.get(channelId);
    // Taken here, so its release does not send it again.
    this.#closers.delete(channelId);
    this.#discard(channelId);
    this.#closeOnDaemon(channelId, close);
    this.#liftWindow(channelId);
  }

  /** A channel finished. One closed here first (`destroy()`, an overflow, the end of iterating)
   * may still have frames in flight, and sealantd may still be sending on it: drop what comes,
   * and close it on sealantd. One sealantd ended is closed there too: an older sealantd keeps a
   * forward whose target ended, and its socket, until it is told. */
  #release(channelId: string): void {
    const channel = this.#channels.get(channelId);
    this.#channels.delete(channelId);
    const close = this.#closers.get(channelId);
    this.#closers.delete(channelId);
    if (this.#closed || channel === undefined) {
      this.#windowedExecs.delete(channelId);
      return;
    }
    if (channel.closeCause?.kind === "remote") {
      // Its End has come: nothing more does.
      this.#windowedExecs.delete(channelId);
      if (close) this.request(close).catch(() => {});
      return;
    }
    this.#discard(channelId);
    this.#closeOnDaemon(channelId, close);
    this.#liftWindow(channelId);
  }

  /**
   * An attached exec's channel closed here before its `End`: nobody reads it, but sealantd waits
   * for its credits for as long as the connection lives, the process and its exit report with
   * it. Grant it all it could send, so the rest comes at once and is dropped, and the process
   * finishes as if its channel had no window.
   */
  #liftWindow(channelId: string): void {
    if (this.#windowedExecs.delete(channelId)) this.#grantAll(channelId);
  }

  /** Grant a channel all it could send. sealantd ignores credits for a channel with no output
   * window. */
  #grantAll(channelId: string): void {
    if (this.#closed) return;
    try {
      this.#sendStream(channelId, { case: "windowUpdate", value: { credits: UNLIMITED_CREDITS } });
    } catch {
      // The connection is going, and the window with it.
    }
  }

  /** Ask sealantd to close a channel nobody here reads. An exec-attach has no close: its `End`
   * comes when the process exits. Nothing more comes for it once sealantd answers. */
  #closeOnDaemon(channelId: string, close: CommandInit | undefined): void {
    if (!close || this.#closed) return;
    this.request(close).then(
      () => this.#discarding.delete(channelId),
      () => {},
    );
  }

  /** The most channels whose late frames are dropped at once; past it the oldest is forgotten,
   * and what still comes for it is held as for an unknown channel, within those bounds. */
  static readonly #MAX_DISCARDING = 1024;

  #discard(channelId: string): void {
    this.#dropPending(channelId);
    this.#discarding.delete(channelId);
    this.#discarding.add(channelId);
    if (this.#discarding.size > SealantClient.#MAX_DISCARDING) {
      const oldest = this.#discarding.values().next().value;
      if (oldest !== undefined) this.#discarding.delete(oldest);
    }
  }

  /**
   * An answer that came after its request gave up (it timed out or was aborted). A channel it
   * opened has nobody to read it: drop what comes for it, and close it on sealantd.
   */
  #onUnclaimed(response: ControlResponse): void {
    const outcome = response.outcome?.outcome;
    if (outcome?.case !== "ok") return;
    const result = outcome.value.result;
    let channelId: string;
    let close: CommandInit | undefined;
    switch (result.case) {
      case "streamAttached":
        channelId = result.value.channelId;
        close = { case: "detachSession", value: { channelId } };
        break;
      case "forwardOpened":
        channelId = result.value.channelId;
        close = { case: "closeForward", value: { channelId } };
        break;
      case "sftpOpened":
        channelId = result.value.channelId;
        close = { case: "closeSftp", value: { channelId } };
        break;
      case "processAttached":
        // An exec has no close, and one opened with an output window waits for credits nobody
        // here will grant: lift its windows, as for an attached exec's channel closed here.
        channelId = result.value.channelId;
        if (result.value.stderrChannelId !== undefined) {
          this.#discard(result.value.stderrChannelId);
          this.#grantAll(result.value.stderrChannelId);
        }
        if (this.#channels.has(channelId)) return;
        this.#discard(channelId);
        this.#grantAll(channelId);
        return;
      default:
        return;
    }
    // A multiplexing consumer may have opened it by id already.
    if (this.#channels.has(channelId)) return;
    this.#discard(channelId);
    this.#closeOnDaemon(channelId, close);
  }

  /** Whether sealantd names `capability`, asked once per client. */
  async #supports(capability: string): Promise<boolean> {
    try {
      return (await this.#knownCapabilities()).supports.includes(capability);
    } catch {
      return false;
    }
  }

  /** sealantd's capabilities, asked once per client; asked again after an ask that failed. */
  #knownCapabilities(): Promise<Capabilities> {
    const asked = (this.#capabilities ??= this.getCapabilities());
    asked.catch(() => {
      if (this.#capabilities === asked) this.#capabilities = undefined;
    });
    return asked;
  }

  /** The output window to open a channel with: `requested`, or the client's default, when the
   * daemon takes one; `undefined` for none. */
  async #outputWindow(requested: number | undefined): Promise<number | undefined> {
    const bytes = checkOutputWindow(requested ?? this.#outputWindowBytes, "outputWindowBytes");
    if (bytes === 0) return undefined;
    return (await this.#supports(CHANNEL_OUTPUT_WINDOW_CAPABILITY)) ? bytes : undefined;
  }

  /**
   * Read no more events on this connection. The client drops every event that still arrives,
   * at once and unread, and {@link SealantClient.events} ends; on a daemon that names
   * {@link EVENTS_MUTE_CAPABILITY}, sealantd also stops sending them, so the connection carries
   * none. Resolves with whether sealantd did. For as long as the connection lives. A connection
   * that claimed or replayed the spool reads its events, and sealantd refuses it.
   */
  async muteEvents(options: RequestOptions = {}): Promise<boolean> {
    this.#eventsMuted = true;
    this.#eventQueue = [];
    this.#queuedEvents = 0;
    this.#queuedEventBytes = 0;
    for (const waiter of this.#eventWaiters.splice(0)) {
      waiter.resolve({ value: undefined, done: true });
    }
    if (!(await this.#supports(EVENTS_MUTE_CAPABILITY))) return false;
    okResult(await this.request({ case: "eventsMute", value: {} }, options));
    return true;
  }

  async health(options: RequestOptions = {}): Promise<HealthReport> {
    return resultValue(
      okResult(await this.request({ case: "runtimeHealth", value: {} }, options)),
      "health",
    ) as HealthReport;
  }

  async getCapabilities(options: RequestOptions = {}): Promise<Capabilities> {
    return resultValue(
      okResult(await this.request({ case: "runtimeGetCapabilities", value: {} }, options)),
      "capabilities",
    ) as Capabilities;
  }

  async getMetrics(options: RequestOptions = {}): Promise<RuntimeMetrics> {
    return resultValue(
      okResult(await this.request({ case: "getRuntimeMetrics", value: {} }, options)),
      "metrics",
    ) as RuntimeMetrics;
  }

  async listProcesses(executionId?: string, options: RequestOptions = {}): Promise<ProcessList> {
    const value = executionId === undefined ? {} : { executionId };
    return resultValue(
      okResult(await this.request({ case: "listProcesses", value }, options)),
      "processList",
    ) as ProcessList;
  }

  async exec(options: ExecOptions, request: RequestOptions = {}): Promise<ExecAccepted> {
    const result = okResult(
      await this.request({
        case: "exec",
        value: {
          executable: options.executable,
          args: options.args ?? [],
          executionId: options.executionId,
          sessionId: options.sessionId,
          cwd: options.cwd,
          env: options.env ?? [],
          user: options.user,
          stdin: options.stdin ?? false,
          // 64-bit wire fields are bigint in protobuf-es.
          timeoutMillis:
            options.timeoutMillis === undefined ? undefined : BigInt(options.timeoutMillis),
          background: options.background ?? false,
          secretEnv: options.secretEnv ?? [],
        },
      }, request),
    );
    return resultValue(result, "execAccepted") as ExecAccepted;
  }

  /**
   * Write input bytes to a process's stdin or an interactive PTY session's input.
   *
   * The daemon's `WriteStdinArgs` carries an exclusive choice of `processId` (non-PTY stdin) OR
   * `sessionId` (PTY input); it routes by whichever is set (see runtime dispatch). The gateway needs
   * the `sessionId` path to deliver SSH PTY keystrokes to a live session.
   *
   * Backward compatible: a bare string `target` is treated as a `processId` (the original signature).
   * Pass `{ sessionId }` to target a session, or `{ processId }` to be explicit.
   */
  async writeStdin(
    target: string | { processId: string } | { sessionId: string },
    data: Uint8Array,
    options: RequestOptions = {},
  ): Promise<void> {
    const value =
      typeof target === "string"
        ? { processId: target, data }
        : "sessionId" in target
          ? { sessionId: target.sessionId, data }
          : { processId: target.processId, data };
    okResult(await this.request({ case: "writeStdin", value }, options));
  }

  /**
   * Convenience for the gateway's interactive path: deliver `data` to a PTY session's input by
   * `sessionId`. Equivalent to `writeStdin({ sessionId }, data)`.
   */
  async writeSessionInput(
    sessionId: string,
    data: Uint8Array,
    options: RequestOptions = {},
  ): Promise<void> {
    okResult(await this.request({ case: "writeStdin", value: { sessionId, data } }, options));
  }

  async signalProcess(processId: string, signal: number, options: RequestOptions = {}): Promise<void> {
    okResult(await this.request({ case: "signalProcess", value: { processId, signal } }, options));
  }

  /**
   * Point a bindable mount's path at a subdirectory of its root (ADR-0014): `/workspace/repo` at
   * `wt-<id>`, or `/workspace/repos/<name>` at a sibling repository's worktree. An empty subpath
   * unbinds. The daemon records the bind and re-applies it when it restarts in the same container.
   */
  async bindMount(mountPath: string, subpath: string, options: RequestOptions = {}): Promise<void> {
    okResult(await this.request({ case: "bindMount", value: { mountPath, subpath } }, options));
  }

  async shutdown(graceMillis?: number, options: RequestOptions = {}): Promise<void> {
    const value = graceMillis === undefined ? {} : { graceMillis: BigInt(graceMillis) };
    okResult(await this.request({ case: "runtimeGracefulShutdown", value }, options));
  }

  // ===================== channel multiplexing =====================
  //
  // Each opener sends its command, reads the daemon-allocated channel_id out of the typed result, and
  // returns an open {@link Channel} already wired into the demux table — an async-iterable of that
  // channel's inbound bytes plus `write`/`end` for outbound bytes.

  // ===================== interactive sessions =====================

  /** Open an interactive PTY session (arbitrary command or the default shell). */
  async openSession(
    options: OpenSessionOptions,
    request: RequestOptions = {},
  ): Promise<SessionOpened> {
    return resultValue(
      okResult(
        await this.request({
          case: "openSession",
          value: {
            shell: options.shell,
            args: options.args ?? [],
            cwd: options.cwd,
            env: options.env ?? [],
            cols: options.cols,
            rows: options.rows,
            term: options.term,
            executionId: options.executionId,
            user: options.user,
            mode: options.mode ?? SessionMode.PTY,
            secretEnv: options.secretEnv ?? [],
            paceOutput: options.paceOutput ?? false,
          },
        }, request),
      ),
      "sessionOpened",
    ) as SessionOpened;
  }

  /**
   * Close a session: hang up a running session's terminal (SIGHUP), or drop an exited session's
   * retained tombstone (and its journal).
   */
  async closeSession(sessionId: string, options: RequestOptions = {}): Promise<void> {
    okResult(await this.request({ case: "closeSession", value: { sessionId } }, options));
  }

  /** Resize a running session's PTY. */
  async resizePty(
    sessionId: string,
    cols: number,
    rows: number,
    options: RequestOptions = {},
  ): Promise<void> {
    okResult(await this.request({ case: "resizePty", value: { sessionId, cols, rows } }, options));
  }

  /** List sessions: running first, then retained exited tombstones (state + exit code). */
  async listSessions(options: RequestOptions = {}): Promise<SessionList> {
    return resultValue(
      okResult(await this.request({ case: "listSessions", value: {} }, options)),
      "sessionList",
    ) as SessionList;
  }

  /** Deliver a signal (e.g. SIGINT/SIGTERM) to a running session's process group. */
  async signalSession(sessionId: string, signal: Signal, options: RequestOptions = {}): Promise<void> {
    okResult(await this.request({ case: "signalSession", value: { sessionId, signal } }, options));
  }

  /**
   * One-shot batch read of a session's durable output journal from `fromSequence` (clamped to the
   * first retained record). Works for running and exited sessions; the result carries the cursors
   * (`nextSequence`, `firstAvailableSequence`) and lifecycle state.
   */
  async readSessionOutput(
    sessionId: string,
    fromSequence: number | bigint,
    maxBytes?: number | bigint,
    options: RequestOptions = {},
  ): Promise<SessionOutput> {
    return resultValue(
      okResult(
        await this.request({
          case: "readSessionOutput",
          value: {
            sessionId,
            fromSequence: BigInt(fromSequence),
            maxBytes: maxBytes === undefined ? undefined : BigInt(maxBytes),
          },
        }, options),
      ),
      "sessionOutput",
    ) as SessionOutput;
  }

  /**
   * Attach to an existing PTY session as a multiplexed channel (interactive by default). Pass
   * `{ fromSequence }` to replay the durable journal (scrollback) before live output — data-frame
   * `seq` values are then journal sequences, resumable across disconnects: read them with
   * {@link Channel.frames}. `result.startSequence` is where the frames begin; one above the
   * `fromSequence` asked for means the journal had rotated that output away
   * (`result.firstAvailableSequence` is the oldest it held). A daemon before these fields leaves
   * them unset.
   */
  async attachSession(
    sessionId: string,
    modeOrOptions: AttachMode | AttachSessionOptions = AttachMode.INTERACTIVE,
    request: RequestOptions = {},
  ): Promise<{ result: StreamAttached; channel: Channel }> {
    const options: AttachSessionOptions =
      typeof modeOrOptions === "object" ? modeOrOptions : { mode: modeOrOptions };
    const outputWindowBytes = await this.#outputWindow(options.outputWindowBytes);
    const result = resultValue(
      okResult(
        await this.request({
          case: "attachSession",
          value: {
            sessionId,
            mode: options.mode ?? AttachMode.INTERACTIVE,
            fromSequence:
              options.fromSequence === undefined ? undefined : BigInt(options.fromSequence),
            outputWindowBytes,
          },
        }, request),
      ),
      "streamAttached",
    ) as StreamAttached;
    const { channelId } = result;
    return {
      result,
      channel: this.#openChannel(
        channelId,
        { case: "detachSession", value: { channelId } },
        true,
        outputWindowBytes,
      ),
    };
  }

  /** Detach a previously attached session channel and tear down its local {@link Channel}. */
  async detachSession(channelId: string, options: RequestOptions = {}): Promise<void> {
    okResult(await this.request({ case: "detachSession", value: { channelId } }, options));
    // Explicit teardown command: fully close the local channel, don't leave inbound half-open.
    // sealantd sends nothing more for it, so nothing is closed or dropped twice.
    this.#closers.delete(channelId);
    this.#channels.get(channelId)?.destroy();
    this.#discarding.delete(channelId);
  }

  /** Open a direct forward to `host:port` as a multiplexed channel on this connection. For a
   * forward that holds back its producer, use {@link openForwardConnection} instead. */
  async openForward(
    options: OpenForwardOptions,
    request: RequestOptions = {},
  ): Promise<{ result: ForwardOpened; channel: Channel }> {
    const outputWindowBytes = await this.#outputWindow(options.outputWindowBytes);
    const result = resultValue(
      okResult(await this.request(openForwardCommand(options, false, outputWindowBytes), request)),
      "forwardOpened",
    ) as ForwardOpened;
    const { channelId } = result;
    return {
      result,
      channel: this.#openChannel(
        channelId,
        { case: "closeForward", value: { channelId } },
        true,
        outputWindowBytes,
      ),
    };
  }

  /** Close a forward channel and tear down its local {@link Channel}. */
  async closeForward(channelId: string, options: RequestOptions = {}): Promise<void> {
    okResult(await this.request({ case: "closeForward", value: { channelId } }, options));
    // Explicit teardown command: fully close the local channel, don't leave inbound half-open.
    // sealantd sends nothing more for it, so nothing is closed or dropped twice.
    this.#closers.delete(channelId);
    this.#channels.get(channelId)?.destroy();
    this.#discarding.delete(channelId);
  }

  /** Open an SFTP subsystem channel as a multiplexed byte channel ({@link OpenSftpOptions}). */
  async openSftp(options: OpenSftpOptions = {}, request: RequestOptions = {}): Promise<{
    result: SftpOpened;
    channel: Channel;
  }> {
    const outputWindowBytes = await this.#outputWindow(options.outputWindowBytes);
    const result = resultValue(
      okResult(
        await this.request({
          case: "openSftp",
          value: {
            executionId: options.executionId,
            cwd: options.cwd,
            user: options.user,
            outputWindowBytes,
          },
        }, request),
      ),
      "sftpOpened",
    ) as SftpOpened;
    const { channelId } = result;
    return {
      result,
      channel: this.#openChannel(
        channelId,
        { case: "closeSftp", value: { channelId } },
        true,
        outputWindowBytes,
      ),
    };
  }

  /** Close an SFTP channel and tear down its local {@link Channel}. */
  async closeSftp(channelId: string, options: RequestOptions = {}): Promise<void> {
    okResult(await this.request({ case: "closeSftp", value: { channelId } }, options));
    // Explicit teardown command: fully close the local channel, don't leave inbound half-open.
    // sealantd sends nothing more for it, so nothing is closed or dropped twice.
    this.#closers.delete(channelId);
    this.#channels.get(channelId)?.destroy();
    this.#discarding.delete(channelId);
  }

  /**
   * Exec with `attach=true`: the daemon allocates a byte channel bound to the process's stdio and
   * returns {@link ProcessAttached} with its `channelId`. Returns the typed result plus the open
   * {@link Channel}: stdout and stderr ride its inbound frames. With
   * {@link ExecOptions.separateStderr}, on a daemon that names
   * {@link EXEC_ATTACH_STDERR_CAPABILITY}, stderr rides `stderrChannel` instead, which ends before
   * `channel`'s `End` with the exit. With `stdin`, on a daemon that names
   * {@link EXEC_ATTACH_STDIN_CAPABILITY}, `write` feeds the process's stdin and `end()` closes it
   * (paced by credits on one that names {@link EXEC_ATTACH_STDIN_WINDOW_CAPABILITY}: wait on
   * `drained()` when `write` returns `false`). Otherwise the channel takes no input and `write`
   * throws: use {@link SealantClient.writeStdin} with the process id.
   *
   * With an output window, sealantd holds what the process wrote until the channel's reader takes
   * it, also after the process exits, however long the reader pauses. A channel closed here
   * before its `End` (`destroy()`, an overflow, the end of iterating) lifts its window instead:
   * sealantd sends the rest at once, the client drops it, and the process is no longer held back.
   */
  async execAttached(
    options: ExecOptions,
    request: RequestOptions = {},
  ): Promise<{ result: ProcessAttached; channel: Channel; stderrChannel?: Channel }> {
    const stdin = options.stdin ?? false;
    // Asked beside the exec; frames that come first wait for the channel.
    const feedsStdin = stdin ? this.#supports(EXEC_ATTACH_STDIN_CAPABILITY) : Promise.resolve(false);
    const outputWindowBytes = await this.#outputWindow(options.outputWindowBytes);
    const result = resultValue(
      okResult(
        await this.request({
          case: "exec",
          value: {
            executable: options.executable,
            args: options.args ?? [],
            executionId: options.executionId,
            sessionId: options.sessionId,
            cwd: options.cwd,
            env: options.env ?? [],
            user: options.user,
            stdin,
            timeoutMillis:
              options.timeoutMillis === undefined ? undefined : BigInt(options.timeoutMillis),
            background: options.background ?? false,
            attach: true,
            separateStderr: options.separateStderr ?? false,
            secretEnv: options.secretEnv ?? [],
            outputWindowBytes,
          },
        }, request),
      ),
      "processAttached",
    ) as ProcessAttached;
    const { stderrChannelId } = result;
    return {
      result,
      channel: this.#openChannel(result.channelId, undefined, await feedsStdin, outputWindowBytes),
      ...(stderrChannelId === undefined
        ? {}
        : {
            stderrChannel: this.#openChannel(stderrChannelId, undefined, false, outputWindowBytes),
          }),
    };
  }

  /**
   * Send this connection the spooled events no client received, and resolve with how many were
   * sent: those an earlier run of sealantd spooled (carrying its `runtimeId`), then those this
   * run spooled while no connection that asks for the spool was open. Asking makes this
   * connection one: what sealantd broadcasts while it is open counts as delivered. They arrive through {@link SealantClient.events},
   * each before this resolves. sealantd sends each once, to the first connection that asks:
   * calls after it, and on other connections, get only what was missed since. A connection that
   * closes before they are all sent hands them back for the next ask, so a consumer may see some
   * twice (events are unique by `eventId`). Iterate the events while this runs: the backlog can
   * be larger than {@link ClientOptions.maxQueuedEvents}, and the client pauses the connection
   * while the reader catches up. Live events broadcast meanwhile come after the backlog.
   *
   * sealantd counts them delivered once they are written to the connection. A consumer that must
   * store them first uses {@link SealantClient.claimSpooledEvents} instead.
   *
   * Needs a daemon whose capabilities name `events.spool-replay.v1`; an older one rejects it.
   */
  async replaySpooledEvents(options: RequestOptions = {}): Promise<number> {
    return this.#spooled("eventsReplaySpooled", options);
  }

  /**
   * {@link SealantClient.replaySpooledEvents}, except that sealantd keeps the events spooled,
   * and sends them to no one else, until this connection calls
   * {@link SealantClient.ackSpooledEvents}. Call that once they are stored. A connection that
   * closes first hands them back whole, and the next client to claim them gets them again.
   *
   * Needs a daemon whose capabilities name {@link SPOOL_ACK_CAPABILITY}; an older one rejects it.
   */
  async claimSpooledEvents(options: ClaimSpooledOptions = {}): Promise<number> {
    return this.#spooled("eventsClaimSpooled", options);
  }

  /**
   * Every live event this connection read with a `sequence` up to `throughSequence` is stored:
   * sealantd may delete it. For a connection that claimed with `liveAck`
   * ({@link ClaimSpooledOptions.liveAck}); a no-op on any other. Name a sequence of this run's
   * live events, never one of a replayed event from an earlier run (their `runtimeId` differs);
   * those are acknowledged with {@link SealantClient.ackSpooledEvents}.
   *
   * Where this connection lost events since its last ack ({@link EventsLaggedError}), the ack says
   * so, and sealantd keeps every event it sent since then: claim again to get them. Calls
   * awaited in turn reach sealantd in order.
   *
   * Needs a daemon whose capabilities name {@link LIVE_ACK_CAPABILITY}; an older one rejects it.
   */
  async ackLiveEvents(throughSequence: bigint, options: RequestOptions = {}): Promise<void> {
    const lost = this.#lostSinceLiveAck;
    this.#lostSinceLiveAck = false;
    try {
      okResult(
        await this.request(
          { case: "eventsAckLive", value: { throughSequence, lost } },
          options,
        ),
      );
    } catch (error) {
      this.#lostSinceLiveAck ||= lost;
      throw error;
    }
  }

  /**
   * The events this connection's {@link SealantClient.claimSpooledEvents} sent are stored:
   * sealantd may delete them. A no-op when the connection holds none.
   */
  async ackSpooledEvents(options: RequestOptions = {}): Promise<void> {
    okResult(await this.request({ case: "eventsAckSpooled", value: {} }, options));
  }

  async #spooled(
    command: "eventsReplaySpooled" | "eventsClaimSpooled",
    options: ClaimSpooledOptions,
  ): Promise<number> {
    const { liveAck = false, ...request } = options;
    // Counted before the request is sent, so it is not taken for one an event answers.
    this.#claims += 1;
    let response: ControlResponse;
    try {
      response = await this.request(
        command === "eventsClaimSpooled"
          ? { case: "eventsClaimSpooled", value: { liveAck } }
          : { case: "eventsReplaySpooled", value: {} },
        request,
      );
    } finally {
      this.#claims -= 1;
      if (this.#claims === 0) this.#pauseGaveUp = false;
      this.#applyEventPressure();
    }
    const result = resultValue(okResult(response), "spooledEventsReplayed") as { events: bigint };
    return Number(result.events);
  }

  /**
   * Pace a spool claim's events by pausing the connection: sealantd sends a backlog as fast as
   * the connection takes it, and the queue it fills holds {@link ClientOptions.maxQueuedEvents}.
   * The connection pauses once the queue is half full and resumes once it is down to a quarter,
   * and only while
   *
   * - a claim or replay waits for its answer: a connection whose events nobody reads otherwise
   *   never holds up its channels;
   * - no other request waits for one: an answer comes behind the events, so a consumer that
   *   awaits one (an ack) before it reads on gets it, rather than waiting on itself;
   * - somebody takes the events: nobody took one for {@link CLAIM_PAUSE_STALL_MS} and the client
   *   reads on until the claims end, dropping what the queue cannot hold, as before.
   */
  #applyEventPressure(): void {
    const pacing =
      this.#claims > 0 && !this.#pauseGaveUp && !this.#closed && this.#pending.size <= this.#claims;
    const full =
      this.#queuedEvents >= this.#maxQueuedEvents / 2 ||
      this.#queuedEventBytes >= this.#maxQueuedEventBytes / 2;
    const room =
      this.#queuedEvents <= this.#maxQueuedEvents / 4 &&
      this.#queuedEventBytes <= this.#maxQueuedEventBytes / 4;
    if (!this.#paused && pacing && full) {
      this.#paused = true;
      this.#stream.pause();
      this.#armPauseStall();
    } else if (this.#paused && (!pacing || room)) {
      this.#paused = false;
      clearTimeout(this.#pauseStall);
      this.#pauseStall = undefined;
      this.#stream.resume();
    }
  }

  #armPauseStall(): void {
    clearTimeout(this.#pauseStall);
    this.#pauseStall = setTimeout(() => {
      this.#pauseGaveUp = true;
      this.#applyEventPressure();
    }, CLAIM_PAUSE_STALL_MS);
    this.#pauseStall.unref();
  }

  /**
   * Async iterator over telemetry events (typed `EventEnvelope`; `payload` is a discriminated
   * union). Where events were lost and a critical one may be among them, `next()` throws
   * {@link EventsLaggedError} once every event before the loss is read; calling `events()` again
   * reads on from after it. Iterators share one queue: each event goes to one of them. `return()`
   * ends the iterator: a `next()` it left waiting resolves done, and the next event or gap goes to
   * another reader.
   */
  events(): AsyncIterableIterator<EventEnvelope> {
    const self = this;
    let waiting: EventWaiter | undefined;
    let done = false;
    return {
      [Symbol.asyncIterator]() {
        return this;
      },
      next(): Promise<IteratorResult<EventEnvelope>> {
        if (done || self.#eventsMuted) return Promise.resolve({ value: undefined, done: true });
        const queued = self.#eventQueue.shift();
        if (queued?.kind === "event") {
          self.#queuedEvents -= 1;
          self.#queuedEventBytes -= queued.bytes;
          if (self.#paused) self.#armPauseStall();
          self.#applyEventPressure();
          return Promise.resolve({ value: queued.event, done: false });
        }
        if (queued?.kind === "gap") return Promise.reject(queued.error);
        if (self.#closed) {
          return Promise.resolve({ value: undefined, done: true });
        }
        return new Promise((resolve, reject) => {
          const waiter: EventWaiter = {
            resolve: (result) => {
              if (waiting === waiter) waiting = undefined;
              resolve(result);
            },
            reject: (error) => {
              if (waiting === waiter) waiting = undefined;
              reject(error);
            },
          };
          waiting = waiter;
          self.#eventWaiters.push(waiter);
        });
      },
      return(): Promise<IteratorResult<EventEnvelope>> {
        done = true;
        // A reader that stopped waiting must not take the next event or gap from another.
        const waiter = waiting;
        if (waiter !== undefined) {
          const at = self.#eventWaiters.indexOf(waiter);
          if (at !== -1) self.#eventWaiters.splice(at, 1);
          waiter.resolve({ value: undefined, done: true });
        }
        return Promise.resolve({ value: undefined, done: true });
      },
    };
  }

  close(): void {
    this.#drain.fail(new Error("client is closed"));
    this.#stream.end();
  }

  /**
   * {@link close}, then wait for the connection to close. A peer that keeps its side open past
   * `timeoutMs` (default {@link DEFAULT_CLOSE_TIMEOUT_MS}) has the connection destroyed, so the
   * promise always settles, and never rejects.
   */
  closeAndWait(timeoutMs: number = DEFAULT_CLOSE_TIMEOUT_MS): Promise<void> {
    const stream = this.#stream;
    return new Promise((resolve) => {
      if (stream.closed) {
        this.close();
        resolve();
        return;
      }
      const done = () => {
        clearTimeout(timer);
        resolve();
      };
      const timer = setTimeout(() => {
        stream.off("close", done);
        stream.destroy();
        // Settles even for a stream that emits no "close" once destroyed.
        resolve();
      }, timeoutMs);
      stream.once("close", done);
      this.close();
    });
  }

  #onData(chunk: Buffer): void {
    this.#lastHeard = Date.now();
    let messages: ServerMessage[];
    try {
      messages = this.#decoder.push(chunk);
    } catch (error) {
      this.#stream.destroy(error instanceof Error ? error : new Error(String(error)));
      return;
    }
    for (const message of messages) {
      if (message.message.case === "response") {
        const response = message.message.value;
        // Resolving removes it, and clears its timeout and abort listener.
        const pending = this.#pending.get(response.requestId);
        if (pending) pending.resolve(response);
        else this.#onUnclaimed(response);
      } else if (message.message.case === "event") {
        this.#emitEvent(message.message.value);
      } else if (message.message.case === "stream") {
        this.#routeStream(message.message.value);
      } else if (message.message.case === "eventsLagged") {
        this.#onLagged(message.message.value);
      }
    }
    this.#applyEventPressure();
  }

  /** Frames buffered per not-yet-registered channel (a full session journal replay fits). */
  static readonly #MAX_PENDING_FRAMES = 65536;
  /** Channels whose frames wait for an opener at once; past it the oldest are dropped. */
  static readonly #MAX_PENDING_CHANNELS = 256;
  /** How long frames wait for their channel to be opened before they are dropped. */
  static readonly #PENDING_TTL_MS = 60 * 1000;

  /** Demultiplex one inbound `ServerMessage::Stream` frame into its `Channel` by `channelId`. */
  #routeStream(frame: StreamFrame): void {
    if (this.#discarding.has(frame.channelId)) {
      if (frame.payload.case === "end") this.#discarding.delete(frame.channelId);
      return;
    }
    const channel = this.#channels.get(frame.channelId);
    if (!channel) {
      // The channel id is not registered (yet): buffer bounded, flushed by openChannel. Past the
      // bound the channel opens failed with ChannelOverflowError; frames for channels that are
      // never opened are dropped on close.
      let pending = this.#pendingFrames.get(frame.channelId);
      if (pending === undefined) {
        this.#prunePending();
        pending = { frames: [], bytes: 0, overflowed: false, since: Date.now() };
        this.#pendingFrames.set(frame.channelId, pending);
      }
      if (pending.overflowed) return;
      const bytes = frame.payload.case === "data" ? frame.payload.value.byteLength : 0;
      if (
        pending.frames.length >= SealantClient.#MAX_PENDING_FRAMES ||
        pending.bytes + bytes > this.#maxChannelInboundBytes
      ) {
        this.#overflowPending(pending);
        return;
      }
      this.#makePendingRoom(bytes, pending);
      pending.frames.push(frame);
      pending.bytes += bytes;
      this.#pendingBytes += bytes;
      return;
    }
    this.#deliverFrame(channel, frame);
  }

  /** Drop frames that waited too long for their channel, and the oldest past the channel bound. */
  #prunePending(): void {
    const now = Date.now();
    // Oldest first: a channel's entry keeps the place it was made in.
    for (const [channelId, pending] of this.#pendingFrames) {
      if (now - pending.since < SealantClient.#PENDING_TTL_MS) break;
      this.#dropPending(channelId);
    }
    while (this.#pendingFrames.size >= SealantClient.#MAX_PENDING_CHANNELS) {
      const oldest = this.#pendingFrames.keys().next().value;
      if (oldest === undefined) break;
      this.#dropPending(oldest);
    }
  }

  /** Waiting frames hold at most twice a channel's bound in all: the oldest other channels
   * overflow to make room. */
  #makePendingRoom(bytes: number, keep: PendingFrames): void {
    const limit = this.#maxChannelInboundBytes * 2;
    for (const pending of this.#pendingFrames.values()) {
      if (this.#pendingBytes + bytes <= limit) return;
      if (pending !== keep) this.#overflowPending(pending);
    }
  }

  #overflowPending(pending: PendingFrames): void {
    this.#pendingBytes -= pending.bytes;
    pending.frames = [];
    pending.bytes = 0;
    pending.overflowed = true;
  }

  #dropPending(channelId: string): void {
    const pending = this.#pendingFrames.get(channelId);
    if (pending === undefined) return;
    this.#pendingBytes -= pending.bytes;
    this.#pendingFrames.delete(channelId);
  }

  #deliverFrame(channel: Channel, frame: StreamFrame): void {
    switch (frame.payload.case) {
      case "data":
        channel.pushData(frame.payload.value, frame.seq);
        break;
      case "end":
        channel.pushEnd(frame.payload.value);
        break;
      case "windowUpdate":
        channel.pushWindow(frame.payload.value.credits);
        break;
      default:
        break;
    }
  }

  #emitEvent(event: EventEnvelope): void {
    if (this.#eventsMuted) return;
    const before = this.#lastSequence;
    this.#lastSequence = event.sequence;
    const waiter = this.#eventWaiters.shift();
    if (waiter) {
      waiter.resolve({ value: event, done: false });
      return;
    }
    // A full queue drops the event whatever its size: never encoded just to be dropped.
    if (this.#queuedEvents >= this.#maxQueuedEvents) {
      this.#gap("client", 1n, before);
      return;
    }
    const bytes = toBinary(EventEnvelopeSchema, event).byteLength;
    if (this.#queuedEventBytes + bytes <= this.#maxQueuedEventBytes) {
      this.#eventQueue.push({ kind: "event", event, bytes });
      this.#queuedEvents += 1;
      this.#queuedEventBytes += bytes;
    } else {
      this.#gap("client", 1n, before);
    }
  }

  /** sealantd says this connection fell behind its events. */
  #onLagged(lagged: EventsLagged): void {
    if (this.#eventsMuted) return;
    // Events were lost even when every critical one was re-sent.
    this.#lostSinceLiveAck = true;
    try {
      this.#onEventsLagged?.(lagged);
    } catch {
      // A throwing hook must not stop the connection.
    }
    // sealantd re-sends the missed critical events after the notice: nothing anyone waits on is
    // lost, and a sequence gap still shows what was.
    if (lagged.resentAllCritical) return;
    this.#gap("daemon", lagged.missed, lagged.afterSequence ?? this.#lastSequence);
  }

  /** Record lost events at the end of the queue, merged into a gap already there. */
  #gap(source: "daemon" | "client", missed: bigint, afterSequence: bigint | undefined): void {
    this.#lostSinceLiveAck = true;
    const last = this.#eventQueue.at(-1);
    const error =
      last?.kind === "gap"
        ? new EventsLaggedError(
            last.error.source === "daemon" ? "daemon" : source,
            last.error.missed + missed,
            last.error.afterSequence,
          )
        : new EventsLaggedError(source, missed, afterSequence);
    const waiter = this.#eventWaiters.shift();
    if (waiter) {
      // The queue is empty when anyone waits: the gap is the next thing to read.
      waiter.reject(error);
      return;
    }
    if (last?.kind === "gap") this.#eventQueue[this.#eventQueue.length - 1] = { kind: "gap", error };
    else this.#eventQueue.push({ kind: "gap", error });
  }

  #onClose(): void {
    this.#closed = true;
    clearInterval(this.#liveness);
    clearTimeout(this.#pauseStall);
    const reason = () => this.#lost ?? new Error("connection closed");
    this.#drain.fail(reason());
    for (const waiter of this.#eventWaiters.splice(0)) {
      waiter.resolve({ value: undefined, done: true });
    }
    for (const pending of this.#pending.values()) {
      pending.reject(reason());
    }
    this.#pending.clear();
    // Fail every open channel so consumers iterating their bytes/`closed` promise unblock.
    for (const channel of [...this.#channels.values()]) {
      channel.fail(reason());
    }
    this.#channels.clear();
    this.#pendingFrames.clear();
    this.#pendingBytes = 0;
    this.#closers.clear();
    this.#windowedExecs.clear();
    this.#discarding.clear();
  }
}

/** Frames that arrived for a channel not yet opened, whether more came than it may hold, and
 * when the first came (`Date.now()`). */
type PendingFrames = { frames: StreamFrame[]; bytes: number; overflowed: boolean; since: number };

function connectOnce(socketPath: string, signal: AbortSignal | undefined): Promise<net.Socket> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason);
      return;
    }
    const socket = net.createConnection(socketPath);
    const fail = (error: unknown) => {
      signal?.removeEventListener("abort", onAbort);
      socket.destroy();
      reject(error);
    };
    const onError = (error: Error) => fail(error);
    const onAbort = () => {
      socket.removeListener("error", onError);
      fail(signal?.reason);
    };
    socket.once("error", onError);
    signal?.addEventListener("abort", onAbort, { once: true });
    socket.once("connect", () => {
      socket.removeListener("error", onError);
      signal?.removeEventListener("abort", onAbort);
      resolve(socket);
    });
  });
}
