// @sealant/runtime-client — channel multiplexing.
//
// A `Channel` is one logical byte conduit inside the single length-prefixed control connection
// (ADR-0012). The daemon addresses frames by `channelId`; the client demuxes inbound
// `ServerMessage::Stream` frames into the matching `Channel` and the `Channel` muxes outbound bytes
// back out as `ClientMessage::Stream` frames. This is the substrate the gateway builds SSH channels
// (session attach, direct-tcpip forwards, SFTP subsystem) on top of.

import type { StreamEnd } from "@sealant/runtime-protocol";

/** How a `Channel` writes a frame back to the daemon over the shared connection. The client wires
 * this to its framed-socket writer; the channel never touches the socket directly. */
export interface ChannelTransport {
  /** Send a `StreamFrame::Data` for this channel. Returns the connection's `write()` result: `false`
   * once its outbound buffer is above its high-water mark. */
  sendData(channelId: string, data: Uint8Array): boolean;
  /** Resolves when the connection's outbound buffer has drained (at once if it is not full). */
  drained(): Promise<void>;
  /** The bytes queued in a channel's inbound buffer changed by `delta`. */
  inboundQueued(delta: number): void;
  /** Send a `StreamFrame::End` for this channel (half-close from the client side). */
  sendEnd(channelId: string, end?: StreamEnd): void;
  /**
   * Grant sealantd `credits` more bytes of this channel's output (`channel.output-window.v1`),
   * as a `StreamFrame::WindowUpdate`. Needed only by a channel opened with
   * {@link ChannelOptions.outputWindowBytes}.
   */
  sendWindow?(channelId: string, credits: number): void;
  /** Detach this channel from the client's demux table once it is fully closed. */
  release(channelId: string): void;
  /**
   * The channel held more unread bytes than its {@link ChannelOptions.maxInboundBytes} and
   * failed: the transport may tell sealantd to stop sending on it. Called before `release`.
   */
  overflowed?(channelId: string): void;
}

/**
 * One inbound data frame: its bytes and the sequence sealantd stamped on it. On a session attach
 * the sequence is the output journal's, so `fromSequence: seq + 1n` resumes after this frame, and
 * a jump between two frames is output the journal rotated away. Other channels number their own
 * frames.
 */
export interface ChannelFrame {
  readonly seq: bigint;
  readonly data: Uint8Array;
}

/**
 * The fewest credits one data frame costs on a channel sealantd paces with credits: a frame of
 * `n` bytes costs `max(n, CHANNEL_FRAME_COST)`.
 */
export const CHANNEL_FRAME_COST = 8 * 1024;

/**
 * The most bytes a channel holds unread, by default: 64 MiB, room for a session's whole retained
 * journal (two segments of 16 MiB) replayed with nobody reading yet.
 */
export const DEFAULT_MAX_CHANNEL_INBOUND_BYTES = 64 * 1024 * 1024;

/** Options for a {@link Channel}. */
export interface ChannelOptions {
  /**
   * The most bytes the channel holds unread (default {@link DEFAULT_MAX_CHANNEL_INBOUND_BYTES};
   * `Infinity` for no limit, when the transport bounds them itself). Past it the channel drops
   * what it holds and fails with {@link ChannelOverflowError}, rather than grow without bound.
   */
  maxInboundBytes?: number;
  /**
   * `false` for a channel sealantd takes no input on, such as an attached exec without `stdin`:
   * `write` throws rather than send bytes nothing reads, and closing the channel sends no `End`.
   * Default `true`.
   */
  writable?: boolean;
  /**
   * The output window the channel was opened with (`channel.output-window.v1`): sealantd sends
   * at most this many bytes, plus one frame, that the channel has not granted back. The channel
   * grants each chunk back once its reader takes it, in batches of a quarter of the window, so
   * what it holds unread stays within the window however slowly it is read. Omit for a channel
   * opened without one.
   */
  outputWindowBytes?: number;
}

/**
 * A channel's reader fell more than {@link ChannelOptions.maxInboundBytes} behind, and the
 * channel failed rather than hold more. The bytes it held unread are gone; on a session attach,
 * attach again from the last `seq` read.
 */
export class ChannelOverflowError extends Error {
  readonly channelId: string;
  readonly maxInboundBytes: number;
  constructor(channelId: string, maxInboundBytes: number) {
    super(`channel ${channelId} held more than ${maxInboundBytes} unread bytes`);
    this.name = "ChannelOverflowError";
    this.channelId = channelId;
    this.maxInboundBytes = maxInboundBytes;
  }
}

/** Why a channel fully closed: a daemon `StreamEnd`, a local `destroy()` teardown, or the
 * connection dying. Note that a half-close via `end()` does NOT resolve `closed` — only the *full*
 * close does, and for a well-behaved peer that arrives as `remote` (the daemon's `StreamEnd`). */
export type ChannelClose =
  | { kind: "remote"; end: StreamEnd }
  | { kind: "local" }
  | { kind: "error"; error: Error };

/**
 * One demultiplexed byte channel. It is an async-iterable of inbound `Uint8Array` chunks (the bytes
 * the daemon wrote on this `channelId`), {@link Channel.frames} yields the same chunks with their
 * wire sequence, and `write`/`end` carry outbound bytes.
 *
 * Inbound chunks queue until consumed, up to {@link ChannelOptions.maxInboundBytes}; past it the
 * channel fails with {@link ChannelOverflowError}. A forward connection also counts them against
 * its high-water mark and pauses its connection. `closed` resolves with the close cause.
 *
 * Flow control is the connection's: `write` returns `false` once the connection's outbound buffer
 * is full ({@link Channel.drained} says when to go on), and the daemon stops reading a channel's
 * source while the connection is not read. A channel opened with an output window
 * ({@link ChannelOptions.outputWindowBytes}) is paced by its own reader instead: sealantd sends no
 * more than the window ahead of it, so a slow reader holds back only its channel, never the
 * connection, and never overflows. On a channel sealantd paces with credits (an attached
 * exec's stdin, `exec.attach-stdin-window.v1`), its first window update switches the channel to
 * them: past the credits granted, `write` holds the bytes here and returns `false`, and they go
 * out, and `drained()` resolves, as sealantd grants more. A writer that waits on `drained()`
 * then never holds up the connection, however long the far end leaves its input unread.
 */
export class Channel implements AsyncIterable<Uint8Array> {
  /** The daemon-assigned channel id this conduit is bound to. */
  readonly channelId: string;

  #transport: ChannelTransport;
  #inbound: ChannelFrame[] = [];
  #queuedBytes = 0;
  #maxInboundBytes: number;
  /** The overflow the reader has not been told of yet. */
  #overflow: ChannelOverflowError | undefined;
  #waiters: Array<(result: IteratorResult<ChannelFrame>) => void> = [];
  /** Outbound half-closed: we have sent our `StreamEnd`; `write` is now rejected.
   * Inbound delivery is unaffected — this is the SSH-style half-close. */
  #outboundClosed = false;
  /** sealantd takes no input on this channel ({@link ChannelOptions.writable}). */
  #readOnly: boolean;
  /** Credits sealantd granted for this channel's input and not yet spent; `undefined` while it
   * paces nothing here. */
  #credits: number | undefined;
  /** Bytes written past the credits, oldest first, waiting for more. */
  #unsent: Uint8Array[] = [];
  /** The `End` to send once {@link Channel.#unsent} is out, after `end()` came before it was. */
  #endQueued: { end: StreamEnd | undefined } | undefined;
  /** Writers waiting for {@link Channel.#unsent} to go out. */
  #unsentWaiters: Array<{ resolve: () => void; reject: (error: Error) => void }> = [];
  /** The bytes read since the last grant, and how many make a grant; `undefined` on a channel
   * opened without an output window. */
  #output: { read: number; grantEvery: number } | undefined;
  /** Fully closed: both halves are done. Inbound iterator completes and `closed` resolves. */
  #closed = false;
  #close?: ChannelClose;
  #resolveClosed!: (cause: ChannelClose) => void;

  /** Resolves with the cause when the channel is *fully* closed (remote End, local `destroy()`, or
   * error). A half-close via `end()` does NOT resolve this — inbound keeps flowing until the remote
   * `StreamEnd`, at which point it resolves as `remote`. */
  readonly closed: Promise<ChannelClose>;

  constructor(channelId: string, transport: ChannelTransport, options: ChannelOptions = {}) {
    const max = options.maxInboundBytes ?? DEFAULT_MAX_CHANNEL_INBOUND_BYTES;
    if (max !== Infinity && !(Number.isSafeInteger(max) && max > 0)) {
      throw new RangeError(`maxInboundBytes must be a positive integer or Infinity, got ${max}`);
    }
    this.channelId = channelId;
    this.#transport = transport;
    this.#maxInboundBytes = max;
    this.#readOnly = options.writable === false;
    this.#outboundClosed = this.#readOnly;
    const window = options.outputWindowBytes;
    if (window !== undefined) {
      if (!(Number.isSafeInteger(window) && window > 0)) {
        throw new RangeError(`outputWindowBytes must be a positive integer, got ${window}`);
      }
      this.#output = { read: 0, grantEvery: Math.max(1, Math.floor(window / 4)) };
    }
    this.closed = new Promise((resolve) => {
      this.#resolveClosed = resolve;
    });
  }

  /** True once the channel has been *fully* closed (both halves done). */
  get isClosed(): boolean {
    return this.#closed;
  }

  /** True once the outbound half has been closed via `end()` (or a full close). Inbound may still
   * be flowing while this is true. */
  get isOutboundClosed(): boolean {
    return this.#outboundClosed;
  }

  /** The close cause, if the channel is closed; otherwise `undefined`. */
  get closeCause(): ChannelClose | undefined {
    return this.#close;
  }

  // --- inbound (demux target; called by the client) -------------------------------------------

  /** The bytes queued unread. */
  get queuedBytes(): number {
    return this.#queuedBytes;
  }

  /** Route an inbound `StreamFrame::Data` payload, and its wire `seq`, into this channel. */
  pushData(data: Uint8Array, seq: bigint = 0n): void {
    if (this.#closed) return;
    const frame: ChannelFrame = { seq, data };
    const waiter = this.#waiters.shift();
    if (waiter) {
      this.#read(data.byteLength);
      waiter({ value: frame, done: false });
    } else if (this.#queuedBytes + data.byteLength > this.#maxInboundBytes) {
      this.overflow();
    } else {
      this.#inbound.push(frame);
      this.#queuedBytes += data.byteLength;
      this.#transport.inboundQueued(data.byteLength);
    }
  }

  /**
   * More arrived for this channel than it may hold unread: drop what it holds and fail it with
   * {@link ChannelOverflowError}, which its reader's next `next()` throws.
   */
  overflow(): void {
    if (this.#closed) return;
    const error = new ChannelOverflowError(this.channelId, this.#maxInboundBytes);
    this.#overflow = error;
    this.#dropQueued();
    this.#transport.overflowed?.(this.channelId);
    this.#dropUnsent(error);
    try {
      this.#closeOutbound();
    } catch {
      // The connection is going: nothing more will arrive anyway.
    }
    this.#finish({ kind: "error", error });
  }

  /** The reader took `bytes` of the channel's output: grant them back to sealantd once a batch
   * is due, on a channel with an output window. */
  #read(bytes: number): void {
    const output = this.#output;
    if (output === undefined || this.#closed) return;
    output.read += bytes;
    if (output.read < output.grantEvery) return;
    const credits = output.read;
    output.read = 0;
    try {
      this.#transport.sendWindow?.(this.channelId, credits);
    } catch {
      // The connection is going: the channel fails with it.
    }
  }

  /** sealantd granted `credits` more for this channel's input: send what waits for them. The
   * first grant switches the channel to credits. */
  pushWindow(credits: bigint): void {
    if (this.#closed) return;
    this.#credits = (this.#credits ?? 0) + Number(credits);
    this.#flushUnsent();
  }

  /** Send what the credits cover of the bytes held back, then a queued `End` once all are out.
   * Returns whether everything went out and the connection took it without filling. */
  #flushUnsent(): boolean {
    let accepted = true;
    while (this.#unsent.length > 0 && this.#credits !== undefined) {
      const next = this.#unsent[0]!;
      const cost = Math.max(next.byteLength, CHANNEL_FRAME_COST);
      let part: Uint8Array;
      if (this.#credits >= cost) {
        part = next;
        this.#unsent.shift();
        this.#credits -= cost;
      } else if (this.#credits >= CHANNEL_FRAME_COST) {
        // The part that fits: at least the smallest cost, so it costs exactly its bytes.
        part = next.subarray(0, this.#credits);
        this.#unsent[0] = next.subarray(this.#credits);
        this.#credits = 0;
      } else {
        break;
      }
      accepted = this.#transport.sendData(this.channelId, part) && accepted;
    }
    if (this.#unsent.length > 0) return false;
    const queued = this.#endQueued;
    this.#endQueued = undefined;
    if (queued) this.#transport.sendEnd(this.channelId, queued.end);
    for (const waiter of this.#unsentWaiters.splice(0)) waiter.resolve();
    return accepted;
  }

  /** Drop the bytes held back for credits, failing whoever waits for them. */
  #dropUnsent(error: Error): void {
    this.#unsent = [];
    for (const waiter of this.#unsentWaiters.splice(0)) waiter.reject(error);
  }

  /** Close the outbound half: send the `End` now, or the one `end()` queued behind held bytes. */
  #closeOutbound(end?: StreamEnd): void {
    if (!this.#outboundClosed) {
      this.#outboundClosed = true;
      this.#transport.sendEnd(this.channelId, end);
    } else if (this.#endQueued) {
      const queued = this.#endQueued;
      this.#endQueued = undefined;
      this.#transport.sendEnd(this.channelId, queued.end);
    }
  }

  /** Route an inbound `StreamFrame::End`: drain queued bytes, then close the iterator. */
  pushEnd(end: StreamEnd): void {
    this.#finish({ kind: "remote", end });
  }

  /** The connection died under us; fail the channel. */
  fail(error: Error): void {
    this.#finish({ kind: "error", error });
  }

  // --- outbound (mux source; called by the consumer) ------------------------------------------

  /** Write bytes to the daemon as a `StreamFrame::Data` on this channel. Throws once the outbound
   * half has been closed (via `end()`/`destroy()`) or the channel is fully closed.
   *
   * Returns `false` when the connection's outbound buffer is full, as Node's `write()` does, or
   * when the channel's credits run out: the bytes are queued, and a writer that respects
   * backpressure awaits {@link Channel.drained}.
   * Throws on a channel that takes no input ({@link ChannelOptions.writable}). */
  write(data: Uint8Array): boolean {
    if (this.#readOnly) throw new Error(`channel ${this.channelId} takes no input`);
    if (this.#outboundClosed) throw new Error(`channel ${this.channelId} outbound is closed`);
    if (this.#credits === undefined) return this.#transport.sendData(this.channelId, data);
    if (data.byteLength > 0) this.#unsent.push(data);
    return this.#flushUnsent();
  }

  /** Resolves once the bytes held for credits have gone out and the connection's outbound buffer
   * has drained; at once if neither waits. Rejects once the channel or the connection can take
   * no more writes: a write error, a close, or `end()`. */
  drained(): Promise<void> {
    if (this.#unsent.length === 0) return this.#transport.drained();
    return new Promise<void>((resolve, reject) => {
      this.#unsentWaiters.push({ resolve, reject });
    }).then(() => this.#transport.drained());
  }

  /**
   * Half-close the outbound direction: send a `StreamFrame::End` to the daemon (our EOF) and reject
   * further `write`. Crucially this does NOT tear down inbound — the channel keeps
   * delivering the daemon's output and stays open until the remote `StreamEnd` arrives (which then
   * resolves `closed` as `remote`). This is the SSH semantics `ssh host cmd` relies on: stdin can
   * hit EOF immediately while stdout/stderr and the exit status are still in flight.
   *
   * Idempotent; a no-op if the outbound half is already closed or the channel is fully closed.
   */
  end(end?: StreamEnd): void {
    if (this.#outboundClosed || this.#closed) return;
    this.#outboundClosed = true;
    // Bytes still waiting for credits go first.
    if (this.#unsent.length > 0) this.#endQueued = { end };
    else this.#transport.sendEnd(this.channelId, end);
  }

  /**
   * Full local teardown: half-close the outbound direction if it is still open, then close inbound
   * too and resolve `closed` as `local`. Use this for a real abort/teardown where you do not intend
   * to keep reading the daemon's remaining output. For normal completion prefer `end()` and let the
   * remote `StreamEnd` close the channel. On a channel a `SealantClient` opened, the client
   * then also detaches or closes it on sealantd, and drops what sealantd still sends for it.
   *
   * Inbound bytes still queued are dropped, also on a channel the remote end already closed, so
   * they no longer count against a forward connection's high-water mark.
   */
  destroy(end?: StreamEnd): void {
    if (!this.#closed) {
      this.#dropUnsent(new Error(`channel ${this.channelId} was destroyed`));
      this.#closeOutbound(end);
      this.#finish({ kind: "local" });
    }
    this.#dropQueued();
  }

  #dropQueued(): void {
    this.#inbound = [];
    const bytes = this.#queuedBytes;
    this.#queuedBytes = 0;
    if (bytes > 0) this.#transport.inboundQueued(-bytes);
  }

  // --- async iteration --------------------------------------------------------------------------

  [Symbol.asyncIterator](): AsyncIterator<Uint8Array> {
    const frames = this.frames();
    return {
      next: async (): Promise<IteratorResult<Uint8Array>> => {
        const result = await frames.next();
        return result.done ? result : { value: result.value.data, done: false };
      },
      return: async (): Promise<IteratorResult<Uint8Array>> => {
        await frames.return();
        return { value: undefined, done: true };
      },
    };
  }

  /**
   * The inbound chunks with the sequence sealantd stamped on each ({@link ChannelFrame}). It
   * reads the same queue as iterating the channel itself: each chunk goes to one of them. After
   * an overflow, `next()` throws {@link ChannelOverflowError} once, then ends.
   */
  frames(): AsyncIterableIterator<ChannelFrame> & {
    return(): Promise<IteratorResult<ChannelFrame>>;
  } {
    const iterator = {
      [Symbol.asyncIterator]: () => iterator,
      next: (): Promise<IteratorResult<ChannelFrame>> => {
        const queued = this.#inbound.shift();
        if (queued !== undefined) {
          this.#queuedBytes -= queued.data.byteLength;
          this.#transport.inboundQueued(-queued.data.byteLength);
          this.#read(queued.data.byteLength);
          return Promise.resolve({ value: queued, done: false });
        }
        const overflow = this.#overflow;
        if (overflow) {
          this.#overflow = undefined;
          return Promise.reject(overflow);
        }
        if (this.#closed) return Promise.resolve({ value: undefined, done: true });
        return new Promise((resolve) => this.#waiters.push(resolve));
      },
      // The consumer stopped iterating (e.g. `break`): they will read no more inbound bytes, so
      // this is a real teardown, not a half-close. Destroy fully.
      return: (): Promise<IteratorResult<ChannelFrame>> => {
        this.destroy();
        return Promise.resolve({ value: undefined, done: true });
      },
    };
    return iterator;
  }

  /** Internal: mark closed once, drain waiters, resolve `closed`, and detach from the demux table. */
  #finish(cause: ChannelClose): void {
    if (this.#closed) return;
    this.#closed = true;
    // A full close implies the outbound half is closed too (block any late writes).
    this.#outboundClosed = true;
    this.#endQueued = undefined;
    this.#dropUnsent(new Error(`channel ${this.channelId} is closed`));
    this.#close = cause;
    for (const waiter of this.#waiters.splice(0)) {
      waiter({ value: undefined, done: true });
    }
    this.#transport.release(this.channelId);
    this.#resolveClosed(cause);
  }
}
