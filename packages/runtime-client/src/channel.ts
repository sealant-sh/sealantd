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
 * Flow control is the connection's, not credits: `write` returns `false` once the connection's
 * outbound buffer is full ({@link Channel.drained} says when to go on), and the daemon stops
 * reading a channel's source while the connection is not read. The daemon neither sends nor
 * honours window updates.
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
    if (!this.#outboundClosed) {
      this.#outboundClosed = true;
      try {
        this.#transport.sendEnd(this.channelId);
      } catch {
        // The connection is going: nothing more will arrive anyway.
      }
    }
    this.#finish({ kind: "error", error });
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
   * Returns `false` when the connection's outbound buffer is full, as Node's `write()` does: the
   * bytes are queued, and a writer that respects backpressure awaits {@link Channel.drained}.
   * Throws on a channel that takes no input ({@link ChannelOptions.writable}). */
  write(data: Uint8Array): boolean {
    if (this.#readOnly) throw new Error(`channel ${this.channelId} takes no input`);
    if (this.#outboundClosed) throw new Error(`channel ${this.channelId} outbound is closed`);
    return this.#transport.sendData(this.channelId, data);
  }

  /** Resolves once the connection's outbound buffer has drained; at once if it is not full.
   * Rejects once the connection can take no more writes: a write error, a close, or `end()`. */
  drained(): Promise<void> {
    return this.#transport.drained();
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
    this.#transport.sendEnd(this.channelId, end);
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
      if (!this.#outboundClosed) {
        this.#outboundClosed = true;
        this.#transport.sendEnd(this.channelId, end);
      }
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
    this.#close = cause;
    for (const waiter of this.#waiters.splice(0)) {
      waiter({ value: undefined, done: true });
    }
    this.#transport.release(this.channelId);
    this.#resolveClosed(cause);
  }
}
