// @sealant/runtime-protocol
//
// Typed wire codec + length-prefixed framing for the sealantd control protocol (ADR-0012). Types are
// generated from `sealant.proto` by Buf (protobuf-es); the schema is baked into the generated code,
// so there is no runtime `.proto` load and the package is self-contained.
//
// Messages are protobuf-es objects: camelCase fields, oneofs as discriminated unions
// (`message.case === "event"`, `payload.case === "ioChunk"`), enums as TS enums (`StreamKind.STDOUT`),
// and `bytes` fields as `Uint8Array` (no base64).

import { fromBinary, toBinary } from "@bufbuild/protobuf";
import { Buffer } from "node:buffer";

import {
  ClientMessageSchema,
  ServerMessageSchema,
  EventEnvelopeSchema,
  type ClientMessage,
  type ServerMessage,
  type EventEnvelope,
  type StreamFrame,
} from "./gen/sealant_pb.js";

// Re-export the full generated surface (types, enums, schemas) plus protobuf-es `create`.
export * from "./gen/sealant_pb.js";
export * from "./reason.js";
export { create } from "@bufbuild/protobuf";

// Explicit named re-exports of the channel-multiplexing surface (ADR-0012 byte conduits). These all
// flow through the `export *` above too; they are spelled out here so the multiplexing additions are
// a documented, stable part of the package API and easy to discover/import.
export {
  // Channel stream frames carried on ClientMessage::Stream / ServerMessage::Stream.
  StreamFrameSchema,
  StreamWindowUpdateSchema,
  StreamEndSchema,
  type StreamFrame,
  type StreamWindowUpdate,
  type StreamEnd,
  // Commands that open/close multiplexed channels.
  AttachSessionArgsSchema,
  DetachSessionArgsSchema,
  OpenForwardArgsSchema,
  CloseForwardArgsSchema,
  OpenSftpArgsSchema,
  CloseSftpArgsSchema,
  type AttachSessionArgs,
  type DetachSessionArgs,
  type OpenForwardArgs,
  type CloseForwardArgs,
  type OpenSftpArgs,
  type CloseSftpArgs,
  // Results that carry the freshly-allocated channel_id back to the caller.
  StreamAttachedSchema,
  ForwardOpenedSchema,
  SftpOpenedSchema,
  ProcessAttachedSchema,
  type StreamAttached,
  type ForwardOpened,
  type SftpOpened,
  type ProcessAttached,
  // Interactive-vs-observe attach mode enum.
  AttachMode,
  AttachModeSchema,
} from "./gen/sealant_pb.js";

/** Current wire schema version. */
export const SCHEMA_VERSION = 1;
/** Default maximum control-frame body size (8 MiB). */
export const DEFAULT_MAX_FRAME_BYTES = 8 * 1024 * 1024;

/** Encode a client message to protobuf bytes. */
export function encodeClient(message: ClientMessage): Uint8Array {
  return toBinary(ClientMessageSchema, message);
}

/** Decode a server message from protobuf bytes. */
export function decodeServer(bytes: Uint8Array): ServerMessage {
  return fromBinary(ServerMessageSchema, bytes);
}

/** Encode a server message to protobuf bytes (symmetric with {@link encodeClient}; used by the daemon
 * side and by tests/mocks that synthesize `ServerMessage`s — e.g. demuxed `StreamFrame`s). */
export function encodeServer(message: ServerMessage): Uint8Array {
  return toBinary(ServerMessageSchema, message);
}

/** Decode a single telemetry event from protobuf bytes (e.g. a spooled record). */
export function decodeEvent(bytes: Uint8Array): EventEnvelope {
  return fromBinary(EventEnvelopeSchema, bytes);
}

/** Frame a protobuf body with a big-endian u32 length prefix. */
export function encodeFrame(body: Uint8Array): Buffer {
  const header = Buffer.allocUnsafe(4);
  header.writeUInt32BE(body.length, 0);
  return Buffer.concat([header, Buffer.from(body)]);
}

const EMPTY = Buffer.alloc(0);

/** Incremental frame decoder: feed socket chunks, get decoded `ServerMessage`s back. Between
 * chunks it holds at most one partial frame, in a buffer of its own. */
export class FrameDecoder {
  #buffer: Buffer = EMPTY;
  #maxFrameBytes: number;

  constructor(maxFrameBytes: number = DEFAULT_MAX_FRAME_BYTES) {
    this.#maxFrameBytes = maxFrameBytes;
  }

  push(chunk: Buffer): ServerMessage[] {
    const messages: ServerMessage[] = [];
    let rest = chunk;
    let held = this.#buffer;
    if (held.length > 0) {
      // Finish the held frame with only the bytes of the chunk it still needs; the rest of the
      // chunk decodes in place instead of being copied into a join with the held bytes.
      if (held.length < 4) {
        const take = Math.min(4 - held.length, rest.length);
        held = Buffer.concat([held, rest.subarray(0, take)]);
        rest = rest.subarray(take);
      }
      if (held.length >= 4) {
        const total = 4 + this.#frameLength(held);
        const take = Math.min(total - held.length, rest.length);
        if (take > 0) {
          held = Buffer.concat([held, rest.subarray(0, take)]);
          rest = rest.subarray(take);
        }
        if (held.length === total) {
          messages.push(decodeServer(held.subarray(4)));
          held = EMPTY;
        }
      }
      if (held.length > 0) {
        // Still short of a frame, so the chunk is used up.
        this.#buffer = ownBytes(held);
        return messages;
      }
    }
    while (rest.length >= 4) {
      const length = this.#frameLength(rest);
      if (rest.length < 4 + length) {
        break;
      }
      messages.push(decodeServer(rest.subarray(4, 4 + length)));
      rest = rest.subarray(4 + length);
    }
    this.#buffer = ownBytes(rest);
    return messages;
  }

  #frameLength(buffer: Buffer): number {
    const length = buffer.readUInt32BE(0);
    if (length > this.#maxFrameBytes) {
      throw new Error(`frame length ${length} exceeds maximum ${this.#maxFrameBytes}`);
    }
    return length;
  }
}

/** The leftover a decoder keeps until the next chunk. A slice of the chunk would keep the whole
 * chunk alive with it (other frames, a reused read buffer), so a slice of something larger is
 * copied into a buffer that holds only its own bytes. An empty leftover keeps nothing. */
function ownBytes(leftover: Buffer): Buffer {
  if (leftover.length === 0) {
    return EMPTY;
  }
  if (leftover.length === leftover.buffer.byteLength) {
    return leftover;
  }
  const copy = Buffer.allocUnsafeSlow(leftover.length);
  leftover.copy(copy);
  return copy;
}

/** Narrow a server message to its response (or `undefined`). */
export function asResponse(message: ServerMessage) {
  return message.message.case === "response" ? message.message.value : undefined;
}

/** Narrow a server message to its telemetry event (or `undefined`). */
export function asEvent(message: ServerMessage): EventEnvelope | undefined {
  return message.message.case === "event" ? message.message.value : undefined;
}

/** Narrow a server message to a channel `StreamFrame` (or `undefined`). The multiplexing consumer
 * routes these by `channelId` into per-channel byte sinks. */
export function asStream(message: ServerMessage): StreamFrame | undefined {
  return message.message.case === "stream" ? message.message.value : undefined;
}
