// @sealant/runtime-client/effect/test
//
// A test layer: the real client and services over an in-process stand-in for sealantd, which a
// test scripts and inspects through `SealantRuntimeTest`. Its own entry point, so production
// bundles of `@sealant/runtime-client/effect` carry none of it.

import { Buffer } from "node:buffer";
import { Duplex } from "node:stream";

import { fromBinary, type MessageInitShape } from "@bufbuild/protobuf";
import { Context, Deferred, Effect, Layer } from "effect";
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

import { SealantClient, type ClientOptions } from "../client.js";
import { fromClient } from "./layer.js";
import type { SealantRuntimeClient, SealantRuntimeEvents } from "./service.js";

/** A message the stand-in sends the client: an event, an events-lagged notice, a channel frame. */
export type TestServerMessage = MessageInitShape<typeof ServerMessageSchema>;

/** How the stand-in answers a request: `ok` with a result, or `error`. */
export type TestOutcome = Extract<
  NonNullable<TestServerMessage["message"]>,
  { case: "response" }
>["value"]["outcome"];

/** A control command's name, e.g. `exec`. */
export type TestCommand = NonNullable<ControlRequest["command"]>["command"]["case"];

/** An outcome, or `"hold"`: no answer until {@link SealantRuntimeTestService.release}. */
export type TestAnswer = TestOutcome | "hold";

/** What the client has sent the stand-in so far, oldest first. */
export interface TestSent {
  readonly requests: ReadonlyArray<ControlRequest>;
  readonly frames: ReadonlyArray<StreamFrame>;
}

/** Scripts and inspects the stand-in sealantd under {@link layerTest}. */
export interface SealantRuntimeTestService {
  /**
   * Answer each request for `command` from now on with `answer`, or with what it returns for the
   * request. Until set, `runtimeHealth` and `runtimeGetCapabilities` (no capabilities) answer ok
   * and every other command fails with `UNKNOWN_COMMAND`.
   */
  readonly answer: (
    command: TestCommand,
    answer: TestAnswer | ((request: ControlRequest) => TestAnswer),
  ) => Effect.Effect<void>;
  /** Answer every request for `command` held so far with `outcome`. */
  readonly release: (command: TestCommand, outcome: TestOutcome) => Effect.Effect<void>;
  /** Send the client a message. */
  readonly send: (message: TestServerMessage) => Effect.Effect<void>;
  /** What the client has sent so far. */
  readonly sent: Effect.Effect<TestSent>;
  /** Wait for the first request for `command`. */
  readonly received: (command: TestCommand) => Effect.Effect<ControlRequest>;
  /** Wait until `find` finds something in what the client has sent. */
  readonly waitFor: <A>(find: (sent: TestSent) => A | undefined) => Effect.Effect<A>;
  /** Close the connection from sealantd's side. */
  readonly disconnect: () => Effect.Effect<void>;
}

export class SealantRuntimeTest extends Context.Service<
  SealantRuntimeTest,
  SealantRuntimeTestService
>()("@sealant/runtime-client/effect/SealantRuntimeClient/Test") {}

const DEFAULT_ANSWERS: Partial<Record<string, TestOutcome>> = {
  runtimeHealth: { outcome: { case: "ok", value: { result: { case: "health", value: {} } } } },
  runtimeGetCapabilities: {
    outcome: { case: "ok", value: { result: { case: "capabilities", value: { supports: [] } } } },
  },
};

/** The stand-in: reads whole frames however they are split, records what the client sends, and
 * answers each request as scripted. */
class StandIn extends Duplex {
  readonly #requests: ControlRequest[] = [];
  readonly #frames: StreamFrame[] = [];
  readonly #answers = new Map<TestCommand, TestAnswer | ((request: ControlRequest) => TestAnswer)>();
  readonly #held: Array<{ command: TestCommand; request: ControlRequest }> = [];
  #wakers: Array<Deferred.Deferred<void>> = [];
  #buffer = Buffer.alloc(0);

  _read(): void {}

  _write(chunk: Buffer, _encoding: BufferEncoding, callback: (error?: Error | null) => void): void {
    this.#buffer = Buffer.concat([this.#buffer, chunk]);
    while (this.#buffer.length >= 4 && this.#buffer.length >= 4 + this.#buffer.readUInt32BE(0)) {
      const length = this.#buffer.readUInt32BE(0);
      this.#receive(fromBinary(ClientMessageSchema, this.#buffer.subarray(4, 4 + length)));
      this.#buffer = this.#buffer.subarray(4 + length);
    }
    callback();
  }

  /** The client ended its side: end ours, as sealantd does. */
  _final(callback: (error?: Error | null) => void): void {
    this.push(null);
    callback();
  }

  get sent(): TestSent {
    return { requests: [...this.#requests], frames: [...this.#frames] };
  }

  setAnswer(command: TestCommand, answer: TestAnswer | ((request: ControlRequest) => TestAnswer)) {
    this.#answers.set(command, answer);
  }

  release(command: TestCommand, outcome: TestOutcome): void {
    for (let i = this.#held.length - 1; i >= 0; i--) {
      const held = this.#held[i];
      if (held?.command !== command) continue;
      this.#held.splice(i, 1);
      this.#respond(held.request, outcome);
    }
  }

  send(message: TestServerMessage): void {
    this.push(encodeFrame(encodeServer(create(ServerMessageSchema, message))));
  }

  /** Succeeds once `find` finds something in what the client sent, looking again each time the
   * client sends more. */
  waitFor<A>(find: (sent: TestSent) => A | undefined): Effect.Effect<A> {
    const look = (): Effect.Effect<A> =>
      Effect.suspend(() => {
        const found = find(this.sent);
        if (found !== undefined) return Effect.succeed(found);
        const wake = Deferred.makeUnsafe<void>();
        this.#wakers.push(wake);
        return Deferred.await(wake).pipe(
          // A wait that is interrupted leaves no waker behind; a woken one is gone already.
          Effect.ensuring(Effect.sync(() => this.#forget(wake))),
          Effect.flatMap(look),
        );
      });
    return look();
  }

  #forget(wake: Deferred.Deferred<void>): void {
    const at = this.#wakers.indexOf(wake);
    if (at !== -1) this.#wakers.splice(at, 1);
  }

  #receive(message: ClientMessage): void {
    if (message.message.case === "stream") this.#frames.push(message.message.value);
    if (message.message.case === "request") {
      const request = message.message.value;
      this.#requests.push(request);
      const command = request.command?.command.case;
      const scripted = this.#answers.get(command) ?? DEFAULT_ANSWERS[String(command)];
      const answer = typeof scripted === "function" ? scripted(request) : scripted;
      if (answer === "hold") {
        this.#held.push({ command, request });
      } else {
        const outcome = answer ?? {
          outcome: {
            case: "error" as const,
            value: {
              code: ControlErrorCode.UNKNOWN_COMMAND,
              message: `the test stand-in has no answer for ${String(command)}`,
            },
          },
        };
        // Answered after the write that carried it, as over a socket.
        queueMicrotask(() => this.#respond(request, outcome));
      }
    }
    const wakers = this.#wakers;
    this.#wakers = [];
    for (const wake of wakers) Deferred.doneUnsafe(wake, Effect.void);
  }

  #respond(request: ControlRequest, outcome: TestOutcome): void {
    this.send({
      message: {
        case: "response",
        value: { schemaVersion: request.schemaVersion, requestId: request.requestId, outcome },
      },
    });
  }
}

/**
 * {@link layerTest} with the client built with `options` (`requestTimeoutMs`, `traceContext`,
 * ...). Bind each call to one `const`: every call builds its own stand-in.
 */
export const layerTestWith = (
  options: ClientOptions,
): Layer.Layer<SealantRuntimeClient | SealantRuntimeEvents | SealantRuntimeTest> =>
  Layer.effectContext(
    Effect.gen(function* () {
      const standIn = new StandIn();
      const client = yield* Effect.acquireRelease(
        Effect.sync(() =>
          SealantClient.fromStream(standIn, { livenessIntervalMs: Infinity, ...options }),
        ),
        (client) => Effect.sync(() => client.close()),
      );
      const test = SealantRuntimeTest.of({
        answer: (command, answer) => Effect.sync(() => standIn.setAnswer(command, answer)),
        release: (command, outcome) => Effect.sync(() => standIn.release(command, outcome)),
        send: (message) => Effect.sync(() => standIn.send(message)),
        sent: Effect.sync(() => standIn.sent),
        received: (command) =>
          standIn.waitFor(({ requests }) =>
            requests.find((request) => request.command?.command.case === command),
          ),
        waitFor: (find) => standIn.waitFor(find),
        disconnect: () => Effect.sync(() => standIn.destroy()),
      });
      return Context.add(fromClient(client), SealantRuntimeTest, test);
    }),
  );

/**
 * Both services over the real client and a stand-in sealantd in the same process, with
 * {@link SealantRuntimeTest} to script it and see what the client sent. Each build has its own.
 */
export const layerTest: Layer.Layer<
  SealantRuntimeClient | SealantRuntimeEvents | SealantRuntimeTest
> = layerTestWith({});
