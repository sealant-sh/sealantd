// @sealant/runtime-client/effect
//
// The client for Effect v4 callers: `SealantRuntimeClient` (requests, sessions, channels) and
// `SealantRuntimeEvents` (events and the spool) over one connection. `layer` connects to sealantd
// and closes the connection with its scope. Requests fail with typed errors, and an interrupted
// fiber cancels its request.
//
//   const program = Effect.gen(function* () {
//     const runtime = yield* SealantRuntimeClient;
//     const { processId } = yield* runtime.exec({ executable: "/bin/true" });
//   }).pipe(Effect.provide(layer({ socketPath })));
//
// Each request carries the calling fiber's span as its trace context, and none while the fiber has
// `Tracer.DisablePropagation` set. A client built outside Effect takes the same trace context
// through `effectTraceContext`:
//
//   SealantClient.fromStream(duplex, { traceContext: effectTraceContext })
//
// Tests import `layerTest` from `@sealant/runtime-client/effect/test`: the real client over a
// stand-in sealantd that `SealantRuntimeTest` scripts. It is kept out of this entry point so
// production bundles carry none of it.
//
// `effect` is an optional peer dependency: only this entry point imports it.

export * from "./effect/service.js";
export { connect, fromClient, layer, layerConfig, layerFromClient } from "./effect/layer.js";
export { effectTraceContext } from "./effect/trace.js";
