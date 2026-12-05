// The calling fiber's span as a request's trace context.

import { Context, Fiber, Tracer } from "effect";

import type { TraceInput } from "../wire.js";

/**
 * The current fiber's span as a W3C trace context; `null` when the fiber turned propagation off
 * with `Tracer.DisablePropagation`, so the request carries no trace whatever the client's own
 * hook says; undefined when no fiber is running or it is in no span.
 *
 * A client built outside Effect takes it as its hook:
 *
 *   SealantClient.fromStream(duplex, { traceContext: effectTraceContext })
 */
export function effectTraceContext(): TraceInput | null | undefined {
  const fiber = Fiber.getCurrent();
  if (fiber === undefined) return undefined;
  if (fiber.getRef(Tracer.DisablePropagation)) return null;
  const span = Context.getOrUndefined(fiber.context, Tracer.ParentSpan);
  if (span === undefined) return undefined;
  return `00-${span.traceId}-${span.spanId}-${span.sampled ? "01" : "00"}`;
}
