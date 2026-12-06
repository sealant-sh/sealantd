---
"@sealant/runtime-client": patch
---

In `@sealant/runtime-client/effect`, a request made with Effect tracing turned off
(`References.TracerEnabled` set to `false`) now carries no trace context, even when the client was
built with its own `traceContext` hook. Before, the hook's traceparent was sent.
