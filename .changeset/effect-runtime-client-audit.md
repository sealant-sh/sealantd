---
"@sealant/runtime-client": patch
---

`@sealant/runtime-client/effect` splits into two services over one connection. `SealantRuntimeClient` keeps the requests, sessions and channels, and adds `request` (any command, with its result, for commands that have no method of their own), `getMetrics`, `shutdown` and `bindMount`. `SealantRuntimeEvents` holds `events` and the spool: `replaySpooledEvents`, `claimSpooledEvents`, `ackLiveEvents`, `ackSpooledEvents` and `muteEvents`. `layer`, `layerConfig` (options read through `Config`) and `layerFromClient` provide both. The service no longer exposes the `SealantClient` underneath. `layerTest` runs the real client over a stand-in sealantd in the same process, which tests script through `SealantRuntimeTest`.

Interrupting the layer while it connects stops at once, between tries or during one. A connection made as it is interrupted is closed. A channel that opens just as its fiber is interrupted is now closed too, where before it stayed open.

An events reader that is interrupted while it waits no longer takes the next event or lag notice from the next reader: `return()` on a `SealantClient.events()` iterator ends it and hands what comes next to another reader.

`Tracer.DisablePropagation` now suppresses the trace context even when the wrapped client has its own `traceContext` hook. `RequestOptions.trace` and the hook take `null` to send none, and `effectTraceContext` returns `null` while propagation is disabled.

`SealantDaemonError` takes an error code this client does not name, as its number, and encodes it. `SealantClient.connect` takes a `signal` and no longer waits after its last try.
