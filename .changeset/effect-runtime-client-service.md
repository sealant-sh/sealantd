---
"@sealant/runtime-client": patch
---

`@sealant/runtime-client/effect` now has a `SealantRuntimeClient` service for Effect v4 callers. `layer({ socketPath, ... })` connects to sealantd and closes the connection when the layer is released, and `layerFromClient(client)` wraps a client you already own. Each method is traced under its own span and fails with a typed error: `SealantDaemonError` (keeps sealantd's `code`, `message` and `detailJson`), `SealantTimeoutError` or `SealantClientError`. Interrupting a fiber aborts its request. A channel from `attachSession`, `execAttached`, `openSftp` or `openForward` is closed when its scope closes. `events` is a `Stream` that fails with `SealantEventsLaggedError` where events were lost. `effect` is still an optional peer dependency.

`effectTraceContext` sends no trace context while the calling fiber has `Tracer.DisablePropagation` set.

`openSession()` takes `user`, which runs the session's leader as that login name or decimal uid on a daemon that names `exec.user`.

Every `SealantClient` method that sends a request takes `RequestOptions` (`signal`, `timeoutMs`, `trace`) as an optional last argument. Aborting an attached exec before sealantd answers now lifts its output windows, so sealantd stops holding the process for a reader that will never come.
