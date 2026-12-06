---
"@sealant/runtime-client": patch
---

`SealantClient.connect` and the Effect `layer` reject options out of range (such as
`maxQueuedEvents: 0`) before they open a socket, and don't retry them. Before, each try connected
to sealantd, failed to build the client and left the socket open, up to 100 times. The Effect
`layer` now retries only while sealantd's socket can't be reached.

In `@sealant/runtime-client/effect`:

- The test layer (`layerTest`, `layerTestWith`, `SealantRuntimeTest`) moved to its own entry point,
  `@sealant/runtime-client/effect/test`, so production bundles no longer carry it.
- `make` is renamed `connect`.
- `request` takes no command that opens a channel (`attachSession`, `openForward`, `openSftp`, an
  attached `exec`), so every channel closes with its scope. Its type rules them out, and one cast
  past the type fails with `SealantClientError` before it is sent.
- With tracing turned off (`References.TracerEnabled`), `effectTraceContext` returns no trace
  instead of `00-noop-noop-00`.
