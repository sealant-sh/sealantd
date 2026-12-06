---
"@sealant/runtime-client": patch
---

In `@sealant/runtime-client/effect`, releasing a scope now finishes what it releases:

- Closing the scope of a connection that `layer`, `layerConfig` or `connect` opened waits for the
  socket to close. A peer that keeps its side open has the socket destroyed after one second, so
  the scope still closes. The new `SealantClient.closeAndWait()` does the same outside Effect.
- An attached exec's stderr channel is closed even when closing its stdout channel throws. The
  scope still fails with that error.
- When a request opens a channel after its fiber was interrupted, and closing that channel throws,
  the error is logged as a warning through the fiber's Effect logger instead of being dropped.
