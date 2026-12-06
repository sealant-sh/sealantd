---
"@sealant/runtime-client": patch
---

In `@sealant/runtime-client/effect`, `connect` and `layer` with `retries: 0` (or below 0, or `NaN`)
now open no socket and fail with `SealantClientError`, as `SealantClient.connect` does. Before,
they always made one try, so `retries: 0` still connected.
