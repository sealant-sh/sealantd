---
"@sealant/runtime-client": patch
---

`exec()` and `execAttached()` take `env` (environment variables, recorded as given) and `user` (run as this login name or decimal uid, on a daemon that names `exec.user`). An attached exec that needs either no longer has to fall back to a raw `exec` request and `openChannel()`, which opens the channel with no output window: `execAttached()` with `outputWindowBytes` paces its output to the reader.
