---
"@sealant/runtime-protocol": patch
"@sealant/runtime-client": patch
---

A session whose command is just ending no longer goes missing for a moment. sealantd used to take
the session off its running list a moment before it kept it as finished. An `attachSession`,
`readSessionOutput`, `resizePty` or `closeSession` made in that gap failed with
`SESSION_NOT_FOUND`, and a `listSessions` left the session out, though the session was there a
moment later with its exit code and output. Now sealantd always finds the session, as running or as
finished.
