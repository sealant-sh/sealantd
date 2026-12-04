---
"@sealant/runtime-protocol": patch
"@sealant/runtime-client": patch
---

An attached exec opened with an output window no longer loses the end of its output when the
reader pauses after the process exits. sealantd used to give the reader 5 s after the exit, then
dropped what was left (up to a pipe's worth per stream) and ended the channel with "the client took
none of the output after the process exited" and exit code 1, though the command succeeded. A
`cat big.log | less` over SSH paused near the end, or a large output over a slow link, hit it. Now
sealantd waits for the reader for as long as the channel and its connection live.

`execAttached()` channels closed by the caller before their `End` (`destroy()`, an overflow, or
stopping iteration) now lift their output window, so sealantd sends the rest at once and the client
drops it, rather than sealantd waiting on a reader that is gone. A `killProcess` of an exec that has
already exited now succeeds and stops sealantd waiting for its reader; other signals to it are
answered with `process-not-found`.

A session opened with `paceOutput` now belongs to the connection that opened it: sealantd closes it
when that connection ends, so an SSH gateway that crashes or loses its connection leaves no shell
running. Sessions opened without it outlive every connection, as before.

Smaller fixes:

- A replay attachment to a finished session now ends with an `End` carrying an error when sealantd
  drops that session's journal (it was closed, or evicted past the 128 kept), instead of leaving the
  client waiting.
- An SFTP channel or a session attachment that ends by itself is now forgotten by sealantd at once,
  without a `closeSftp` or `detachSession`.
- A call with `secretEnv` asks the daemon's capabilities once per client, not on every call.
- sealantd's frame reader treats a connection that ends after one to three bytes of a frame's length
  as cut off, not as a clean close.
