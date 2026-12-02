---
"@sealant/runtime-protocol": patch
"@sealant/runtime-client": patch
---

One stalled channel or slow call no longer freezes a whole connection to sealantd, a dead
connection fails instead of hanging, and the client no longer keeps frames for channels it closed.

- **Slow work runs beside the connection.** sealantd used to answer writes to stdin, captures,
  dotfiles and a graceful shutdown in the loop that reads the connection, so a process or terminal
  that stopped taking input froze every other channel and request on it. They now run beside it.
  Writes to one process or session keep the order they were sent in. A connection holds up to 256
  of these at once; past that a request is answered `queue-full` at once.
- **A channel whose far end stops reading is closed on its own.** A forward, SFTP channel or
  attached exec whose far end takes none of its input for 10 seconds is closed, with an `End` whose
  `error` says why, and the rest of the connection carries on. A far end that is only slow still
  slows the connection, as before.
- **Errors keep their request id.** A request whose command fails to parse is answered with its own
  id, so the caller gets the error instead of waiting for its timeout.
- **Last events are sent.** Events published just before a connection closes (a process's exit)
  are still sent on it, for up to a quarter of a second.
- **Dead connections end.** The secure WebSocket front end pings each connection every 20 seconds
  and drops one that has sent nothing for 60. The client checks a connection that has been silent
  for `livenessIntervalMs` (default 30 seconds) with a health request, and closes it when nothing
  arrives within as long again: what waited on it fails with `ConnectionLostError`.
- **Closed channels are let go.** Frames that arrive for a channel the client already closed, or for
  one sealantd opened after its request timed out, are dropped instead of held for the life of the
  client, and sealantd is told to stop sending on it. `Channel.destroy()` on a session, forward or
  SFTP channel now detaches or closes it on sealantd too. Frames waiting for a channel to be opened
  are bounded in how many channels, how many bytes in all, and how long.
- **Unread events are bounded by bytes.** `events()` holds at most `maxQueuedEventBytes` unread
  (default 16 MiB) as well as `maxQueuedEvents`.
- **An attached exec's stdin.** With `stdin: true`, `execAttached` feeds what is written on its
  channel to the process's stdin, and `end()` closes it, on a daemon that names
  `exec.attach-stdin.v1` (`EXEC_ATTACH_STDIN_CAPABILITY`). Otherwise the channel takes no input and
  `write()` throws, where it used to drop the bytes.
- **An attached exec's exit is not held up by its reader.** A client that stops reading an attached
  exec's output no longer keeps its exit from being reported once the process has exited.
