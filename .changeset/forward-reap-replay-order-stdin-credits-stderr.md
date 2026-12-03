---
"@sealant/runtime-protocol": minor
"@sealant/runtime-client": minor
---

Forwards whose target closes first no longer leak, a spooled backlog drains to a slow consumer in
order, an attached exec that pauses its input is no longer killed, and an attached exec can keep
stderr apart from stdout.

- **Finished forwards are let go.** When a forward's target closes its side first, sealantd now
  ends the forward by itself: it sends the `End`, writes what the client had already sent, and
  closes the socket. Before, it kept the socket until the client called `closeForward` or the
  connection closed, so a long-lived connection forwarding many short requests ran sealantd out of
  file descriptors. The client also closes a forward sealantd ended, so an older sealantd frees it
  too.
- **Live events come after a claim's backlog.** Events broadcast while `claimSpooledEvents` or
  `replaySpooledEvents` is still sending the backlog now arrive after it, in sequence order.
  Before, they could overtake older replayed events, and a consumer saw a gap that was not there.
  A critical event published while sealantd's event queue is full now waits behind the events
  queued before it. Before, it was sent ahead of them, so a live ack could cover events that had
  not been sent yet.
- **A large backlog reaches a slow reader.** While a claim or replay waits for its answer, the
  client pauses the connection once half of `maxQueuedEvents` (or `maxQueuedEventBytes`) is
  unread, and resumes once the reader catches up. A backlog larger than the queue now arrives
  whole instead of overflowing into an `EventsLaggedError`. The client still reads on while any
  other request waits for its answer, so an ack awaited mid-backlog is answered. If nobody takes
  an event for 30 seconds, it reads on as before.
- **Paused stdin no longer kills the process.** sealantd paces an attached exec's stdin with
  credits: it grants 1 MiB, and grants more as the process reads. On such a channel `write()`
  returns `false` past the credits and `drained()` resolves once more are granted. A process that
  leaves its input unread for as long as it likes (`sleep 60; cat`, a restore building an index)
  now keeps running, and the connection's other channels and requests keep flowing. Before, it
  was killed after 10 seconds. The channel switches to credits by itself. A client that ignores
  credits still meets the 10-second stall. Capability: `exec.attach-stdin-window.v1`
  (`EXEC_ATTACH_STDIN_WINDOW_CAPABILITY`).
- **Separate stderr.** `execAttached({ separateStderr: true })` streams stderr on a read-only
  `stderrChannel` of its own. That channel ends before `channel`, whose `End` carries the exit.
  Without the option, stdout and stderr share one channel as before. Capability:
  `exec.attach-stderr.v1` (`EXEC_ATTACH_STDERR_CAPABILITY`); `ProcessAttached.stderrChannelId` on
  the wire.
