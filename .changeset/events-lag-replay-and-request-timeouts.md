---
"@sealant/runtime-protocol": minor
"@sealant/runtime-client": minor
---

Telemetry events are no longer lost without a word, and a request no longer waits forever.

- **Spooled events after a restart.** With `--spool-dir`, what an earlier run spooled and no client
  received used to be replayed at boot, before any client could connect, and then deleted. sealantd
  now keeps it until a client asks: `client.replaySpooledEvents()` (`events.replaySpooled`) sends it
  to that connection through `events()` and resolves with how many were sent. It goes to one
  connection, once; a connection that closes partway hands it back for the next ask. The events
  carry the earlier run's `runtimeId`. Capability: `events.spool-replay.v1`.
- **A connection that falls behind is told.** It used to miss events with nothing on the wire to
  say so. It now gets a `ServerMessage.eventsLagged` notice (`missed`, `afterSequence`), followed by
  the critical events among the missed ones (`process.exited`, state changes) from the last 1,024
  sealantd keeps, and `resentAllCritical` says whether that was all of them. Older clients ignore
  the notice. Capability: `events.lagged.v1`.
- **The client's event queue is bounded.** `events()` holds at most `maxQueuedEvents` unread events
  (default 8,192) and drops the newest past that. Where events were dropped, or sealantd could not
  re-send every missed critical event, the iterator throws `EventsLaggedError` once everything
  before the gap is read; call `events()` again to read on. `onEventsLagged` sees every notice.
- **Requests time out.** Every request rejects with `RequestTimeoutError` after
  `requestTimeoutMs` (default 10 minutes; `Infinity` to wait as long as the connection lives).
  `request(command, { timeoutMs, signal })` sets the timeout for one request and takes an
  `AbortSignal`.
- **Breaking: window credits are gone from `Channel`.** `windowUpdate()` and `awaitWindow()` are
  removed, with `ChannelTransport.sendWindowUpdate`: sealantd never sent credits and ignored the
  ones it got, so `awaitWindow()` could only wait forever. Flow control is unchanged: `write()`
  returns `false` when the connection is full and `drained()` says when to go on.
