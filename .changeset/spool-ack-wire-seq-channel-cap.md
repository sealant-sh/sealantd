---
"@sealant/runtime-protocol": patch
"@sealant/runtime-client": patch
---

Spooled events are kept until a client has them, channel frames keep their sequence, and a channel
nobody reads no longer grows without bound.

- **Events no client took stay spooled.** sealantd used to count every event delivered once it was
  broadcast, so events from while the control plane was away were deleted from the spool at the
  next flush. Now an event counts only when it was broadcast while a connection that has asked for
  the spool (`replaySpooledEvents()` or `claimSpooledEvents()`) was open; connections that only
  watch events do not count. The rest go to the next ask (in this run too, not only after a
  restart), and the spool's size limit still bounds the disk.
- **Claim and acknowledge.** `claimSpooledEvents()` sends the same events as
  `replaySpooledEvents()` but sealantd keeps them spooled until this connection calls
  `ackSpooledEvents()`; a connection that closes first hands them back for the next client.
  Capability: `events.spool-ack.v1` (`SPOOL_ACK_CAPABILITY`).
- **Wire sequences.** `channel.frames()` yields `{ seq, data }` with the sequence sealantd stamped on
  each frame (a session attach's journal sequence), alongside the plain byte iterator.
  `attachSession` results carry `startSequence`, `firstAvailableSequence` and `nextSequence`, so a
  `fromSequence` the journal had rotated past shows as a gap.
- **Bounded channels.** A channel holds at most `maxChannelInboundBytes` unread (default 64 MiB).
  Past that it fails with `ChannelOverflowError`, which its reader's next `next()` throws, and the
  client detaches or closes it on sealantd. Frames that arrive before a channel is opened are held
  to the same bound.
