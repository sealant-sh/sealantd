---
"@sealant/runtime-protocol": patch
"@sealant/runtime-client": patch
---

A consumer that stores events can keep sealantd from deleting them until they are stored, a booted
workspace spools by default, and session output names its journal record.

- **Live acknowledgement.** `claimSpooledEvents({ liveAck: true })` makes the connection a live
  sink: each live event sealantd sends it stays spooled until `ackLiveEvents(sequence)` says every
  live event up to that sequence is stored. Events it never acknowledged before its connection
  closed go to the next claim, so a consumer that restarts mid-stream loses nothing. Where the
  connection lost events since its last ack (an `EventsLaggedError`), the ack says so and sealantd
  keeps them all for the next claim. The spool's size limit still bounds the disk. Capability:
  `events.live-ack.v1` (`LIVE_ACK_CAPABILITY`).
- **Spool by default.** `sealantd boot` now spools events to `SEALANT_SPOOL_DIR`, else beside the
  session journals (`/var/lib/sealantd/spool` for root); `SEALANT_SPOOL_DIR=off` turns it off.
  `events.spool-replay.v1`, `events.spool-ack.v1` and `events.live-ack.v1` are named only while
  the daemon spools.
- **A claim at boot sees the backlog.** sealantd reads what an earlier run spooled before it
  accepts connections, so a claim made the moment it starts gets it, and a later one is not left
  waiting on it.
- **Journal sequence on session output.** A session's output `ioChunk` carries `journalSequence`,
  the sequence `readSessionOutput` and attach frames give the same bytes.
- **File changes.** After a watcher overflow, sealantd reports only changes no event reported, so
  an edit is no longer reported again under the execution running at the rescan. A standby
  workspace's file watching starts once its working directory is bound.
