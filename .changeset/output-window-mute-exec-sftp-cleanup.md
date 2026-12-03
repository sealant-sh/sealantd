---
"@sealant/runtime-protocol": minor
"@sealant/runtime-client": minor
---

A slow reader no longer gets its channel killed, a connection can stop receiving events, and
attached execs, SFTP and spool claims clean up after themselves.

- **Output paced by the reader.** A channel opened with an output window lets sealantd send only
  that many bytes ahead of its reader, and the channel grants them back as it is read. Set
  `outputWindowBytes` on the client (every output channel opens with it) or on `execAttached`,
  `attachSession`, `openForward` or `openSftp` for one channel. A slow reader then holds back only
  its own channel. It never overflows, and the connection's other channels, events and requests
  keep flowing. Before, sealantd sent at full speed, and a reader more than 64 MiB behind (a slow
  SSH download, a big `cat`) had its channel fail with `ChannelOverflowError`. On a session,
  only that subscription waits; the session and its journal never do. Without a window, or on a
  daemon without the capability, nothing changes. Capability: `channel.output-window.v1`
  (`CHANNEL_OUTPUT_WINDOW_CAPABILITY`); `outputWindowBytes` on the wire.
- **Mute a connection's events.** `client.muteEvents()`, or `muteEvents: true` when creating the
  client, stops sealantd sending events to that connection for as long as it lives. The client
  drops anything still in flight. Use it on a connection that only carries requests and channels,
  such as an SSH gateway, so it stops receiving and decoding every event. A connection that claimed
  or replayed the spool reads its events and is refused. Capability: `events.mute.v1`
  (`EVENTS_MUTE_CAPABILITY`); `events.mute` on the wire.
- **Full event queues cost less.** When the event queue is already full, the client drops an event
  without encoding it first.
- **Attached execs let go of their channels.** When an attached exec with `stdin` exits on its
  own, sealantd now forgets its channel at once. Before, it kept the stdin feeder, the channel and
  its closer until the connection closed.
- **SFTP keeps its last reply.** sealantd now sends everything the `sftp-server` wrote before
  exiting before it ends the channel. Before, the last reply of a transfer could be cut off.
- **The spool can be claimed again after a read error.** If the spool could not be read when a
  claim began, the next claim was refused for the rest of the daemon's life. It now succeeds once
  the spool can be read again.
- **An exec's `End` is not lost.** If the client's queue was still full when an attached exec's
  output stopped draining, sealantd dropped the channel's `End`, and a client that read again
  waited forever. It now sends the `End` once there is room, for up to 30 seconds, and the process
  is still cleaned up on time.
- **A busy exec no longer holds up its connection.** An exec writing output as fast as it can
  could delay its own connection's other answers by hundreds of milliseconds. Its capture now lets
  the connection's other work run after each chunk.
