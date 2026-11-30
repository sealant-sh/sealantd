---
"@sealant/runtime-protocol": patch
"@sealant/runtime-client": patch
---

Three sealantd fixes.

- **An exec ends when its process does.** A command that started something in the background
  (`sleep 10 &`, a dev server) left that process holding its stdout and stderr, and sealantd waited
  for them to close: no `processExited`, no end on an attached channel, and the process slot stayed
  taken until the background process died. Once the command exits, sealantd now reads its output
  only while bytes keep coming, then stops after 500 ms of quiet (at most 5 s in all). The
  background process keeps running; what it writes after that point is not recorded.
- **File changes name an execution only while it runs alone.** sealantd used to stamp a file change
  with the execution that started last, even one whose exec was refused, so a second exec or shell
  took the credit for a run's edits. A change now names an execution only when exactly one exec,
  session or started execution is running. An exec or session counts from just before its process
  starts until 250 ms after it ends, for writes the watcher sees late. While two or more run, it names none and its `confidence` is
  `unknown`.
- **A control connection no longer loses its framing.** Reading a frame could be interrupted
  partway by other work on the connection, and the rest of the frame was then read as a new length.
  Frames now survive the interruption whole.
