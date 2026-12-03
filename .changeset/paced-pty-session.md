---
"@sealant/runtime-protocol": patch
"@sealant/runtime-client": patch
---

`openSession()` takes `paceOutput`, on a daemon that names `session.pace-output.v1`
(`SESSION_PACE_OUTPUT_CAPABILITY`). It is for a PTY session that one reader owns, such as an SSH
terminal. sealantd stops reading the terminal while the slowest attachment is a bounded amount
behind (a quarter of a journal segment, at most 4 MiB), so the command waits in its writes, as it
does under sshd. Before, a reader that paused or read slower than the command wrote fell behind the
journal, and its attachment ended with "output attachment fell behind the retained journal". Output
written before the first attach waits for it. The hold lifts once every attachment has gone, or the
session is closed, or its leader exits. A session opened without it never waits for its readers, as
before. A pipe session is refused it, and an older daemon ignores it.
