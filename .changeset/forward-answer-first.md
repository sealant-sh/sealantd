---
"@sealant/runtime-protocol": patch
"@sealant/runtime-client": patch
---

sealantd sends `ForwardOpened` before any of the forward's data. A forward to a server that sends
as soon as it accepts (a stream, a log tail) could put the server's first bytes on the connection
ahead of the answer, and a dedicated forward's client refuses more than its mark of those (256 KiB
in sealant's `/forward/v2`). On a busy workspace the open then failed with the connection torn
down, and a retry usually worked. Now sealantd reads nothing from the target until the answer is
queued, so the server's bytes wait in its own socket meanwhile. A forward whose answer never goes
out, because its client left, closes its socket without sending anything. The wire format is
unchanged.
