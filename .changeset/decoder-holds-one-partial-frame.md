---
"@sealant/runtime-protocol": patch
---

`FrameDecoder` holds at most one partial frame between reads, in a buffer of its own. Before, the
bytes it kept for the next read were a view of the read they arrived in, or of that read joined
with the earlier leftover, so it kept the whole buffer alive: about two frames (131 KB with 64 KiB
frames) where the leftover was 100 bytes. A read it uses up whole now leaves nothing behind. It
also finishes a held frame with only the bytes it still needs and decodes the rest of the read in
place, instead of copying the leftover and the whole read into one buffer. Decoded messages and
the wire format are unchanged.
