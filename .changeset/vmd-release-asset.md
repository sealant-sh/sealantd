---
"@sealant/runtime-protocol": patch
---

The macOS `sealant-vmd` bundle now reports its release version on `/v1/health` and `--version` instead of `0.0.0`. Each `-next` build also attaches `sealant-vmd-darwin-arm64.tar.gz` and its `.sha256` to a GitHub prerelease tagged `v<version>`, where `mend server setup` downloads it.
