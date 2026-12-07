---
"@sealant/runtime-protocol": patch
---

Fix musl DNS resolution failures for A-only hosts (such as `sentry.mend.run`) behind DNS forwarders that return `NXDOMAIN` instead of `NOERROR` NODATA for `AAAA` queries (Docker Desktop, OrbStack, rootless DinD):

- `sealant-egress-proxy` now checks the sibling address record (`A` / `AAAA`) before forwarding `NXDOMAIN`, replying `NOERROR` (empty) when the host exists for the other address family so musl binaries inside `host-vm` and proxy-backed workspaces resolve normally.
- `sealant-observability` now uses a `ureq` resolver that falls back to a direct UDP `A` lookup against `/etc/resolv.conf` when `DefaultResolver` fails, fixing OTLP trace export and Sentry error reporting in statically linked musl `sealantd` builds even in non-proxied Docker containers.
