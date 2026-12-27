# Architecture Decision Records

| ADR | Subject |
|-----|---------|
| [0001](0001-workspace-placement-and-shape.md) | Workspace placement and shape |
| [0002](0002-wire-schema-and-framing.md) | Wire schema and framing |
| [0003](0003-identifiers-correlation-and-sequencing.md) | Identifiers, correlation, and sequencing |
| [0004](0004-unix-socket-vs-stdio.md) | Unix socket vs stdio responsibilities |
| [0005](0005-pty-and-process-group-semantics.md) | PTY and process-group semantics |
| [0006](0006-pidfd-subreaper-and-pid1.md) | pidfd, subreaper, and PID 1 strategy |
| [0007](0007-durable-spool-format-and-ack-model.md) | Durable spool format and acknowledgement model |
| [0008](0008-filesystem-snapshot-watcher-hybrid.md) | Filesystem snapshot/watcher hybrid |
| [0009](0009-network-collector-backends-and-privilege-separation.md) | Network collector backends and privilege separation |
| [0010](0010-typescript-type-generation-and-compatibility.md) | TypeScript type generation and compatibility |
| [0011](0011-packaging-static-musl-amd64.md) | Packaging: static musl, amd64-first |
| [0012](0012-protobuf-wire-format.md) | Protobuf wire format (supersedes 0002 encoding) |
| [0013](0013-websocket-control-transport.md) | Secure WebSocket control transport (opt-in, mTLS; Kubernetes) |
| [0014](0014-bindable-mounts.md) | Bindable mounts: bind a mounted root's subdirectory on demand |
| [0015](0015-session-capture-and-sync.md) | Session capture store: executors are caches of the store (proposed; amended 2026-09-12, mechanism = capture store) |
| [0016](0016-repository-roots.md) | Repository roots: one capture engine per repository a session holds, and a main root that need not be a repository (accepted 2026-12-27; Mend ADRs 0011 and 0032) |

ADR template: Status, Context, Decision, Consequences, Alternatives considered.
