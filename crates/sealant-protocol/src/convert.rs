//! Conversions between the hand-written domain types and the generated Protobuf [`crate::wire`]
//! types, plus the byte-level encode/decode entry points used by the transport and spool (ADR-0012).

use prost::Message as _;

use crate::ids::{
    ChannelId, EventId, ExecutionId, MonotonicNanos, ProcessId, RequestId, RuntimeId, Sequence,
    SessionId, StreamOffset, WallClockMicros,
};
use crate::wire;
use crate::{
    ArtifactRef, AttachMode, AttachSessionArgs, Base64Bytes, Capabilities, CaptureClass,
    CaptureClassSnaps, CaptureFlushKind, CaptureKind, CaptureMethod, CaptureMode, CaptureOverdue,
    CapturePolicy, CaptureReplanned, CaptureRepositoryOutcome, CaptureRepositoryReplanned,
    CaptureRepositoryStaged, CaptureRootStatus, CaptureStaged, CaptureStatusReport, ClientMessage,
    ClockSynced, Command, CommandResult, Confidence, ControlError, ControlErrorCode,
    ControlRequest, ControlResponse, DotfilesApplied, DotfilesApplyArgs, DotfilesRepository,
    Encoding, EnvVar, EventEnvelope, EventPayload, EventsLagged, ExecAccepted, ExecArgs,
    ExecutionStartArgs, ExitReason, Feature, FeatureMatrix, FeatureState, ForwardOpened,
    ForwardProtocol, HealthReport, IoChunk, LeaseEpochReport, Limits, NetworkMode, OpenForwardArgs,
    OpenSessionArgs, OpenSftpArgs, ProcessAttached, ProcessExited, ProcessList, ProcessStarted,
    ProcessState, ProcessSummary, ResponseOutcome, RuntimeHeartbeat, RuntimeMetrics, RuntimeState,
    RuntimeStateChanged, SecretEnvVar, ServerMessage, SessionList, SessionOpened, SessionSummary,
    SftpOpened, ShutdownAccepted, Signal, SpooledEventsReplayed, StreamAttached, StreamEnd,
    StreamFrame, StreamKind, StreamPayload, TelemetryDropped, TraceContext, TransformMeta,
};
use crate::{
    FileChange, FileChangeKind, FileDiffAvailable, FileEntry, FileSnapshotCompleted, FileType,
    FileWatchOverflow,
};
use crate::{NetworkRequest, NetworkScheme, NetworkSourceObserved};

/// Errors decoding a wire message into a domain type.
#[derive(Debug, thiserror::Error)]
pub enum WireError {
    /// Protobuf decoding failed.
    #[error("protobuf decode error: {0}")]
    Decode(#[from] prost::DecodeError),
    /// A required message field was absent.
    #[error("missing required field: {0}")]
    MissingField(&'static str),
    /// A required `oneof` had no case set.
    #[error("missing oneof: {0}")]
    MissingOneof(&'static str),
    /// An enum field held an unspecified or unknown value.
    #[error("unknown enum value for {0}")]
    UnknownEnum(&'static str),
}

fn unknown(name: &'static str) -> WireError {
    WireError::UnknownEnum(name)
}

// ---------- enums (domain variant names match wire variant names) ----------

macro_rules! enum_pair {
    ($from_fn:ident, $domain:ty, $wire:path, [$($v:ident),+ $(,)?]) => {
        impl From<$domain> for $wire {
            fn from(value: $domain) -> Self {
                match value { $(<$domain>::$v => <$wire>::$v,)+ }
            }
        }
        fn $from_fn(raw: i32) -> Result<$domain, WireError> {
            match <$wire>::try_from(raw) {
                $(Ok(<$wire>::$v) => Ok(<$domain>::$v),)+
                _ => Err(unknown(stringify!($domain))),
            }
        }
    };
}

enum_pair!(
    rt_state,
    RuntimeState,
    wire::RuntimeState,
    [
        Starting,
        Healthy,
        Degraded,
        Unhealthy,
        ShuttingDown,
        Stopped
    ]
);
enum_pair!(
    proc_state,
    ProcessState,
    wire::ProcessState,
    [
        Created,
        Starting,
        Running,
        Terminating,
        Exited,
        Signaled,
        Failed
    ]
);
enum_pair!(
    exit_reason,
    ExitReason,
    wire::ExitReason,
    [Exited, Signaled, Timeout, Cancelled, StartFailed, Lost]
);
enum_pair!(
    stream_kind,
    StreamKind,
    wire::StreamKind,
    [Stdin, Stdout, Stderr, PtyInput, PtyOutput]
);
enum_pair!(
    capture_method,
    CaptureMethod,
    wire::CaptureMethod,
    [Pipe, Pty, Proxy, Inotify, Snapshot, Ebpf, Netlink, Internal]
);
enum_pair!(
    confidence,
    Confidence,
    wire::Confidence,
    [Observed, Inferred, Unknown]
);
enum_pair!(
    priority,
    crate::EventPriority,
    wire::EventPriority,
    [Critical, Normal, Low]
);
enum_pair!(
    capture_kind,
    CaptureKind,
    wire::CaptureKind,
    [Auto, Turn, Checkpoint, Suspend, Final]
);
impl From<CaptureFlushKind> for wire::CaptureFlushKind {
    fn from(value: CaptureFlushKind) -> Self {
        match value {
            CaptureFlushKind::Suspend => Self::Suspend,
            CaptureFlushKind::Final => Self::Final,
        }
    }
}

/// `UNSPECIFIED` is a suspend flush: a client that predates the kind sends an empty
/// `CaptureFlushArgs` (the command carried `Empty` before) and gets what it always got.
fn capture_flush_kind(raw: i32) -> Result<CaptureFlushKind, WireError> {
    match wire::CaptureFlushKind::try_from(raw) {
        Ok(wire::CaptureFlushKind::Unspecified | wire::CaptureFlushKind::Suspend) => {
            Ok(CaptureFlushKind::Suspend)
        }
        Ok(wire::CaptureFlushKind::Final) => Ok(CaptureFlushKind::Final),
        Err(_) => Err(unknown("CaptureFlushKind")),
    }
}

enum_pair!(
    capture_class,
    CaptureClass,
    wire::CaptureClass,
    [Small, Bulk]
);
enum_pair!(
    capture_repository_outcome,
    CaptureRepositoryOutcome,
    wire::CaptureRepositoryOutcome,
    [Unchanged, Materialised, Adopted, Resumed, Stopped, Failed]
);
enum_pair!(
    feature,
    Feature,
    wire::Feature,
    [
        FilesystemDiffing,
        LiveFilesystemWatching,
        NetworkCollection,
        PayloadCapture,
        VerboseIoCapture,
        ResourceSampling
    ]
);
enum_pair!(
    signal,
    Signal,
    wire::Signal,
    [Hup, Int, Quit, Term, Kill, Usr1, Usr2, Stop, Cont]
);
enum_pair!(
    attach_mode,
    AttachMode,
    wire::AttachMode,
    [Interactive, Observe]
);
enum_pair!(
    session_state,
    crate::SessionState,
    wire::SessionState,
    [Running, Exited]
);
enum_pair!(
    session_mode,
    crate::SessionMode,
    wire::SessionMode,
    [Pty, Pipe]
);
enum_pair!(
    capture_mode,
    CaptureMode,
    wire::CaptureMode,
    [Full, MetadataOnly, Disabled]
);
enum_pair!(
    network_mode,
    NetworkMode,
    wire::NetworkMode,
    [Off, Metadata, Proxy, Privileged, Payload]
);
enum_pair!(
    error_code,
    ControlErrorCode,
    wire::ControlErrorCode,
    [
        InvalidJson,
        UnsupportedVersion,
        FrameTooLarge,
        UnknownCommand,
        InvalidArgument,
        MissingCommand,
        ExecutionNotFound,
        SessionNotFound,
        ProcessNotFound,
        ProcessStartFailed,
        PtyAllocationFailed,
        PermissionDenied,
        PolicyDenied,
        FeatureUnavailable,
        CapabilityUnavailable,
        QueueFull,
        RuntimeShuttingDown,
        InternalError
    ]
);

/// `SESSION_MODE_UNSPECIFIED` (0) reads as PTY: pre-pipe clients never set the field, and their
/// sessions were always pseudoterminals.
fn session_mode_or_default(value: i32) -> Result<crate::SessionMode, WireError> {
    if value == wire::SessionMode::Unspecified as i32 {
        return Ok(crate::SessionMode::Pty);
    }
    session_mode(value)
}

fn enum_i32<D, W>(value: D) -> i32
where
    W: From<D> + Into<i32>,
{
    let w: W = W::from(value);
    w.into()
}

// ---------- id helpers ----------

fn opt_id<T: AsRef<str>>(id: Option<T>) -> Option<String> {
    id.map(|i| i.as_ref().to_owned())
}

// ---------- value messages ----------

impl From<EnvVar> for wire::EnvVar {
    fn from(v: EnvVar) -> Self {
        Self {
            key: v.key,
            value: v.value,
        }
    }
}
impl From<wire::EnvVar> for EnvVar {
    fn from(v: wire::EnvVar) -> Self {
        Self {
            key: v.key,
            value: v.value,
        }
    }
}

impl From<SecretEnvVar> for wire::SecretEnvVar {
    fn from(v: SecretEnvVar) -> Self {
        Self {
            key: v.key,
            value: v.value,
        }
    }
}
impl From<wire::SecretEnvVar> for SecretEnvVar {
    fn from(v: wire::SecretEnvVar) -> Self {
        Self {
            key: v.key,
            value: v.value,
        }
    }
}
impl std::fmt::Debug for wire::SecretEnvVar {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretEnvVar").finish_non_exhaustive()
    }
}

impl From<CapturePolicy> for wire::CapturePolicy {
    fn from(p: CapturePolicy) -> Self {
        Self {
            stdout: enum_i32::<_, wire::CaptureMode>(p.stdout),
            stderr: enum_i32::<_, wire::CaptureMode>(p.stderr),
            stdin: enum_i32::<_, wire::CaptureMode>(p.stdin),
        }
    }
}
impl TryFrom<wire::CapturePolicy> for CapturePolicy {
    type Error = WireError;
    fn try_from(p: wire::CapturePolicy) -> Result<Self, WireError> {
        Ok(Self {
            stdout: capture_mode(p.stdout)?,
            stderr: capture_mode(p.stderr)?,
            stdin: capture_mode(p.stdin)?,
        })
    }
}

impl From<ArtifactRef> for wire::ArtifactRef {
    fn from(a: ArtifactRef) -> Self {
        Self {
            algo: a.algo,
            hash: a.hash,
            bytes: a.bytes,
        }
    }
}
impl From<wire::ArtifactRef> for ArtifactRef {
    fn from(a: wire::ArtifactRef) -> Self {
        Self {
            algo: a.algo,
            hash: a.hash,
            bytes: a.bytes,
        }
    }
}

impl From<TransformMeta> for wire::TransformMeta {
    fn from(t: TransformMeta) -> Self {
        Self {
            redacted: t.redacted,
            truncated: t.truncated,
            coalesced: t.coalesced,
            original_byte_count: t.original_byte_count,
        }
    }
}
impl From<wire::TransformMeta> for TransformMeta {
    fn from(t: wire::TransformMeta) -> Self {
        Self {
            redacted: t.redacted,
            truncated: t.truncated,
            coalesced: t.coalesced,
            original_byte_count: t.original_byte_count,
        }
    }
}

impl From<Limits> for wire::Limits {
    fn from(l: Limits) -> Self {
        Self {
            max_frame_bytes: l.max_frame_bytes,
            max_processes: l.max_processes,
            max_sessions: l.max_sessions,
            event_queue_capacity: l.event_queue_capacity,
            spool_limit_bytes: l.spool_limit_bytes,
            max_inline_payload_bytes: l.max_inline_payload_bytes,
            io_chunk_bytes: l.io_chunk_bytes,
        }
    }
}
impl From<wire::Limits> for Limits {
    fn from(l: wire::Limits) -> Self {
        Self {
            max_frame_bytes: l.max_frame_bytes,
            max_processes: l.max_processes,
            max_sessions: l.max_sessions,
            event_queue_capacity: l.event_queue_capacity,
            spool_limit_bytes: l.spool_limit_bytes,
            max_inline_payload_bytes: l.max_inline_payload_bytes,
            io_chunk_bytes: l.io_chunk_bytes,
        }
    }
}

impl From<FeatureMatrix> for wire::FeatureMatrix {
    fn from(f: FeatureMatrix) -> Self {
        Self {
            io_capture: f.io_capture,
            pty: f.pty,
            filesystem: f.filesystem,
            network: enum_i32::<_, wire::NetworkMode>(f.network),
            privileged: f.privileged,
            pidfd: f.pidfd,
            subreaper: f.subreaper,
            pipe_sessions: f.pipe_sessions,
        }
    }
}
impl TryFrom<wire::FeatureMatrix> for FeatureMatrix {
    type Error = WireError;
    fn try_from(f: wire::FeatureMatrix) -> Result<Self, WireError> {
        Ok(Self {
            io_capture: f.io_capture,
            pty: f.pty,
            filesystem: f.filesystem,
            network: network_mode(f.network)?,
            privileged: f.privileged,
            pidfd: f.pidfd,
            subreaper: f.subreaper,
            pipe_sessions: f.pipe_sessions,
        })
    }
}

impl From<FeatureState> for wire::FeatureState {
    fn from(f: FeatureState) -> Self {
        Self {
            feature: enum_i32::<_, wire::Feature>(f.feature),
            enabled: f.enabled,
        }
    }
}
impl TryFrom<wire::FeatureState> for FeatureState {
    type Error = WireError;
    fn try_from(f: wire::FeatureState) -> Result<Self, WireError> {
        Ok(Self {
            feature: feature(f.feature)?,
            enabled: f.enabled,
        })
    }
}

// ---------- event payloads ----------

impl From<ProcessStarted> for wire::ProcessStarted {
    fn from(p: ProcessStarted) -> Self {
        Self {
            pid: p.pid,
            pgid: p.pgid,
            pidfd: p.pidfd,
            executable: p.executable,
            args: p.args,
            cwd: p.cwd,
            started_at: p.started_at.get(),
            arg_count: p.arg_count,
            arg_lengths: p.arg_lengths,
        }
    }
}
impl From<wire::ProcessStarted> for ProcessStarted {
    fn from(p: wire::ProcessStarted) -> Self {
        Self {
            pid: p.pid,
            pgid: p.pgid,
            pidfd: p.pidfd,
            executable: p.executable,
            args: p.args,
            cwd: p.cwd,
            started_at: WallClockMicros(p.started_at),
            arg_count: p.arg_count,
            arg_lengths: p.arg_lengths,
        }
    }
}

impl From<ProcessExited> for wire::ProcessExited {
    fn from(p: ProcessExited) -> Self {
        Self {
            exit_code: p.exit_code,
            signal: p.signal,
            reason: enum_i32::<_, wire::ExitReason>(p.reason),
            duration_micros: p.duration_micros,
        }
    }
}
impl TryFrom<wire::ProcessExited> for ProcessExited {
    type Error = WireError;
    fn try_from(p: wire::ProcessExited) -> Result<Self, WireError> {
        Ok(Self {
            exit_code: p.exit_code,
            signal: p.signal,
            reason: exit_reason(p.reason)?,
            duration_micros: p.duration_micros,
        })
    }
}

impl From<IoChunk> for wire::IoChunk {
    fn from(c: IoChunk) -> Self {
        Self {
            stream: enum_i32::<_, wire::StreamKind>(c.stream),
            byte_count: c.byte_count,
            stream_offset: c.stream_offset.get(),
            content: c.content.map(Base64Bytes::into_inner),
            artifact: c.artifact.map(Into::into),
            transform: c.transform.map(Into::into),
            journal_sequence: c.journal_sequence,
        }
    }
}
impl TryFrom<wire::IoChunk> for IoChunk {
    type Error = WireError;
    fn try_from(c: wire::IoChunk) -> Result<Self, WireError> {
        Ok(Self {
            stream: stream_kind(c.stream)?,
            encoding: Encoding::Base64,
            byte_count: c.byte_count,
            stream_offset: StreamOffset(c.stream_offset),
            content: c.content.map(Base64Bytes::new),
            artifact: c.artifact.map(Into::into),
            transform: c.transform.map(Into::into),
            journal_sequence: c.journal_sequence,
        })
    }
}

impl From<TelemetryDropped> for wire::TelemetryDropped {
    fn from(d: TelemetryDropped) -> Self {
        Self {
            reason: d.reason,
            count: d.count,
            priority: enum_i32::<_, wire::EventPriority>(d.priority),
        }
    }
}
impl TryFrom<wire::TelemetryDropped> for TelemetryDropped {
    type Error = WireError;
    fn try_from(d: wire::TelemetryDropped) -> Result<Self, WireError> {
        Ok(Self {
            reason: d.reason,
            count: d.count,
            priority: priority(d.priority)?,
        })
    }
}

enum_pair!(
    file_change_kind,
    FileChangeKind,
    wire::FileChangeKind,
    [Added, Modified, Deleted, Renamed, MetadataChanged]
);
enum_pair!(
    file_type,
    FileType,
    wire::FileType,
    [File, Dir, Symlink, Other]
);

impl From<FileEntry> for wire::FileEntry {
    fn from(e: FileEntry) -> Self {
        Self {
            path: e.path,
            file_type: enum_i32::<_, wire::FileType>(e.file_type),
            size: e.size,
            mtime_micros: e.mtime_micros,
            mode: e.mode,
            hash: e.hash,
            symlink_target: e.symlink_target,
        }
    }
}
impl TryFrom<wire::FileEntry> for FileEntry {
    type Error = WireError;
    fn try_from(e: wire::FileEntry) -> Result<Self, WireError> {
        Ok(Self {
            path: e.path,
            file_type: file_type(e.file_type)?,
            size: e.size,
            mtime_micros: e.mtime_micros,
            mode: e.mode,
            hash: e.hash,
            symlink_target: e.symlink_target,
        })
    }
}

impl From<FileChange> for wire::FileChange {
    fn from(c: FileChange) -> Self {
        Self {
            kind: enum_i32::<_, wire::FileChangeKind>(c.kind),
            path: c.path,
            rename_from: c.rename_from,
            entry: c.entry.map(Into::into),
            certain: c.certain,
        }
    }
}
impl TryFrom<wire::FileChange> for FileChange {
    type Error = WireError;
    fn try_from(c: wire::FileChange) -> Result<Self, WireError> {
        Ok(Self {
            kind: file_change_kind(c.kind)?,
            path: c.path,
            rename_from: c.rename_from,
            entry: c.entry.map(TryInto::try_into).transpose()?,
            certain: c.certain,
        })
    }
}

impl From<FileWatchOverflow> for wire::FileWatchOverflow {
    fn from(o: FileWatchOverflow) -> Self {
        Self { root: o.root }
    }
}
impl From<wire::FileWatchOverflow> for FileWatchOverflow {
    fn from(o: wire::FileWatchOverflow) -> Self {
        Self { root: o.root }
    }
}
impl From<FileSnapshotCompleted> for wire::FileSnapshotCompleted {
    fn from(s: FileSnapshotCompleted) -> Self {
        Self {
            root: s.root,
            file_count: s.file_count,
        }
    }
}
impl From<wire::FileSnapshotCompleted> for FileSnapshotCompleted {
    fn from(s: wire::FileSnapshotCompleted) -> Self {
        Self {
            root: s.root,
            file_count: s.file_count,
        }
    }
}
impl From<FileDiffAvailable> for wire::FileDiffAvailable {
    fn from(d: FileDiffAvailable) -> Self {
        Self {
            added: d.added,
            modified: d.modified,
            deleted: d.deleted,
            renamed: d.renamed,
        }
    }
}
impl From<wire::FileDiffAvailable> for FileDiffAvailable {
    fn from(d: wire::FileDiffAvailable) -> Self {
        Self {
            added: d.added,
            modified: d.modified,
            deleted: d.deleted,
            renamed: d.renamed,
        }
    }
}

enum_pair!(
    network_scheme,
    NetworkScheme,
    wire::NetworkScheme,
    [Http, HttpsConnect]
);

impl From<NetworkRequest> for wire::NetworkRequest {
    fn from(r: NetworkRequest) -> Self {
        Self {
            scheme: enum_i32::<_, wire::NetworkScheme>(r.scheme),
            method: r.method,
            host: r.host,
            port: u32::from(r.port),
            path: r.path,
            status: r.status,
            bytes_sent: r.bytes_sent,
            bytes_received: r.bytes_received,
            duration_micros: r.duration_micros,
        }
    }
}
impl TryFrom<wire::NetworkRequest> for NetworkRequest {
    type Error = WireError;
    fn try_from(r: wire::NetworkRequest) -> Result<Self, WireError> {
        Ok(Self {
            scheme: network_scheme(r.scheme)?,
            method: r.method,
            host: r.host,
            port: r.port as u16,
            path: r.path,
            status: r.status,
            bytes_sent: r.bytes_sent,
            bytes_received: r.bytes_received,
            duration_micros: r.duration_micros,
        })
    }
}

impl From<NetworkSourceObserved> for wire::NetworkSourceObserved {
    fn from(s: NetworkSourceObserved) -> Self {
        Self {
            host: s.host,
            resolved_ips: s.resolved_ips,
            port: u32::from(s.port),
            scheme: s.scheme.map(enum_i32::<_, wire::NetworkScheme>),
            method: s.method,
            path: s.path,
            status: s.status,
        }
    }
}
impl TryFrom<wire::NetworkSourceObserved> for NetworkSourceObserved {
    type Error = WireError;
    fn try_from(s: wire::NetworkSourceObserved) -> Result<Self, WireError> {
        Ok(Self {
            host: s.host,
            resolved_ips: s.resolved_ips,
            port: s.port as u16,
            scheme: s.scheme.map(network_scheme).transpose()?,
            method: s.method,
            path: s.path,
            status: s.status,
        })
    }
}

impl From<EventPayload> for wire::event_envelope::Payload {
    fn from(p: EventPayload) -> Self {
        use wire::event_envelope::Payload as W;
        match p {
            EventPayload::RuntimeStateChanged(s) => {
                W::RuntimeStateChanged(wire::RuntimeStateChanged {
                    state: enum_i32::<_, wire::RuntimeState>(s.state),
                    reason: s.reason,
                })
            }
            EventPayload::RuntimeHeartbeat(h) => W::RuntimeHeartbeat(wire::RuntimeHeartbeat {
                state: enum_i32::<_, wire::RuntimeState>(h.state),
            }),
            EventPayload::ProcessStarted(s) => W::ProcessStarted(s.into()),
            EventPayload::ProcessExited(e) => W::ProcessExited(e.into()),
            EventPayload::IoChunk(c) => W::IoChunk(c.into()),
            EventPayload::TelemetryDropped(d) => W::TelemetryDropped(d.into()),
            EventPayload::FileChange(c) => W::FileChange(c.into()),
            EventPayload::FileWatchOverflow(o) => W::FileWatchOverflow(o.into()),
            EventPayload::FileSnapshotCompleted(s) => W::FileSnapshotCompleted(s.into()),
            EventPayload::FileDiffAvailable(d) => W::FileDiffAvailable(d.into()),
            EventPayload::NetworkRequest(r) => W::NetworkRequest(r.into()),
            EventPayload::NetworkSourceObserved(s) => W::NetworkSourceObserved(s.into()),
        }
    }
}
impl TryFrom<wire::event_envelope::Payload> for EventPayload {
    type Error = WireError;
    fn try_from(p: wire::event_envelope::Payload) -> Result<Self, WireError> {
        use wire::event_envelope::Payload as W;
        Ok(match p {
            W::RuntimeStateChanged(s) => EventPayload::RuntimeStateChanged(RuntimeStateChanged {
                state: rt_state(s.state)?,
                reason: s.reason,
            }),
            W::RuntimeHeartbeat(h) => EventPayload::RuntimeHeartbeat(RuntimeHeartbeat {
                state: rt_state(h.state)?,
            }),
            W::ProcessStarted(s) => EventPayload::ProcessStarted(s.into()),
            W::ProcessExited(e) => EventPayload::ProcessExited(e.try_into()?),
            W::IoChunk(c) => EventPayload::IoChunk(c.try_into()?),
            W::TelemetryDropped(d) => EventPayload::TelemetryDropped(d.try_into()?),
            W::FileChange(c) => EventPayload::FileChange(c.try_into()?),
            W::FileWatchOverflow(o) => EventPayload::FileWatchOverflow(o.into()),
            W::FileSnapshotCompleted(s) => EventPayload::FileSnapshotCompleted(s.into()),
            W::FileDiffAvailable(d) => EventPayload::FileDiffAvailable(d.into()),
            W::NetworkRequest(r) => EventPayload::NetworkRequest(r.try_into()?),
            W::NetworkSourceObserved(s) => EventPayload::NetworkSourceObserved(s.try_into()?),
        })
    }
}

impl From<EventEnvelope> for wire::EventEnvelope {
    fn from(e: EventEnvelope) -> Self {
        Self {
            schema_version: e.schema_version,
            event_id: e.event_id.into_inner(),
            runtime_id: e.runtime_id.into_inner(),
            execution_id: opt_id(e.execution_id),
            session_id: opt_id(e.session_id),
            process_id: opt_id(e.process_id),
            request_id: opt_id(e.request_id),
            sequence: e.sequence.get(),
            observed_at: e.observed_at.get(),
            monotonic_timestamp: e.monotonic_timestamp.get(),
            capture_method: enum_i32::<_, wire::CaptureMethod>(e.capture_method),
            confidence: enum_i32::<_, wire::Confidence>(e.confidence),
            payload: Some(e.payload.into()),
        }
    }
}
impl TryFrom<wire::EventEnvelope> for EventEnvelope {
    type Error = WireError;
    fn try_from(e: wire::EventEnvelope) -> Result<Self, WireError> {
        Ok(Self {
            schema_version: e.schema_version,
            event_id: EventId::new(e.event_id),
            runtime_id: RuntimeId::new(e.runtime_id),
            execution_id: e.execution_id.map(ExecutionId::new),
            session_id: e.session_id.map(SessionId::new),
            process_id: e.process_id.map(ProcessId::new),
            request_id: e.request_id.map(RequestId::new),
            sequence: Sequence(e.sequence),
            observed_at: WallClockMicros(e.observed_at),
            monotonic_timestamp: MonotonicNanos(e.monotonic_timestamp),
            capture_method: capture_method(e.capture_method)?,
            confidence: confidence(e.confidence)?,
            payload: e
                .payload
                .ok_or(WireError::MissingOneof("EventEnvelope.payload"))?
                .try_into()?,
        })
    }
}

// ---------- command args ----------

impl From<ExecArgs> for wire::ExecArgs {
    fn from(a: ExecArgs) -> Self {
        Self {
            execution_id: opt_id(a.execution_id),
            session_id: opt_id(a.session_id),
            executable: a.executable,
            args: a.args,
            cwd: a.cwd,
            env: a.env.into_iter().map(Into::into).collect(),
            secret_env: a.secret_env.into_iter().map(Into::into).collect(),
            stdin: a.stdin,
            timeout_millis: a.timeout_millis,
            background: a.background,
            capture: a.capture.map(Into::into),
            graceful_signal: a.graceful_signal.map(enum_i32::<_, wire::Signal>),
            attach: a.attach,
            user: a.user,
            separate_stderr: a.separate_stderr,
            output_window_bytes: a.output_window_bytes,
        }
    }
}
impl TryFrom<wire::ExecArgs> for ExecArgs {
    type Error = WireError;
    fn try_from(a: wire::ExecArgs) -> Result<Self, WireError> {
        Ok(Self {
            execution_id: a.execution_id.map(ExecutionId::new),
            session_id: a.session_id.map(SessionId::new),
            executable: a.executable,
            args: a.args,
            cwd: a.cwd,
            env: a.env.into_iter().map(Into::into).collect(),
            secret_env: a.secret_env.into_iter().map(Into::into).collect(),
            stdin: a.stdin,
            timeout_millis: a.timeout_millis,
            background: a.background,
            capture: a.capture.map(TryInto::try_into).transpose()?,
            graceful_signal: a.graceful_signal.map(signal).transpose()?,
            attach: a.attach,
            user: a.user,
            separate_stderr: a.separate_stderr,
            output_window_bytes: a.output_window_bytes,
        })
    }
}

impl From<OpenSessionArgs> for wire::OpenSessionArgs {
    fn from(a: OpenSessionArgs) -> Self {
        Self {
            execution_id: opt_id(a.execution_id),
            shell: a.shell,
            args: a.args,
            cwd: a.cwd,
            env: a.env.into_iter().map(Into::into).collect(),
            secret_env: a.secret_env.into_iter().map(Into::into).collect(),
            cols: u32::from(a.cols),
            rows: u32::from(a.rows),
            term: a.term,
            mode: enum_i32::<_, wire::SessionMode>(a.mode),
            user: a.user,
            pace_output: a.pace_output,
        }
    }
}
impl TryFrom<wire::OpenSessionArgs> for OpenSessionArgs {
    type Error = WireError;
    fn try_from(a: wire::OpenSessionArgs) -> Result<Self, WireError> {
        Ok(Self {
            execution_id: a.execution_id.map(ExecutionId::new),
            shell: a.shell,
            args: a.args,
            cwd: a.cwd,
            env: a.env.into_iter().map(Into::into).collect(),
            secret_env: a.secret_env.into_iter().map(Into::into).collect(),
            cols: a.cols as u16,
            rows: a.rows as u16,
            term: a.term,
            mode: session_mode_or_default(a.mode)?,
            user: a.user,
            pace_output: a.pace_output,
        })
    }
}

impl From<AttachSessionArgs> for wire::AttachSessionArgs {
    fn from(a: AttachSessionArgs) -> Self {
        Self {
            session_id: a.session_id.into_inner(),
            mode: enum_i32::<_, wire::AttachMode>(a.mode),
            from_sequence: a.from_sequence,
            output_window_bytes: a.output_window_bytes,
        }
    }
}
impl TryFrom<wire::AttachSessionArgs> for AttachSessionArgs {
    type Error = WireError;
    fn try_from(a: wire::AttachSessionArgs) -> Result<Self, WireError> {
        Ok(Self {
            session_id: SessionId::new(a.session_id),
            mode: attach_mode(a.mode)?,
            from_sequence: a.from_sequence,
            output_window_bytes: a.output_window_bytes,
        })
    }
}

impl From<crate::ReadSessionOutputArgs> for wire::ReadSessionOutputArgs {
    fn from(a: crate::ReadSessionOutputArgs) -> Self {
        Self {
            session_id: a.session_id.into_inner(),
            from_sequence: a.from_sequence,
            max_bytes: a.max_bytes,
        }
    }
}
impl From<wire::ReadSessionOutputArgs> for crate::ReadSessionOutputArgs {
    fn from(a: wire::ReadSessionOutputArgs) -> Self {
        Self {
            session_id: SessionId::new(a.session_id),
            from_sequence: a.from_sequence,
            max_bytes: a.max_bytes,
        }
    }
}

impl From<OpenForwardArgs> for wire::OpenForwardArgs {
    fn from(a: OpenForwardArgs) -> Self {
        Self {
            host: a.host,
            port: u32::from(a.port),
            execution_id: opt_id(a.execution_id),
            // Tcp is the wire default (field absent) — old peers never see it.
            protocol: match a.protocol {
                ForwardProtocol::Tcp => None,
                ForwardProtocol::Udp => Some("udp".to_owned()),
            },
            dedicated: a.dedicated.then_some(true),
            owner_session_id: opt_id(a.owner_session_id),
            output_window_bytes: a.output_window_bytes,
        }
    }
}
impl From<wire::OpenForwardArgs> for OpenForwardArgs {
    fn from(a: wire::OpenForwardArgs) -> Self {
        Self {
            host: a.host,
            port: a.port as u16,
            execution_id: a.execution_id.map(ExecutionId::new),
            // Anything but the exact "udp" opt-in stays TCP — unknown strings
            // from newer peers degrade to the safe default instead of erroring.
            protocol: match a.protocol.as_deref() {
                Some("udp") => ForwardProtocol::Udp,
                _ => ForwardProtocol::Tcp,
            },
            dedicated: a.dedicated.unwrap_or(false),
            owner_session_id: a.owner_session_id.map(SessionId::new),
            output_window_bytes: a.output_window_bytes,
        }
    }
}

impl From<OpenSftpArgs> for wire::OpenSftpArgs {
    fn from(a: OpenSftpArgs) -> Self {
        Self {
            execution_id: opt_id(a.execution_id),
            cwd: a.cwd,
            user: a.user,
            output_window_bytes: a.output_window_bytes,
        }
    }
}
impl From<wire::OpenSftpArgs> for OpenSftpArgs {
    fn from(a: wire::OpenSftpArgs) -> Self {
        Self {
            execution_id: a.execution_id.map(ExecutionId::new),
            cwd: a.cwd,
            user: a.user,
            output_window_bytes: a.output_window_bytes,
        }
    }
}

impl From<ExecutionStartArgs> for wire::ExecutionStartArgs {
    fn from(a: ExecutionStartArgs) -> Self {
        Self {
            execution_id: opt_id(a.execution_id),
            labels_json: a.labels.map(|v| v.to_string()),
        }
    }
}
impl TryFrom<wire::ExecutionStartArgs> for ExecutionStartArgs {
    type Error = WireError;
    fn try_from(a: wire::ExecutionStartArgs) -> Result<Self, WireError> {
        Ok(Self {
            execution_id: a.execution_id.map(ExecutionId::new),
            labels: a.labels_json.and_then(|s| serde_json::from_str(&s).ok()),
        })
    }
}

impl From<Command> for wire::command::Command {
    fn from(c: Command) -> Self {
        use wire::command::Command as W;
        match c {
            Command::RuntimeHealth => W::RuntimeHealth(wire::Empty {}),
            Command::RuntimeGetCapabilities => W::RuntimeGetCapabilities(wire::Empty {}),
            Command::RuntimeGracefulShutdown { grace_millis } => {
                W::RuntimeGracefulShutdown(wire::RuntimeGracefulShutdownArgs { grace_millis })
            }
            Command::RuntimeKill => W::RuntimeKill(wire::Empty {}),
            Command::ExecutionStart(a) => W::ExecutionStart(a.into()),
            Command::ExecutionStop { execution_id } => W::ExecutionStop(wire::ExecutionStopArgs {
                execution_id: execution_id.into_inner(),
            }),
            Command::Exec(a) => W::Exec(a.into()),
            Command::SignalProcess {
                process_id,
                signal: sig,
            } => W::SignalProcess(wire::SignalProcessArgs {
                process_id: process_id.into_inner(),
                signal: enum_i32::<_, wire::Signal>(sig),
            }),
            Command::KillProcess { process_id } => W::KillProcess(wire::KillProcessArgs {
                process_id: process_id.into_inner(),
            }),
            Command::ListProcesses { execution_id } => W::ListProcesses(wire::ListProcessesArgs {
                execution_id: opt_id(execution_id),
            }),
            Command::WriteStdin(a) => W::WriteStdin(wire::WriteStdinArgs {
                process_id: opt_id(a.process_id),
                session_id: opt_id(a.session_id),
                data: a.data.into_inner(),
            }),
            Command::CloseStdin { process_id } => W::CloseStdin(wire::CloseStdinArgs {
                process_id: process_id.into_inner(),
            }),
            Command::OpenSession(a) => W::OpenSession(a.into()),
            Command::CloseSession { session_id } => W::CloseSession(wire::CloseSessionArgs {
                session_id: session_id.into_inner(),
            }),
            Command::ResizePty {
                session_id,
                cols,
                rows,
            } => W::ResizePty(wire::ResizePtyArgs {
                session_id: session_id.into_inner(),
                cols: u32::from(cols),
                rows: u32::from(rows),
            }),
            Command::ListSessions => W::ListSessions(wire::Empty {}),
            Command::SetFeatureState {
                feature: feat,
                enabled,
            } => W::SetFeatureState(wire::SetFeatureStateArgs {
                feature: enum_i32::<_, wire::Feature>(feat),
                enabled,
            }),
            Command::GetRuntimeMetrics => W::GetRuntimeMetrics(wire::Empty {}),
            Command::BindMount {
                mount_path,
                subpath,
            } => W::BindMount(wire::BindMountArgs {
                mount_path,
                subpath,
            }),
            Command::CaptureNow { kind } => W::CaptureNow(wire::CaptureNowArgs {
                kind: enum_i32::<_, wire::CaptureKind>(kind),
            }),
            Command::CaptureFlush {
                kind,
                deadline_ms,
                grace_ms,
            } => W::CaptureFlush(wire::CaptureFlushArgs {
                kind: enum_i32::<_, wire::CaptureFlushKind>(kind),
                deadline_ms,
                grace_ms,
            }),
            Command::CaptureStatus => W::CaptureStatus(wire::Empty {}),
            Command::LeaseEpoch => W::LeaseEpoch(wire::Empty {}),
            Command::CaptureReplan => W::CaptureReplan(wire::Empty {}),
            Command::DotfilesApply(a) => W::DotfilesApply(Box::new(wire::DotfilesApplyArgs {
                user: a.user,
                repository: a.repository.map(|r| wire::DotfilesRepository {
                    url: r.url,
                    reference: r.reference,
                    manager: r.manager,
                    target: r.target,
                    bootstrap: r.bootstrap,
                    bootstrap_command: r.bootstrap_command,
                    http_username: r.http_username,
                    http_token: r.http_token,
                }),
                archive_dir: a.archive_dir,
                execution_id: opt_id(a.execution_id),
            })),
            Command::RuntimeSyncClock { unix_epoch_ns } => {
                W::RuntimeSyncClock(wire::SyncClockArgs { unix_epoch_ns })
            }
            Command::EventsReplaySpooled => W::EventsReplaySpooled(wire::Empty {}),
            Command::EventsClaimSpooled { live_ack } => {
                W::EventsClaimSpooled(wire::ClaimSpooledArgs { live_ack })
            }
            Command::EventsAckSpooled => W::EventsAckSpooled(wire::Empty {}),
            Command::EventsAckLive {
                through_sequence,
                lost,
            } => W::EventsAckLive(wire::AckLiveArgs {
                through_sequence: through_sequence.get(),
                lost,
            }),
            Command::EventsMute => W::EventsMute(wire::Empty {}),
            Command::AttachSession(a) => W::AttachSession(a.into()),
            Command::DetachSession { channel_id } => W::DetachSession(wire::DetachSessionArgs {
                channel_id: channel_id.into_inner(),
            }),
            Command::OpenForward(a) => W::OpenForward(a.into()),
            Command::CloseForward { channel_id } => W::CloseForward(wire::CloseForwardArgs {
                channel_id: channel_id.into_inner(),
            }),
            Command::OpenSftp(a) => W::OpenSftp(a.into()),
            Command::CloseSftp { channel_id } => W::CloseSftp(wire::CloseSftpArgs {
                channel_id: channel_id.into_inner(),
            }),
            Command::SignalSession {
                session_id,
                signal: sig,
            } => W::SignalSession(wire::SignalSessionArgs {
                session_id: session_id.into_inner(),
                signal: enum_i32::<_, wire::Signal>(sig),
            }),
            Command::ReadSessionOutput(a) => W::ReadSessionOutput(a.into()),
        }
    }
}
impl TryFrom<wire::command::Command> for Command {
    type Error = WireError;
    fn try_from(c: wire::command::Command) -> Result<Self, WireError> {
        use crate::WriteStdinArgs;
        use wire::command::Command as W;
        Ok(match c {
            W::RuntimeHealth(_) => Command::RuntimeHealth,
            W::RuntimeGetCapabilities(_) => Command::RuntimeGetCapabilities,
            W::RuntimeGracefulShutdown(a) => Command::RuntimeGracefulShutdown {
                grace_millis: a.grace_millis,
            },
            W::RuntimeKill(_) => Command::RuntimeKill,
            W::ExecutionStart(a) => Command::ExecutionStart(a.try_into()?),
            W::ExecutionStop(a) => Command::ExecutionStop {
                execution_id: ExecutionId::new(a.execution_id),
            },
            W::Exec(a) => Command::Exec(a.try_into()?),
            W::SignalProcess(a) => Command::SignalProcess {
                process_id: ProcessId::new(a.process_id),
                signal: signal(a.signal)?,
            },
            W::KillProcess(a) => Command::KillProcess {
                process_id: ProcessId::new(a.process_id),
            },
            W::ListProcesses(a) => Command::ListProcesses {
                execution_id: a.execution_id.map(ExecutionId::new),
            },
            W::WriteStdin(a) => Command::WriteStdin(WriteStdinArgs {
                process_id: a.process_id.map(ProcessId::new),
                session_id: a.session_id.map(SessionId::new),
                data: Base64Bytes::new(a.data),
            }),
            W::CloseStdin(a) => Command::CloseStdin {
                process_id: ProcessId::new(a.process_id),
            },
            W::OpenSession(a) => Command::OpenSession(a.try_into()?),
            W::CloseSession(a) => Command::CloseSession {
                session_id: SessionId::new(a.session_id),
            },
            W::ResizePty(a) => Command::ResizePty {
                session_id: SessionId::new(a.session_id),
                cols: a.cols as u16,
                rows: a.rows as u16,
            },
            W::ListSessions(_) => Command::ListSessions,
            W::SetFeatureState(a) => Command::SetFeatureState {
                feature: feature(a.feature)?,
                enabled: a.enabled,
            },
            W::GetRuntimeMetrics(_) => Command::GetRuntimeMetrics,
            W::BindMount(a) => Command::BindMount {
                mount_path: a.mount_path,
                subpath: a.subpath,
            },
            W::CaptureNow(a) => Command::CaptureNow {
                kind: capture_kind(a.kind)?,
            },
            W::CaptureFlush(a) => Command::CaptureFlush {
                kind: capture_flush_kind(a.kind)?,
                deadline_ms: a.deadline_ms,
                grace_ms: a.grace_ms,
            },
            W::CaptureStatus(_) => Command::CaptureStatus,
            W::LeaseEpoch(_) => Command::LeaseEpoch,
            W::CaptureReplan(_) => Command::CaptureReplan,
            W::DotfilesApply(a) => Command::DotfilesApply(Box::new(DotfilesApplyArgs {
                user: a.user,
                repository: a.repository.map(|r| DotfilesRepository {
                    url: r.url,
                    reference: r.reference,
                    manager: r.manager,
                    target: r.target,
                    bootstrap: r.bootstrap,
                    bootstrap_command: r.bootstrap_command,
                    http_username: r.http_username,
                    http_token: r.http_token,
                }),
                archive_dir: a.archive_dir,
                execution_id: a.execution_id.map(ExecutionId::new),
            })),
            W::RuntimeSyncClock(a) => Command::RuntimeSyncClock {
                unix_epoch_ns: a.unix_epoch_ns,
            },
            W::EventsReplaySpooled(_) => Command::EventsReplaySpooled,
            W::EventsClaimSpooled(a) => Command::EventsClaimSpooled {
                live_ack: a.live_ack,
            },
            W::EventsAckSpooled(_) => Command::EventsAckSpooled,
            W::EventsAckLive(a) => Command::EventsAckLive {
                through_sequence: Sequence(a.through_sequence),
                lost: a.lost,
            },
            W::EventsMute(_) => Command::EventsMute,
            W::AttachSession(a) => Command::AttachSession(a.try_into()?),
            W::DetachSession(a) => Command::DetachSession {
                channel_id: ChannelId::new(a.channel_id),
            },
            W::OpenForward(a) => Command::OpenForward(a.into()),
            W::CloseForward(a) => Command::CloseForward {
                channel_id: ChannelId::new(a.channel_id),
            },
            W::OpenSftp(a) => Command::OpenSftp(a.into()),
            W::CloseSftp(a) => Command::CloseSftp {
                channel_id: ChannelId::new(a.channel_id),
            },
            W::SignalSession(a) => Command::SignalSession {
                session_id: SessionId::new(a.session_id),
                signal: signal(a.signal)?,
            },
            W::ReadSessionOutput(a) => Command::ReadSessionOutput(a.into()),
        })
    }
}

// ---------- results ----------

impl From<Capabilities> for wire::Capabilities {
    fn from(c: Capabilities) -> Self {
        Self {
            schema_version: c.schema_version,
            runtime_id: c.runtime_id.into_inner(),
            workspace_id: c.workspace_id,
            os: c.os,
            arch: c.arch,
            daemon_version: c.daemon_version,
            features: Some(c.features.into()),
            limits: Some(c.limits.into()),
            supports: c.supports,
            person_capabilities: c.person_capabilities,
            person_capabilities_withheld: c.person_capabilities_withheld,
            no_new_privileges: c.no_new_privileges,
        }
    }
}
impl TryFrom<wire::Capabilities> for Capabilities {
    type Error = WireError;
    fn try_from(c: wire::Capabilities) -> Result<Self, WireError> {
        Ok(Self {
            schema_version: c.schema_version,
            runtime_id: RuntimeId::new(c.runtime_id),
            workspace_id: c.workspace_id,
            os: c.os,
            arch: c.arch,
            daemon_version: c.daemon_version,
            features: c
                .features
                .ok_or(WireError::MissingField("Capabilities.features"))?
                .try_into()?,
            limits: c
                .limits
                .ok_or(WireError::MissingField("Capabilities.limits"))?
                .into(),
            supports: c.supports,
            person_capabilities: c.person_capabilities,
            person_capabilities_withheld: c.person_capabilities_withheld,
            no_new_privileges: c.no_new_privileges,
        })
    }
}

impl From<HealthReport> for wire::HealthReport {
    fn from(h: HealthReport) -> Self {
        Self {
            state: enum_i32::<_, wire::RuntimeState>(h.state),
            runtime_id: h.runtime_id.into_inner(),
            uptime_millis: h.uptime_millis,
            active_executions: h.active_executions,
            active_sessions: h.active_sessions,
            active_processes: h.active_processes,
            queue_depth: h.queue_depth,
            queue_capacity: h.queue_capacity,
            spool_bytes: h.spool_bytes,
            spool_limit_bytes: h.spool_limit_bytes,
            retry_count: h.retry_count,
            last_delivery_at: h.last_delivery_at.map(WallClockMicros::get),
            dropped_events: h.dropped_events,
            redacted_events: h.redacted_events,
            coalesced_events: h.coalesced_events,
            truncated_events: h.truncated_events,
            sink_connected: h.sink_connected,
            feature_states: h.feature_states.into_iter().map(Into::into).collect(),
            degradation_reasons: h.degradation_reasons,
        }
    }
}
impl TryFrom<wire::HealthReport> for HealthReport {
    type Error = WireError;
    fn try_from(h: wire::HealthReport) -> Result<Self, WireError> {
        Ok(Self {
            state: rt_state(h.state)?,
            runtime_id: RuntimeId::new(h.runtime_id),
            uptime_millis: h.uptime_millis,
            active_executions: h.active_executions,
            active_sessions: h.active_sessions,
            active_processes: h.active_processes,
            queue_depth: h.queue_depth,
            queue_capacity: h.queue_capacity,
            spool_bytes: h.spool_bytes,
            spool_limit_bytes: h.spool_limit_bytes,
            retry_count: h.retry_count,
            last_delivery_at: h.last_delivery_at.map(WallClockMicros),
            dropped_events: h.dropped_events,
            redacted_events: h.redacted_events,
            coalesced_events: h.coalesced_events,
            truncated_events: h.truncated_events,
            sink_connected: h.sink_connected,
            feature_states: h
                .feature_states
                .into_iter()
                .map(TryInto::try_into)
                .collect::<Result<_, _>>()?,
            degradation_reasons: h.degradation_reasons,
        })
    }
}

impl From<ProcessSummary> for wire::ProcessSummary {
    fn from(p: ProcessSummary) -> Self {
        Self {
            process_id: p.process_id.into_inner(),
            pid: p.pid,
            pgid: p.pgid,
            state: enum_i32::<_, wire::ProcessState>(p.state),
            executable: p.executable,
            execution_id: opt_id(p.execution_id),
            session_id: opt_id(p.session_id),
        }
    }
}
impl TryFrom<wire::ProcessSummary> for ProcessSummary {
    type Error = WireError;
    fn try_from(p: wire::ProcessSummary) -> Result<Self, WireError> {
        Ok(Self {
            process_id: ProcessId::new(p.process_id),
            pid: p.pid,
            pgid: p.pgid,
            state: proc_state(p.state)?,
            executable: p.executable,
            execution_id: p.execution_id.map(ExecutionId::new),
            session_id: p.session_id.map(SessionId::new),
        })
    }
}

impl From<SessionSummary> for wire::SessionSummary {
    fn from(s: SessionSummary) -> Self {
        Self {
            session_id: s.session_id.into_inner(),
            process_id: s.process_id.into_inner(),
            pid: s.pid,
            cols: u32::from(s.cols),
            rows: u32::from(s.rows),
            execution_id: opt_id(s.execution_id),
            state: enum_i32::<_, wire::SessionState>(s.state),
            exit_code: s.exit_code,
            signal: s.signal,
            started_at_micros: s.started_at_micros,
            first_journal_sequence: s.first_journal_sequence,
            next_journal_sequence: s.next_journal_sequence,
            mode: enum_i32::<_, wire::SessionMode>(s.mode),
        }
    }
}
impl TryFrom<wire::SessionSummary> for SessionSummary {
    type Error = WireError;
    fn try_from(s: wire::SessionSummary) -> Result<Self, WireError> {
        Ok(Self {
            session_id: SessionId::new(s.session_id),
            process_id: ProcessId::new(s.process_id),
            pid: s.pid,
            cols: s.cols as u16,
            rows: s.rows as u16,
            execution_id: s.execution_id.map(ExecutionId::new),
            state: session_state(s.state)?,
            exit_code: s.exit_code,
            signal: s.signal,
            started_at_micros: s.started_at_micros,
            first_journal_sequence: s.first_journal_sequence,
            next_journal_sequence: s.next_journal_sequence,
            mode: session_mode_or_default(s.mode)?,
        })
    }
}

impl From<crate::SessionOutput> for wire::SessionOutput {
    fn from(o: crate::SessionOutput) -> Self {
        Self {
            session_id: o.session_id.into_inner(),
            chunks: o
                .chunks
                .into_iter()
                .map(|c| wire::SessionOutputChunk {
                    sequence: c.sequence,
                    data: c.data.into_inner(),
                })
                .collect(),
            next_sequence: o.next_sequence,
            first_available_sequence: o.first_available_sequence,
            state: enum_i32::<_, wire::SessionState>(o.state),
            exit_code: o.exit_code,
            signal: o.signal,
        }
    }
}
impl TryFrom<wire::SessionOutput> for crate::SessionOutput {
    type Error = WireError;
    fn try_from(o: wire::SessionOutput) -> Result<Self, WireError> {
        Ok(Self {
            session_id: SessionId::new(o.session_id),
            chunks: o
                .chunks
                .into_iter()
                .map(|c| crate::SessionOutputChunk {
                    sequence: c.sequence,
                    data: Base64Bytes::new(c.data),
                })
                .collect(),
            next_sequence: o.next_sequence,
            first_available_sequence: o.first_available_sequence,
            state: session_state(o.state)?,
            exit_code: o.exit_code,
            signal: o.signal,
        })
    }
}

impl From<CommandResult> for wire::command_result::Result {
    fn from(r: CommandResult) -> Self {
        use wire::command_result::Result as W;
        match r {
            CommandResult::Health(h) => W::Health(h.into()),
            CommandResult::Capabilities(c) => W::Capabilities(Box::new(c.into())),
            CommandResult::ExecAccepted(a) => W::ExecAccepted(wire::ExecAccepted {
                process_id: a.process_id.into_inner(),
                pid: a.pid,
                pgid: a.pgid,
                pidfd: a.pidfd,
            }),
            CommandResult::SessionOpened(s) => W::SessionOpened(wire::SessionOpened {
                session_id: s.session_id.into_inner(),
                process_id: s.process_id.into_inner(),
                pid: s.pid,
            }),
            CommandResult::ProcessList(l) => W::ProcessList(wire::ProcessList {
                processes: l.processes.into_iter().map(Into::into).collect(),
            }),
            CommandResult::SessionList(l) => W::SessionList(wire::SessionList {
                sessions: l.sessions.into_iter().map(Into::into).collect(),
            }),
            CommandResult::Metrics(m) => W::Metrics(wire::RuntimeMetrics {
                uptime_millis: m.uptime_millis,
                events_emitted: m.events_emitted,
                events_delivered: m.events_delivered,
                dropped_events: m.dropped_events,
                queue_depth: m.queue_depth,
                spool_bytes: m.spool_bytes,
                active_processes: m.active_processes,
                active_sessions: m.active_sessions,
            }),
            CommandResult::ShutdownAccepted(s) => W::ShutdownAccepted(wire::ShutdownAccepted {
                grace_millis: s.grace_millis,
            }),
            CommandResult::CaptureStaged(c) => W::CaptureStaged(wire::CaptureStaged {
                n: c.n,
                capture_id: c.capture_id,
                kind: enum_i32::<_, wire::CaptureKind>(c.kind),
                unchanged: c.unchanged,
                repositories: c
                    .repositories
                    .into_iter()
                    .map(|r| wire::CaptureRepositoryStaged {
                        name: r.name,
                        path: r.path,
                        worktree_id: r.worktree_id,
                        n: r.n,
                        capture_id: r.capture_id,
                        unchanged: r.unchanged,
                        error: r.error,
                    })
                    .collect(),
            }),
            CommandResult::CaptureStatus(c) => {
                W::CaptureStatus(Box::new(capture_status_to_wire(*c)))
            }
            CommandResult::LeaseEpoch(l) => W::LeaseEpoch(wire::LeaseEpochReport {
                epoch: l.epoch,
                worktree_id: l.worktree_id,
                fenced: l.fenced,
            }),
            CommandResult::CaptureReplanned(r) => W::CaptureReplanned(wire::CaptureReplanned {
                worktree_id: r.worktree_id,
                epoch: r.epoch,
                head_n: r.head_n,
                head_capture_id: r.head_capture_id,
                files_written: r.files_written,
                bytes_written: r.bytes_written,
                files_skipped: r.files_skipped,
                bytes_skipped: r.bytes_skipped,
                removed: r.removed,
                unchanged: r.unchanged,
                repositories: r
                    .repositories
                    .into_iter()
                    .map(|r| wire::CaptureRepositoryReplanned {
                        name: r.name,
                        path: r.path,
                        worktree_id: r.worktree_id,
                        epoch: r.epoch,
                        outcome: enum_i32::<_, wire::CaptureRepositoryOutcome>(r.outcome),
                        head_n: r.head_n,
                        head_capture_id: r.head_capture_id,
                        error_code: r.error_code,
                        error: r.error,
                    })
                    .collect(),
            }),
            CommandResult::StreamAttached(s) => W::StreamAttached(wire::StreamAttached {
                channel_id: s.channel_id.into_inner(),
                start_sequence: s.start_sequence,
                first_available_sequence: s.first_available_sequence,
                next_sequence: s.next_sequence,
            }),
            CommandResult::ProcessAttached(p) => W::ProcessAttached(wire::ProcessAttached {
                process_id: p.process_id.into_inner(),
                pid: p.pid,
                pgid: p.pgid,
                channel_id: p.channel_id.into_inner(),
                stderr_channel_id: opt_id(p.stderr_channel_id),
            }),
            CommandResult::ForwardOpened(f) => W::ForwardOpened(wire::ForwardOpened {
                channel_id: f.channel_id.into_inner(),
                bound_session_id: opt_id(f.bound_session_id),
            }),
            CommandResult::SftpOpened(s) => W::SftpOpened(wire::SftpOpened {
                channel_id: s.channel_id.into_inner(),
            }),
            CommandResult::SessionOutput(o) => W::SessionOutput(o.into()),
            CommandResult::DotfilesApplied(d) => W::DotfilesApplied(wire::DotfilesApplied {
                user: d.user,
                home: d.home,
                bootstrap: d.bootstrap.map(|a| wire::ExecAccepted {
                    process_id: a.process_id.into_inner(),
                    pid: a.pid,
                    pgid: a.pgid,
                    pidfd: a.pidfd,
                }),
            }),
            CommandResult::ClockSynced(c) => W::ClockSynced(wire::ClockSynced {
                stepped: c.stepped,
                drift_ms: c.drift_ms,
            }),
            CommandResult::SpooledEventsReplayed(r) => {
                W::SpooledEventsReplayed(wire::SpooledEventsReplayed { events: r.events })
            }
            CommandResult::Accepted => W::Accepted(wire::Empty {}),
        }
    }
}
impl TryFrom<wire::command_result::Result> for CommandResult {
    type Error = WireError;
    fn try_from(r: wire::command_result::Result) -> Result<Self, WireError> {
        use wire::command_result::Result as W;
        Ok(match r {
            W::Health(h) => CommandResult::Health(h.try_into()?),
            W::Capabilities(c) => CommandResult::Capabilities((*c).try_into()?),
            W::ExecAccepted(a) => CommandResult::ExecAccepted(ExecAccepted {
                process_id: ProcessId::new(a.process_id),
                pid: a.pid,
                pgid: a.pgid,
                pidfd: a.pidfd,
            }),
            W::SessionOpened(s) => CommandResult::SessionOpened(SessionOpened {
                session_id: SessionId::new(s.session_id),
                process_id: ProcessId::new(s.process_id),
                pid: s.pid,
            }),
            W::ProcessList(l) => CommandResult::ProcessList(ProcessList {
                processes: l
                    .processes
                    .into_iter()
                    .map(TryInto::try_into)
                    .collect::<Result<_, _>>()?,
            }),
            W::SessionList(l) => CommandResult::SessionList(SessionList {
                sessions: l
                    .sessions
                    .into_iter()
                    .map(TryInto::try_into)
                    .collect::<Result<_, _>>()?,
            }),
            W::Metrics(m) => CommandResult::Metrics(RuntimeMetrics {
                uptime_millis: m.uptime_millis,
                events_emitted: m.events_emitted,
                events_delivered: m.events_delivered,
                dropped_events: m.dropped_events,
                queue_depth: m.queue_depth,
                spool_bytes: m.spool_bytes,
                active_processes: m.active_processes,
                active_sessions: m.active_sessions,
            }),
            W::ShutdownAccepted(s) => CommandResult::ShutdownAccepted(ShutdownAccepted {
                grace_millis: s.grace_millis,
            }),
            W::CaptureStaged(c) => CommandResult::CaptureStaged(CaptureStaged {
                n: c.n,
                capture_id: c.capture_id,
                kind: capture_kind(c.kind)?,
                unchanged: c.unchanged,
                repositories: c
                    .repositories
                    .into_iter()
                    .map(|r| CaptureRepositoryStaged {
                        name: r.name,
                        path: r.path,
                        worktree_id: r.worktree_id,
                        n: r.n,
                        capture_id: r.capture_id,
                        unchanged: r.unchanged,
                        error: r.error,
                    })
                    .collect(),
            }),
            W::CaptureStatus(c) => {
                CommandResult::CaptureStatus(Box::new(capture_status_from_wire(*c)?))
            }
            W::LeaseEpoch(l) => CommandResult::LeaseEpoch(LeaseEpochReport {
                epoch: l.epoch,
                worktree_id: l.worktree_id,
                fenced: l.fenced,
            }),
            W::CaptureReplanned(r) => CommandResult::CaptureReplanned(CaptureReplanned {
                worktree_id: r.worktree_id,
                epoch: r.epoch,
                head_n: r.head_n,
                head_capture_id: r.head_capture_id,
                files_written: r.files_written,
                bytes_written: r.bytes_written,
                files_skipped: r.files_skipped,
                bytes_skipped: r.bytes_skipped,
                removed: r.removed,
                unchanged: r.unchanged,
                repositories: r
                    .repositories
                    .into_iter()
                    .map(|r| {
                        Ok::<_, WireError>(CaptureRepositoryReplanned {
                            name: r.name,
                            path: r.path,
                            worktree_id: r.worktree_id,
                            epoch: r.epoch,
                            outcome: capture_repository_outcome(r.outcome)?,
                            head_n: r.head_n,
                            head_capture_id: r.head_capture_id,
                            error_code: r.error_code,
                            error: r.error,
                        })
                    })
                    .collect::<Result<_, _>>()?,
            }),
            W::StreamAttached(s) => CommandResult::StreamAttached(StreamAttached {
                channel_id: ChannelId::new(s.channel_id),
                start_sequence: s.start_sequence,
                first_available_sequence: s.first_available_sequence,
                next_sequence: s.next_sequence,
            }),
            W::ProcessAttached(p) => CommandResult::ProcessAttached(ProcessAttached {
                process_id: ProcessId::new(p.process_id),
                pid: p.pid,
                pgid: p.pgid,
                channel_id: ChannelId::new(p.channel_id),
                stderr_channel_id: p.stderr_channel_id.map(ChannelId::new),
            }),
            W::ForwardOpened(f) => CommandResult::ForwardOpened(ForwardOpened {
                channel_id: ChannelId::new(f.channel_id),
                bound_session_id: f.bound_session_id.map(SessionId::new),
            }),
            W::SftpOpened(s) => CommandResult::SftpOpened(SftpOpened {
                channel_id: ChannelId::new(s.channel_id),
            }),
            W::SessionOutput(o) => CommandResult::SessionOutput(o.try_into()?),
            W::DotfilesApplied(d) => CommandResult::DotfilesApplied(DotfilesApplied {
                user: d.user,
                home: d.home,
                bootstrap: d.bootstrap.map(|a| ExecAccepted {
                    process_id: ProcessId::new(a.process_id),
                    pid: a.pid,
                    pgid: a.pgid,
                    pidfd: a.pidfd,
                }),
            }),
            W::ClockSynced(c) => CommandResult::ClockSynced(ClockSynced {
                stepped: c.stepped,
                drift_ms: c.drift_ms,
            }),
            W::SpooledEventsReplayed(r) => {
                CommandResult::SpooledEventsReplayed(SpooledEventsReplayed { events: r.events })
            }
            W::Accepted(_) => CommandResult::Accepted,
        })
    }
}

// ---------- error ----------

impl From<ControlError> for wire::ControlError {
    fn from(e: ControlError) -> Self {
        Self {
            code: enum_i32::<_, wire::ControlErrorCode>(e.code),
            message: e.message,
            detail_json: e.detail.map(|v| v.to_string()),
        }
    }
}
impl TryFrom<wire::ControlError> for ControlError {
    type Error = WireError;
    fn try_from(e: wire::ControlError) -> Result<Self, WireError> {
        Ok(ControlError {
            code: error_code(e.code)?,
            message: e.message,
            detail: e.detail_json.and_then(|s| serde_json::from_str(&s).ok()),
        })
    }
}

// ---------- top-level messages ----------

impl From<ControlRequest> for wire::ControlRequest {
    fn from(r: ControlRequest) -> Self {
        Self {
            schema_version: r.schema_version,
            request_id: r.request_id.into_inner(),
            command: Some(wire::Command {
                command: Some(r.command.into()),
            }),
            trace: r.trace.map(|t| wire::TraceContext {
                traceparent: t.traceparent,
                tracestate: t.tracestate,
            }),
        }
    }
}
impl TryFrom<wire::ControlRequest> for ControlRequest {
    type Error = WireError;
    fn try_from(r: wire::ControlRequest) -> Result<Self, WireError> {
        let command = r
            .command
            .and_then(|c| c.command)
            .ok_or(WireError::MissingOneof("ControlRequest.command"))?;
        Ok(Self {
            schema_version: r.schema_version,
            request_id: RequestId::new(r.request_id),
            command: command.try_into()?,
            // An empty traceparent is no trace at all.
            trace: r.trace.filter(|t| !t.traceparent.is_empty()).map(|t| {
                Box::new(TraceContext {
                    traceparent: t.traceparent,
                    tracestate: t.tracestate,
                })
            }),
        })
    }
}

impl From<ResponseOutcome> for wire::ResponseOutcome {
    fn from(o: ResponseOutcome) -> Self {
        use wire::response_outcome::Outcome as W;
        let outcome = match o {
            ResponseOutcome::Ok { result } => W::Ok(wire::CommandResult {
                result: result.map(Into::into),
            }),
            ResponseOutcome::Error { error } => W::Error(error.into()),
        };
        Self {
            outcome: Some(outcome),
        }
    }
}
impl TryFrom<wire::ResponseOutcome> for ResponseOutcome {
    type Error = WireError;
    fn try_from(o: wire::ResponseOutcome) -> Result<Self, WireError> {
        use wire::response_outcome::Outcome as W;
        match o
            .outcome
            .ok_or(WireError::MissingOneof("ResponseOutcome.outcome"))?
        {
            W::Ok(cr) => Ok(ResponseOutcome::Ok {
                result: cr.result.map(TryInto::try_into).transpose()?,
            }),
            W::Error(e) => Ok(ResponseOutcome::Error {
                error: e.try_into()?,
            }),
        }
    }
}

impl From<ControlResponse> for wire::ControlResponse {
    fn from(r: ControlResponse) -> Self {
        Self {
            schema_version: r.schema_version,
            request_id: r.request_id.into_inner(),
            outcome: Some(r.outcome.into()),
        }
    }
}
impl TryFrom<wire::ControlResponse> for ControlResponse {
    type Error = WireError;
    fn try_from(r: wire::ControlResponse) -> Result<Self, WireError> {
        Ok(Self {
            schema_version: r.schema_version,
            request_id: RequestId::new(r.request_id),
            outcome: r
                .outcome
                .ok_or(WireError::MissingField("ControlResponse.outcome"))?
                .try_into()?,
        })
    }
}

// ---------- stream frames ----------
//
// `StreamPayload::Data` carries raw bytes verbatim; it must never travel through any telemetry
// redaction/coalescing path. These conversions are the only transformation applied (domain<->wire).

/// Convert a domain [`StreamFrame`] to its wire form.
#[must_use]
pub fn stream_frame_to_wire(frame: StreamFrame) -> wire::StreamFrame {
    use wire::stream_frame::Payload as W;
    let payload = match frame.payload {
        StreamPayload::Data { data } => W::Data(data.into_inner()),
        StreamPayload::WindowUpdate { credits } => {
            W::WindowUpdate(wire::StreamWindowUpdate { credits })
        }
        StreamPayload::End(end) => W::End(wire::StreamEnd {
            exit_code: end.exit_code,
            signal: end.signal,
            error: end.error,
        }),
    };
    wire::StreamFrame {
        channel_id: frame.channel_id.into_inner(),
        seq: frame.seq,
        payload: Some(payload),
    }
}

/// Convert a wire [`wire::StreamFrame`] back to the domain type.
///
/// # Errors
/// Returns [`WireError`] if the `payload` oneof is absent.
pub fn stream_frame_from_wire(frame: wire::StreamFrame) -> Result<StreamFrame, WireError> {
    use wire::stream_frame::Payload as W;
    let payload = match frame
        .payload
        .ok_or(WireError::MissingOneof("StreamFrame.payload"))?
    {
        W::Data(bytes) => StreamPayload::data(bytes),
        W::WindowUpdate(u) => StreamPayload::WindowUpdate { credits: u.credits },
        W::End(e) => StreamPayload::End(StreamEnd {
            exit_code: e.exit_code,
            signal: e.signal,
            error: e.error,
        }),
    };
    Ok(StreamFrame {
        channel_id: ChannelId::new(frame.channel_id),
        seq: frame.seq,
        payload,
    })
}

impl From<ClientMessage> for wire::ClientMessage {
    fn from(m: ClientMessage) -> Self {
        use wire::client_message::Message as W;
        let message = match m {
            ClientMessage::Request(r) => W::Request(Box::new(r.into())),
            ClientMessage::Stream(f) => W::Stream(stream_frame_to_wire(f)),
        };
        Self {
            message: Some(message),
        }
    }
}
impl TryFrom<wire::ClientMessage> for ClientMessage {
    type Error = WireError;
    fn try_from(m: wire::ClientMessage) -> Result<Self, WireError> {
        use wire::client_message::Message as W;
        match m
            .message
            .ok_or(WireError::MissingOneof("ClientMessage.message"))?
        {
            W::Request(r) => Ok(ClientMessage::Request((*r).try_into()?)),
            W::Stream(f) => Ok(ClientMessage::Stream(stream_frame_from_wire(f)?)),
        }
    }
}

impl From<ServerMessage> for wire::ServerMessage {
    fn from(m: ServerMessage) -> Self {
        use wire::server_message::Message as W;
        let message = match m {
            ServerMessage::Response(r) => W::Response(r.into()),
            ServerMessage::Event(e) => W::Event(e.into()),
            ServerMessage::Stream(f) => W::Stream(stream_frame_to_wire(f)),
            ServerMessage::EventsLagged(l) => W::EventsLagged(wire::EventsLagged {
                missed: l.missed,
                after_sequence: l.after_sequence.map(|s| s.0),
                resent: l.resent,
                resent_all_critical: l.resent_all_critical,
            }),
        };
        Self {
            message: Some(message),
        }
    }
}
impl TryFrom<wire::ServerMessage> for ServerMessage {
    type Error = WireError;
    fn try_from(m: wire::ServerMessage) -> Result<Self, WireError> {
        use wire::server_message::Message as W;
        match m
            .message
            .ok_or(WireError::MissingOneof("ServerMessage.message"))?
        {
            W::Response(r) => Ok(ServerMessage::Response(r.try_into()?)),
            W::Event(e) => Ok(ServerMessage::Event(e.try_into()?)),
            W::Stream(f) => Ok(ServerMessage::Stream(stream_frame_from_wire(f)?)),
            W::EventsLagged(l) => Ok(ServerMessage::EventsLagged(EventsLagged {
                missed: l.missed,
                after_sequence: l.after_sequence.map(Sequence),
                resent: l.resent,
                resent_all_critical: l.resent_all_critical,
            })),
        }
    }
}

// ---------- byte-level entry points ----------

/// Encode a client message to protobuf bytes.
#[must_use]
pub fn encode_client(message: &ClientMessage) -> Vec<u8> {
    wire::ClientMessage::from(message.clone()).encode_to_vec()
}

/// Decode a client message from protobuf bytes.
///
/// # Errors
/// Returns [`WireError`] on a malformed frame.
pub fn decode_client(bytes: &[u8]) -> Result<ClientMessage, WireError> {
    wire::ClientMessage::decode(bytes)?.try_into()
}

/// The request id of a client frame that [`decode_client`] rejected, when the frame is a
/// well-formed request whose command or arguments are what failed: the caller is waiting on that
/// id, so its error answer must carry it. `None` for bytes that are not a request at all, or one
/// without an id.
#[must_use]
pub fn salvage_request_id(bytes: &[u8]) -> Option<RequestId> {
    match wire::ClientMessage::decode(bytes).ok()?.message? {
        wire::client_message::Message::Request(request) if !request.request_id.is_empty() => {
            Some(RequestId::new(request.request_id))
        }
        _ => None,
    }
}

/// Encode a server message to protobuf bytes.
#[must_use]
pub fn encode_server(message: &ServerMessage) -> Vec<u8> {
    wire::ServerMessage::from(message.clone()).encode_to_vec()
}

/// Decode a server message from protobuf bytes.
///
/// # Errors
/// Returns [`WireError`] on a malformed frame.
pub fn decode_server(bytes: &[u8]) -> Result<ServerMessage, WireError> {
    wire::ServerMessage::decode(bytes)?.try_into()
}

/// Encode a single telemetry event to protobuf bytes (used by the durable spool).
#[must_use]
pub fn encode_event(event: &EventEnvelope) -> Vec<u8> {
    wire::EventEnvelope::from(event.clone()).encode_to_vec()
}

/// Decode a single telemetry event from protobuf bytes.
///
/// # Errors
/// Returns [`WireError`] on a malformed record.
pub fn decode_event(bytes: &[u8]) -> Result<EventEnvelope, WireError> {
    wire::EventEnvelope::decode(bytes)?.try_into()
}

fn capture_status_to_wire(c: CaptureStatusReport) -> wire::CaptureStatusReport {
    wire::CaptureStatusReport {
        epoch: c.epoch,
        worktree_id: c.worktree_id,
        head_n: c.head_n,
        pending: c.pending,
        staged_bytes: c.staged_bytes,
        uploaded_objects: c.uploaded_objects,
        uploaded_bytes: c.uploaded_bytes,
        registered: c.registered,
        fenced: c.fenced,
        paused: c.paused,
        last_snap_unix_ms: c.last_snap_unix_ms,
        refused: c
            .refused
            .into_iter()
            .map(enum_i32::<_, wire::CaptureClass>)
            .collect(),
        pending_bulk: c.pending_bulk,
        pending_bytes: c.pending_bytes,
        complete: c.complete,
        incomplete_reason: c.incomplete_reason,
        unreadable: c.unreadable,
        carried: c.carried,
        unreadable_paths: c.unreadable_paths,
        register_refused: c.register_refused,
        register_refused_n: c.register_refused_n,
        register_missing: c.register_missing,
        register_refusals: c.register_refusals,
        repairing: c.repairing,
        bulk_building: c.bulk_building,
        snaps: c
            .snaps
            .into_iter()
            .map(|s| wire::CaptureClassSnaps {
                class: enum_i32::<_, wire::CaptureClass>(s.class),
                snaps_failed: s.snaps_failed,
                last_snap_error: s.last_snap_error,
                snap_failing_since_unix_ms: s.snap_failing_since_unix_ms,
            })
            .collect(),
        launch: c.launch,
        boot_id: c.boot_id,
        boot_generation: c.boot_generation,
        observation: c.observation,
        overdue: c.overdue.map(|o| wire::CaptureOverdue {
            step: o.step,
            started_unix_ms: o.started_unix_ms,
            running_ms: o.running_ms,
            bound_ms: o.bound_ms,
        }),
        owner_map: c.owner_map,
        roots: c
            .roots
            .into_iter()
            .map(|r| wire::CaptureRootStatus {
                name: r.name,
                path: r.path,
                status: Some(capture_status_to_wire(r.status)),
            })
            .collect(),
    }
}

fn capture_status_from_wire(
    c: wire::CaptureStatusReport,
) -> Result<CaptureStatusReport, WireError> {
    Ok(CaptureStatusReport {
        epoch: c.epoch,
        worktree_id: c.worktree_id,
        head_n: c.head_n,
        pending: c.pending,
        staged_bytes: c.staged_bytes,
        uploaded_objects: c.uploaded_objects,
        uploaded_bytes: c.uploaded_bytes,
        registered: c.registered,
        fenced: c.fenced,
        paused: c.paused,
        last_snap_unix_ms: c.last_snap_unix_ms,
        refused: c
            .refused
            .into_iter()
            .map(capture_class)
            .collect::<Result<_, _>>()?,
        pending_bulk: c.pending_bulk,
        pending_bytes: c.pending_bytes,
        complete: c.complete,
        incomplete_reason: c.incomplete_reason,
        unreadable: c.unreadable,
        carried: c.carried,
        unreadable_paths: c.unreadable_paths,
        register_refused: c.register_refused,
        register_refused_n: c.register_refused_n,
        register_missing: c.register_missing,
        register_refusals: c.register_refusals,
        repairing: c.repairing,
        bulk_building: c.bulk_building,
        snaps: c
            .snaps
            .into_iter()
            .map(|s| {
                Ok::<_, WireError>(CaptureClassSnaps {
                    class: capture_class(s.class)?,
                    snaps_failed: s.snaps_failed,
                    last_snap_error: s.last_snap_error,
                    snap_failing_since_unix_ms: s.snap_failing_since_unix_ms,
                })
            })
            .collect::<Result<_, _>>()?,
        launch: c.launch,
        boot_id: c.boot_id,
        boot_generation: c.boot_generation,
        observation: c.observation,
        overdue: c.overdue.map(|o| CaptureOverdue {
            step: o.step,
            started_unix_ms: o.started_unix_ms,
            running_ms: o.running_ms,
            bound_ms: o.bound_ms,
        }),
        owner_map: c.owner_map,
        roots: c
            .roots
            .into_iter()
            .map(|r| {
                Ok::<_, WireError>(CaptureRootStatus {
                    name: r.name,
                    path: r.path,
                    status: capture_status_from_wire(
                        r.status
                            .ok_or(WireError::MissingField("capture root status"))?,
                    )?,
                })
            })
            .collect::<Result<_, _>>()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SCHEMA_VERSION;

    #[test]
    fn a_request_that_fails_to_parse_still_names_its_id() {
        // A request with an id and no command: protobuf decodes it, the command check rejects it.
        let request = wire::ControlRequest {
            schema_version: SCHEMA_VERSION,
            request_id: "req_bad".to_owned(),
            ..Default::default()
        };
        let bytes = wire::ClientMessage {
            message: Some(wire::client_message::Message::Request(Box::new(request))),
        }
        .encode_to_vec();
        assert!(decode_client(&bytes).is_err());
        assert_eq!(salvage_request_id(&bytes), Some(RequestId::new("req_bad")));
        // Bytes that are not a request name no id.
        assert_eq!(salvage_request_id(b"\xff\x00\xfe not protobuf"), None);
    }

    #[test]
    fn client_exec_round_trips_through_protobuf() {
        let msg = ClientMessage::Request(ControlRequest::new(
            RequestId::new("req_1"),
            Command::Exec(ExecArgs {
                user: Some("m3kq7xj2a".to_owned()),
                execution_id: Some(ExecutionId::new("run-7")),
                session_id: None,
                executable: "/bin/echo".to_owned(),
                args: vec!["hi".to_owned()],
                cwd: None,
                env: vec![EnvVar {
                    key: "A".into(),
                    value: "b".into(),
                }],
                secret_env: vec![],
                stdin: true,
                attach: true,
                separate_stderr: false,
                timeout_millis: Some(5000),
                background: false,
                capture: None,
                graceful_signal: Some(Signal::Term),
                output_window_bytes: Some(2 << 20),
            }),
        ));
        let bytes = encode_client(&msg);
        let back = decode_client(&bytes).expect("decode");
        assert_eq!(back, msg);
    }

    #[test]
    fn secret_env_round_trips_and_no_debug_of_a_request_prints_it() {
        const VALUE: &str = "fake-secret-value-81c2";
        const KEY: &str = "PGPASSWORD";
        let secret_env = vec![SecretEnvVar {
            key: KEY.to_owned(),
            value: VALUE.to_owned(),
        }];
        let commands = [
            Command::Exec(ExecArgs {
                user: None,
                execution_id: None,
                session_id: None,
                executable: "/bin/true".to_owned(),
                args: vec![],
                cwd: None,
                env: vec![],
                secret_env: secret_env.clone(),
                stdin: false,
                attach: false,
                separate_stderr: false,
                timeout_millis: None,
                background: false,
                capture: None,
                graceful_signal: None,
                output_window_bytes: None,
            }),
            Command::OpenSession(OpenSessionArgs {
                pace_output: false,
                user: None,
                execution_id: None,
                shell: None,
                args: vec![],
                cwd: None,
                env: vec![],
                secret_env,
                cols: 80,
                rows: 24,
                term: None,
                mode: crate::SessionMode::Pipe,
            }),
        ];
        for command in commands {
            let msg = ClientMessage::Request(ControlRequest::new(RequestId::new("req_s"), command));
            let bytes = encode_client(&msg);
            assert_eq!(decode_client(&bytes).expect("decode"), msg);
            let on_wire = wire::ClientMessage::decode(bytes.as_slice()).expect("wire decode");
            for printed in [format!("{msg:?}"), format!("{on_wire:#?}")] {
                assert!(printed.contains("SecretEnvVar"), "{printed}");
                assert!(!printed.contains(VALUE), "Debug printed the value");
                assert!(!printed.contains(KEY), "Debug printed the name");
            }
        }
    }

    #[test]
    fn open_session_pipe_mode_round_trips_and_unspecified_reads_as_pty() {
        let msg = ClientMessage::Request(ControlRequest::new(
            RequestId::new("req_2"),
            Command::OpenSession(OpenSessionArgs {
                pace_output: false,
                user: Some("40031".to_owned()),
                execution_id: Some(ExecutionId::new("run-8")),
                shell: Some("codex".to_owned()),
                args: vec!["app-server".to_owned()],
                cwd: None,
                env: vec![],
                secret_env: vec![],
                cols: 0,
                rows: 0,
                term: None,
                mode: crate::SessionMode::Pipe,
            }),
        ));
        let bytes = encode_client(&msg);
        let back = decode_client(&bytes).expect("decode");
        assert_eq!(back, msg);

        // A pre-pipe client never sets the field: the wire default (0 = unspecified) is PTY.
        let wire_args = wire::OpenSessionArgs {
            pace_output: false,
            execution_id: None,
            shell: None,
            args: vec![],
            cwd: None,
            env: vec![],
            secret_env: vec![],
            cols: 80,
            rows: 24,
            term: None,
            mode: 0,
            user: None,
        };
        let args = OpenSessionArgs::try_from(wire_args).expect("decode");
        assert_eq!(args.mode, crate::SessionMode::Pty);
        assert_eq!(args.user, None);
    }

    #[test]
    fn session_summary_mode_round_trips() {
        let summary = SessionSummary {
            session_id: SessionId::new("sess_1"),
            process_id: ProcessId::new("proc_1"),
            pid: 42,
            cols: 0,
            rows: 0,
            execution_id: None,
            state: crate::SessionState::Running,
            exit_code: None,
            signal: None,
            started_at_micros: 7,
            first_journal_sequence: 0,
            next_journal_sequence: 3,
            mode: crate::SessionMode::Pipe,
        };
        let wire_summary = wire::SessionSummary::from(summary.clone());
        assert_eq!(wire_summary.mode, wire::SessionMode::Pipe as i32);
        let back = SessionSummary::try_from(wire_summary).expect("decode");
        assert_eq!(back, summary);
    }

    #[test]
    fn process_started_counts_round_trip_and_old_args_decode() {
        let started = ProcessStarted::new(
            7,
            7,
            false,
            "/bin/sh".to_owned(),
            &["withheld-marker-7f3a".to_owned(), String::new()],
            "/workspace".to_owned(),
            WallClockMicros(1),
        );
        let wire_started = wire::ProcessStarted::from(started.clone());
        assert!(wire_started.args.is_empty());
        assert_eq!(wire_started.arg_count, 2);
        assert_eq!(wire_started.arg_lengths, vec![20, 0]);
        let bytes = wire_started.encode_to_vec();
        assert!(
            !bytes
                .windows(b"withheld-marker-7f3a".len())
                .any(|w| w == b"withheld-marker-7f3a")
        );
        let back = ProcessStarted::from(wire::ProcessStarted::decode(bytes.as_slice()).expect("d"));
        assert_eq!(back, started);

        // An older daemon's message: argument text, no counts. It decodes as it was written, and
        // withholding gives the counts the new fields carry.
        let old = wire::ProcessStarted {
            pid: 7,
            pgid: 7,
            pidfd: false,
            executable: "/bin/sh".to_owned(),
            args: vec!["withheld-marker-7f3a".to_owned(), String::new()],
            cwd: "/workspace".to_owned(),
            started_at: 1,
            arg_count: 0,
            arg_lengths: vec![],
        };
        let mut decoded = ProcessStarted::from(old);
        assert!(decoded.withhold_args());
        assert_eq!(decoded, started);
    }

    #[test]
    fn server_event_io_chunk_round_trips_binary_safe() {
        let env = EventEnvelope {
            schema_version: SCHEMA_VERSION,
            event_id: EventId::new("evt_1"),
            runtime_id: RuntimeId::new("rt_1"),
            execution_id: Some(ExecutionId::new("run-7")),
            session_id: None,
            process_id: Some(ProcessId::new("proc_1")),
            request_id: None,
            sequence: Sequence(42),
            observed_at: WallClockMicros(1_700_000_000_000_000),
            monotonic_timestamp: MonotonicNanos(123),
            capture_method: CaptureMethod::Pipe,
            confidence: Confidence::Observed,
            payload: EventPayload::IoChunk(IoChunk {
                stream: StreamKind::Stdout,
                encoding: Encoding::Base64,
                byte_count: 5,
                stream_offset: StreamOffset(0),
                content: Some(Base64Bytes::new(vec![0u8, 0xff, b'a', 0, 0xfe])),
                artifact: None,
                transform: None,
                journal_sequence: Some(9),
            }),
        };
        let msg = ServerMessage::Event(env);
        let bytes = encode_server(&msg);
        let back = decode_server(&bytes).expect("decode");
        assert_eq!(back, msg);
    }

    #[test]
    fn client_stream_data_round_trips_binary_safe() {
        // Raw bytes including NUL and invalid UTF-8 must survive verbatim (no redaction path).
        let raw = vec![0u8, 0xff, b'a', 0x00, 0xfe, b'\n'];
        let msg =
            ClientMessage::Stream(StreamFrame::data(ChannelId::new("chan_7"), 42, raw.clone()));
        let bytes = encode_client(&msg);
        let back = decode_client(&bytes).expect("decode");
        assert_eq!(back, msg);
        match back {
            ClientMessage::Stream(StreamFrame {
                payload: StreamPayload::Data { data },
                seq,
                ..
            }) => {
                assert_eq!(data.as_slice(), raw.as_slice());
                assert_eq!(seq, 42);
            }
            other => panic!("expected stream data, got {other:?}"),
        }
    }

    #[test]
    fn server_stream_end_round_trips() {
        let msg = ServerMessage::Stream(StreamFrame::end(
            ChannelId::new("chan_8"),
            1,
            StreamEnd {
                exit_code: Some(7),
                signal: None,
                error: None,
            },
        ));
        let bytes = encode_server(&msg);
        assert_eq!(decode_server(&bytes).expect("decode"), msg);
    }

    #[test]
    fn a_lag_notice_and_the_spooled_replay_round_trip() {
        for after_sequence in [None, Some(Sequence(0)), Some(Sequence(41))] {
            let msg = ServerMessage::EventsLagged(EventsLagged {
                missed: 300,
                after_sequence,
                resent: 2,
                resent_all_critical: after_sequence.is_some(),
            });
            assert_eq!(decode_server(&encode_server(&msg)).expect("decode"), msg);
        }
        for command in [
            Command::EventsReplaySpooled,
            Command::EventsClaimSpooled { live_ack: false },
            Command::EventsClaimSpooled { live_ack: true },
            Command::EventsAckSpooled,
            Command::EventsAckLive {
                through_sequence: Sequence(41),
                lost: false,
            },
            Command::EventsAckLive {
                through_sequence: Sequence(0),
                lost: true,
            },
            Command::EventsMute,
        ] {
            let request =
                ClientMessage::Request(ControlRequest::new(RequestId::new("req_replay"), command));
            assert_eq!(
                decode_client(&encode_client(&request)).expect("decode"),
                request
            );
        }
        let reply = ServerMessage::Response(ControlResponse::ok_with(
            RequestId::new("req_replay"),
            CommandResult::SpooledEventsReplayed(SpooledEventsReplayed { events: 12 }),
        ));
        assert_eq!(
            decode_server(&encode_server(&reply)).expect("decode"),
            reply
        );
    }

    #[test]
    fn server_stream_window_update_round_trips() {
        let msg = ServerMessage::Stream(StreamFrame::window_update(
            ChannelId::new("chan_9"),
            2,
            4096,
        ));
        let bytes = encode_server(&msg);
        assert_eq!(decode_server(&bytes).expect("decode"), msg);
    }

    #[test]
    fn a_trace_context_round_trips_and_an_old_request_has_none() {
        let traced = ClientMessage::Request(
            ControlRequest::new(RequestId::new("req_t"), Command::RuntimeHealth).with_trace(
                TraceContext {
                    traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                        .to_owned(),
                    tracestate: "congo=t61rcWkgMzE".to_owned(),
                },
            ),
        );
        let bytes = encode_client(&traced);
        assert_eq!(decode_client(&bytes).expect("decode"), traced);

        // A client from before the field sends no field 4.
        let old = encode_client(&ClientMessage::Request(ControlRequest::new(
            RequestId::new("req_o"),
            Command::RuntimeHealth,
        )));
        let Ok(ClientMessage::Request(request)) = decode_client(&old) else {
            panic!("decode");
        };
        assert_eq!(request.trace, None);

        // An empty traceparent is no trace.
        let empty = wire::ClientMessage {
            message: Some(wire::client_message::Message::Request(Box::new(
                wire::ControlRequest {
                    schema_version: crate::SCHEMA_VERSION,
                    request_id: "req_e".to_owned(),
                    command: Some(wire::Command {
                        command: Some(wire::command::Command::RuntimeHealth(wire::Empty {})),
                    }),
                    trace: Some(wire::TraceContext::default()),
                },
            ))),
        }
        .encode_to_vec();
        let Ok(ClientMessage::Request(request)) = decode_client(&empty) else {
            panic!("decode");
        };
        assert_eq!(request.trace, None);
    }

    /// A daemon from before the field skips it: the bytes decode as the same request without it.
    #[test]
    fn a_decoder_without_the_field_skips_it() {
        #[derive(Clone, PartialEq, prost::Message)]
        struct OldControlRequest {
            #[prost(uint32, tag = "1")]
            schema_version: u32,
            #[prost(string, tag = "2")]
            request_id: String,
            #[prost(message, optional, tag = "3")]
            command: Option<wire::Command>,
        }
        let traced = wire::ControlRequest::from(
            ControlRequest::new(RequestId::new("req_t"), Command::RuntimeHealth).with_trace(
                TraceContext {
                    traceparent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                        .to_owned(),
                    tracestate: String::new(),
                },
            ),
        )
        .encode_to_vec();
        let old = OldControlRequest::decode(traced.as_slice()).expect("old decode");
        assert_eq!(old.request_id, "req_t");
        assert!(old.command.is_some());
    }

    #[test]
    fn bind_mount_command_round_trips() {
        let msg = ClientMessage::Request(ControlRequest::new(
            RequestId::new("req_b"),
            Command::BindMount {
                mount_path: "/workspace/repo".to_owned(),
                subpath: "wt-1ba1c80a".to_owned(),
            },
        ));
        let bytes = encode_client(&msg);
        assert_eq!(decode_client(&bytes).expect("decode"), msg);
    }

    /// `capture.flush` carried `Empty` before it had arguments. The bytes an older client sends
    /// (an empty submessage at field 29) decode as a suspend flush with no deadline, and a
    /// status report from an older daemon decodes with `pending_bytes` 0.
    #[test]
    fn an_empty_capture_flush_is_a_suspend_flush() {
        let old = wire::ClientMessage {
            message: Some(wire::client_message::Message::Request(Box::new(
                wire::ControlRequest {
                    schema_version: crate::SCHEMA_VERSION,
                    request_id: "req_old".to_owned(),
                    command: Some(wire::Command {
                        command: Some(wire::command::Command::CaptureFlush(
                            wire::CaptureFlushArgs::default(),
                        )),
                    }),
                    trace: None,
                },
            ))),
        }
        .encode_to_vec();
        let Ok(ClientMessage::Request(request)) = decode_client(&old) else {
            panic!("decode");
        };
        assert_eq!(
            request.command,
            Command::CaptureFlush {
                kind: CaptureFlushKind::Suspend,
                deadline_ms: None,
                grace_ms: None,
            }
        );
        let unknown = wire::CaptureFlushArgs {
            kind: 7,
            deadline_ms: None,
            grace_ms: None,
        };
        assert!(capture_flush_kind(unknown.kind).is_err());
    }

    /// A status report from a daemon that predates `complete` decodes as not complete, with no
    /// reason: a control plane reading it never takes it for saved.
    #[test]
    fn a_status_report_without_complete_is_not_complete() {
        let old = wire::ResponseOutcome {
            outcome: Some(wire::response_outcome::Outcome::Ok(wire::CommandResult {
                result: Some(wire::command_result::Result::CaptureStatus(Box::default())),
            })),
        };
        let Ok(ResponseOutcome::Ok {
            result: Some(CommandResult::CaptureStatus(report)),
        }) = ResponseOutcome::try_from(old)
        else {
            panic!("decode");
        };
        assert_eq!(report.pending, 0);
        assert!(!report.complete);
        assert_eq!(report.incomplete_reason, None);
    }

    #[test]
    fn capture_commands_and_results_round_trip() {
        for command in [
            Command::CaptureNow {
                kind: CaptureKind::Checkpoint,
            },
            Command::CaptureFlush {
                kind: CaptureFlushKind::Suspend,
                deadline_ms: None,
                grace_ms: None,
            },
            Command::CaptureFlush {
                kind: CaptureFlushKind::Final,
                deadline_ms: Some(90_000),
                grace_ms: Some(5_000),
            },
            Command::CaptureStatus,
            Command::LeaseEpoch,
            Command::CaptureReplan,
        ] {
            let msg = ClientMessage::Request(ControlRequest::new(RequestId::new("req_c"), command));
            let bytes = encode_client(&msg);
            assert_eq!(decode_client(&bytes).expect("decode"), msg);
        }
        for result in [
            CommandResult::CaptureStaged(CaptureStaged {
                n: 3,
                capture_id: "abc".to_owned(),
                kind: CaptureKind::Final,
                unchanged: false,
                repositories: vec![CaptureRepositoryStaged {
                    name: "api".to_owned(),
                    path: "/workspace/repo/api".to_owned(),
                    worktree_id: "wt-api".to_owned(),
                    n: Some(8),
                    capture_id: Some("def".to_owned()),
                    unchanged: true,
                    error: None,
                }],
            }),
            CommandResult::CaptureStatus(Box::new(CaptureStatusReport {
                epoch: 2,
                worktree_id: "wt".to_owned(),
                head_n: Some(3),
                pending: 1,
                staged_bytes: 10,
                uploaded_objects: 4,
                uploaded_bytes: 500,
                registered: 3,
                fenced: false,
                paused: true,
                last_snap_unix_ms: None,
                refused: vec![CaptureClass::Bulk],
                pending_bulk: 1,
                pending_bytes: 812_000_000,
                complete: false,
                incomplete_reason: Some("deadline".to_owned()),
                unreadable: Some(2),
                carried: Some(1),
                unreadable_paths: vec!["tree/un".to_owned(), "tree/pgdata".to_owned()],
                register_refused: Some("missing-objects".to_owned()),
                register_refused_n: Some(3),
                register_missing: vec!["captures/wt/2/packs/abc".to_owned()],
                register_refusals: Some(2),
                repairing: true,
                bulk_building: true,
                snaps: vec![
                    CaptureClassSnaps {
                        class: CaptureClass::Small,
                        snaps_failed: 7,
                        last_snap_error: Some("worktree metadata x: I/O error".to_owned()),
                        snap_failing_since_unix_ms: Some(1_790_000_000_000),
                    },
                    CaptureClassSnaps {
                        class: CaptureClass::Bulk,
                        snaps_failed: 0,
                        last_snap_error: None,
                        snap_failing_since_unix_ms: None,
                    },
                ],
                launch: Some("launch-1".to_owned()),
                boot_id: Some("0123456789abcdef0123456789abcdef".to_owned()),
                boot_generation: Some(2),
                observation: Some(41),
                owner_map: true,
                roots: vec![],
                overdue: Some(CaptureOverdue {
                    step: "small snap › git cat-file --batch-check".to_owned(),
                    started_unix_ms: 1_790_000_000_000,
                    running_ms: 1_020_000,
                    bound_ms: 120_000,
                }),
            })),
            CommandResult::CaptureStatus(Box::new(CaptureStatusReport {
                epoch: 2,
                worktree_id: "wt".to_owned(),
                head_n: Some(9),
                pending: 0,
                staged_bytes: 0,
                uploaded_objects: 40,
                uploaded_bytes: 5_000,
                registered: 9,
                fenced: false,
                paused: false,
                last_snap_unix_ms: Some(1),
                refused: vec![],
                pending_bulk: 0,
                pending_bytes: 0,
                complete: true,
                incomplete_reason: None,
                unreadable: None,
                carried: None,
                unreadable_paths: vec![],
                register_refused: None,
                register_refused_n: None,
                register_missing: vec![],
                register_refusals: Some(0),
                repairing: false,
                bulk_building: false,
                snaps: vec![],
                launch: None,
                boot_id: None,
                boot_generation: None,
                observation: None,
                overdue: None,
                owner_map: false,
                roots: vec![],
            })),
            CommandResult::LeaseEpoch(LeaseEpochReport {
                epoch: 2,
                worktree_id: "wt".to_owned(),
                fenced: true,
            }),
            CommandResult::CaptureReplanned(CaptureReplanned {
                worktree_id: "wt-real".to_owned(),
                epoch: 1,
                head_n: Some(4),
                head_capture_id: Some("abc".to_owned()),
                files_written: 9,
                bytes_written: 212_994,
                files_skipped: 418,
                bytes_skipped: 1_512_825,
                removed: 2,
                unchanged: false,
                repositories: vec![CaptureRepositoryReplanned {
                    name: "notes".to_owned(),
                    path: "/workspace/repos/notes".to_owned(),
                    worktree_id: "wt-notes".to_owned(),
                    epoch: 1,
                    outcome: CaptureRepositoryOutcome::Failed,
                    head_n: None,
                    head_capture_id: None,
                    error_code: Some("not_a_repository".to_owned()),
                    error: Some("it holds files and no .git".to_owned()),
                }],
            }),
            CommandResult::CaptureReplanned(CaptureReplanned {
                worktree_id: "wt-real".to_owned(),
                epoch: 1,
                head_n: None,
                head_capture_id: None,
                files_written: 0,
                bytes_written: 0,
                files_skipped: 0,
                bytes_skipped: 0,
                removed: 0,
                unchanged: true,
                repositories: vec![],
            }),
        ] {
            let msg =
                ServerMessage::Response(ControlResponse::ok_with(RequestId::new("req_c"), result));
            let bytes = encode_server(&msg);
            assert_eq!(decode_server(&bytes).expect("decode"), msg);
        }
    }

    #[test]
    fn attach_session_command_round_trips() {
        let msg = ClientMessage::Request(ControlRequest::new(
            RequestId::new("req_a"),
            Command::AttachSession(AttachSessionArgs {
                from_sequence: None,
                session_id: SessionId::new("ses_1"),
                mode: AttachMode::Interactive,
                output_window_bytes: Some(1 << 20),
            }),
        ));
        let bytes = encode_client(&msg);
        assert_eq!(decode_client(&bytes).expect("decode"), msg);
    }

    #[test]
    fn open_forward_command_and_result_round_trip() {
        let msg = ClientMessage::Request(ControlRequest::new(
            RequestId::new("req_f"),
            Command::OpenForward(OpenForwardArgs {
                host: "127.0.0.1".to_owned(),
                port: 8000,
                execution_id: Some(ExecutionId::new("run-1")),
                protocol: ForwardProtocol::Udp,
                dedicated: true,
                owner_session_id: Some(SessionId::new("sess_1")),
                output_window_bytes: Some(512 * 1024),
            }),
        ));
        let bytes = encode_client(&msg);
        assert_eq!(decode_client(&bytes).expect("decode"), msg);

        let result = ServerMessage::Response(ControlResponse::ok_with(
            RequestId::new("req_f"),
            CommandResult::ForwardOpened(ForwardOpened {
                channel_id: ChannelId::new("chan_f"),
                bound_session_id: Some(SessionId::new("sess_1")),
            }),
        ));
        let rbytes = encode_server(&result);
        assert_eq!(decode_server(&rbytes).expect("decode"), result);
    }

    #[test]
    fn open_sftp_command_and_result_round_trip() {
        let msg = ClientMessage::Request(ControlRequest::new(
            RequestId::new("req_s"),
            Command::OpenSftp(OpenSftpArgs {
                execution_id: None,
                cwd: Some("/work".to_owned()),
                user: Some("mbob".to_owned()),
                output_window_bytes: Some(64 * 1024),
            }),
        ));
        let bytes = encode_client(&msg);
        assert_eq!(decode_client(&bytes).expect("decode"), msg);

        let result = ServerMessage::Response(ControlResponse::ok_with(
            RequestId::new("req_s"),
            CommandResult::SftpOpened(SftpOpened {
                channel_id: ChannelId::new("chan_s"),
            }),
        ));
        let rbytes = encode_server(&result);
        assert_eq!(decode_server(&rbytes).expect("decode"), result);
    }

    #[test]
    fn server_error_response_round_trips() {
        let msg = ServerMessage::Response(ControlResponse::error(
            RequestId::new("req_2"),
            ControlError::invalid_argument("bad cwd"),
        ));
        let bytes = encode_server(&msg);
        assert_eq!(decode_server(&bytes).expect("decode"), msg);
    }

    /// In-repo fuzz harness (plan §22 Phase 7): the control-protocol decoders are the untrusted
    /// attack surface. Hammer them with a seeded budget of random and bit-flipped-valid inputs; a
    /// panic (or abort) here fails the test. Deeper fuzzing lives in `fuzz/` (cargo-fuzz).
    #[test]
    fn decoders_never_panic_on_arbitrary_input() {
        let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        // a) Purely random buffers of varying length.
        for _ in 0..30_000 {
            let len = (next() % 600) as usize;
            let buf: Vec<u8> = (0..len).map(|_| (next() & 0xff) as u8).collect();
            let _ = decode_client(&buf);
            let _ = decode_server(&buf);
            let _ = decode_event(&buf);
        }

        // b) Bit-flipped near-valid messages (exercise structured-but-corrupt inputs).
        let valid = encode_client(&ClientMessage::Request(ControlRequest::new(
            RequestId::new("r"),
            Command::RuntimeHealth,
        )));
        for _ in 0..30_000 {
            let mut buf = valid.clone();
            if !buf.is_empty() {
                let idx = (next() as usize) % buf.len();
                buf[idx] ^= 1u8 << (next() % 8);
            }
            let _ = decode_client(&buf);
            let _ = decode_server(&buf);
            let _ = decode_event(&buf);
        }
    }
}
