//! The runtime composition root and control dispatch.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use sealant_control::{ConnHandle, ControlService, EventSubscription};
use sealant_eventlog::{FsyncPolicy, Spool, SpoolConfig};
use sealant_fs::snapshot::SnapshotConfig;
use sealant_fs::{ActiveExecutions, FilesystemConfig, FilesystemRuntime};
use sealant_network::owner::refusal_error;
use sealant_network::{ForwardOwner, ForwardRuntime, NetworkConfig, NetworkRuntime};
use sealant_process::{AttachSink, ProcessRegistry, ProcessRuntime, SftpRuntime};
use sealant_protocol::{
    Capabilities, ChannelId, Command, CommandResult, Confidence, ControlError, ControlRequest,
    ControlResponse, EventEnvelope, EventPayload, ExecutionId, Feature, FeatureMatrix,
    FeatureState, ForwardBindingRefusal, ForwardOpened, ForwardProtocol, HealthReport, NetworkMode,
    ProcessAttached, ProcessId, ProcessList, ProcessState, ResponseOutcome, RuntimeHeartbeat,
    RuntimeMetrics, RuntimeState, RuntimeStateChanged, SCHEMA_VERSION, ServerMessage, SftpOpened,
    ShutdownAccepted, Signal, SpooledEventsReplayed, StreamAttached,
};
use sealant_pty::{SessionRegistry, SessionRuntime};
use sealant_runtime_core::{Clock, IdGenerator, Redactor, RuntimeConfig, RuntimeStatus};
use sealant_telemetry::{Correlation, EventBus};
use tokio::sync::broadcast;
use tracing::Instrument as _;

use crate::shutdown::ShutdownSignal;

/// Daemon build version.
pub const DAEMON_VERSION: &str = env!("CARGO_PKG_VERSION");

/// What this daemon can do beyond the protocol schema, by name ([`Capabilities::supports`]):
///
/// - `channel.output-window.v1`: `exec` (attached), `attachSession`, `openForward` and `openSftp`
///   take `outputWindowBytes`, which paces what the daemon sends on the channel by the client's
///   credits ([`sealant_runtime_core::OutputWindow`]): it sends at most that many bytes, plus one
///   frame, that the client has not granted back with a window update on the channel. Only the
///   channel's own pump waits for them; the connection's reader, its other channels and its
///   requests never do, and a session's PTY and journal never do, unless the session was opened
///   with `paceOutput` (`session.pace-output.v1`). An attached exec's channel waits for its
///   credits after the process exits too, for as long as the channel and its connection live; a
///   `killProcess` of the exited exec gives up on the rest. A channel opened without it is paced
///   as before.
/// - `dotfiles.user`: the dotfiles applier runs as a given user into their home through
///   `dotfiles.apply`, which answers once the files are applied and runs `./install.sh` after
///   them as a managed process of that user.
/// - `exec.attach-stdin.v1`: an attached `exec` with `stdin` takes its input from its channel:
///   each data frame the client writes on it goes to the process's stdin, in order, and the
///   client's `End` closes it. A daemon without it drops what is written on the channel.
/// - `exec.attach-stdin-window.v1`: that channel's input is paced by credits. The daemon grants
///   [`STDIN_WINDOW`] with a window update on the channel before the exec's answer, and grants
///   each frame's credits back once the process has read it; a data frame of `n` bytes costs
///   `max(n, STDIN_FRAME_COST)`. A client that stays within its credits never holds the
///   connection's reader, however long the process leaves its input unread, and the process is
///   never closed for it. One that ignores them meets the stall rule
///   ([`sealant_control::INBOUND_STALL`]).
/// - `exec.attach-stderr.v1`: an attached `exec` with `separateStderr` streams stderr on a
///   read-only channel of its own (`stderrChannelId`), which ends before the output channel's
///   `End` with the exit. A daemon without it mixes stderr into the output channel.
/// - `exec.user`: `exec` and `openSession` take a `user` ([`sealant_process::identity`]).
/// - `forward.owner`: `openForward` takes `ownerSessionId` and opens only once that session's
///   processes, and no other, hold the connection's far end ([`sealant_network::owner`]),
///   echoing the session in `boundSessionId`. Every session leader, and every `exec` that names
///   a running session it runs as the same user as, carries the session's secret marker in
///   `SEALANT_SESSION_MARKER`.
/// - `process.secret-env.v1`: `exec` and `openSession` (PTY and pipe, as a person too) take
///   `secretEnv`, variables for the process they start and no other
///   ([`sealant_process::secret_env`]): each value is masked in everything recorded of that
///   process (its output, a session's input and journal, the spool) until its readers end; a
///   refused entry starts nothing. A daemon without it ignores the field, so a client sends it
///   only to one that names it.
/// - `events.mute.v1`: `events.mute` sends the connection no more events, as a dedicated forward's
///   is; refused on a connection that asked for the spool, and a muted one is refused the spool.
/// - `events.lagged.v1`: a connection that falls behind the event stream gets an `EventsLagged`
///   notice where it missed events, then the critical ones among them the bus still keeps
///   ([`sealant_telemetry::Subscription`]).
/// - `events.spool-replay.v1`: `events.replaySpooled` sends what an earlier run spooled and no
///   client received ([`sealant_telemetry::EventBus::claim_backlog`]), and what this run spooled
///   while no connection that asks for the spool was open.
/// - `events.spool-ack.v1`: `events.claimSpooled` sends the same, and keeps it spooled until the
///   connection sends `events.ackSpooled`; one that closes first hands it back.
/// - `events.live-ack.v1`: `events.claimSpooled` with `liveAck` makes the connection a live sink
///   ([`sealant_telemetry::EventBus::live_sink`]): a live event sent to it stays spooled until
///   it says, with `events.ackLive`, that it stored it, and goes to the next claim if it closes
///   first.
///
/// The three `events.*spool*` and `events.live-ack.v1` names ([`SPOOL_SUPPORTS`]) are reported
/// only while the daemon spools events: a spool directory is set and opened.
/// - `session.pace-output.v1`: `openSession` takes `paceOutput` for a PTY session one reader
///   owns, such as an SSH terminal: the daemon stops reading the terminal while the session's
///   slowest attachment is a bounded amount behind (a quarter of a journal segment, at most
///   4 MiB), so the leader waits in its writes and no attachment falls past the journal. Before
///   the first attach the hold is at the journal's start; it lifts once every attachment has
///   gone, the session is closed or its leader exits. The session belongs to the connection that
///   opened it and is closed when that connection ends. A session opened without it never waits
///   for its readers and outlives every connection.
/// - `sftp.user`: `openSftp` takes a `user` too: the `sftp-server` runs as them, admitted as for
///   `exec`.
/// - `restore.owner_map`: a capture restore takes an owner map (`SEALANT_CAPTURE_OWNER_MAP`),
///   gives each person's saved directory to their uid and the worktree to the group
///   ([`sealant_capture::owners`]), and sets the group's default ACLs at preparation.
///
/// `sealantd capabilities --json` prints the whole list without booting: what a daemon that
/// spools reports.
pub const SUPPORTS: &[&str] = &[
    "channel.output-window.v1",
    "dotfiles.user",
    "events.lagged.v1",
    "events.live-ack.v1",
    "events.mute.v1",
    "events.spool-ack.v1",
    "events.spool-replay.v1",
    "exec.attach-stderr.v1",
    "exec.attach-stdin-window.v1",
    "exec.attach-stdin.v1",
    "exec.user",
    "forward.owner",
    "process.secret-env.v1",
    "restore.owner_map",
    "session.pace-output.v1",
    "sftp.user",
];

/// The [`SUPPORTS`] names that hold only while the daemon spools events.
pub const SPOOL_SUPPORTS: &[&str] = &[
    "events.live-ack.v1",
    "events.spool-ack.v1",
    "events.spool-replay.v1",
];

/// The prefix of the closer key under which a connection holds its live sink, followed by the
/// sink's number in [`Runtime`]'s `live_sinks`.
const LIVE_SINK: &str = "live-sink:";

/// The degradation a daemon reports while its working directory is not there to watch yet (a
/// standby before its bind).
pub const FS_WATCH_WAITING: &str = "filesystem-watch-waiting";

/// The degradation a daemon reports when its filesystem watch could not start.
pub const FS_WATCH_FAILED: &str = "filesystem-watch-failed";

/// The prefix of the closer key under which a connection holds a paced session it opened,
/// followed by the session's id: the session closes with the connection.
const OWNED_SESSION: &str = "owned-session:";

/// The closer key under which a connection holds an `events.claimSpooled` claim. Channel ids
/// the daemon mints never take it.
const HELD_SPOOL_CLAIM: &str = "spool-claim";

/// The closer key under which a connection that asked for the spool holds its
/// [`sealant_telemetry::Sink`].
const SPOOL_SINK: &str = "spool-sink";

/// The environment entry a test marks its processes with, to narrow a sweep to them.
pub const SWEEP_MARK_ENV: &str = "SEALANTD_SWEEP_MARK";

/// A mark no process holds.
fn new_unit_mark() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// The exit code of a daemon whose final capture flush did not complete (`EX_TEMPFAIL`): what
/// is on this disk is not all registered, and the staging directory is left as it is.
pub const EXIT_CAPTURE_INCOMPLETE: u8 = 75;

/// The exit code of a recovery boot (`sealantd boot --recovery`) on a disk that was never
/// materialized (`EX_PROTOCOL`, 76): the daemon before it died before its first materialize
/// completed, and nothing there is work product. Only after [`crate::boot::capture::never_materialized`]
/// verified it: the worktree absent or empty but for the daemon's own lock file — no materialize
/// record, no staging, no capture state, no repository, no file. Capture starts right after the
/// materialize and before any user code (cross-repo decision 8), so no user code ever ran on
/// such a disk, and the platform may release it. Anything else a recovery cannot save stays
/// [`EXIT_CAPTURE_INCOMPLETE`].
///
/// Also the exit of a standby no session claimed and no writer was admitted on
/// ([`crate::unclaimed`], Docker end to end, round 8, F7): its final flush answers nothing to
/// save and the daemon ends at once with 76, and a recovery boot on its disk exits 76 before it
/// dials the channel (`sealantd boot: nothing to save: a standby no session claimed (…)`).
pub const EXIT_NOTHING_TO_SAVE: u8 = 76;

/// The exit code of a boot refused because its capture store cannot hold what a capture holds
/// (`EX_CONFIG`, 78): the registrar's `plan.get` does not list every manifest feature this
/// daemon writes (`git_trees`, `raw_names`, …), so every capture over it — the periodic ones a
/// hard crash is picked up from as much as the final one — would restore less than the disk
/// held (decision 16; review 2026-09-28, fifth pass, #5). Refused right after `plan.get`, before
/// the materialize: nothing on the disk was written by this boot, no dotfiles, lifecycle step,
/// harness, exec or session ran, and nothing is saved. A disk that already held work (a daemon
/// restarting on its own staging) still holds it, untouched: the platform keeps it as for any
/// exit it does not know to be complete. A recovery boot is never refused for this (it admits
/// no writer); its final flush says incomplete and it exits [`EXIT_CAPTURE_INCOMPLETE`].
pub const EXIT_STORE_UNFIT: u8 = 78;

/// Collect the values captured I/O must redact (plan §18): the values of secret-looking env vars
/// plus every launcher-provided secret literal, whatever its name.
fn secret_env_values(config: &RuntimeConfig) -> Vec<String> {
    const MARKERS: &[&str] = &[
        "TOKEN",
        "SECRET",
        "PASSWORD",
        "PASSWD",
        "APIKEY",
        "CREDENTIAL",
    ];
    config
        .child_env
        .iter()
        .filter(|var| {
            let key = var.key.to_ascii_uppercase();
            MARKERS.iter().any(|m| key.contains(m)) || key.ends_with("_KEY") || key == "KEY"
        })
        .map(|var| var.value.clone())
        .chain(config.redact_literals.iter().cloned())
        .collect()
}

/// Initial feature states, derived from configuration rather than hardcoded: a disabled
/// filesystem watcher must be visible as disabled in health, not reported as live.
fn default_feature_states(config: &RuntimeConfig) -> HashMap<Feature, bool> {
    HashMap::from([
        (Feature::FilesystemDiffing, config.watch_filesystem),
        (Feature::LiveFilesystemWatching, config.watch_filesystem),
        (Feature::NetworkCollection, false),
        (Feature::PayloadCapture, false),
        (Feature::VerboseIoCapture, true),
        (Feature::ResourceSampling, false),
    ])
}

/// Build the event bus: durable (spool-backed) when a spool directory is configured, otherwise a
/// direct broadcast bus. Falls back to direct mode if the spool cannot be opened.
fn build_bus(
    config: &Arc<RuntimeConfig>,
    clock: &Arc<Clock>,
    idgen: &Arc<IdGenerator>,
) -> Arc<EventBus> {
    let capacity = usize::try_from(config.limits.event_queue_capacity).unwrap_or(4096);
    let direct = || {
        Arc::new(EventBus::new(
            config.runtime_id.clone(),
            clock.clone(),
            idgen.clone(),
            capacity,
        ))
    };
    let Some(dir) = &config.spool_dir else {
        return direct();
    };
    let spool_config = SpoolConfig {
        dir: dir.clone(),
        segment_bytes: (config.limits.spool_limit_bytes / 8).clamp(1 << 20, 64 << 20),
        disk_limit_bytes: config.limits.spool_limit_bytes,
        max_payload_bytes: config.limits.max_frame_bytes,
        fsync: FsyncPolicy::Never,
    };
    match Spool::open(spool_config) {
        Ok(spool) => Arc::new(EventBus::durable(
            config.runtime_id.clone(),
            clock.clone(),
            idgen.clone(),
            capacity,
            spool,
            Duration::from_millis(1000),
        )),
        Err(error) => {
            tracing::warn!(%error, dir = %dir.display(), "spool open failed; telemetry durability disabled");
            direct()
        }
    }
}

/// The composed runtime. Shared via `Arc` and used as the control service.
/// How long an exec or session still counts as running after it ends, for filesystem attribution.
const EXECUTION_HOLD_LINGER: Duration = Duration::from_millis(250);

/// The credits a client may spend on an attached exec's stdin before the process has read any
/// of it (`exec.attach-stdin-window.v1`).
pub const STDIN_WINDOW: u64 = 1 << 20;

/// The fewest credits one data frame on an attached exec's stdin costs, so a client within its
/// credits never sends more frames than the feeder holds, and one that ignores them fills it
/// with few frames.
pub const STDIN_FRAME_COST: u64 = 8 * 1024;

/// The credits one stdin data frame of `len` bytes costs.
fn stdin_frame_cost(len: usize) -> u64 {
    (len as u64).max(STDIN_FRAME_COST)
}

/// Frames an attached exec's stdin feeder holds: a full window's worth, and its `End`.
const STDIN_FEED_FRAMES: usize = (STDIN_WINDOW / STDIN_FRAME_COST) as usize + 1;

#[derive(Debug)]
pub struct Runtime {
    config: Arc<RuntimeConfig>,
    clock: Arc<Clock>,
    idgen: Arc<IdGenerator>,
    status: Arc<RuntimeStatus>,
    bus: Arc<EventBus>,
    processes: ProcessRuntime,
    sessions: SessionRuntime,
    filesystem: Arc<FilesystemRuntime>,
    /// The executions running now, which decide the execution a filesystem event names: execs,
    /// sessions and started executions enter it once admitted and leave it when they end.
    fs_execution: Arc<ActiveExecutions>,
    network: Arc<NetworkRuntime>,
    forwards: Arc<ForwardRuntime>,
    sftp: Arc<SftpRuntime>,
    binds: Arc<crate::binds::BindRuntime>,
    /// The capture engine (ADR-0015), installed by boot once the harness is running.
    capture: std::sync::OnceLock<Arc<crate::capture::CaptureRuntime>>,
    extra_env: Arc<Mutex<Vec<(String, String)>>>,
    shutdown: Arc<ShutdownSignal>,
    /// A final capture flush began: the executor is ending, and no new process, exec, session
    /// or SFTP bridge is admitted, ever again.
    admission_closed: AtomicBool,
    /// One final capture flush at a time (the signal listener's, a control command's, and the
    /// boot supervisor's after the harness exits can overlap).
    final_lock: tokio::sync::Mutex<()>,
    /// Narrows the final flush's sweep of processes outside the managed groups to those whose
    /// environment holds `SEALANTD_SWEEP_MARK=<mark>`. `None` in a daemon: the sweep takes
    /// every process in its scope ([`crate::sweep`]). Unit tests share one process, and every
    /// runtime in it would take every other's processes, so a unit test's runtime starts with
    /// a mark nobody holds.
    sweep_mark: Mutex<Option<String>>,
    /// The sweep's scope as a test sets it (`None`: [`crate::sweep::Scope::detect`]).
    sweep_scope: Mutex<Option<crate::sweep::Scope>>,
    /// Where the host's agent names its helpers (`SEALANT_SWEEP_EXEMPT_FILE`): set, a daemon
    /// that is not PID 1 of its PID namespace sweeps the machine ([`crate::sweep::Scope::Machine`])
    /// and spares exactly those.
    sweep_exempt_file: Mutex<Option<std::path::PathBuf>>,
    /// Admission was closed from the start: a recovery boot, whose disk the daemon before it
    /// wrote — and whose orphans that daemon left, where it could not keep them.
    recovery: AtomicBool,
    /// The spooled events an `events.claimSpooled` sent, kept spooled until its connection sends
    /// `events.ackSpooled`. The connection's closer ([`HELD_SPOOL_CLAIM`]) drops it, which hands
    /// them back for the next ask.
    held_spool_claim: Arc<Mutex<Option<sealant_telemetry::BacklogClaim>>>,
    /// The live sinks connections hold, by number. A connection's closer ([`LIVE_SINK`]) drops
    /// its own, which hands what it never acked to the next claim.
    live_sinks: Arc<Mutex<HashMap<u64, sealant_telemetry::LiveSink>>>,
    /// The number the next live sink takes.
    next_live_sink: AtomicU64,
    /// The last quiesce's outcome (`None`: none ran; `Some(None)`: every writer stopped). A
    /// final flush asked again after one that stopped every writer does not quiesce again:
    /// admission is closed, and nothing is left to stop.
    quiesced: Mutex<Option<Option<&'static str>>>,
    /// Quiesces run (test observability).
    quiesces: std::sync::atomic::AtomicU64,
    /// Whether the last final flush this daemon ran to its end answered complete (`None`: none
    /// has). The exit decision reads this, never the live status: a final flush queued behind
    /// the daemon's own resets that to `in-progress` the moment it begins (Docker end to end,
    /// round 5: a sealed, complete executor exited 75 in the same millisecond).
    last_final: Mutex<Option<bool>>,
    /// When a shutdown's final flush must be done by ([`RuntimeConfig::shutdown_final_deadline_ms`]
    /// after the shutdown began): set once, by the first shutdown. `None` while no shutdown
    /// began, or without a configured deadline.
    shutdown_cutoff: tokio::sync::watch::Sender<Option<Instant>>,
    features: Mutex<HashMap<Feature, bool>>,
    pidfd_supported: bool,
    /// `PR_SET_CHILD_SUBREAPER` took effect: an orphan of anything sealantd started stays its
    /// descendant, which the final capture's sweep relies on outside a PID namespace of its own.
    subreaper: AtomicBool,
    /// The workspace's own Docker daemon, whose containers the final capture stops
    /// ([`crate::docker`]). Set by boot; none by default.
    workspace_docker: Mutex<Option<crate::docker::DockerEndpoint>>,
    /// The workspace Docker daemon this daemon runs itself (a microVM guest's `dockerd`):
    /// spared by the final capture until its containers are stopped the second time, then
    /// stopped. None by default.
    docker_service: Mutex<Option<ServiceProcess>>,
}

/// A daemon sealantd started for the workspace and stops last ([`Runtime::start_docker_service`]).
#[derive(Debug)]
struct ServiceProcess {
    pid: i32,
    child: tokio::process::Child,
    _gate: sealant_process::spawn::SpawnedPid,
}

impl Runtime {
    /// Build the runtime from validated configuration.
    #[must_use]
    pub fn new(config: RuntimeConfig, shutdown: Arc<ShutdownSignal>) -> Arc<Self> {
        // Every span this daemon exports names the runtime (and the workspace, when known).
        sealant_observability::tag("sealant.runtime_id", config.runtime_id.as_str());
        if let Some(workspace_id) = &config.workspace_id {
            sealant_observability::tag("sealant.workspace_id", workspace_id.clone());
        }
        let config = Arc::new(config);
        let clock = Arc::new(Clock::new());
        let idgen = Arc::new(IdGenerator::new(&config.runtime_id));
        let status = Arc::new(RuntimeStatus::new());
        let bus = build_bus(&config, &clock, &idgen);
        let extra_env = Arc::new(Mutex::new(Vec::new()));
        // Redact the values of secret-looking env vars from captured I/O (plan §18).
        let redactor = Arc::new(Redactor::new(secret_env_values(&config)));
        // What goes to Sentry is masked with the same secrets as recorded output.
        sealant_observability::scrub::set_redactor(redactor.clone());
        let processes = ProcessRuntime {
            registry: Arc::new(ProcessRegistry::new()),
            bus: bus.clone(),
            idgen: idgen.clone(),
            status: status.clone(),
            clock: clock.clone(),
            config: config.clone(),
            extra_env: extra_env.clone(),
            redactor: redactor.clone(),
        };
        let sessions = SessionRuntime {
            registry: Arc::new(SessionRegistry::new()),
            bus: bus.clone(),
            idgen: idgen.clone(),
            status: status.clone(),
            clock: clock.clone(),
            config: config.clone(),
            extra_env: extra_env.clone(),
            redactor: redactor.clone(),
        };
        let fs_execution = ActiveExecutions::new(config.default_execution_id.clone());
        let filesystem = Arc::new(FilesystemRuntime::new(
            bus.clone(),
            FilesystemConfig {
                root: config.workspace_root.clone(),
                snapshot: SnapshotConfig::default(),
                execution: fs_execution.clone(),
            },
        ));
        let network = Arc::new(NetworkRuntime::new(
            bus.clone(),
            NetworkConfig {
                mode: config.network_mode,
                execution_id: config.default_execution_id.clone(),
            },
        ));
        // Become a child subreaper so double-forked orphans reparent here (and the reaper can
        // collect them). Harmless and idempotent; a no-op off Linux.
        let subreaper = sealant_process::platform::set_child_subreaper();
        // Defense in depth: children can never escalate via setuid binaries (plan §18), except in
        // a per-person executor, where every person has sudo by design (Mend's ADR 0016).
        if config.no_new_privileges && sealant_process::platform::set_no_new_privs() {
            tracing::debug!("PR_SET_NO_NEW_PRIVS engaged");
        }
        let pidfd_supported = sealant_process::platform::pidfd_supported();
        let sftp = Arc::new(SftpRuntime::new());
        let binds = Arc::new(crate::binds::BindRuntime::new(
            config.bindable_mounts.clone(),
            std::path::PathBuf::from(crate::binds::BINDS_STATE_FILE),
        ));
        let features = Mutex::new(default_feature_states(&config));
        Arc::new(Self {
            config,
            clock,
            idgen,
            status,
            bus,
            processes,
            sessions,
            filesystem,
            fs_execution,
            network,
            forwards: Arc::new(ForwardRuntime::new()),
            sftp,
            binds,
            capture: std::sync::OnceLock::new(),
            extra_env,
            shutdown,
            admission_closed: AtomicBool::new(false),
            final_lock: tokio::sync::Mutex::new(()),
            quiesced: Mutex::new(None),
            quiesces: std::sync::atomic::AtomicU64::new(0),
            last_final: Mutex::new(None),
            shutdown_cutoff: tokio::sync::watch::Sender::new(None),
            sweep_mark: Mutex::new(cfg!(test).then(|| format!("unit-test-{}", new_unit_mark()))),
            sweep_scope: Mutex::new(None),
            sweep_exempt_file: Mutex::new(None),
            recovery: AtomicBool::new(false),
            held_spool_claim: Arc::default(),
            live_sinks: Arc::default(),
            next_live_sink: AtomicU64::new(0),
            features,
            pidfd_supported,
            subreaper: AtomicBool::new(subreaper),
            workspace_docker: Mutex::new(None),
            docker_service: Mutex::new(None),
        })
    }

    /// The bindable mounts and their live bindings (ADR-0014).
    #[must_use]
    pub fn binds(&self) -> &crate::binds::BindRuntime {
        &self.binds
    }

    /// Install the capture engine (once). Returns `false` if one is already installed.
    pub fn install_capture(&self, capture: Arc<crate::capture::CaptureRuntime>) -> bool {
        self.capture.set(capture).is_ok()
    }

    /// The capture engine, when this workspace is a capture-store workspace.
    #[must_use]
    pub fn capture(&self) -> Option<Arc<crate::capture::CaptureRuntime>> {
        self.capture.get().cloned()
    }

    /// The final capture flush: this executor is ending. In this order, because a writer that
    /// runs past the last snap loses what it writes (an agent writing during the upload, or
    /// from its SIGTERM handler, after the snap that was meant to be the last):
    ///
    /// 1. admission closes for good — no new process, exec, session, SFTP bridge, execution,
    ///    bind or re-plan;
    /// 2. every writer is terminated and awaited (the quiesce): SFTP bridges are
    ///    closed; the containers of the workspace's own Docker daemon are stopped first, while
    ///    the processes that may stream their output still run; then every managed process and
    ///    session (a process the fence paused is continued, then `SIGTERM`; `SIGKILL` after
    ///    `grace_ms`, the shutdown grace when absent; a hard shutdown kills at once) and every
    ///    process the sweep finds; then the containers again;
    /// 3. the small AND the bulk class are snapped — both must succeed;
    /// 4. everything ships until nothing is pending.
    ///
    /// The report's `complete` is true only when all of that happened; every failure is
    /// `complete: false` with its reason, logged at error, and the staging directory stays as
    /// it is. `deadline_ms` bounds the whole of it (the grace included); none: until complete,
    /// or until it never can be (a fence, a conflict, a failed snap). A flush that returned at
    /// its deadline does not end the daemon: admission stays closed, the writers stay stopped,
    /// the ship worker keeps uploading, and `capture.status` turns `complete` once it is done.
    /// Idempotent: serialized, and a final flush asked again after one that stopped every
    /// writer does not stop them again, and snaps only what changed (nothing, as a rule) before
    /// it ships what is left. `None` without a capture engine.
    pub async fn final_flush(
        &self,
        deadline_ms: Option<u64>,
        grace_ms: Option<u64>,
    ) -> Option<sealant_protocol::CaptureStatusReport> {
        let capture = self.capture()?;
        let _one = self.final_lock.lock().await;
        // `capture.status` reads `in-progress` from here until the report (not `not-final`).
        capture.begin_final();
        // The deadline is on the capture engine's clock, as the flush's own is: the real clock
        // (a test's manual one moves only while the flush waits on it).
        let clock = capture.clock().clone();
        let start = clock.now();
        let deadline = deadline_ms.map(Duration::from_millis);
        let grace = Duration::from_millis(grace_ms.unwrap_or_else(|| self.shutdown.grace_ms()));
        let grace = deadline.map_or(grace, |d| grace.min(d));
        let previous = *self.quiesced.lock().unwrap_or_else(|e| e.into_inner());
        let quiesced = match previous {
            // Every writer stopped the last time, and admission has been closed since.
            Some(None) => None,
            _ => {
                let quiesced = self.quiesce(grace).await;
                *self.quiesced.lock().unwrap_or_else(|e| e.into_inner()) = Some(quiesced);
                quiesced
            }
        };
        let left = deadline.map(|d| d.saturating_sub(clock.now() - start));
        let flushing = Arc::clone(&capture);
        let report =
            match tokio::task::spawn_blocking(move || flushing.flush_final(left, quiesced)).await {
                Ok(report) => report,
                Err(error) => {
                    tracing::error!(%error, "final capture flush task failed");
                    capture.record_final_incomplete("internal");
                    capture.status()
                }
            };
        *self.last_final.lock().unwrap_or_else(|e| e.into_inner()) = Some(report.complete);
        // Nothing to save (a standby no session claimed): the executor lets go at once — the
        // daemon ends, exiting 76, whoever asked for the flush ([`crate::unclaimed`]).
        if capture.nothing_to_save() {
            tracing::warn!(
                "final capture: nothing to save on this standby; the daemon ends and exits 76"
            );
            self.shutdown.request_graceful(None);
            return Some(report);
        }
        if report.complete {
            tracing::info!(
                head_n = ?report.head_n,
                took_ms = (clock.now() - start).as_millis() as u64,
                "final capture complete: everything on this disk is registered"
            );
        } else {
            tracing::error!(
                reason = report.incomplete_reason.as_deref().unwrap_or("unknown"),
                pending = report.pending,
                pending_bulk = report.pending_bulk,
                pending_bytes = report.pending_bytes,
                fenced = report.fenced,
                "FINAL CAPTURE INCOMPLETE: work product is on this disk only; the staging \
                 directory is kept"
            );
        }
        Some(report)
    }

    /// A shutdown began (`SIGTERM`, `SIGINT`, `runtime.gracefulShutdown`): its final flush must be
    /// done by [`RuntimeConfig::shutdown_final_deadline_ms`] from now. Set once, by the first
    /// shutdown; every final flush still running or begun after it — a control plane's without a
    /// deadline, the one after the harness exited — ships no longer than that
    /// ([`crate::capture::CaptureRuntime::set_shutdown_cutoff`]). The cutoff, or `None` without
    /// a configured deadline.
    fn begin_shutdown_deadline(&self) -> Option<Instant> {
        let deadline = Duration::from_millis(self.config.shutdown_final_deadline_ms?);
        self.shutdown_cutoff.send_if_modified(|cutoff| {
            if cutoff.is_some() {
                return false;
            }
            *cutoff = Some(Instant::now() + deadline);
            true
        });
        let cutoff = *self.shutdown_cutoff.borrow();
        if let (Some(at), Some(capture)) = (cutoff, self.capture()) {
            capture.set_shutdown_cutoff(at);
        }
        cutoff
    }

    /// Resolves once a shutdown began and its final flush's deadline passed; never without one.
    async fn shutdown_cutoff_passed(&self) {
        let mut cutoff = self.shutdown_cutoff.subscribe();
        let at = match cutoff.wait_for(Option::is_some).await {
            Ok(at) => *at,
            Err(_) => None,
        };
        match at {
            Some(at) => tokio::time::sleep_until(at.into()).await,
            None => std::future::pending().await,
        }
    }

    /// The final flush of a shutdown (`SIGTERM`, `SIGINT`, `runtime.gracefulShutdown`): the
    /// shutdown's deadline starts now ([`Self::begin_shutdown_deadline`]), and the flush —
    /// waiting for one already running included — takes no longer
    /// ([`Self::exit_final_flush`]).
    pub async fn shutdown_final_flush(
        &self,
        grace_ms: Option<u64>,
    ) -> Option<sealant_protocol::CaptureStatusReport> {
        self.begin_shutdown_deadline();
        self.exit_final_flush(grace_ms).await
    }

    /// The final flush every exit runs. Bounded by the shutdown's deadline when a shutdown began,
    /// before it or while it runs (a `SIGTERM` during the flush after the harness exited); once
    /// that passes, the daemon stops waiting — for the lock, the writers, the snaps or the
    /// store — and records the flush incomplete: the exit is 75 and the staging directory stays
    /// as it is, for the platform to keep the disk and recover it. Nothing is lost: what is not
    /// registered is still staged on the disk. Without a shutdown, or without a configured
    /// deadline, it runs until it completes (or never can).
    pub async fn exit_final_flush(
        &self,
        grace_ms: Option<u64>,
    ) -> Option<sealant_protocol::CaptureStatusReport> {
        let capture = self.capture()?;
        let cutoff = *self.shutdown_cutoff.borrow();
        let deadline_ms = cutoff.map(|at| {
            u64::try_from(at.saturating_duration_since(Instant::now()).as_millis())
                .unwrap_or(u64::MAX)
        });
        tokio::select! {
            biased;
            report = self.final_flush(deadline_ms, grace_ms) => report,
            () = self.shutdown_cutoff_passed() => {
                *self.last_final.lock().unwrap_or_else(|e| e.into_inner()) = Some(false);
                let report = capture.status();
                tracing::error!(
                    deadline_ms = self.config.shutdown_final_deadline_ms,
                    pending = report.pending,
                    pending_bytes = report.pending_bytes,
                    "FINAL CAPTURE INCOMPLETE: the shutdown's final flush did not finish within \
                     SEALANT_SHUTDOWN_FINAL_DEADLINE_MS; what is not registered stays staged on \
                     this disk, and the daemon exits 75"
                );
                Some(report)
            }
        }
    }

    /// Whether this is a capture-store workspace whose captures are not known complete: no
    /// final flush ran to its end, or the last one that did answered incomplete. The daemon
    /// then exits with [`EXIT_CAPTURE_INCOMPLETE`], never 0. The outcome of the daemon's own
    /// last completed final flush decides, not the live status: another final flush that just
    /// began reads `in-progress` there, and one that answered complete over a class that polls
    /// reads `unwatched` a moment later. Every exit runs a final flush first
    /// ([`crate::boot`]), so a capture staged after an earlier complete one is judged by it.
    #[must_use]
    pub fn capture_incomplete(&self) -> bool {
        self.capture().is_some()
            && *self.last_final.lock().unwrap_or_else(|e| e.into_inner()) != Some(true)
    }

    /// Close admission and stop every writer in the workspace, admission closed throughout:
    /// SFTP bridges closed; every container of the workspace's own Docker daemon stopped
    /// (`SIGTERM`, `SIGKILL` after `grace`) while the processes that may stream their output
    /// still run; then paused processes continued, `SIGTERM` (or `SIGKILL` on a hard shutdown)
    /// to every managed process group and `SIGHUP` to every session, `SIGKILL` after `grace`,
    /// and awaited, and at the same time every process outside those groups
    /// ([`crate::sweep`]: the PID namespace when sealantd is its PID 1, else sealantd's
    /// descendants) the same way; then the containers once more, for one a process started on
    /// its way out. Returns why the capture that follows cannot be complete
    /// (`processes-remain`, `sweep-unavailable`), or `None`.
    async fn quiesce(&self, grace: Duration) -> Option<&'static str> {
        self.admission_closed.store(true, Ordering::SeqCst);
        self.quiesces.fetch_add(1, Ordering::Relaxed);
        let sftp = self.sftp.close_all();
        let (signal, grace) = if self.shutdown.is_hard() {
            (Signal::Kill, Duration::ZERO)
        } else {
            (Signal::Term, grace)
        };
        let running: Vec<_> = self
            .processes
            .list(None)
            .into_iter()
            .filter(|p| !matches!(p.state, ProcessState::Exited | ProcessState::Signaled))
            .collect();
        // A process group the capture fence stopped (`SIGSTOP`) would not act on `SIGTERM`
        // until the `SIGKILL`: continue it first.
        for process in &running {
            let _ = self.processes.signal(&process.process_id, Signal::Cont);
        }
        let sessions = self.sessions.registry.len();
        // Every other writer at the same time, under the same grace: a process that left its
        // group (`setsid`, a double fork, a daemon) is in none of the groups terminated here,
        // and would write past the last snap. The sweep also sees the managed processes (they
        // are sealantd's descendants); a second `SIGTERM` changes nothing for them.
        let mark = self
            .sweep_mark
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let admit = move |pid: i32| {
            mark.as_deref()
                .is_none_or(|m| crate::sweep::has_env_entry(pid, SWEEP_MARK_ENV, m))
        };
        let mut sweeper = crate::sweep::Sweeper::this_process();
        sweeper.scope = self.sweep_scope();
        // The helpers the host's agent names, read again at every scan (it may start one
        // meanwhile; a scan whose read fails keeps the last list read). A list that cannot be
        // read at all spares nothing the sweep cannot vouch for: the sweep falls back to
        // sealantd's descendants, and the capture cannot be complete — nobody knows which of
        // the processes left were the agent's.
        let exempt_file = self
            .sweep_exempt_file
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .filter(|_| sweeper.scope == crate::sweep::Scope::Machine);
        let mut exempt_unreadable = false;
        let listed = match &exempt_file {
            None => crate::sweep::Exempt::default(),
            Some(path) => crate::sweep::read_exempt(path).unwrap_or_else(|error| {
                tracing::error!(%error, "the agent's list of its helpers cannot be read");
                exempt_unreadable = true;
                sweeper.scope = crate::sweep::Scope::Descendants;
                crate::sweep::Exempt::default()
            }),
        };
        let listed = Mutex::new(listed);
        let exempt = || {
            let mut last = listed.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(path) = exempt_file.as_ref().filter(|_| !exempt_unreadable)
                && let Ok(now) = crate::sweep::read_exempt(path)
            {
                *last = now;
            }
            last.clone()
        };
        // The Docker service and its descendants are spared until its containers have been
        // stopped the second time: the second check needs the daemon alive.
        let service = self.docker_service_pid();
        let exempt_sparing_service = || {
            let mut spared = exempt();
            if let Some(pid) = service {
                spared.pids.insert(pid);
                spared.trees.insert(pid);
            }
            spared
        };
        let docker = self
            .workspace_docker
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let started = Instant::now();
        // Every container of the workspace's own Docker daemon first: a container can
        // bind-mount the worktree, and its processes are neither in sealantd's groups nor its
        // descendants. First, because a workspace process may be what carries a container's
        // output into the worktree (`docker logs -f > file`): stopped at the same time, it was
        // gone before the container printed its last lines, and they were lost.
        let stop_containers = || async {
            match &docker {
                None => Ok(None),
                Some(endpoint) => crate::docker::stop_all(endpoint, grace).await.map(Some),
            }
        };
        let first = stop_containers().await;
        let ((), (), (swept, sweep_left)) = tokio::join!(
            self.sessions.terminate_all(grace),
            self.processes.terminate_all(signal, grace),
            sweeper.sweep(
                grace,
                self.shutdown.is_hard(),
                &admit,
                &exempt_sparing_service
            ),
        );
        // Then again: a container a process started on its way out (admission stays closed,
        // but sealantd does not admit what the daemon runs).
        let containers = match first {
            Ok(first) => stop_containers().await.map(|again| match (first, again) {
                (Some(first), Some(again)) => Some(crate::docker::Stopped {
                    containers: first.containers + again.containers,
                    running: again.running,
                }),
                (_, again) => again,
            }),
            Err(error) => Err(error),
        };
        // Only now the Docker service itself, then whatever of its tree outlived it.
        let service_left = match service {
            None => 0,
            Some(pid) => {
                let stopped = self.stop_docker_service(grace).await;
                let (_, tree_left) = sweeper
                    .sweep(grace, self.shutdown.is_hard(), &admit, &exempt)
                    .await;
                if !stopped {
                    tracing::error!(pid, "the workspace's Docker daemon outlived SIGKILL");
                }
                usize::from(!stopped) + tree_left
            }
        };
        let managed_left = self.processes.registry.running().len() + self.sessions.registry.len();
        let (containers_stopped, containers_left) = match &containers {
            Ok(None) => (0, 0),
            Ok(Some(stopped)) => (stopped.containers, stopped.running),
            Err(error) => {
                // Known to exist and not reached: nobody knows what still runs there.
                tracing::error!(
                    endpoint = %docker.as_ref().map(ToString::to_string).unwrap_or_default(),
                    %error,
                    "the workspace's Docker daemon could not be reached; its containers may \
                     still be writing"
                );
                (0, 1)
            }
        };
        let remaining = managed_left + sweep_left + containers_left + service_left;
        let sweep_unavailable = self.sweep_unavailable() || exempt_unreadable;
        tracing::info!(
            processes = running.len(),
            sessions,
            sftp,
            swept,
            sweep_scope = ?sweeper.scope,
            containers = containers_stopped,
            remaining,
            took_ms = started.elapsed().as_millis() as u64,
            "admission closed; every writer terminated for the final capture"
        );
        if remaining > 0 {
            tracing::error!(
                remaining,
                "processes or containers outlived SIGKILL; the final capture cannot be complete"
            );
            return Some("processes-remain");
        }
        if sweep_unavailable {
            tracing::error!(
                recovery = self.recovery.load(Ordering::Relaxed),
                "the sweep cannot have seen every writer — not a child subreaper, a recovery \
                 boot that sweeps only its own descendants (the daemon before it left its \
                 orphans to the agent), or an agent's helper list that cannot be read; the \
                 final capture cannot be complete"
            );
            return Some("sweep-unavailable");
        }
        None
    }

    /// The census a final flush's capture takes before it seals (review 2026-09-28, sixth pass,
    /// #1): sealantd's descendants alive now that every writer was stopped — a process the
    /// capture's own git started, however it detached (sealantd is a child subreaper, or PID 1:
    /// every orphan of its own comes back to it) — its own helpers (the spawn gate) spared, the
    /// narrowing a test gave kept. None is expected: admission is closed, and the capture's git
    /// runs no filter driver or hook. One found anyway is killed, and the answer is `Err` naming
    /// it: the capture snaps again, and seals only once a census finds none
    /// ([`sealant_capture::CadenceRunner::set_census`]). Only descendants: a control plane's
    /// relay into the namespace (`docker exec … socat`, one per request, asking for the status
    /// while the flush runs) is none of the capture's, and killing it would only cost the answer.
    /// Blocking.
    ///
    /// # Errors
    /// What was found, and whether it outlived `SIGKILL`.
    pub fn census_writers(&self) -> Result<(), String> {
        let mark = self
            .sweep_mark
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let admit = move |pid: i32| {
            mark.as_deref()
                .is_none_or(|m| crate::sweep::has_env_entry(pid, SWEEP_MARK_ENV, m))
        };
        let mut sweeper = crate::sweep::Sweeper::this_process();
        sweeper.scope = crate::sweep::Scope::Descendants;
        let (found, left) = sweeper.census_blocking(&admit, &crate::sweep::Exempt::default());
        if found.is_empty() {
            return Ok(());
        }
        let pids = found
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        Err(if left == 0 {
            format!(
                "{} process(es) of the daemon's alive after the writers stopped, killed: {pids}",
                found.len()
            )
        } else {
            format!(
                "{} process(es) of the daemon's alive after the writers stopped ({pids}); {left} \
                 outlived SIGKILL",
                found.len()
            )
        })
    }

    /// Whether the final capture's sweep cannot guarantee it sees every writer: outside a PID
    /// namespace of its own, and with no helper list from the host's agent, it takes sealantd's
    /// descendants — and without `PR_SET_CHILD_SUBREAPER` an orphan is re-parented away from
    /// sealantd, out of sight; on a recovery boot the daemon before this one left its orphans
    /// to whatever adopted them, never to this one (review 2026-09-28, fourth pass, #4). Every
    /// final flush on such a daemon is incomplete (`sweep-unavailable`).
    #[must_use]
    pub fn sweep_unavailable(&self) -> bool {
        self.sweep_scope() == crate::sweep::Scope::Descendants
            && (!self.subreaper.load(Ordering::Relaxed) || self.recovery.load(Ordering::Relaxed))
    }

    /// How many times a final flush stopped the writers (test observability).
    #[doc(hidden)]
    #[must_use]
    pub fn quiesce_count(&self) -> u64 {
        self.quiesces.load(Ordering::Relaxed)
    }

    /// The final flush's sweep scope: [`crate::sweep::Scope::detect`] (unless a test set one),
    /// and [`crate::sweep::Scope::Machine`] in place of the descendants when the host's agent
    /// names its helpers ([`Runtime::set_sweep_exempt_file`]).
    fn sweep_scope(&self) -> crate::sweep::Scope {
        let scope = self
            .sweep_scope
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .unwrap_or_else(crate::sweep::Scope::detect);
        let listed = self
            .sweep_exempt_file
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some();
        if scope == crate::sweep::Scope::Descendants && listed {
            crate::sweep::Scope::Machine
        } else {
            scope
        }
    }

    /// Where the host's agent names its helper processes (`SEALANT_SWEEP_EXEMPT_FILE`,
    /// [`crate::sweep::read_exempt`]). Set, a daemon that is not PID 1 of its PID namespace
    /// sweeps every process on the machine but its ancestors, its own helpers and those; a
    /// final flush after one whose sweep could not stop every writer quiesces again under it.
    pub fn set_sweep_exempt_file(&self, path: Option<std::path::PathBuf>) {
        *self
            .sweep_exempt_file
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = path;
    }

    /// Test hook: sweep as if sealantd were (`Namespace`) or were not (`Descendants`) PID 1 of
    /// its PID namespace. Narrow the sweep with [`Runtime::set_sweep_mark`] first.
    #[doc(hidden)]
    pub fn set_sweep_scope_for_test(&self, scope: crate::sweep::Scope) {
        *self.sweep_scope.lock().unwrap_or_else(|e| e.into_inner()) = Some(scope);
    }

    /// Test hook: behave as if `PR_SET_CHILD_SUBREAPER` had (not) taken effect.
    #[doc(hidden)]
    pub fn set_subreaper_for_test(&self, subreaper: bool) {
        self.subreaper.store(subreaper, Ordering::Relaxed);
    }

    /// The workspace's own Docker daemon, whose containers every final capture stops
    /// ([`crate::docker::workspace_endpoint`]).
    pub fn set_workspace_docker(&self, endpoint: Option<crate::docker::DockerEndpoint>) {
        *self
            .workspace_docker
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = endpoint;
    }

    /// Start the workspace's own Docker daemon (a microVM guest's `dockerd`) as a service of
    /// this daemon, in a process group of its own. It is not a managed process: the final
    /// capture stops every container through it (twice, the second time after every other
    /// writer is gone), sparing it and its descendants (`containerd`) from the sweep until
    /// then, and only after that stops it. Returns its pid.
    ///
    /// # Errors
    /// The spawn failed.
    pub fn start_docker_service(
        &self,
        command: &mut tokio::process::Command,
    ) -> std::io::Result<i32> {
        command.process_group(0).kill_on_drop(true);
        let (child, gate) = sealant_process::spawn::spawn_tokio(command)?;
        let pid = child.id().map_or(-1, |pid| pid as i32);
        *self
            .docker_service
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(ServiceProcess {
            pid,
            child,
            _gate: gate,
        });
        Ok(pid)
    }

    fn docker_service_pid(&self) -> Option<i32> {
        self.docker_service
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|service| service.pid)
    }

    /// Stop the Docker service: `SIGTERM`, `SIGKILL` after `grace` and its own shutdown time,
    /// reaped. Whether it is gone (no service: `true`).
    async fn stop_docker_service(&self, grace: Duration) -> bool {
        use nix::sys::signal::{Signal, kill};
        use nix::unistd::Pid;
        let taken = self
            .docker_service
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let Some(mut service) = taken else {
            return true;
        };
        let _ = kill(Pid::from_raw(service.pid), Signal::SIGTERM);
        // dockerd stops containerd and its shims on its way out; give it its own time beyond
        // the grace before the kill.
        let patience = grace + Duration::from_secs(10);
        if tokio::time::timeout(patience, service.child.wait())
            .await
            .is_ok()
        {
            return true;
        }
        let _ = kill(Pid::from_raw(service.pid), Signal::SIGKILL);
        tokio::time::timeout(Duration::from_secs(5), service.child.wait())
            .await
            .is_ok()
    }

    /// Narrow the final flush's sweep to processes whose environment holds
    /// `SEALANTD_SWEEP_MARK=<mark>` ([`SWEEP_MARK_ENV`]); `None` sweeps every process in scope,
    /// as a daemon does. For tests that share a process with other runtimes.
    #[doc(hidden)]
    pub fn set_sweep_mark(&self, mark: Option<String>) {
        *self.sweep_mark.lock().unwrap_or_else(|e| e.into_inner()) = mark;
    }

    /// A command that can write the disk through a process, a session, a bridge, a forward or
    /// a bind — or starts a run — makes this executor a session's writer: a standby no session
    /// claimed says so on its disk first ([`crate::unclaimed`]), and a standby released with
    /// nothing to save admits none. `capture.replan` claims inside the re-plan, once the plan
    /// names another identity. Reads, the capture's own commands, signals, closes and the
    /// shutdown admit nothing.
    fn admit_writer(&self, command: &Command) -> Result<(), ControlError> {
        let admits = matches!(
            command,
            Command::Exec(_)
                | Command::WriteStdin(_)
                | Command::OpenSession(_)
                | Command::AttachSession(_)
                | Command::OpenForward(_)
                | Command::OpenSftp(_)
                | Command::BindMount { .. }
                | Command::ExecutionStart(_)
                | Command::DotfilesApply(_)
        );
        match self.capture() {
            Some(capture) if admits => capture.admit_writer(command.name()),
            _ => Ok(()),
        }
    }

    /// Whether the last final flush found nothing to save: a standby no session claimed and no
    /// writer was admitted on ([`crate::unclaimed`]). The daemon exits [`EXIT_NOTHING_TO_SAVE`].
    #[must_use]
    pub fn capture_nothing_to_save(&self) -> bool {
        self.capture()
            .is_some_and(|capture| capture.nothing_to_save())
    }

    /// The error for new work once a final capture flush closed admission.
    fn admission_closed_error() -> ControlError {
        ControlError::runtime_shutting_down(
            "the executor is ending: a final capture flush closed admission".to_owned(),
        )
    }

    /// Whether a final capture flush stopped every writer (admission closed, nothing left
    /// running): from then on the disk changes only through what sealantd itself does, and the
    /// capture's scheduled snaps stop — the final flush's forced snaps are the last ones.
    #[must_use]
    pub fn writers_stopped(&self) -> bool {
        matches!(
            *self.quiesced.lock().unwrap_or_else(|e| e.into_inner()),
            Some(None)
        )
    }

    /// Close admission from the start (a recovery boot, `boot::config::BootConfig::recovery`):
    /// no exec, session, SFTP bridge or other writer is admitted, exactly as after a final
    /// flush's quiesce. The final flush and `capture.status` are still served.
    pub fn close_admission(&self) {
        self.recovery.store(true, Ordering::SeqCst);
        self.admission_closed.store(true, Ordering::SeqCst);
    }

    /// Whether a final capture flush closed admission (the executor is ending).
    #[must_use]
    pub fn admission_is_closed(&self) -> bool {
        self.admission_closed.load(Ordering::SeqCst)
    }

    /// The deadline a suspend `capture.flush` runs under: the caller's, as given; without one,
    /// the shutdown grace (as it always was).
    fn suspend_deadline(&self, deadline_ms: Option<u64>) -> Duration {
        Duration::from_millis(deadline_ms.unwrap_or_else(|| self.shutdown.grace_ms()))
    }

    /// Deliver a signal to a managed process's group (the capture fence pauses the harness).
    ///
    /// # Errors
    /// Returns [`ControlError`] if the process is unknown or signalling fails.
    pub fn signal_process(
        &self,
        process_id: &ProcessId,
        signal: Signal,
    ) -> Result<(), ControlError> {
        self.processes.signal(process_id, signal)
    }

    /// The interactive-session runtime (used by tests to drive PTY input/attachment directly).
    #[must_use]
    pub fn session_runtime(&self) -> &SessionRuntime {
        &self.sessions
    }

    /// Number of live direct-tcpip forwards across all connections. Used by tests to assert that
    /// connection teardown reaps the forward's runtime map entry (no leak per disconnect).
    #[must_use]
    pub fn forward_count(&self) -> usize {
        self.forwards.len()
    }

    /// Number of live SFTP bridges across all connections (test observability for teardown).
    #[must_use]
    pub fn sftp_count(&self) -> usize {
        self.sftp.len()
    }

    /// Spawn a managed process through the process runtime so its stdout/stderr flow onto the event
    /// bus and its lifecycle is registered/reaped like any control-driven `exec`. Used by the boot
    /// supervisor to run lifecycle steps and the harness with full telemetry. While the boot is
    /// open, the spawn's span is a child of the boot's, not a trace of its own.
    ///
    /// # Errors
    /// Returns a [`ControlError`] if arguments are invalid or the process cannot be spawned.
    pub fn spawn_managed(
        &self,
        args: sealant_protocol::ExecArgs,
    ) -> Result<sealant_protocol::ExecAccepted, ControlError> {
        if self.admission_is_closed() {
            return Err(Self::admission_closed_error());
        }
        let session = self.session_mark(&args);
        crate::telemetry::in_boot(|| self.processes.exec(args, None, session))
    }

    /// Subscribe to the telemetry event bus (used by the boot supervisor to await a managed
    /// process's `process.exited`).
    #[must_use]
    pub fn event_subscriber(&self) -> broadcast::Receiver<EventEnvelope> {
        self.bus.subscribe()
    }

    /// Subscribe to the telemetry event bus, with word of every gap and the critical events in it
    /// re-sent (the boot supervisor awaits a managed process's `process.exited` on one).
    #[must_use]
    pub fn event_subscription(&self) -> sealant_telemetry::Subscription {
        self.bus.subscription()
    }

    /// The default execution id, when configured.
    #[must_use]
    pub fn default_execution_id(&self) -> Option<ExecutionId> {
        self.config.default_execution_id.clone()
    }

    /// The configured Unix control-socket path.
    #[must_use]
    pub fn socket_path(&self) -> std::path::PathBuf {
        self.config.socket_path.clone()
    }

    /// Uids permitted to connect to the control socket (beyond the daemon's own uid and root).
    #[must_use]
    pub fn allowed_peer_uids(&self) -> Vec<u32> {
        self.config.allowed_peer_uids.clone()
    }

    /// The shared shutdown signal.
    #[must_use]
    pub fn shutdown(&self) -> &Arc<ShutdownSignal> {
        &self.shutdown
    }

    /// Current runtime state.
    #[must_use]
    pub fn state(&self) -> RuntimeState {
        self.status.state()
    }

    /// The heartbeat interval.
    #[must_use]
    pub fn heartbeat_interval(&self) -> Duration {
        Duration::from_millis(self.config.heartbeat_interval_ms)
    }

    fn transition(&self, state: RuntimeState, reason: Option<String>) {
        self.status.set_state(state);
        self.bus.publish(
            &Correlation::new(),
            sealant_protocol::CaptureMethod::Internal,
            Confidence::Observed,
            EventPayload::RuntimeStateChanged(RuntimeStateChanged { state, reason }),
        );
    }

    /// Read what an earlier run spooled, then start the durable telemetry delivery task. Await
    /// it before serving: a claim sees the backlog from then on. No-op for a direct
    /// (non-durable) bus. Requires a Tokio runtime.
    pub async fn start_telemetry(&self) {
        self.bus.start_delivery().await;
    }

    /// Start filesystem observation if enabled and not yet running (baseline snapshot + live
    /// watch). A standby's working directory appears only when it is bound: until then
    /// observation waits, health says so ([`FS_WATCH_WAITING`]), and a bind starts it
    /// ([`Runtime::attach_filesystem`]). A start failure is loud: it downgrades the advertised
    /// feature states and health so a record consumer can see that file evidence is missing,
    /// instead of silently producing zero file events.
    pub fn start_filesystem(&self) {
        if !self.filesystem_pending() {
            return;
        }
        self.filesystem_started(self.filesystem.start());
    }

    /// [`Runtime::start_filesystem`] with the snapshot on a blocking thread, for where the
    /// working directory may have just appeared (a bind). Returns once the watch is up, so
    /// what is written after it is observed.
    pub async fn attach_filesystem(&self) {
        if !self.filesystem_pending() {
            return;
        }
        let filesystem = self.filesystem.clone();
        match tokio::task::spawn_blocking(move || filesystem.start()).await {
            Ok(started) => self.filesystem_started(started),
            Err(error) => tracing::error!(%error, "filesystem watch start did not finish"),
        }
    }

    /// Whether observation is on, not yet running, and its root is there to watch. A missing
    /// root says observation waits for it.
    fn filesystem_pending(&self) -> bool {
        if !self.config.watch_filesystem || self.filesystem.is_watching() {
            return false;
        }
        if self.config.workspace_root.exists() {
            return true;
        }
        if !self
            .status
            .degradation_reasons()
            .iter()
            .any(|r| r == FS_WATCH_WAITING)
        {
            tracing::info!(root = %self.config.workspace_root.display(),
                "the working directory is not there yet; file watching starts once it is bound");
        }
        self.status.add_degradation(FS_WATCH_WAITING);
        self.set_feature(Feature::FilesystemDiffing, false);
        self.set_feature(Feature::LiveFilesystemWatching, false);
        false
    }

    fn filesystem_started(&self, started: Result<(), impl std::fmt::Display>) {
        match started {
            Ok(()) => {
                self.status.remove_degradation(FS_WATCH_WAITING);
                self.status.remove_degradation(FS_WATCH_FAILED);
                self.set_feature(Feature::FilesystemDiffing, true);
                self.set_feature(Feature::LiveFilesystemWatching, true);
            }
            Err(error) => {
                tracing::error!(%error, root = %self.config.workspace_root.display(),
                    "filesystem watch failed to start; file evidence will be missing");
                self.status.remove_degradation(FS_WATCH_WAITING);
                self.status.add_degradation(FS_WATCH_FAILED);
                self.set_feature(Feature::FilesystemDiffing, false);
                self.set_feature(Feature::LiveFilesystemWatching, false);
            }
        }
    }

    /// Finalize filesystem observation (final snapshot + diff), if enabled.
    pub fn finalize_filesystem(&self) {
        if self.config.watch_filesystem {
            self.filesystem.finalize();
        }
    }

    /// Start network observation if requested, and inject proxy routing into the child environment.
    /// Returns the effective mode (degraded if privilege or binding is unavailable).
    pub async fn start_network(&self) -> NetworkMode {
        let mode = self.network.start().await;
        let proxy_env = self.network.proxy_env();
        if !proxy_env.is_empty() {
            *self.extra_env.lock().unwrap_or_else(|e| e.into_inner()) = proxy_env;
        }
        mode
    }

    /// Transition to healthy after startup validation. Emits `runtime.stateChanged`.
    pub fn mark_healthy(&self) {
        self.transition(RuntimeState::Healthy, None);
        tracing::info!(
            runtime_id = %self.config.runtime_id,
            config_hash = %self.config.config_hash(),
            "runtime healthy"
        );
    }

    /// Publish a heartbeat with the current state.
    pub fn publish_heartbeat(&self) {
        self.bus.publish(
            &Correlation::new(),
            sealant_protocol::CaptureMethod::Internal,
            Confidence::Observed,
            EventPayload::RuntimeHeartbeat(RuntimeHeartbeat {
                state: self.status.state(),
            }),
        );
    }

    /// Begin shutdown: announce, then terminate the managed process tree (already gone when a
    /// final capture flush ran: it terminates the tree before its snaps).
    pub async fn begin_shutdown(&self) {
        self.transition(
            RuntimeState::ShuttingDown,
            Some("shutdown requested".to_owned()),
        );
        let (signal, grace) = if self.shutdown.is_hard() {
            (Signal::Kill, Duration::ZERO)
        } else {
            (
                Signal::Term,
                Duration::from_millis(self.shutdown.grace_ms()),
            )
        };
        // Terminate interactive sessions and managed processes concurrently.
        tokio::join!(
            self.sessions.terminate_all(grace),
            self.processes.terminate_all(signal, grace),
        );
        // Capture the final filesystem state (final snapshot + baseline→final diff).
        self.finalize_filesystem();
        // Stop the egress proxy.
        self.network.shutdown();
        // Drain the durable delivery queue before callers tear down connections, so the final
        // filesystem diff and exit events reach subscribers and the spool.
        self.bus.flush(Duration::from_secs(2)).await;
    }

    /// Finish shutdown: mark stopped.
    pub fn finish_shutdown(&self) {
        self.transition(RuntimeState::Stopped, None);
    }

    fn feature_states(&self) -> Vec<FeatureState> {
        let guard = self.features.lock().unwrap_or_else(|e| e.into_inner());
        let mut states: Vec<FeatureState> = guard
            .iter()
            .map(|(&feature, &enabled)| FeatureState { feature, enabled })
            .collect();
        states.sort_by_key(|s| format!("{:?}", s.feature));
        states
    }

    fn set_feature(&self, feature: Feature, enabled: bool) {
        self.features
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(feature, enabled);
    }

    /// Build a health report.
    #[must_use]
    pub fn health_report(&self) -> HealthReport {
        let (processes, sessions, executions) = self.status.counts();
        HealthReport {
            state: self.status.state(),
            runtime_id: self.config.runtime_id.clone(),
            uptime_millis: self.clock.uptime_millis(),
            active_executions: executions,
            active_sessions: sessions,
            active_processes: processes,
            queue_depth: self.bus.queue_depth(),
            queue_capacity: self.config.limits.event_queue_capacity,
            spool_bytes: self.bus.spool_bytes(),
            spool_limit_bytes: self.config.limits.spool_limit_bytes,
            retry_count: 0,
            last_delivery_at: None,
            dropped_events: self.bus.dropped(),
            redacted_events: u64::from(self.status.redacted()),
            coalesced_events: 0,
            truncated_events: 0,
            sink_connected: self.bus.subscriber_count() > 0,
            feature_states: self.feature_states(),
            degradation_reasons: self.status.degradation_reasons(),
        }
    }

    /// Build a capabilities report (honest about what is wired today; [`SUPPORTS`]).
    #[must_use]
    pub fn capabilities(&self) -> Capabilities {
        Capabilities {
            schema_version: SCHEMA_VERSION,
            runtime_id: self.config.runtime_id.clone(),
            workspace_id: self.config.workspace_id.clone(),
            os: std::env::consts::OS.to_owned(),
            arch: std::env::consts::ARCH.to_owned(),
            daemon_version: DAEMON_VERSION.to_owned(),
            features: FeatureMatrix {
                io_capture: true,
                pty: true,
                filesystem: self.config.watch_filesystem,
                network: self.network.capability_mode(),
                privileged: false,
                pidfd: self.pidfd_supported,
                subreaper: self.subreaper.load(Ordering::Relaxed),
                pipe_sessions: true,
            },
            limits: self.config.limits,
            supports: SUPPORTS
                .iter()
                .filter(|name| self.bus.is_durable() || !SPOOL_SUPPORTS.contains(name))
                .map(|s| (*s).to_owned())
                .collect(),
            person_capabilities: match sealant_process::identity::fowner_withheld() {
                None => vec!["CAP_FOWNER".to_owned()],
                Some(_) => Vec::new(),
            },
            person_capabilities_withheld: sealant_process::identity::fowner_withheld()
                .map(str::to_owned),
            no_new_privileges: sealant_process::platform::no_new_privs(),
        }
    }

    fn metrics(&self) -> RuntimeMetrics {
        let (processes, sessions, _executions) = self.status.counts();
        RuntimeMetrics {
            uptime_millis: self.clock.uptime_millis(),
            events_emitted: self.bus.emitted(),
            events_delivered: self.bus.emitted().saturating_sub(self.bus.dropped()),
            dropped_events: self.bus.dropped(),
            queue_depth: self.bus.queue_depth(),
            spool_bytes: self.bus.spool_bytes(),
            active_processes: processes,
            active_sessions: sessions,
        }
    }

    /// How many interactive sessions (PTYs) are open: what the idle reclaimer reads as a person
    /// at work.
    pub(crate) fn active_sessions(&self) -> usize {
        self.sessions.registry.len()
    }

    pub(crate) async fn dispatch(&self, request: ControlRequest) -> ControlResponse {
        let rid = request.request_id.clone();
        if matches!(
            self.status.state(),
            RuntimeState::ShuttingDown | RuntimeState::Stopped
        ) {
            // Still answer health/metrics during drain, but refuse new work.
            match &request.command {
                Command::RuntimeHealth
                | Command::GetRuntimeMetrics
                | Command::ListProcesses { .. }
                | Command::CaptureStatus
                | Command::LeaseEpoch => {}
                _ => {
                    return ControlResponse::error(
                        rid,
                        ControlError::runtime_shutting_down("runtime is shutting down".to_owned()),
                    );
                }
            }
        }

        // A final capture flush began: this executor admits no new writer (nor a re-plan or a
        // bind, which would change what the last capture is taken of).
        if self.admission_is_closed()
            && matches!(
                &request.command,
                Command::Exec(_)
                    | Command::OpenSession(_)
                    | Command::ExecutionStart(_)
                    | Command::BindMount { .. }
                    | Command::CaptureReplan
                    | Command::DotfilesApply(_)
            )
        {
            return ControlResponse::error(rid, Self::admission_closed_error());
        }
        if let Err(error) = self.admit_writer(&request.command) {
            return ControlResponse::error(rid, error);
        }

        match request.command {
            Command::RuntimeHealth => {
                ControlResponse::ok_with(rid, CommandResult::Health(self.health_report()))
            }
            Command::RuntimeGetCapabilities => {
                ControlResponse::ok_with(rid, CommandResult::Capabilities(self.capabilities()))
            }
            Command::GetRuntimeMetrics => {
                ControlResponse::ok_with(rid, CommandResult::Metrics(self.metrics()))
            }
            Command::RuntimeGracefulShutdown { grace_millis } => {
                // Writers stop, then the final capture (within the shutdown's deadline), then
                // the shutdown.
                self.shutdown_final_flush(grace_millis).await;
                self.shutdown.request_graceful(grace_millis);
                ControlResponse::ok_with(
                    rid,
                    CommandResult::ShutdownAccepted(ShutdownAccepted {
                        grace_millis: self.shutdown.grace_ms(),
                    }),
                )
            }
            Command::RuntimeKill => {
                self.shutdown.request_hard();
                ControlResponse::accepted(rid)
            }
            Command::ExecutionStart(args) => {
                self.status.inc_executions();
                if let Some(id) = args.execution_id {
                    self.fs_execution.start(id);
                }
                ControlResponse::accepted(rid)
            }
            Command::ExecutionStop { execution_id } => {
                self.stop_execution(&execution_id);
                self.fs_execution.stop(&execution_id);
                self.status.dec_executions();
                ControlResponse::accepted(rid)
            }
            Command::Exec(args) => {
                let execution_id = args.execution_id.clone();
                let session = self.session_mark(&args);
                match self.processes.exec_tracked(
                    args,
                    Some(rid.clone()),
                    session,
                    None,
                    self.track_execution(execution_id),
                ) {
                    Ok(accepted) => {
                        ControlResponse::ok_with(rid, CommandResult::ExecAccepted(accepted))
                    }
                    Err(error) => ControlResponse::error(rid, error),
                }
            }
            Command::SignalProcess { process_id, signal } => {
                match self.processes.signal(&process_id, signal) {
                    Ok(()) => ControlResponse::accepted(rid),
                    Err(error) => ControlResponse::error(rid, error),
                }
            }
            Command::KillProcess { process_id } => match self.processes.kill(&process_id) {
                Ok(()) => ControlResponse::accepted(rid),
                Err(error) => ControlResponse::error(rid, error),
            },
            Command::ListProcesses { execution_id } => ControlResponse::ok_with(
                rid,
                CommandResult::ProcessList(ProcessList {
                    processes: self.processes.list(execution_id.as_ref()),
                }),
            ),
            Command::WriteStdin(args) => match (args.process_id, args.session_id) {
                (Some(process_id), None) => {
                    match self
                        .processes
                        .write_stdin(&process_id, args.data.as_slice())
                        .await
                    {
                        Ok(()) => ControlResponse::accepted(rid),
                        Err(error) => ControlResponse::error(rid, error),
                    }
                }
                (None, Some(session_id)) => {
                    match self
                        .sessions
                        .write_input(&session_id, args.data.as_slice())
                        .await
                    {
                        Ok(()) => ControlResponse::accepted(rid),
                        Err(error) => ControlResponse::error(rid, error),
                    }
                }
                _ => ControlResponse::error(
                    rid,
                    ControlError::invalid_argument(
                        "exactly one of processId or sessionId is required".to_owned(),
                    ),
                ),
            },
            Command::CloseStdin { process_id } => {
                match self.processes.close_stdin(&process_id).await {
                    Ok(()) => ControlResponse::accepted(rid),
                    Err(error) => ControlResponse::error(rid, error),
                }
            }
            Command::ListSessions => {
                ControlResponse::ok_with(rid, CommandResult::SessionList(self.sessions.list()))
            }
            Command::OpenSession(args) => {
                let execution_id = args.execution_id.clone();
                match self
                    .sessions
                    .open_tracked(args, self.track_execution(execution_id))
                {
                    Ok(opened) => {
                        ControlResponse::ok_with(rid, CommandResult::SessionOpened(opened))
                    }
                    Err(error) => ControlResponse::error(rid, error),
                }
            }
            Command::CloseSession { session_id } => match self.sessions.close(&session_id) {
                Ok(()) => ControlResponse::accepted(rid),
                Err(error) => ControlResponse::error(rid, error),
            },
            Command::ResizePty {
                session_id,
                cols,
                rows,
            } => match self.sessions.resize(&session_id, cols, rows) {
                Ok(()) => ControlResponse::accepted(rid),
                Err(error) => ControlResponse::error(rid, error),
            },
            Command::SignalSession { session_id, signal } => {
                match self.sessions.signal(&session_id, signal) {
                    Ok(()) => ControlResponse::accepted(rid),
                    Err(error) => ControlResponse::error(rid, error),
                }
            }
            Command::ReadSessionOutput(args) => {
                match self.sessions.read_output(
                    &args.session_id,
                    args.from_sequence,
                    args.max_bytes,
                ) {
                    Ok(output) => {
                        ControlResponse::ok_with(rid, CommandResult::SessionOutput(output))
                    }
                    Err(error) => ControlResponse::error(rid, error),
                }
            }
            Command::SetFeatureState { feature, enabled } => {
                self.set_feature(feature, enabled);
                ControlResponse::accepted(rid)
            }
            Command::BindMount {
                mount_path,
                subpath,
            } => match self.binds.bind(&mount_path, &subpath) {
                Ok(()) => {
                    // A standby's working directory is there from its first bind on.
                    self.attach_filesystem().await;
                    ControlResponse::accepted(rid)
                }
                Err(error) => ControlResponse::error(rid, error),
            },
            Command::CaptureNow { kind } => match self.capture() {
                None => ControlResponse::error(rid, crate::capture::not_enabled()),
                Some(capture) => {
                    match tokio::task::spawn_blocking(move || capture.snap(kind)).await {
                        Ok(Ok(staged)) => {
                            ControlResponse::ok_with(rid, CommandResult::CaptureStaged(staged))
                        }
                        Ok(Err(error)) => ControlResponse::error(rid, error),
                        Err(error) => {
                            ControlResponse::error(rid, ControlError::internal(error.to_string()))
                        }
                    }
                }
            },
            Command::CaptureFlush {
                kind: sealant_protocol::CaptureFlushKind::Final,
                deadline_ms,
                grace_ms,
            } => match self.final_flush(deadline_ms, grace_ms).await {
                // Answered whatever happened: `complete` and `incomplete_reason` say what.
                Some(report) => {
                    ControlResponse::ok_with(rid, CommandResult::CaptureStatus(Box::new(report)))
                }
                None => ControlResponse::error(rid, crate::capture::not_enabled()),
            },
            Command::CaptureFlush {
                kind: sealant_protocol::CaptureFlushKind::Suspend,
                deadline_ms,
                grace_ms: _,
            } => match self.capture() {
                None => ControlResponse::error(rid, crate::capture::not_enabled()),
                Some(capture) => {
                    let deadline = self.suspend_deadline(deadline_ms);
                    match tokio::task::spawn_blocking(move || capture.flush_suspend(deadline)).await
                    {
                        Ok(Ok(report)) => ControlResponse::ok_with(
                            rid,
                            CommandResult::CaptureStatus(Box::new(report)),
                        ),
                        Ok(Err(error)) => ControlResponse::error(rid, error),
                        Err(error) => {
                            ControlResponse::error(rid, ControlError::internal(error.to_string()))
                        }
                    }
                }
            },
            Command::CaptureStatus => match self.capture() {
                None => ControlResponse::error(rid, crate::capture::not_enabled()),
                Some(capture) => ControlResponse::ok_with(
                    rid,
                    CommandResult::CaptureStatus(Box::new(capture.status())),
                ),
            },
            Command::LeaseEpoch => match self.capture() {
                None => ControlResponse::error(rid, crate::capture::not_enabled()),
                Some(capture) => {
                    ControlResponse::ok_with(rid, CommandResult::LeaseEpoch(capture.lease_epoch()))
                }
            },
            Command::CaptureReplan => match self.capture() {
                None => ControlResponse::error(rid, crate::capture::not_enabled()),
                Some(capture) => {
                    match tokio::task::spawn_blocking(move || capture.replan()).await {
                        Ok(Ok(replanned)) => ControlResponse::ok_with(
                            rid,
                            CommandResult::CaptureReplanned(replanned),
                        ),
                        Ok(Err(error)) => ControlResponse::error(rid, error),
                        Err(error) => {
                            ControlResponse::error(rid, ControlError::internal(error.to_string()))
                        }
                    }
                }
            },
            Command::DotfilesApply(args) => {
                let execution_id = args.execution_id.clone();
                // The archives unpack during the call; its bootstrap runs on as a process.
                let unpacking = execution_id.clone().map(|id| self.fs_execution.hold(id));
                let applied = crate::dotfiles_verb::apply(
                    &self.processes,
                    args,
                    rid.clone(),
                    self.track_execution(execution_id),
                )
                .await;
                drop(unpacking);
                match applied {
                    Ok(applied) => {
                        ControlResponse::ok_with(rid, CommandResult::DotfilesApplied(applied))
                    }
                    Err(error) => ControlResponse::error(rid, error),
                }
            }
            Command::RuntimeSyncClock { unix_epoch_ns } => {
                match crate::clock::sync_clock(unix_epoch_ns) {
                    Ok(synced) => ControlResponse::ok_with(rid, CommandResult::ClockSynced(synced)),
                    Err(error) => ControlResponse::error(rid, error),
                }
            }
            // Streaming commands are routed through dispatch_streaming (they need the ConnHandle).
            Command::AttachSession(_)
            | Command::DetachSession { .. }
            | Command::OpenForward(_)
            | Command::CloseForward { .. }
            | Command::OpenSftp(_)
            | Command::CloseSftp { .. }
            | Command::EventsReplaySpooled
            | Command::EventsClaimSpooled { .. }
            | Command::EventsAckSpooled
            | Command::EventsAckLive { .. }
            | Command::EventsMute => ControlResponse::error(
                rid,
                ControlError::unknown_command(
                    "streaming command requires a connection-scoped writer".to_owned(),
                ),
            ),
        }
    }

    /// `events.replaySpooled`: send this connection, as events, what was spooled and no client
    /// received, then say how many. A connection that closes first, or a spool that cannot be
    /// read, hands the whole backlog back for the next ask ([`BacklogClaim`]). With `hold`
    /// (`events.claimSpooled`), the events stay spooled until the connection acknowledges them
    /// (`events.ackSpooled`), and go back for the next ask if it closes first. With `live_ack`,
    /// the connection becomes a live sink (`events.ackLive`) instead of an ordinary one. The
    /// spool is read on blocking threads.
    ///
    /// [`BacklogClaim`]: sealant_telemetry::BacklogClaim
    async fn replay_spooled(
        &self,
        rid: sealant_protocol::RequestId,
        conn: &ConnHandle,
        hold: bool,
        live_ack: bool,
    ) -> ControlResponse {
        /// Spooled events read per blocking task.
        const BATCH: usize = 256;
        let replayed = |events| {
            ControlResponse::ok_with(
                rid.clone(),
                CommandResult::SpooledEventsReplayed(SpooledEventsReplayed { events }),
            )
        };
        // A connection that muted its events reads none: the spool would count them delivered.
        if conn.events_stopped() {
            return ControlResponse::error(
                rid,
                ControlError::invalid_argument(
                    "this connection is sent no events (muted, or a dedicated forward)".to_owned(),
                ),
            );
        }
        // Live events wait until the replay is sent: taken before the claim's boundary (the
        // sink below), so none broadcast after it can overtake an older one replayed.
        let _live_wait = tokio::select! {
            held = conn.hold_live_events() => held,
            () = conn.closed.cancelled() => return replayed(0),
        };
        if !(live_ack && self.hold_live_sink(conn).await) {
            // A connection that asks for the spool takes its events from now on: what is
            // broadcast while it is connected counts as delivered. One that only watches never
            // does.
            let sink = self.bus.sink();
            conn.register_closer(ChannelId::new(SPOOL_SINK), Box::new(move || drop(sink)))
                .await;
            // The connection's closers may have run before this one was registered: a sink left
            // behind would count every later event delivered.
            if conn.closed.is_cancelled()
                && let Some(release) = conn.take_closer(&ChannelId::new(SPOOL_SINK)).await
            {
                release();
            }
        }
        let bus = self.bus.clone();
        let Ok(Some(mut claim)) = tokio::task::spawn_blocking(move || bus.claim_backlog()).await
        else {
            return replayed(0);
        };
        let mut events = 0;
        loop {
            let (back, read) = match tokio::task::spawn_blocking(move || {
                let mut batch = Vec::new();
                let read = loop {
                    if batch.len() == BATCH {
                        break Ok(());
                    }
                    match claim.next_event() {
                        Ok(Some(env)) => batch.push(env),
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(error),
                    }
                };
                (claim, read.map(|()| batch))
            })
            .await
            {
                Ok(read) => read,
                Err(error) => {
                    // The claim went with the task: its events wait for the next ask.
                    tracing::error!(%error, "reading spooled events did not finish");
                    return ControlResponse::error(
                        rid,
                        ControlError::internal("the spooled events could not be read"),
                    );
                }
            };
            claim = back;
            let batch = match read {
                Ok(batch) => batch,
                Err(error) => {
                    tracing::warn!(%error, "spooled events could not be read; they stay spooled");
                    return ControlResponse::error(
                        rid,
                        ControlError::internal("the spooled events could not be read"),
                    );
                }
            };
            if batch.is_empty() {
                break;
            }
            for env in batch {
                let sent = tokio::select! {
                    () = conn.closed.cancelled() => false,
                    sent = conn.out_tx.send(ServerMessage::Event(env)) => sent.is_ok(),
                };
                if !sent {
                    return ControlResponse::error(
                        rid,
                        ControlError::internal("the connection closed during the replay"),
                    );
                }
                events += 1;
            }
        }
        if hold && events > 0 {
            self.hold_spool_claim(claim, conn).await;
        } else {
            claim.finish();
        }
        if events > 0 {
            tracing::info!(events, hold, "replayed spooled events to a client");
        }
        replayed(events)
    }

    /// `events.mute`: send `conn` no more events. Refused on a connection that asked for the
    /// spool: what it is sent counts as delivered, so it must read it.
    async fn mute_events(
        &self,
        rid: sealant_protocol::RequestId,
        conn: &ConnHandle,
    ) -> ControlResponse {
        let asked_for_spool = {
            let closers = conn.closers.lock().await;
            closers.keys().any(|key| {
                let key = key.as_str();
                key == SPOOL_SINK || key == HELD_SPOOL_CLAIM || key.starts_with(LIVE_SINK)
            })
        };
        if asked_for_spool {
            return ControlResponse::error(
                rid,
                ControlError::invalid_argument(
                    "this connection asked for the spool, so it reads its events".to_owned(),
                ),
            );
        }
        conn.stop_events();
        // The forwarder holds this turn while it sends an event, and stops at its next turn: once
        // this has it, no event goes out after the answer.
        let _turn = conn.hold_live_events().await;
        ControlResponse::accepted(rid)
    }

    /// The number of the live sink `conn` holds, if it holds one.
    async fn live_sink_of(conn: &ConnHandle) -> Option<u64> {
        conn.closers
            .lock()
            .await
            .keys()
            .find_map(|key| key.as_str().strip_prefix(LIVE_SINK)?.parse().ok())
    }

    /// Make `conn` a live sink, unless it is one already. `false` when the bus spools nothing,
    /// so has none.
    async fn hold_live_sink(&self, conn: &ConnHandle) -> bool {
        if Self::live_sink_of(conn).await.is_some() {
            return true;
        }
        let Some(sink) = self.bus.live_sink() else {
            return false;
        };
        let number = self.next_live_sink.fetch_add(1, Ordering::Relaxed);
        self.live_sinks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(number, sink);
        let sinks = self.live_sinks.clone();
        let release = move || {
            sinks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&number);
        };
        let key = ChannelId::new(format!("{LIVE_SINK}{number}"));
        conn.register_closer(key.clone(), Box::new(release)).await;
        // The connection's closers may have run before this one was registered: a live sink
        // left behind would hold every later event.
        if conn.closed.is_cancelled()
            && let Some(release) = conn.take_closer(&key).await
        {
            release();
        }
        true
    }

    /// `events.ackLive`: the live sink this connection holds stored what it was sent through
    /// `through`, and with `lost`, lost some since its last ack.
    async fn ack_live(
        &self,
        rid: sealant_protocol::RequestId,
        conn: &ConnHandle,
        through: u64,
        lost: bool,
    ) -> ControlResponse {
        if let Some(number) = Self::live_sink_of(conn).await
            && let Some(sink) = self
                .live_sinks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&number)
        {
            sink.ack(through, lost);
        }
        ControlResponse::accepted(rid)
    }

    /// Keep `claim` until `conn` acknowledges it, or drop it (handing its events back) when
    /// `conn` closes.
    async fn hold_spool_claim(&self, claim: sealant_telemetry::BacklogClaim, conn: &ConnHandle) {
        *self
            .held_spool_claim
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(claim);
        let held = self.held_spool_claim.clone();
        let release = move || drop(held.lock().unwrap_or_else(|e| e.into_inner()).take());
        conn.register_closer(ChannelId::new(HELD_SPOOL_CLAIM), Box::new(release.clone()))
            .await;
        // The connection's closers may have run before this one was registered.
        if conn.closed.is_cancelled() {
            release();
        }
    }

    /// `events.ackSpooled`: the client stored what this connection's claim sent.
    async fn ack_spooled(
        &self,
        rid: sealant_protocol::RequestId,
        conn: &ConnHandle,
    ) -> ControlResponse {
        // Only the connection that holds the claim has its closer.
        if conn
            .take_closer(&ChannelId::new(HELD_SPOOL_CLAIM))
            .await
            .is_some()
            && let Some(claim) = self
                .held_spool_claim
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
        {
            claim.finish();
        }
        ControlResponse::accepted(rid)
    }

    /// The running session an `exec` names, whose marker it may carry.
    fn session_mark(
        &self,
        args: &sealant_protocol::ExecArgs,
    ) -> Option<sealant_process::SessionMark> {
        let session = self
            .sessions
            .registry
            .get_running(args.session_id.as_ref()?)?;
        (!*session.exit_watch().borrow()).then(|| session.mark())
    }

    /// The `track` of an exec or session under `execution_id`: called once it is admitted, just
    /// before its process is spawned, it holds the execution in the running set; the release it
    /// returns, called when the process finishes, lets it go a linger later. While it is the only
    /// execution running, filesystem events name it.
    fn track_execution(
        &self,
        execution_id: Option<ExecutionId>,
    ) -> impl FnOnce() -> Box<dyn FnOnce() + Send> + use<> {
        let active = self.fs_execution.clone();
        move || {
            let hold = execution_id.map(|id| active.hold(id));
            Box::new(move || {
                let Some(hold) = hold else { return };
                tokio::spawn(async move {
                    // A write just before the end can reach the watcher just after it.
                    tokio::time::sleep(EXECUTION_HOLD_LINGER).await;
                    drop(hold);
                });
            })
        }
    }

    fn stop_execution(&self, execution_id: &ExecutionId) {
        for summary in self.processes.list(Some(execution_id)) {
            if !matches!(summary.state, ProcessState::Exited | ProcessState::Signaled) {
                let _ = self.processes.signal(&summary.process_id, Signal::Term);
            }
        }
    }

    /// The inbound sink of an attached exec's channel: each `Data` frame is written to the
    /// process's stdin in order, and an `End` closes it. The feeder stops once the process is gone
    /// or a write fails.
    ///
    /// The input is paced by credits (`exec.attach-stdin-window.v1`): the client starts with
    /// [`STDIN_WINDOW`], and each frame's credits go back to it, in a window update on `out_tx`,
    /// once the process has read the frame. The feeder holds a whole window, so a client within
    /// its credits never finds it full: a process that leaves its input unread for as long as it
    /// likes (`sleep 60; cat`) only stops the client sending, never the connection's reader. A
    /// client that ignores credits fills it, and the control server closes the channel when that
    /// lasts ([`sealant_control::INBOUND_STALL`]).
    fn stdin_feeder(
        &self,
        process_id: sealant_protocol::ProcessId,
        channel_id: ChannelId,
        out_tx: tokio::sync::mpsc::Sender<ServerMessage>,
    ) -> tokio::sync::mpsc::Sender<sealant_protocol::StreamPayload> {
        let (inbound, mut frames) =
            tokio::sync::mpsc::channel::<sealant_protocol::StreamPayload>(STDIN_FEED_FRAMES);
        let processes = self.processes.clone();
        tokio::spawn(async move {
            // Credits the process has used up and the client was not yet given back. Given
            // back in batches, or once nothing more is queued, so a burst costs few updates.
            let mut owed = 0;
            while let Some(payload) = frames.recv().await {
                match payload {
                    sealant_protocol::StreamPayload::Data { data } => {
                        if let Err(error) =
                            processes.write_stdin(&process_id, data.as_slice()).await
                        {
                            tracing::debug!(
                                channel = %channel_id,
                                %error,
                                "stopped feeding an attached exec's stdin"
                            );
                            break;
                        }
                        owed += stdin_frame_cost(data.len());
                        if owed >= STDIN_WINDOW / 4 || frames.is_empty() {
                            let grant = sealant_protocol::StreamFrame::window_update(
                                channel_id.clone(),
                                0,
                                owed,
                            );
                            if out_tx.send(ServerMessage::Stream(grant)).await.is_err() {
                                break;
                            }
                            owed = 0;
                        }
                    }
                    sealant_protocol::StreamPayload::End(_) => {
                        let _ = processes.close_stdin(&process_id).await;
                        break;
                    }
                    sealant_protocol::StreamPayload::WindowUpdate { .. } => {}
                }
            }
        });
        inbound
    }

    /// Dispatch the connection-scoped streaming commands (gateway consolidation §1.A/§1.B/§1.C).
    ///
    /// Each open binds a fresh [`ChannelId`] to a byte source and pumps it over `conn.out_tx` with
    /// backpressure; inbound bytes arrive as `ClientMessage::Stream` and are routed by the control
    /// server to the sink registered here. None of these touch the telemetry `EventBus`.
    async fn dispatch_streaming(
        &self,
        request: ControlRequest,
        conn: &ConnHandle,
    ) -> ControlResponse {
        let rid = request.request_id.clone();
        if matches!(
            self.status.state(),
            RuntimeState::ShuttingDown | RuntimeState::Stopped
        ) {
            return ControlResponse::error(
                rid,
                ControlError::runtime_shutting_down("runtime is shutting down".to_owned()),
            );
        }
        // An exec-attach spawns a writer, and so does an `sftp-server`.
        if self.admission_is_closed()
            && matches!(&request.command, Command::Exec(_) | Command::OpenSftp(_))
        {
            return ControlResponse::error(rid, Self::admission_closed_error());
        }
        if let Err(error) = self.admit_writer(&request.command) {
            return ControlResponse::error(rid, error);
        }

        match request.command {
            // §1.A exec-attach — run a non-PTY process and bind its stdout/stderr to a fresh
            // reliable channel (VSCode's non-PTY bootstrap reads its output losslessly here).
            Command::Exec(args) => {
                let execution_id = args.execution_id.clone();
                let channel_id = self.idgen.channel_id();
                let stderr_channel_id = args.separate_stderr.then(|| self.idgen.channel_id());
                let session = self.session_mark(&args);
                let stdin = args.stdin;
                let window = args.output_window_bytes;
                // Told once the process is finished and its `End`s are sent or handed off.
                let (finished_tx, finished) = tokio::sync::oneshot::channel();
                let mut sink = AttachSink::new(channel_id.clone(), conn.out_tx.clone())
                    .with_window(conn.open_output_window(&channel_id, window))
                    .on_finish(finished_tx);
                if let Some(stderr) = &stderr_channel_id {
                    sink =
                        sink.with_stderr(stderr.clone(), conn.open_output_window(stderr, window));
                }
                match self.processes.exec_tracked(
                    args,
                    Some(rid.clone()),
                    session,
                    Some(sink),
                    self.track_execution(execution_id),
                ) {
                    Ok(accepted) => {
                        // Eager closer: a connection drop kills the attached process group (so a
                        // disconnected gateway does not leave a bootstrap exec running). The capture
                        // tasks then hit EOF and exit; the waiter reaps the registry entry.
                        let processes = self.processes.clone();
                        let close_proc = accepted.process_id.clone();
                        conn.register_closer(
                            channel_id.clone(),
                            Box::new(move || {
                                let _ = processes.kill(&close_proc);
                            }),
                        )
                        .await;
                        // With `stdin`, what the client writes on the channel is the process's
                        // input, and its End closes it. Its first credits go out before the
                        // answer, so a client has them when it learns the channel.
                        if stdin {
                            let inbound = self.stdin_feeder(
                                accepted.process_id.clone(),
                                channel_id.clone(),
                                conn.out_tx.clone(),
                            );
                            conn.register_channel(channel_id.clone(), inbound).await;
                            let window = sealant_protocol::StreamFrame::window_update(
                                channel_id.clone(),
                                0,
                                STDIN_WINDOW,
                            );
                            let _ = conn.out_tx.send(ServerMessage::Stream(window)).await;
                        }
                        // Once the process is finished nothing more comes on its channels but
                        // their `End`s: forget the stdin feeder's sink (which ends the feeder),
                        // the closer and the windows then, not when the connection closes.
                        // Spawned after they are registered, so this never runs before them.
                        let (owner, ended) = (conn.clone(), channel_id.clone());
                        let ended_stderr = stderr_channel_id.clone();
                        tokio::spawn(async move {
                            let _ = finished.await;
                            owner.deregister_channel(&ended).await;
                            if let Some(stderr) = &ended_stderr {
                                owner.deregister_channel(stderr).await;
                            }
                        });
                        ControlResponse::ok_with(
                            rid,
                            CommandResult::ProcessAttached(ProcessAttached {
                                process_id: accepted.process_id,
                                pid: accepted.pid,
                                pgid: accepted.pgid,
                                channel_id,
                                stderr_channel_id,
                            }),
                        )
                    }
                    Err(error) => {
                        conn.close_output_window(&channel_id);
                        if let Some(stderr) = &stderr_channel_id {
                            conn.close_output_window(stderr);
                        }
                        ControlResponse::error(rid, error)
                    }
                }
            }

            // §1.A — attach a session's PTY output to a fresh reliable channel, optionally
            // replaying the durable journal from a sequence first (reattach + scrollback).
            Command::AttachSession(args) => {
                let channel_id = self.idgen.channel_id();
                let window = conn.open_output_window(&channel_id, args.output_window_bytes);
                let subscribe = tracing::info_span!(
                    "sealantd.session.stream_output",
                    sealantd.replay = args.from_sequence.is_some(),
                );
                let (ended_tx, ended) = tokio::sync::oneshot::channel::<()>();
                match self
                    .sessions
                    .attach_tracked(
                        &args.session_id,
                        channel_id.clone(),
                        conn.out_tx.clone(),
                        args.from_sequence,
                        window,
                        Some(ended_tx),
                    )
                    .instrument(subscribe)
                    .await
                {
                    Ok(cursor) => {
                        // No inbound sink for attach: client keystrokes use writeStdin (the PTY is
                        // the input path). Register an eager closer so a connection drop detaches the
                        // session (the capture loop stops fanning out) — the same eager teardown path
                        // as forwards/sftp.
                        let sessions = self.sessions.clone();
                        let detach_channel = channel_id.clone();
                        conn.register_closer(
                            channel_id.clone(),
                            Box::new(move || sessions.detach(&detach_channel)),
                        )
                        .await;
                        // Once the attachment is over (its `End` sent at the session's exit),
                        // nothing more comes on the channel: forget its closer and window then.
                        // Spawned after they are registered, so this never runs before them.
                        let (owner, ended_channel) = (conn.clone(), channel_id.clone());
                        tokio::spawn(async move {
                            let _ = ended.await;
                            owner.deregister_channel(&ended_channel).await;
                        });
                        ControlResponse::ok_with(
                            rid,
                            CommandResult::StreamAttached(StreamAttached {
                                channel_id,
                                start_sequence: Some(cursor.start),
                                first_available_sequence: Some(cursor.first),
                                next_sequence: Some(cursor.next),
                            }),
                        )
                    }
                    Err(error) => {
                        conn.close_output_window(&channel_id);
                        ControlResponse::error(rid, error)
                    }
                }
            }
            Command::DetachSession { channel_id } => {
                self.sessions.detach(&channel_id);
                conn.deregister_channel(&channel_id).await;
                ControlResponse::accepted(rid)
            }

            // §1.B — open a direct-tcpip forward to host:port.
            //
            // Forwarding is a gateway *transport* primitive (the SSH direct-tcpip substrate), not
            // telemetry capture. It is deliberately NOT gated on `Feature::NetworkCollection` — that
            // kill switch governs whether the daemon *observes/records* network traffic, a separate
            // concern from whether a tunnel may be opened at all. Like session-attach and SFTP, the
            // forward is a connection-scoped channel with its own eager teardown; it carries bytes,
            // it does not capture them.
            Command::OpenForward(args) => {
                if args.dedicated {
                    conn.stop_events();
                }
                let channel_id = self.idgen.channel_id();
                let owner = match &args.owner_session_id {
                    None => None,
                    Some(_) if args.protocol == ForwardProtocol::Udp => {
                        let error = ControlError::invalid_argument(
                            "a bound forward is TCP only".to_owned(),
                        );
                        return ControlResponse::error(rid, error);
                    }
                    Some(session_id) => match self.sessions.registry.get_running(session_id) {
                        Some(leader) if !*leader.exit_watch().borrow() => Some(ForwardOwner {
                            session_id: session_id.clone(),
                            leader_pid: leader.pid,
                            mark: leader.mark(),
                            exited: leader.exit_watch(),
                        }),
                        _ => {
                            let refusal = refusal_error(
                                ForwardBindingRefusal::OwnerExited,
                                session_id.as_str(),
                            );
                            return ControlResponse::error(rid, refusal);
                        }
                    },
                };
                let window = conn.open_output_window(&channel_id, args.output_window_bytes);
                // The forward reads its target only once `ForwardOpened` is queued: a target that
                // talks first would otherwise put its bytes ahead of the answer, and a dedicated
                // forward's client refuses more than its mark of those.
                let open = self.forwards.open(
                    channel_id.clone(),
                    &args.host,
                    args.port,
                    args.protocol,
                    owner,
                    conn.out_tx.clone(),
                    window,
                    conn.after_answer().opened(),
                );
                // A closed connection drops the open where it waits (the dial or the binding
                // check), which closes its socket; nothing has started yet that a closer would
                // have to reap.
                let opened = tokio::select! {
                    opened = open => opened,
                    () = conn.closed.cancelled() => Err(ControlError::internal(
                        "the connection closed before the forward opened".to_owned(),
                    )),
                };
                match opened {
                    Ok(opened) => {
                        conn.register_channel(channel_id.clone(), opened.inbound)
                            .await;
                        // Eager closer: on connection drop, abort BOTH pumps and reap the
                        // ForwardRuntime map entry. Without this an idle upstream's socket→gateway
                        // pump blocks on read() forever (it never calls out_tx.send, so never sees
                        // the closed queue), leaking the task, the socket FD, and the map entry.
                        let forwards = self.forwards.clone();
                        let close_channel = channel_id.clone();
                        conn.register_closer(
                            channel_id.clone(),
                            Box::new(move || forwards.close(&close_channel)),
                        )
                        .await;
                        // A forward ends by itself once its target's side ends, and the client,
                        // for which its `End` is the channel's close, sends nothing more: forget
                        // its sink (which lets its write side finish) and closer then. Registered
                        // first, so this never runs before them.
                        let (owner, ended_channel) = (conn.clone(), channel_id.clone());
                        tokio::spawn(async move {
                            let _ = opened.ended.await;
                            owner.deregister_channel(&ended_channel).await;
                        });
                        ControlResponse::ok_with(
                            rid,
                            CommandResult::ForwardOpened(ForwardOpened {
                                channel_id,
                                bound_session_id: args.owner_session_id,
                            }),
                        )
                    }
                    Err(error) => {
                        conn.close_output_window(&channel_id);
                        ControlResponse::error(rid, error)
                    }
                }
            }
            Command::CloseForward { channel_id } => {
                self.forwards.close(&channel_id);
                conn.deregister_channel(&channel_id).await;
                ControlResponse::accepted(rid)
            }

            // §1.C — open an SFTP bridge (in-container sftp-server stdio).
            Command::OpenSftp(args) => {
                // A named user is resolved and admitted as for an exec, before anything starts.
                let as_user = match args.user.as_deref().map(|user| self.sftp_user(user)) {
                    Some(Ok(as_user)) => Some(as_user),
                    Some(Err(error)) => return ControlResponse::error(rid, error),
                    None => None,
                };
                let cwd = args
                    .cwd
                    .map_or_else(|| self.config.workspace_root.clone(), Into::into);
                let channel_id = self.idgen.channel_id();
                let window = conn.open_output_window(&channel_id, args.output_window_bytes);
                match self.sftp.open(
                    channel_id.clone(),
                    &cwd,
                    as_user.as_ref().map(|(user, env)| (user, env.as_slice())),
                    conn.out_tx.clone(),
                    window,
                ) {
                    Ok(bridge) => {
                        conn.register_channel(channel_id.clone(), bridge.inbound)
                            .await;
                        // Eager closer: on connection drop, abort all bridge tasks and reap the
                        // SftpRuntime map entry (kill_on_drop reaps the child). Without this an
                        // sftp-server that produces no output leaves its stdout→gateway pump blocked
                        // on read(), leaking the task and the map entry — same hazard as forwards.
                        let sftp = self.sftp.clone();
                        let close_channel = channel_id.clone();
                        conn.register_closer(
                            channel_id.clone(),
                            Box::new(move || sftp.close(&close_channel)),
                        )
                        .await;
                        // An `sftp-server` that exits leaves the runtime by itself once its `End`
                        // is sent: forget its sink, closer and window then. Spawned after they
                        // are registered, so this never runs before them.
                        let (owner, ended_channel) = (conn.clone(), channel_id.clone());
                        let ended = bridge.ended;
                        tokio::spawn(async move {
                            let _ = ended.await;
                            owner.deregister_channel(&ended_channel).await;
                        });
                        ControlResponse::ok_with(
                            rid,
                            CommandResult::SftpOpened(SftpOpened { channel_id }),
                        )
                    }
                    Err(error) => {
                        conn.close_output_window(&channel_id);
                        ControlResponse::error(rid, error)
                    }
                }
            }
            Command::CloseSftp { channel_id } => {
                self.sftp.close(&channel_id);
                conn.deregister_channel(&channel_id).await;
                ControlResponse::accepted(rid)
            }
            Command::EventsReplaySpooled => self.replay_spooled(rid, conn, false, false).await,
            Command::EventsClaimSpooled { live_ack } => {
                self.replay_spooled(rid, conn, true, live_ack).await
            }
            Command::EventsAckSpooled => self.ack_spooled(rid, conn).await,
            Command::EventsAckLive {
                through_sequence,
                lost,
            } => self.ack_live(rid, conn, through_sequence.get(), lost).await,
            Command::EventsMute => self.mute_events(rid, conn).await,

            // Unreachable: handle_on_connection only routes the streaming commands here.
            other => ControlResponse::error(
                rid,
                ControlError::unknown_command(format!(
                    "{} is not a streaming command",
                    other.name()
                )),
            ),
        }
    }
}

impl Runtime {
    /// `openSession` with `pace_output` (ssh-gateway's terminals): the session belongs to the
    /// connection that opened it and closes with it, as an attached exec's process does, so a
    /// gateway that crashes or drops its connection leaves no shell behind. A session opened
    /// without pacing (a Mend pipe, a shared web terminal) outlives every connection.
    async fn open_owned_session(
        &self,
        request: ControlRequest,
        conn: &ConnHandle,
    ) -> ControlResponse {
        let response = self.dispatch(request).await;
        let ResponseOutcome::Ok {
            result: Some(CommandResult::SessionOpened(opened)),
        } = &response.outcome
        else {
            return response;
        };
        let session_id = opened.session_id.clone();
        let key = ChannelId::new(format!("{OWNED_SESSION}{session_id}"));
        let sessions = self.sessions.clone();
        let owned = session_id.clone();
        conn.register_closer(
            key.clone(),
            Box::new(move || {
                // One that exited already keeps its tombstone for whoever reads it.
                if sessions.registry.get_running(&owned).is_some() {
                    let _ = sessions.close(&owned);
                }
            }),
        )
        .await;
        // The connection's closers may have run before this one was registered.
        if conn.closed.is_cancelled()
            && let Some(close) = conn.take_closer(&key).await
        {
            close();
        }
        // A session that exits needs its closer no more: forget it, so a long-lived connection
        // does not gather them.
        let exited = self
            .sessions
            .registry
            .get_running(&session_id)
            .map(|entry| entry.exit_watch());
        let owner = conn.clone();
        tokio::spawn(async move {
            if let Some(mut exited) = exited {
                let _ = exited.wait_for(|exited| *exited).await;
            }
            let _ = owner.take_closer(&key).await;
        });
        response
    }

    /// The user an `sftp-server` runs as and its whole environment, as an exec as that user gets
    /// it: the daemon's child environment less what a person never inherits, the image's person
    /// environment, then the user's identity. Refused (`invalid-argument`) for a user the
    /// runtime's people do not admit, root included.
    fn sftp_user(
        &self,
        user: &str,
    ) -> Result<(sealant_process::identity::RunAs, Vec<(String, String)>), ControlError> {
        use sealant_process::identity;
        let run_as = identity::RunAs::resolve(user, &self.config.people)
            .map_err(ControlError::invalid_argument)?;
        run_as.prepare_dirs().map_err(|e| {
            ControlError::process_start_failed(format!(
                "the private directories of user {}: {e}",
                run_as.name
            ))
        })?;
        let inherited = |key: &str| {
            !(identity::withheld_from_person(key)
                || self.config.person_withheld.iter().any(|k| k == key))
        };
        let mut env: Vec<(String, String)> = self
            .config
            .child_env
            .iter()
            .filter(|v| inherited(&v.key))
            .map(|v| (v.key.clone(), v.value.clone()))
            .collect();
        let base_path = env
            .iter()
            .rev()
            .find(|(key, _)| key == "PATH")
            .map(|(_, value)| value.clone());
        env.extend(identity::person_env(base_path.as_deref()));
        env.extend(run_as.env());
        Ok((run_as, env))
    }
}

/// A control connection's events: the bus's [`Subscription`], which re-sends the critical events
/// a connection that falls behind missed.
///
/// [`Subscription`]: sealant_telemetry::Subscription
#[derive(Debug)]
pub struct ControlEvents(sealant_telemetry::Subscription);

impl EventSubscription for ControlEvents {
    async fn recv(&mut self) -> Option<sealant_protocol::EventDelivery> {
        self.0.recv().await
    }
}

impl ControlService for Runtime {
    async fn handle_on_connection(
        &self,
        request: ControlRequest,
        conn: &ConnHandle,
    ) -> ControlResponse {
        // Streaming commands need this connection's backpressured writer + channel registry; the
        // rest go through the connection-agnostic dispatch unchanged. An `exec` with `attach: true`
        // is exec-attach (§1.A): it also needs the connection's writer, so route it here too.
        match &request.command {
            Command::AttachSession(_)
            | Command::DetachSession { .. }
            | Command::OpenForward(_)
            | Command::CloseForward { .. }
            | Command::OpenSftp(_)
            | Command::CloseSftp { .. }
            | Command::EventsReplaySpooled
            | Command::EventsClaimSpooled { .. }
            | Command::EventsAckSpooled
            | Command::EventsAckLive { .. }
            | Command::EventsMute => self.dispatch_streaming(request, conn).await,
            Command::Exec(args) if args.attach => self.dispatch_streaming(request, conn).await,
            Command::OpenSession(args) if args.pace_output => {
                self.open_owned_session(request, conn).await
            }
            _ => self.dispatch(request).await,
        }
    }

    type Events = ControlEvents;

    fn subscribe_events(&self) -> ControlEvents {
        ControlEvents(self.bus.subscription())
    }

    fn max_frame_bytes(&self) -> u32 {
        self.config.limits.max_frame_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sealant_protocol::{
        AttachSessionArgs, ExecArgs, OpenSessionArgs, RequestId, ResponseOutcome, SessionId,
        SessionMode,
    };
    use sealant_runtime_core::new_runtime_id;
    use tokio::sync::broadcast::Receiver;

    fn exec(execution_id: &str, executable: &str) -> Command {
        Command::Exec(ExecArgs {
            user: None,
            execution_id: Some(ExecutionId::new(execution_id.to_owned())),
            session_id: None,
            executable: executable.to_owned(),
            args: vec!["30".to_owned()],
            cwd: None,
            env: vec![],
            secret_env: vec![],
            stdin: false,
            attach: false,
            separate_stderr: false,
            timeout_millis: None,
            background: false,
            capture: None,
            graceful_signal: None,
            output_window_bytes: None,
        })
    }

    async fn send(runtime: &Runtime, command: Command) -> ResponseOutcome {
        runtime
            .dispatch(ControlRequest::new(RequestId::new("r"), command))
            .await
            .outcome
    }

    async fn start_sleep(runtime: &Runtime, execution_id: &str) -> ProcessId {
        match send(runtime, exec(execution_id, "/bin/sleep")).await {
            ResponseOutcome::Ok {
                result: Some(CommandResult::ExecAccepted(accepted)),
            } => accepted.process_id,
            other => panic!("exec: {other:?}"),
        }
    }

    /// Kill a process the test started and wait until it no longer counts as running.
    async fn end(runtime: &Runtime, process_id: ProcessId) {
        let finished = runtime
            .processes
            .registry
            .get(&process_id)
            .map(|entry| entry.finished_watch());
        let _ = send(runtime, Command::KillProcess { process_id }).await;
        if let Some(mut finished) = finished {
            let _ = tokio::time::timeout(Duration::from_secs(5), finished.wait_for(|f| *f)).await;
        }
        // The hold drops on its own task, a linger after the process finishes.
        tokio::time::sleep(EXECUTION_HOLD_LINGER + Duration::from_millis(100)).await;
    }

    /// Write `name` in the workspace and return what its `file.changed` names.
    async fn change(
        rx: &mut Receiver<EventEnvelope>,
        root: &std::path::Path,
        name: &str,
    ) -> (Option<String>, Confidence) {
        std::fs::write(root.join(name), name).expect("write");
        loop {
            let env = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("a file event")
                .expect("event");
            if let EventPayload::FileChange(c) = &env.payload
                && c.path == name
            {
                return (
                    env.execution_id.map(|id| id.as_str().to_owned()),
                    env.confidence,
                );
            }
        }
    }

    /// A standby boots before its working directory exists: file watching waits, and health says
    /// so, until the directory is bound; then a change in it is observed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_standbys_file_watch_starts_once_its_working_directory_is_bound() {
        let tmp = tempfile::tempdir().expect("tmp");
        let worktree = tmp.path().join("roots/wt-a");
        std::fs::create_dir_all(&worktree).expect("worktree");
        let repo = tmp.path().join("repo");
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root.clone_from(&repo);
        config.watch_filesystem = true;
        config.session_journal_dir = Some(tmp.path().join(".journal"));
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(2_000)));
        runtime.mark_healthy();
        let mut rx = runtime.bus.subscribe();
        runtime.start_filesystem();
        let watching = |runtime: &Runtime| {
            runtime
                .health_report()
                .feature_states
                .iter()
                .any(|f| f.feature == Feature::LiveFilesystemWatching && f.enabled)
        };
        assert!(!watching(&runtime));
        assert!(
            runtime
                .health_report()
                .degradation_reasons
                .contains(&FS_WATCH_WAITING.to_owned())
        );

        // The bind points the working directory at a worktree, as `bindMount` does.
        std::os::unix::fs::symlink(&worktree, &repo).expect("bind");
        runtime.attach_filesystem().await;
        assert!(watching(&runtime));
        assert!(runtime.health_report().degradation_reasons.is_empty());
        assert_eq!(
            change(&mut rx, &repo, "after-bind.txt").await.1,
            Confidence::Observed
        );
        // Binding again changes nothing: one watch.
        runtime.attach_filesystem().await;
        assert!(watching(&runtime));
    }

    /// A file change names the one execution running; a refused exec changes nothing; while two
    /// run at once (an exec or a session), a change names neither; when one ends, the other owns
    /// changes again, and when none runs they name none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn file_changes_name_an_execution_only_while_it_runs_alone() {
        let tmp = tempfile::tempdir().expect("tmp");
        let root = tmp.path().to_path_buf();
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root.clone_from(&root);
        config.watch_filesystem = true;
        config.session_journal_dir = Some(tmp.path().join(".journal"));
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(2_000)));
        runtime.mark_healthy();
        let mut rx = runtime.bus.subscribe();
        runtime.start_filesystem();
        let run = Some("run-a".to_owned());

        let run_a = start_sleep(&runtime, "run-a").await;
        assert_eq!(
            change(&mut rx, &root, "alone.txt").await,
            (run.clone(), Confidence::Observed)
        );

        // A second exec that never starts is never running.
        assert!(matches!(
            send(&runtime, exec("run-b", "/nonexistent/sleep")).await,
            ResponseOutcome::Error { .. }
        ));
        assert_eq!(
            change(&mut rx, &root, "after-refused.txt").await,
            (run.clone(), Confidence::Observed)
        );

        let run_b = start_sleep(&runtime, "run-b").await;
        assert_eq!(
            change(&mut rx, &root, "two-execs.txt").await,
            (None, Confidence::Unknown)
        );
        end(&runtime, run_b).await;
        assert_eq!(
            change(&mut rx, &root, "b-ended.txt").await,
            (run.clone(), Confidence::Observed)
        );

        let opened = send(
            &runtime,
            Command::OpenSession(OpenSessionArgs {
                pace_output: false,
                user: None,
                execution_id: Some(ExecutionId::new("shell".to_owned())),
                shell: Some("/bin/sleep".to_owned()),
                args: vec!["30".to_owned()],
                cwd: None,
                env: vec![],
                secret_env: vec![],
                cols: 80,
                rows: 24,
                term: None,
                mode: SessionMode::Pipe,
            }),
        )
        .await;
        let session: SessionId = match opened {
            ResponseOutcome::Ok {
                result: Some(CommandResult::SessionOpened(opened)),
            } => opened.session_id,
            other => panic!("open session: {other:?}"),
        };
        assert_eq!(
            change(&mut rx, &root, "exec-and-session.txt").await,
            (None, Confidence::Unknown)
        );
        let mut exited = runtime
            .sessions
            .registry
            .get(&session)
            .expect("session")
            .exit_watch();
        let _ = send(
            &runtime,
            Command::CloseSession {
                session_id: session,
            },
        )
        .await;
        let _ = tokio::time::timeout(Duration::from_secs(5), exited.wait_for(|e| *e)).await;
        tokio::time::sleep(EXECUTION_HOLD_LINGER + Duration::from_millis(100)).await;
        assert_eq!(
            change(&mut rx, &root, "session-ended.txt").await,
            (run.clone(), Confidence::Observed)
        );

        end(&runtime, run_a).await;
        assert_eq!(
            change(&mut rx, &root, "none-running.txt").await,
            (None, Confidence::Observed)
        );
    }

    /// A connection the test drives by hand, its outbound queue read by a task that keeps every
    /// stream frame it sees.
    fn test_conn() -> (ConnHandle, Arc<Mutex<Vec<sealant_protocol::StreamFrame>>>) {
        let (out_tx, mut out_rx) = tokio::sync::mpsc::channel::<ServerMessage>(256);
        let frames = Arc::new(Mutex::new(Vec::new()));
        let seen = frames.clone();
        tokio::spawn(async move {
            while let Some(message) = out_rx.recv().await {
                if let ServerMessage::Stream(frame) = message {
                    seen.lock().unwrap_or_else(|e| e.into_inner()).push(frame);
                }
            }
        });
        let (_shutdown_tx, shutdown) = tokio::sync::watch::channel(false);
        let conn = ConnHandle {
            out_tx,
            channels: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            closers: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
            shutdown,
            stop_events: Arc::new(tokio::sync::Notify::new()),
            closed: tokio_util::sync::CancellationToken::new(),
            live_events: Arc::new(tokio::sync::Mutex::new(())),
            windows: Arc::new(Mutex::new(HashMap::new())),
            events_stopped: Arc::new(AtomicBool::new(false)),
            answer: sealant_control::AnswerSlot::default(),
        };
        (conn, frames)
    }

    /// Attached execs with stdin that exit by themselves, the client never closing their input,
    /// leave nothing behind on their connection: no inbound sink (so no stdin feeder), no closer
    /// and no output window, long before the connection closes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn attached_execs_with_stdin_that_exit_leave_nothing_on_their_connection() {
        const EXECS: usize = 50;
        let tmp = tempfile::tempdir().expect("tmp");
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = tmp.path().to_path_buf();
        config.exec_drain_ms = 20;
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(2_000)));
        runtime.mark_healthy();
        let (conn, frames) = test_conn();
        // First prove with a gated exec that a live stdin feeder is registered and then dropped
        // when the process exits by itself (the client never closing stdin): `/bin/true` below can
        // exit and clean up before the test locks `conn.channels`.
        let gate = tmp.path().join("go");
        let Command::Exec(mut gated_args) = exec("run-gated", "/bin/sh") else {
            unreachable!()
        };
        gated_args.args = vec![
            "-c".to_owned(),
            format!("while [ ! -f '{}' ]; do sleep 0.01; done", gate.display()),
        ];
        gated_args.stdin = true;
        gated_args.attach = true;
        gated_args.separate_stderr = true;
        gated_args.output_window_bytes = Some(64 * 1024);
        let gated_req = ControlRequest::new(RequestId::new("r-gated"), Command::Exec(gated_args));
        let gated = match runtime.handle_on_connection(gated_req, &conn).await.outcome {
            ResponseOutcome::Ok {
                result: Some(CommandResult::ProcessAttached(attached)),
            } => attached,
            other => panic!("gated exec: {other:?}"),
        };
        let gated_feeder = conn
            .channels
            .lock()
            .await
            .get(&gated.channel_id)
            .expect("live exec has a stdin feeder")
            .downgrade();
        std::fs::write(&gate, b"go").expect("release gate");

        let mut feeders = vec![gated_feeder];
        let mut channels = vec![gated.channel_id];
        for i in 0..EXECS {
            let Command::Exec(mut args) = exec(&format!("run-{i}"), "/bin/true") else {
                unreachable!()
            };
            args.args.clear();
            args.stdin = true;
            args.attach = true;
            args.separate_stderr = true;
            args.output_window_bytes = Some(64 * 1024);
            let request = ControlRequest::new(RequestId::new(format!("r{i}")), Command::Exec(args));
            let attached = match runtime.handle_on_connection(request, &conn).await.outcome {
                ResponseOutcome::Ok {
                    result: Some(CommandResult::ProcessAttached(attached)),
                } => attached,
                other => panic!("exec: {other:?}"),
            };
            // A weak handle on any feeder still registered before `/bin/true` finishes.
            if let Some(sink) = conn.channels.lock().await.get(&attached.channel_id) {
                feeders.push(sink.downgrade());
            }
            channels.push(attached.channel_id);
        }
        let expected_ends = channels.len();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let ended = {
                    let frames = frames.lock().unwrap_or_else(|e| e.into_inner());
                    channels
                        .iter()
                        .filter(|channel| {
                            frames.iter().any(|f| {
                                &f.channel_id == *channel
                                    && matches!(f.payload, sealant_protocol::StreamPayload::End(_))
                            })
                        })
                        .count()
                };
                let left = (
                    conn.channels.lock().await.len(),
                    conn.closers.lock().await.len(),
                    conn.windows.lock().unwrap_or_else(|e| e.into_inner()).len(),
                );
                if ended == expected_ends && left == (0, 0, 0) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "left behind: {} sinks, {} closers",
                conn.channels.try_lock().map_or(usize::MAX, |c| c.len()),
                conn.closers.try_lock().map_or(usize::MAX, |c| c.len()),
            )
        });
        assert!(
            feeders.iter().all(|feeder| feeder.upgrade().is_none()),
            "every stdin feeder's sink is dropped"
        );
        assert!(!conn.closed.is_cancelled(), "the connection is still open");
    }

    /// A runtime in a fresh temporary workspace, ready for requests.
    fn ready_runtime(tmp: &tempfile::TempDir) -> Arc<Runtime> {
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = tmp.path().to_path_buf();
        config.default_shell = "/bin/sh".to_owned();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(2_000)));
        runtime.mark_healthy();
        runtime
    }

    /// Open a session running `script` on `conn`, paced or not, and return its id.
    async fn open_session_on(
        runtime: &Runtime,
        conn: &ConnHandle,
        script: &str,
        pace_output: bool,
    ) -> SessionId {
        let open = Command::OpenSession(OpenSessionArgs {
            pace_output,
            user: None,
            execution_id: None,
            shell: Some("/bin/sh".to_owned()),
            args: vec!["-c".to_owned(), script.to_owned()],
            cwd: None,
            env: vec![],
            secret_env: vec![],
            cols: 80,
            rows: 24,
            term: None,
            mode: SessionMode::Pty,
        });
        let request = ControlRequest::new(RequestId::new("open"), open);
        match runtime.handle_on_connection(request, conn).await.outcome {
            ResponseOutcome::Ok {
                result: Some(CommandResult::SessionOpened(opened)),
            } => opened.session_id,
            other => panic!("open session: {other:?}"),
        }
    }

    /// What a connection's end does to what it opened: its closers run.
    async fn drop_connection(conn: &ConnHandle) {
        conn.closed.cancel();
        conn.close_output_windows();
        let closers: Vec<_> = conn.closers.lock().await.drain().map(|(_, c)| c).collect();
        for closer in closers {
            closer();
        }
        conn.channels.lock().await.clear();
    }

    /// A paced session (ssh-gateway's terminal) belongs to the connection that opened it: when
    /// that connection goes, as when the gateway crashes, its shell is closed. An unpaced one (a
    /// Mend pipe, a shared web terminal) outlives every connection. A paced session that exits by
    /// itself leaves no closer behind on a connection that stays open.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_paced_session_closes_with_its_connection_and_an_unpaced_one_outlives_it() {
        let tmp = tempfile::tempdir().expect("tmp");
        let runtime = ready_runtime(&tmp);

        let (paced_conn, _) = test_conn();
        let paced = open_session_on(&runtime, &paced_conn, "sleep 30", true).await;
        let (unpaced_conn, _) = test_conn();
        let unpaced = open_session_on(&runtime, &unpaced_conn, "sleep 30", false).await;
        drop_connection(&paced_conn).await;
        drop_connection(&unpaced_conn).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while runtime.sessions.registry.get_running(&paced).is_some() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the paced session closes with its connection");
        // As long again as a close takes: the unpaced one got none.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            runtime.sessions.registry.get_running(&unpaced).is_some(),
            "the unpaced session outlives its connection"
        );
        runtime.sessions.close(&unpaced).expect("close");

        let (conn, _) = test_conn();
        let exits = open_session_on(&runtime, &conn, "exit 0", true).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while runtime.sessions.registry.get_running(&exits).is_some()
                || !conn.closers.lock().await.is_empty()
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("an exited paced session leaves no closer behind");
        assert!(
            runtime.sessions.registry.get(&exits).is_some(),
            "its tombstone stays for whoever reads it"
        );
    }

    /// An attachment that ends by itself, with its session's exit, leaves nothing behind on its
    /// connection: no closer and no output window, with no `detachSession` from the client.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_attachment_that_ends_with_its_session_leaves_nothing_on_its_connection() {
        let tmp = tempfile::tempdir().expect("tmp");
        let runtime = ready_runtime(&tmp);
        let (conn, frames) = test_conn();
        let session = open_session_on(&runtime, &conn, "sleep 0.3; echo done", false).await;
        let attach = Command::AttachSession(AttachSessionArgs {
            session_id: session,
            mode: sealant_protocol::AttachMode::Interactive,
            from_sequence: Some(0),
            output_window_bytes: Some(64 * 1024),
        });
        let request = ControlRequest::new(RequestId::new("attach"), attach);
        let channel = match runtime.handle_on_connection(request, &conn).await.outcome {
            ResponseOutcome::Ok {
                result: Some(CommandResult::StreamAttached(attached)),
            } => attached.channel_id,
            other => panic!("attach: {other:?}"),
        };
        assert_eq!(
            conn.closers.lock().await.len(),
            1,
            "a live attachment has its closer"
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let ended = frames
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .iter()
                    .any(|f| {
                        f.channel_id == channel
                            && matches!(f.payload, sealant_protocol::StreamPayload::End(_))
                    });
                let left = (
                    conn.closers.lock().await.len(),
                    conn.windows.lock().unwrap_or_else(|e| e.into_inner()).len(),
                );
                if ended && left == (0, 0) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the ended attachment leaves no closer or window");
        assert!(!conn.closed.is_cancelled(), "the connection is still open");
    }
}
