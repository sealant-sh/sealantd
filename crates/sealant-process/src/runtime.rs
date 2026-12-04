//! The process runtime: spawn, capture, wait, signal, and shutdown.

use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sealant_protocol::{
    CaptureMethod, CaptureMode, ChannelId, Confidence, ControlError, ControlErrorCode,
    EventPayload, ExecAccepted, ExecArgs, ExitReason, ProcessExited, ProcessId, ProcessStarted,
    ProcessState, ProcessSummary, RequestId, SESSION_ENV, ServerMessage, Signal, StreamEnd,
    StreamFrame, StreamKind, StreamOffset,
};
use sealant_runtime_core::{
    Clock, FinishReason, IdGenerator, OutputWindow, Redactor, RuntimeConfig, RuntimeStatus,
};
use sealant_telemetry::{Correlation, EventBus, StreamRecorder};
use std::os::unix::process::ExitStatusExt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::{mpsc, oneshot};

use crate::SessionMark;
use crate::registry::{ProcessEntry, ProcessRegistry};
use crate::secret_env::SecretEnv;
use crate::signals;

/// A reliable exec-attach output sink: a non-PTY process's stdout/stderr is delivered over one
/// gateway connection's backpressured outbound queue as raw [`StreamFrame::Data`], distinct from the
/// lossy `IoChunk` telemetry tap (§1.A exec-attach). The stdout and stderr capture tasks share a
/// single sink (and thus a single per-channel `seq`) so the gateway sees one ordered byte stream —
/// exactly mirroring the PTY session-attach machinery — unless stderr has a channel of its own
/// ([`AttachSink::with_stderr`]).
///
/// Awaiting `out_tx.send(...)` is the backpressure: a capture task only reads its next pipe chunk
/// once the gateway accepts the previous one, so a slow gateway throttles the pipe drain and the
/// kernel pipe buffer backpressures the process. A channel with an output window
/// ([`AttachSink::with_window`]) also waits for its client's credits before each chunk. The bytes
/// are forwarded raw (never redacted or coalesced); the parallel `IoChunk` tap keeps applying
/// redaction independently.
#[derive(Debug, Clone)]
pub struct AttachSink {
    /// The channel the process output streams on.
    pub channel_id: ChannelId,
    /// The connection's backpressured outbound queue.
    pub out_tx: mpsc::Sender<ServerMessage>,
    /// Per-channel monotonic data-frame counter, shared across stdout+stderr (gap detection only).
    seq: Arc<AtomicU64>,
    /// Set when the client took none of the output for the post-exit drain: the rest was not
    /// sent, and the channel's `End` says so.
    stalled: Arc<AtomicBool>,
    /// The sink stderr streams on, when it has a channel of its own.
    stderr: Option<Box<AttachSink>>,
    /// The channel's credits (`channel.output-window.v1`), when the client asked for them.
    window: Option<Arc<OutputWindow>>,
    /// Told once the process is finished and its channels' `End`s are sent or handed off
    /// ([`AttachSink::on_finish`]).
    finished: Option<Arc<std::sync::Mutex<Option<oneshot::Sender<()>>>>>,
}

/// How long an attached exec's last `End`s, which found the connection's queue still full when
/// the post-exit drain ended, go on waiting for room after the process is gone. A client that
/// reads again within it still learns how the process ended.
const LATE_END_WAIT: Duration = Duration::from_secs(30);

impl AttachSink {
    /// Create a fresh attach sink for `channel_id` bound to the connection's `out_tx`.
    #[must_use]
    pub fn new(channel_id: ChannelId, out_tx: mpsc::Sender<ServerMessage>) -> Self {
        Self {
            channel_id,
            out_tx,
            seq: Arc::new(AtomicU64::new(0)),
            stalled: Arc::new(AtomicBool::new(false)),
            stderr: None,
            window: None,
            finished: None,
        }
    }

    /// Stream stderr on `channel_id`, a read-only channel of its own on the same connection,
    /// instead of mixing it into this one, paced by `window` when it has one. It gets its own
    /// `End` once the process's output is drained, sent before this channel's `End` with the exit.
    #[must_use]
    pub fn with_stderr(mut self, channel_id: ChannelId, window: Option<Arc<OutputWindow>>) -> Self {
        let mut stderr = Self::new(channel_id, self.out_tx.clone());
        stderr.window = window;
        self.stderr = Some(Box::new(stderr));
        self
    }

    /// Pace this channel with `window`: each chunk waits for some credit first, for as long as
    /// the client takes, before and after the process exits. The window closes with the channel,
    /// its connection or the daemon, and a kill of the exited process stops the wait too.
    #[must_use]
    pub fn with_window(mut self, window: Option<Arc<OutputWindow>>) -> Self {
        self.window = window;
        self
    }

    /// Resolve `finished` once the process is finished: reaped, its output drained, and its
    /// channels' `End`s sent, or left to a task that sends them once the client reads again.
    /// Nothing more comes on the channels after it but those `End`s, so the connection can forget
    /// them. A sink dropped without its process starting drops it unresolved.
    #[must_use]
    pub fn on_finish(mut self, finished: oneshot::Sender<()>) -> Self {
        self.finished = Some(Arc::new(std::sync::Mutex::new(Some(finished))));
        self
    }

    fn finish(&self) {
        let finished = self
            .finished
            .as_ref()
            .and_then(|finished| finished.lock().unwrap_or_else(|e| e.into_inner()).take());
        if let Some(finished) = finished {
            let _ = finished.send(());
        }
    }

    /// The sink `stream`'s bytes go to.
    fn for_stream(&self, stream: StreamKind) -> Self {
        match (stream, &self.stderr) {
            (StreamKind::Stderr, Some(stderr)) => (**stderr).clone(),
            _ => self.clone(),
        }
    }

    /// This channel's `End` frame.
    fn end_frame(&self, mut end: StreamEnd) -> ServerMessage {
        if self.stalled.load(Ordering::Relaxed) {
            end.error = Some(
                "the client took none of the output after the process exited; the rest was not \
                 sent"
                    .to_owned(),
            );
        }
        ServerMessage::Stream(StreamFrame::end(self.channel_id.clone(), u64::MAX, end))
    }

    /// Send this channel's `End`, waiting at most `wait` for room (none for a client that
    /// already stopped reading), so none holds up the exit's report past the post-exit drain.
    /// Hands the frame back when the queue is still full: the caller sends it later, once there
    /// is room ([`send_late_ends`]), rather than leave a client that reads again waiting for it.
    async fn end(&self, end: StreamEnd, wait: Duration) -> Option<ServerMessage> {
        let frame = self.end_frame(end);
        let frame = match self.out_tx.try_send(frame) {
            Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => return None,
            Err(mpsc::error::TrySendError::Full(frame)) => frame,
        };
        if self.stalled.load(Ordering::Relaxed) {
            return Some(frame);
        }
        match tokio::time::timeout(wait, self.out_tx.reserve()).await {
            Ok(Ok(permit)) => {
                permit.send(frame);
                None
            }
            // The connection is gone: nobody reads it.
            Ok(Err(_)) => None,
            Err(_) => Some(frame),
        }
    }

    /// Send one raw chunk over the channel (backpressure: the send waits for room in the
    /// connection's queue). Returns `Err(())` once the queue is closed so the caller stops trying.
    async fn send(&self, data: &[u8]) -> Result<(), ()> {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let frame = StreamFrame::data(self.channel_id.clone(), seq, data);
        self.out_tx
            .send(ServerMessage::Stream(frame))
            .await
            .map_err(|_| ())
    }
}

/// Composition of the dependencies needed to run processes.
#[derive(Debug, Clone)]
pub struct ProcessRuntime {
    /// The managed-process registry.
    pub registry: Arc<ProcessRegistry>,
    /// The telemetry bus.
    pub bus: Arc<EventBus>,
    /// The id generator.
    pub idgen: Arc<IdGenerator>,
    /// Shared runtime status (live counters).
    pub status: Arc<RuntimeStatus>,
    /// The clock.
    pub clock: Arc<Clock>,
    /// Runtime configuration.
    pub config: Arc<RuntimeConfig>,
    /// Extra environment injected into every child last (e.g. egress-proxy routing); the workspace
    /// controls these so a request cannot override them.
    pub extra_env: Arc<std::sync::Mutex<Vec<(String, String)>>>,
    /// Secret redactor applied to captured I/O.
    pub redactor: Arc<Redactor>,
}

/// The `track` of an exec nothing tracks.
fn untracked() -> fn() {
    || {}
}

fn validate_env(env: &[sealant_protocol::EnvVar]) -> Result<(), ControlError> {
    for var in env {
        if var.key.is_empty()
            || var.key.contains('=')
            || var.key.contains('\0')
            || var.value.contains('\0')
        {
            return Err(ControlError::invalid_argument(format!(
                "invalid environment variable name {:?}",
                var.key
            )));
        }
    }
    Ok(())
}

impl ProcessRuntime {
    /// Spawn a non-interactive process. Returns immediately with an [`ExecAccepted`]; the exit is
    /// later surfaced as a `process.exited` event (plan §8.6).
    ///
    /// # Errors
    /// Returns a [`ControlError`] if arguments are invalid or the process cannot be spawned.
    ///
    /// `session` is the running session `args.session_id` names, when there is one: the process
    /// carries its marker only when it runs as the session's user and group.
    pub fn exec(
        &self,
        args: ExecArgs,
        request_id: Option<RequestId>,
        session: Option<SessionMark>,
    ) -> Result<ExecAccepted, ControlError> {
        self.exec_inner(args, request_id, session, None, untracked)
    }

    /// [`ProcessRuntime::exec`] or [`ProcessRuntime::exec_attached`] (with `attach`), calling
    /// `track` once the exec is admitted, just before its process is spawned, so nothing the
    /// process does comes before it. The release `track` returns is called once the process is
    /// finished: reaped, its output drained, its exit published. A refused exec never calls
    /// `track`; one whose spawn fails drops the release uncalled.
    ///
    /// # Errors
    /// As [`ProcessRuntime::exec`].
    pub fn exec_tracked<R: FnOnce() + Send + 'static>(
        &self,
        args: ExecArgs,
        request_id: Option<RequestId>,
        session: Option<SessionMark>,
        attach: Option<AttachSink>,
        track: impl FnOnce() -> R,
    ) -> Result<ExecAccepted, ControlError> {
        self.exec_inner(args, request_id, session, attach, track)
    }

    /// Spawn a non-interactive process with its stdout/stderr additionally bound to a reliable
    /// exec-attach channel (§1.A exec-attach). The attach binding is established atomically at spawn
    /// — before any pipe byte is read — so the initial output burst that VSCode's bootstrap reads is
    /// never lost. The lossy `IoChunk` telemetry tap stays on in parallel. A final
    /// `StreamFrame::End{exit_code}` is emitted on the channel when the process exits.
    ///
    /// # Errors
    /// Returns a [`ControlError`] if arguments are invalid or the process cannot be spawned.
    pub fn exec_attached(
        &self,
        args: ExecArgs,
        request_id: Option<RequestId>,
        session: Option<SessionMark>,
        channel_id: ChannelId,
        out_tx: mpsc::Sender<ServerMessage>,
    ) -> Result<ExecAccepted, ControlError> {
        let sink = AttachSink::new(channel_id, out_tx);
        self.exec_inner(args, request_id, session, Some(sink), untracked)
    }

    fn exec_inner<R: FnOnce() + Send + 'static>(
        &self,
        mut args: ExecArgs,
        request_id: Option<RequestId>,
        session: Option<SessionMark>,
        attach: Option<AttachSink>,
        track: impl FnOnce() -> R,
    ) -> Result<ExecAccepted, ControlError> {
        if args.executable.trim().is_empty() {
            return Err(ControlError::invalid_argument(
                "executable must not be empty".to_owned(),
            ));
        }
        validate_env(&args.env)?;
        let secret_env = SecretEnv::parse(std::mem::take(&mut args.secret_env), &args.env)?;

        // Enforce the process limit before spawning; overflow is rejected cleanly, not crashed.
        let active = self.status.counts().0;
        if active >= self.config.limits.max_processes {
            return Err(ControlError::new(
                ControlErrorCode::PolicyDenied,
                format!(
                    "process limit reached ({}/{})",
                    active, self.config.limits.max_processes
                ),
            ));
        }

        let cwd = args
            .cwd
            .clone()
            .map_or_else(|| self.config.workspace_root.clone(), Into::into);

        // A named user: resolved here and admitted only if the runtime's people include it,
        // its private directories made, its identity set in the child before exec
        // ([`crate::identity`]).
        let identity = args
            .user
            .is_some()
            .then(|| tracing::info_span!("sealantd.process.resolve_user").entered());
        let run_as = args
            .user
            .as_deref()
            .map(|user| crate::identity::RunAs::resolve(user, &self.config.people))
            .transpose()
            .map_err(ControlError::invalid_argument)?;
        if let Some(user) = &run_as {
            user.prepare_dirs().map_err(|e| {
                ControlError::process_start_failed(format!(
                    "the private directories of user {}: {e}",
                    user.name
                ))
            })?;
        }
        drop(identity);

        let mut command = tokio::process::Command::new(&args.executable);
        command.args(&args.args);
        command.env_clear();
        // A person's process inherits none of the launcher's tokens or the daemon's own keys.
        let inherited = |key: &str| {
            run_as.is_none()
                || !(crate::identity::withheld_from_person(key)
                    || self.config.person_withheld.iter().any(|k| k == key))
        };
        for var in self.config.child_env.iter().filter(|v| inherited(&v.key)) {
            command.env(&var.key, &var.value);
        }
        // The user's identity over the daemon's child environment and the image's person
        // environment ([`crate::identity::PERSON_ENV_FILE`]), under the caller's overlay.
        if let Some(user) = &run_as {
            let base_path = self
                .config
                .child_env
                .iter()
                .find(|v| v.key == "PATH")
                .map(|v| v.value.as_str());
            for (key, value) in crate::identity::person_env(base_path) {
                command.env(key, value);
            }
            for (key, value) in user.env() {
                command.env(key, value);
            }
            user.apply(command.as_std_mut());
        }
        for var in &args.env {
            command.env(&var.key, &var.value);
        }
        // Addressed to this process, so set as given: a name the runtime sets was refused.
        for (key, value) in secret_env.vars() {
            command.env(key, value);
        }
        for (key, value) in self
            .extra_env
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .filter(|(key, _)| inherited(key))
        {
            command.env(key, value);
        }
        let runs_as = run_as.as_ref().map_or_else(
            || {
                (
                    nix::unistd::geteuid().as_raw(),
                    nix::unistd::getegid().as_raw(),
                )
            },
            |user| (user.uid, user.gid),
        );
        match session.filter(|mark| (mark.uid, mark.gid) == runs_as) {
            Some(mark) => command.env(SESSION_ENV, mark.marker),
            None => command.env_remove(SESSION_ENV),
        };
        command.current_dir(&cwd);
        command.stdin(if args.stdin {
            Stdio::piped()
        } else {
            Stdio::null()
        });
        command.stdout(Stdio::piped());
        command.stderr(Stdio::piped());
        // Own process group so signals reach the whole managed tree, not just the direct child.
        command.process_group(0);
        command.kill_on_drop(true);

        // Admitted: from here the process may run, so whatever tracks it starts first.
        let release = track();
        // Spawn under the reap gate: the pid must be registered before the orphan reaper can peek
        // at it, or a fast-exiting child gets misread as an adopted orphan and its status stolen.
        let spawn = tracing::info_span!(
            "sealantd.process.spawn",
            otel.status_code = tracing::field::Empty,
        );
        let (mut child, spawned_pid) = spawn
            .in_scope(|| crate::spawn::spawn_tokio(&mut command))
            .map_err(|e| {
            spawn.record("otel.status_code", "ERROR");
            ControlError::process_start_failed(format!("{}: {e}", args.executable))
        })?;
        drop(spawn);

        let pid = spawned_pid.pid();
        // process_group(0) makes the child a group leader, so pgid == pid.
        let pgid = pid;
        let process_id = self.idgen.process_id();
        let execution_id = args
            .execution_id
            .clone()
            .or_else(|| self.config.default_execution_id.clone());

        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let stdin = child.stdin.take();
        let policy = args.capture.unwrap_or(self.config.capture);

        let correlation = Correlation::new()
            .execution(execution_id.clone())
            .session(args.session_id.clone())
            .process(process_id.clone())
            .request(request_id);

        let entry = Arc::new(ProcessEntry::new(
            process_id.clone(),
            pid,
            pgid,
            args.executable.clone(),
            execution_id,
            args.session_id.clone(),
            stdin,
        ));
        entry.set_state(ProcessState::Running);
        self.registry.insert(entry.clone());
        self.status.inc_processes();

        self.bus.publish(
            &correlation,
            CaptureMethod::Internal,
            Confidence::Observed,
            // The arguments' count and lengths, never their text: they can carry secrets.
            EventPayload::ProcessStarted(ProcessStarted::new(
                pid,
                pgid,
                false,
                args.executable.clone(),
                &args.args,
                cwd.display().to_string(),
                self.clock.wall_now(),
            )),
        );

        let chunk_size = self.config.io_chunk_bytes;
        let abandoned = entry.abandoned_watch();
        // Set once the process is reaped: from then on a pipe a process it left behind holds open
        // is read only while it keeps writing ([`capture_stream`]).
        let (exited_tx, exited_rx) = tokio::sync::watch::channel(false);
        let drain = Duration::from_millis(self.config.exec_drain_ms);
        // This process's patterns live as long as its capture readers.
        let redactor = secret_env.mask(&self.redactor);
        drop(secret_env);
        // Both stdout and stderr fan into the SAME attach sink (shared seq) so the gateway sees one
        // ordered byte stream — exactly like a PTY attach.
        let stdout_handle = stdout.map(|s| {
            let bus = self.bus.clone();
            let corr = correlation.clone();
            tokio::spawn(capture_stream(
                s,
                StreamKind::Stdout,
                policy.stdout,
                chunk_size,
                bus,
                corr,
                redactor.clone(),
                self.status.clone(),
                attach
                    .as_ref()
                    .map(|sink| sink.for_stream(StreamKind::Stdout)),
                Drain {
                    exited: exited_rx.clone(),
                    abandoned: abandoned.clone(),
                    quiet: drain,
                },
            ))
        });
        let stderr_handle = stderr.map(|s| {
            let bus = self.bus.clone();
            let corr = correlation.clone();
            tokio::spawn(capture_stream(
                s,
                StreamKind::Stderr,
                policy.stderr,
                chunk_size,
                bus,
                corr,
                redactor.clone(),
                self.status.clone(),
                attach
                    .as_ref()
                    .map(|sink| sink.for_stream(StreamKind::Stderr)),
                Drain {
                    exited: exited_rx.clone(),
                    abandoned: abandoned.clone(),
                    quiet: drain,
                },
            ))
        });

        let timeout = args.timeout_millis.map(Duration::from_millis);
        let grace = Duration::from_millis(self.config.shutdown_grace_ms);
        let waiter_bus = self.bus.clone();
        let waiter_registry = self.registry.clone();
        let waiter_status = self.status.clone();
        let waiter_entry = entry;
        let waiter_proc = process_id.clone();
        let waiter_attach = attach;
        tokio::spawn(async move {
            let start = Instant::now();
            let outcome = run_to_exit(child, pgid, timeout, grace).await;
            // Reaped: hand the pid back to the orphan reaper before anything slower runs, so a
            // reused pid can never be mistaken for a child of ours. Its state says so from now on,
            // so nothing signals the pid again while its output drains.
            drop(spawned_pid);
            waiter_entry.set_state(outcome.state);
            // Drain captured output before publishing the exit, so all io.chunks precede it. A
            // process the leader left running can hold the pipes open for as long as it lives, so
            // the capture tasks stop once the pipes go quiet ([`capture_stream`]) rather than
            // waiting for their end.
            exited_tx.send_replace(true);
            let mut cut_off = Vec::new();
            for (stream, handle) in [
                (StreamKind::Stdout, stdout_handle),
                (StreamKind::Stderr, stderr_handle),
            ] {
                if let Some(handle) = handle
                    && let Ok(Captured::CutOff) = handle.await
                {
                    cut_off.push(stream);
                }
            }
            if !cut_off.is_empty() {
                tracing::info!(
                    process_id = %waiter_proc,
                    streams = ?cut_off,
                    "the exec exited while a process it started still held its output open; \
                     its later output is not recorded"
                );
            }
            // Both capture tasks have joined, so by here the attach channel has received every byte
            // of stdout/stderr it will get. Emit a final End{exit_code, signal} so the gateway maps
            // the exec channel's exit-status (the lossless analogue of the IoChunk→ProcessExited
            // telemetry).
            // A stderr channel of its own ends first, so a client waiting on the exit has read
            // all of both.
            // An `End` that finds the queue still full goes later, in order, once there is room.
            if let Some(sink) = waiter_attach {
                let mut late = Vec::new();
                if let Some(stderr) = &sink.stderr {
                    late.extend(
                        stderr
                            .end(StreamEnd::default(), drain * DRAIN_WINDOWS)
                            .await,
                    );
                }
                let exit = StreamEnd {
                    exit_code: outcome.exit_code,
                    signal: outcome.signal,
                    error: None,
                };
                if late.is_empty() {
                    late.extend(sink.end(exit, drain * DRAIN_WINDOWS).await);
                } else {
                    late.push(sink.end_frame(exit));
                }
                if !late.is_empty() {
                    send_late_ends(sink.out_tx.clone(), late);
                }
                sink.finish();
            }
            let duration_micros = start.elapsed().as_micros() as u64;
            waiter_bus.publish(
                &correlation,
                CaptureMethod::Internal,
                Confidence::Observed,
                EventPayload::ProcessExited(ProcessExited {
                    exit_code: outcome.exit_code,
                    signal: outcome.signal,
                    reason: outcome.reason,
                    duration_micros,
                }),
            );
            waiter_entry.mark_finished();
            release();
            waiter_registry.remove(&waiter_proc);
            waiter_status.dec_processes();
        });

        Ok(ExecAccepted {
            process_id,
            pid,
            pgid,
            pidfd: false,
        })
    }

    /// Deliver a signal to a managed process's group.
    ///
    /// # Errors
    /// Returns [`ControlError`] if the process is unknown or signalling fails.
    pub fn signal(&self, process_id: &ProcessId, signal: Signal) -> Result<(), ControlError> {
        let entry = self
            .registry
            .get(process_id)
            .ok_or_else(|| ControlError::process_not_found(process_id.to_string()))?;
        if !entry.is_live() {
            // Reaped, its output still on its way to a client: its pid may already be another
            // process's. A kill now means its client gives up on that output.
            if matches!(signal, Signal::Kill) {
                entry.abandon_output();
                return Ok(());
            }
            return Err(ControlError::process_not_found(process_id.to_string()));
        }
        signals::signal_group(entry.pgid, signals::to_nix(signal)).map_err(|e| {
            ControlError::new(
                sealant_protocol::ControlErrorCode::PermissionDenied,
                e.to_string(),
            )
        })
    }

    /// Forcefully kill a managed process's group with `SIGKILL`.
    ///
    /// # Errors
    /// Returns [`ControlError`] if the process is unknown or signalling fails.
    pub fn kill(&self, process_id: &ProcessId) -> Result<(), ControlError> {
        self.signal(process_id, Signal::Kill)
    }

    /// Write bytes to a process's stdin.
    ///
    /// # Errors
    /// Returns [`ControlError`] if the process is unknown or stdin is unavailable.
    pub async fn write_stdin(
        &self,
        process_id: &ProcessId,
        data: &[u8],
    ) -> Result<(), ControlError> {
        let entry = self
            .registry
            .get(process_id)
            .ok_or_else(|| ControlError::process_not_found(process_id.to_string()))?;
        entry.write_stdin(data).await
    }

    /// Close a process's stdin.
    ///
    /// # Errors
    /// Returns [`ControlError`] if the process is unknown.
    pub async fn close_stdin(&self, process_id: &ProcessId) -> Result<(), ControlError> {
        let entry = self
            .registry
            .get(process_id)
            .ok_or_else(|| ControlError::process_not_found(process_id.to_string()))?;
        entry.close_stdin().await;
        Ok(())
    }

    /// List managed processes, optionally filtered by execution.
    #[must_use]
    pub fn list(&self, execution: Option<&sealant_protocol::ExecutionId>) -> Vec<ProcessSummary> {
        self.registry.list(execution)
    }

    /// Terminate all managed processes: graceful signal, then `SIGKILL` after the grace period.
    pub async fn terminate_all(&self, graceful: Signal, grace: Duration) {
        // Output a reaped process left is not waited on past the shutdown.
        for entry in self.registry.entries() {
            if !entry.is_live() {
                entry.abandon_output();
            }
        }
        let running = self.registry.running();
        if running.is_empty() {
            return;
        }
        let nix_graceful = signals::to_nix(graceful);
        for entry in &running {
            entry.set_state(ProcessState::Terminating);
            let _ = signals::signal_group(entry.pgid, nix_graceful);
        }
        wait_until_empty(&self.registry, grace).await;

        for entry in self.registry.running() {
            let _ = signals::signal_group(entry.pgid, nix::sys::signal::Signal::SIGKILL);
        }
        wait_until_empty(&self.registry, Duration::from_secs(2)).await;
    }
}

/// Send an attached exec's `End`s that found the connection's queue full, in order, once there is
/// room: the process is already reaped, and a client that reads again within [`LATE_END_WAIT`]
/// still learns how it ended. Gives up at once if the connection closes.
fn send_late_ends(out_tx: mpsc::Sender<ServerMessage>, frames: Vec<ServerMessage>) {
    tokio::spawn(async move {
        let _ = tokio::time::timeout(LATE_END_WAIT, async {
            for frame in frames {
                if out_tx.send(frame).await.is_err() {
                    return;
                }
            }
        })
        .await;
    });
}

async fn wait_until_empty(registry: &ProcessRegistry, within: Duration) {
    let deadline = Instant::now() + within;
    while !registry.is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

struct ExitOutcome {
    exit_code: Option<i32>,
    signal: Option<i32>,
    reason: ExitReason,
    state: ProcessState,
}

async fn run_to_exit(
    mut child: tokio::process::Child,
    pgid: i32,
    timeout: Option<Duration>,
    grace: Duration,
) -> ExitOutcome {
    let mut timed_out = false;
    let status = match timeout {
        Some(limit) => {
            tokio::select! {
                result = child.wait() => result,
                () = tokio::time::sleep(limit) => {
                    timed_out = true;
                    let _ = signals::signal_group(pgid, nix::sys::signal::Signal::SIGTERM);
                    tokio::select! {
                        result = child.wait() => result,
                        () = tokio::time::sleep(grace) => {
                            let _ = signals::signal_group(pgid, nix::sys::signal::Signal::SIGKILL);
                            child.wait().await
                        }
                    }
                }
            }
        }
        None => child.wait().await,
    };

    match status {
        Ok(exit) => {
            let exit_code = exit.code();
            let signal = exit.signal();
            let reason = if timed_out {
                ExitReason::Timeout
            } else if exit_code.is_some() {
                ExitReason::Exited
            } else if signal.is_some() {
                ExitReason::Signaled
            } else {
                ExitReason::Lost
            };
            let state = match reason {
                ExitReason::Exited => ProcessState::Exited,
                ExitReason::Signaled | ExitReason::Timeout => ProcessState::Signaled,
                _ => ProcessState::Failed,
            };
            ExitOutcome {
                exit_code,
                signal,
                reason,
                state,
            }
        }
        Err(_) => ExitOutcome {
            exit_code: None,
            signal: None,
            reason: ExitReason::Lost,
            state: ProcessState::Failed,
        },
    }
}

/// When a capture stops reading a pipe whose process has exited.
struct Drain {
    /// True once the process is reaped.
    exited: tokio::sync::watch::Receiver<bool>,
    /// True once nobody waits any longer for the client to take the rest
    /// ([`ProcessEntry::abandon_output`]).
    abandoned: tokio::sync::watch::Receiver<bool>,
    /// How long the pipe may go without a byte, after the exit, before the capture stops.
    quiet: Duration,
}

/// How many quiet windows, after the exit, a pipe that never goes quiet is read for.
const DRAIN_WINDOWS: u32 = 10;

/// What became of one chunk sent to an attached channel.
enum Forwarded {
    Sent,
    /// The connection or the channel's window is gone, or the client gave up on the rest.
    Closed,
    /// The process has exited and the connection took nothing until the post-exit drain ended.
    Stalled,
}

/// Send one chunk to the attached channel.
///
/// A channel with an output window first waits for its client's credits, for as long as the
/// window is open, before and after the exit: that client is there and reads at its own pace,
/// and what an exited process left is at most a pipe's worth. The window closes with the channel,
/// its connection or the daemon, and a kill of the reaped process gives up at once.
///
/// Then the send: while the process runs it waits for room in the connection's queue for as long
/// as it takes, which is what holds a fast writer back. Once the process has exited it waits only
/// until the post-exit drain ends (`DRAIN_WINDOWS` quiet windows after the exit, not counting the
/// waits for credits), so a connection that stopped reading cannot hold up the exit's report and
/// the process's removal.
async fn forward_attached(
    sink: &AttachSink,
    data: &[u8],
    drain: &mut Drain,
    exited_at: &mut Option<tokio::time::Instant>,
) -> Forwarded {
    if let Some(window) = &sink.window {
        let waited_from = tokio::time::Instant::now();
        tokio::select! {
            spent = window.spend(data.len()) => {
                if spent.is_err() {
                    return Forwarded::Closed;
                }
            }
            () = sink.out_tx.closed() => return Forwarded::Closed,
            Ok(_) = drain.abandoned.wait_for(|abandoned| *abandoned) => return Forwarded::Closed,
        }
        // The client's pace, not a stall: the post-exit drain does not count it.
        if let Some(at) = exited_at {
            *at += waited_from.elapsed();
        }
    }
    let send = sink.send(data);
    tokio::pin!(send);
    let at = match *exited_at {
        Some(at) => at,
        None => {
            tokio::select! {
                sent = &mut send => {
                    return if sent.is_ok() { Forwarded::Sent } else { Forwarded::Closed };
                }
                // A waiter gone without saying so counts as the exit, as in `capture_stream`.
                _ = drain.exited.wait_for(|exited| *exited) => {}
            }
            *exited_at.insert(tokio::time::Instant::now())
        }
    };
    tokio::select! {
        sent = tokio::time::timeout_at(at + drain.quiet * DRAIN_WINDOWS, send) => match sent {
            Ok(Ok(())) => Forwarded::Sent,
            Ok(Err(())) => Forwarded::Closed,
            Err(_) => Forwarded::Stalled,
        },
        Ok(_) = drain.abandoned.wait_for(|abandoned| *abandoned) => Forwarded::Closed,
    }
}

/// How a capture ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Captured {
    /// The pipe closed.
    Eof,
    /// A read failed.
    Failed,
    /// The process exited and another process still held the pipe open.
    CutOff,
}

#[expect(
    clippy::too_many_arguments,
    reason = "captured pipe needs full context per task"
)]
async fn capture_stream<R: AsyncRead + Unpin + Send + 'static>(
    mut reader: R,
    stream: StreamKind,
    mode: CaptureMode,
    chunk_size: usize,
    bus: Arc<EventBus>,
    correlation: Correlation,
    redactor: Arc<Redactor>,
    status: Arc<RuntimeStatus>,
    attach: Option<AttachSink>,
    drain: Drain,
) -> Captured {
    // When attached we must read every byte even if telemetry capture is disabled, so the reliable
    // exec-attach stream stays lossless. Disabled capture with no attach only drains the pipe.
    let mut offset = StreamOffset::ZERO;
    let mut buf = vec![0u8; chunk_size.max(1)];
    let mut attach = attach;
    // Full capture masks through this stream's own state: a suffix that could still begin a
    // secret waits for a later read, or the end, to decide it.
    let mut recorder = matches!(mode, CaptureMode::Full).then(|| {
        StreamRecorder::new(
            bus.clone(),
            status.clone(),
            correlation.clone(),
            CaptureMethod::Pipe,
            stream,
            redactor.stream(),
        )
    });
    let mut drain = drain;
    // Set when the process is reaped: what it wrote is already in the pipe and reads at once, so
    // from then on the pipe is read while it keeps producing bytes, for at most
    // `DRAIN_WINDOWS` quiet windows. A process it left in the background, which holds the pipe
    // open, then keeps its pipe but is no longer recorded.
    let mut exited_at: Option<tokio::time::Instant> = None;
    let mut last_byte = tokio::time::Instant::now();
    let captured = loop {
        if exited_at.is_none() && *drain.exited.borrow_and_update() {
            let now = tokio::time::Instant::now();
            exited_at = Some(now);
            last_byte = now;
        }
        let read = match exited_at {
            Some(at) => {
                let deadline = (last_byte + drain.quiet).min(at + drain.quiet * DRAIN_WINDOWS);
                match tokio::time::timeout_at(deadline, reader.read(&mut buf)).await {
                    Ok(read) => read,
                    Err(_) => break Captured::CutOff,
                }
            }
            // `read` is cancel-safe: a read the exit interrupts consumed no byte.
            None => tokio::select! {
                read = reader.read(&mut buf) => read,
                changed = drain.exited.changed() => {
                    if changed.is_err() {
                        // The waiter is gone without saying so: treat it as the exit.
                        exited_at = Some(tokio::time::Instant::now());
                        last_byte = tokio::time::Instant::now();
                    }
                    continue;
                }
            },
        };
        let n = match read {
            Ok(0) => break Captured::Eof,
            Ok(n) => n,
            Err(_) => break Captured::Failed,
        };

        // (b) reliable exec-attach fan-out (backpressured, RAW bytes, never redacted). Sharing this
        // single reader means the attach stream sees every byte; awaiting the send throttles this
        // loop's next read so a slow gateway backpressures the process — the inverse of the lossy
        // IoChunk tap below. Done before the telemetry publish so attach ordering is independent of
        // capture mode. If the gateway queue is closed, or the client stopped taking output after
        // the exit, drop the sink and keep draining for telemetry.
        if let Some(sink) = &attach {
            match forward_attached(sink, &buf[..n], &mut drain, &mut exited_at).await {
                Forwarded::Sent => {}
                Forwarded::Closed => attach = None,
                Forwarded::Stalled => {
                    sink.stalled.store(true, Ordering::Relaxed);
                    attach = None;
                }
            }
        }

        // (a) lossy telemetry tap (always on, redaction applies here only). Metadata-only capture
        // counts the bytes; disabled capture only reads to feed the attach.
        if let Some(recorder) = &mut recorder {
            recorder.read(&buf[..n]);
        } else if matches!(mode, CaptureMode::MetadataOnly) {
            bus.publish_metadata(&correlation, CaptureMethod::Pipe, stream, offset, n as u64);
            offset = offset.advance(n as u64);
        }
        last_byte = tokio::time::Instant::now();
        // A pipe that always has more to read never makes this task wait, and recording a chunk
        // takes real time. The task it last woke (the connection's writer, a request's answer)
        // waits in this worker's slot, where no other worker takes it, until this task gives way:
        // give way after each chunk, so a busy exec never holds up its connection.
        tokio::task::yield_now().await;
    };
    if let Some(recorder) = &mut recorder {
        recorder.end(match captured {
            Captured::Eof => FinishReason::Eof,
            Captured::Failed | Captured::CutOff => FinishReason::Cutoff,
        });
    }
    if captured == Captured::CutOff {
        // Keep reading what the process left behind writes, unrecorded, so it never meets a
        // closed pipe (`SIGPIPE`) and lives on as it was started to.
        tokio::spawn(async move {
            let mut sink = [0u8; 8192];
            while let Ok(n) = reader.read(&mut sink).await {
                if n == 0 {
                    break;
                }
            }
        });
    }
    captured
}

#[cfg(test)]
mod tests {
    #![expect(clippy::disallowed_types, reason = "the tests read io.chunk events")]
    use super::*;
    use sealant_protocol::EventPayload;
    use sealant_protocol::IoChunk;
    use sealant_runtime_core::new_runtime_id;
    use std::collections::HashMap;
    use std::time::Duration;
    use tokio::sync::broadcast::Receiver;

    fn runtime() -> ProcessRuntime {
        let rt = new_runtime_id();
        let clock = Arc::new(Clock::new());
        let idgen = Arc::new(IdGenerator::new(&rt));
        let bus = Arc::new(EventBus::new(
            rt.clone(),
            clock.clone(),
            idgen.clone(),
            1024,
        ));
        let mut config = RuntimeConfig::new(rt);
        config.workspace_root = std::env::temp_dir();
        config.shutdown_grace_ms = 500;
        ProcessRuntime {
            registry: Arc::new(ProcessRegistry::new()),
            bus,
            idgen,
            status: Arc::new(RuntimeStatus::new()),
            clock,
            config: Arc::new(config),
            extra_env: Arc::new(std::sync::Mutex::new(Vec::new())),
            redactor: Arc::new(Redactor::default()),
        }
    }

    async fn collect_until_exit(
        rx: &mut Receiver<sealant_protocol::EventEnvelope>,
    ) -> Vec<EventPayload> {
        let mut payloads = Vec::new();
        loop {
            let env = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("no timeout")
                .expect("event");
            let is_exit = matches!(env.payload, EventPayload::ProcessExited(_));
            payloads.push(env.payload);
            if is_exit {
                break;
            }
        }
        payloads
    }

    fn exec_args(executable: &str, args: &[&str]) -> ExecArgs {
        ExecArgs {
            user: None,
            execution_id: None,
            session_id: None,
            executable: executable.to_owned(),
            args: args.iter().map(|s| (*s).to_owned()).collect(),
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
        }
    }

    #[tokio::test]
    async fn exec_emits_started_output_and_exit() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        let accepted = rt
            .exec(exec_args("/bin/echo", &["hello"]), None, None)
            .expect("spawn");
        assert!(accepted.process_id.as_str().starts_with("proc_"));

        let payloads = collect_until_exit(&mut rx).await;
        assert!(matches!(
            payloads.first(),
            Some(EventPayload::ProcessStarted(_))
        ));

        let stdout: Vec<u8> = payloads
            .iter()
            .filter_map(|p| match p {
                EventPayload::IoChunk(c) if c.stream == StreamKind::Stdout => {
                    c.content.as_ref().map(|b| b.as_slice().to_vec())
                }
                _ => None,
            })
            .flatten()
            .collect();
        assert_eq!(stdout, b"hello\n");

        match payloads.last() {
            Some(EventPayload::ProcessExited(e)) => {
                assert_eq!(e.exit_code, Some(0));
                assert_eq!(e.reason, ExitReason::Exited);
            }
            other => panic!("expected exit, got {other:?}"),
        }
        // Registry is cleaned up.
        assert_eq!(rt.registry.len(), 0);
        assert_eq!(rt.status.counts().0, 0);
    }

    fn recorded(payloads: &[EventPayload], stream: StreamKind) -> String {
        let bytes: Vec<u8> = payloads
            .iter()
            .filter_map(|p| match p {
                EventPayload::IoChunk(c) if c.stream == stream => {
                    c.content.as_ref().map(|b| b.as_slice().to_vec())
                }
                _ => None,
            })
            .flatten()
            .collect();
        String::from_utf8(bytes).expect("utf-8")
    }

    /// A secret env reaches exactly its process, which is recorded masked; another process that
    /// prints the same value without it is recorded as it wrote it, so the daemon's patterns
    /// never grew.
    #[tokio::test]
    async fn a_secret_env_reaches_its_process_and_masks_only_its_output() {
        const VALUE: &str = "fake-pg-password-5d1e";
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        let script = r#"printf 'len=%s pw=%s' "${#PGPASSWORD}" "$PGPASSWORD"; printf '%s' "$PGPASSWORD" >&2"#;
        rt.exec(
            ExecArgs {
                secret_env: vec![sealant_protocol::SecretEnvVar {
                    key: "PGPASSWORD".to_owned(),
                    value: VALUE.to_owned(),
                }],
                ..exec_args("/bin/sh", &["-c", script])
            },
            None,
            None,
        )
        .expect("spawn");
        let payloads = collect_until_exit(&mut rx).await;
        assert_eq!(
            recorded(&payloads, StreamKind::Stdout),
            "len=21 pw=***REDACTED***"
        );
        assert_eq!(recorded(&payloads, StreamKind::Stderr), "***REDACTED***");

        rt.exec(
            ExecArgs {
                env: vec![sealant_protocol::EnvVar {
                    key: "PGPASSWORD".to_owned(),
                    value: VALUE.to_owned(),
                }],
                ..exec_args("/bin/sh", &["-c", r#"printf '%s' "$PGPASSWORD""#])
            },
            None,
            None,
        )
        .expect("spawn");
        let payloads = collect_until_exit(&mut rx).await;
        assert_eq!(recorded(&payloads, StreamKind::Stdout), VALUE);
    }

    #[tokio::test]
    async fn a_refused_secret_env_starts_nothing() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        let error = rt
            .exec(
                ExecArgs {
                    env: vec![sealant_protocol::EnvVar {
                        key: "PGPASSWORD".to_owned(),
                        value: "plain".to_owned(),
                    }],
                    secret_env: vec![sealant_protocol::SecretEnvVar {
                        key: "PGPASSWORD".to_owned(),
                        value: "fake-pg-password-5d1e".to_owned(),
                    }],
                    ..exec_args("/bin/true", &[])
                },
                None,
                None,
            )
            .expect_err("refused");
        assert_eq!(error.code, ControlErrorCode::InvalidArgument);
        assert_eq!(error.message, "secretEnv entry 0 refused: name-in-env");
        assert!(rx.try_recv().is_err(), "no process started");
        assert_eq!(rt.registry.len(), 0);
    }

    #[tokio::test]
    async fn redacts_secret_tokens_in_captured_output() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        rt.exec(
            exec_args(
                "/bin/sh",
                &["-c", "printf 'KEY=sk-abcdef012345678901234567'"],
            ),
            None,
            None,
        )
        .expect("spawn");
        let payloads = collect_until_exit(&mut rx).await;
        let chunks: Vec<_> = payloads
            .iter()
            .filter_map(|p| match p {
                EventPayload::IoChunk(c) if c.stream == StreamKind::Stdout => Some(c.clone()),
                _ => None,
            })
            .collect();
        let combined: Vec<u8> = chunks
            .iter()
            .filter_map(|c| c.content.as_ref().map(|b| b.as_slice().to_vec()))
            .flatten()
            .collect();
        let text = String::from_utf8_lossy(&combined);
        assert!(!text.contains("sk-abcdef"), "secret leaked: {text}");
        assert!(
            text.contains("***REDACTED***"),
            "no redaction marker: {text}"
        );
        assert!(
            chunks
                .iter()
                .any(|c| c.transform.as_ref().is_some_and(|t| t.redacted))
        );
        assert!(rt.status.redacted() >= 1);
    }

    /// A secret written in two parts is recorded masked on stdout and on stderr. The process
    /// writes the second part only once the first was captured on both streams, so the split is
    /// real. Each chunk starts at the raw offset of the bytes it stands for, and its byte count is
    /// what it records.
    #[tokio::test]
    async fn a_secret_split_across_writes_is_masked_and_offsets_count_raw_bytes() {
        let mut rt = runtime();
        rt.redactor = Arc::new(Redactor::new(vec!["split-secret-value-42".to_owned()]));
        let mut rx = rt.bus.subscribe();
        let script = "printf 'pw=split-secr'; printf 'pw=split-secr' >&2; read -r go; \
                      printf 'et-value-42 end'; printf 'et-value-42 end' >&2";
        let accepted = rt
            .exec(
                ExecArgs {
                    stdin: true,
                    ..exec_args("/bin/sh", &["-c", script])
                },
                None,
                None,
            )
            .expect("spawn");
        let mut payloads = Vec::new();
        let first_parts = |payloads: &[EventPayload]| {
            payloads
                .iter()
                .filter(|p| matches!(p, EventPayload::IoChunk(_)))
                .count()
        };
        while first_parts(&payloads) < 2 {
            let env = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("the first part is captured")
                .expect("event");
            payloads.push(env.payload);
        }
        rt.write_stdin(&accepted.process_id, b"\n")
            .await
            .expect("go");
        payloads.extend(collect_until_exit(&mut rx).await);
        for stream in [StreamKind::Stdout, StreamKind::Stderr] {
            let chunks: Vec<&IoChunk> = payloads
                .iter()
                .filter_map(|p| match p {
                    EventPayload::IoChunk(c) if c.stream == stream => Some(c),
                    _ => None,
                })
                .collect();
            let recorded: Vec<u8> = chunks
                .iter()
                .flat_map(|c| c.content.as_ref().expect("content").as_slice().to_vec())
                .collect();
            assert_eq!(
                String::from_utf8_lossy(&recorded),
                "pw=***REDACTED*** end",
                "{stream:?}"
            );
            let offsets: Vec<u64> = chunks.iter().map(|c| c.stream_offset.get()).collect();
            assert_eq!(
                offsets,
                [0, 3],
                "{stream:?}: the held part starts at raw offset 3"
            );
            assert_eq!(chunks[1].byte_count, 18, "{stream:?}: the recorded bytes");
            assert_eq!(
                chunks[1]
                    .transform
                    .as_ref()
                    .and_then(|t| t.original_byte_count),
                Some(25),
                "{stream:?}: the raw bytes it stands for"
            );
        }
    }

    /// Output that ends in what could have begun a secret is recorded, as written, before the
    /// exit: at the end of the stream it was not one.
    #[tokio::test]
    async fn a_held_suffix_is_recorded_before_the_exit() {
        let mut rt = runtime();
        rt.redactor = Arc::new(Redactor::new(vec!["split-secret-value-42".to_owned()]));
        let mut rx = rt.bus.subscribe();
        rt.exec(
            exec_args("/bin/sh", &["-c", "printf 'tail split-secr'"]),
            None,
            None,
        )
        .expect("spawn");
        let recorded: Vec<u8> = collect_until_exit(&mut rx)
            .await
            .iter()
            .filter_map(|p| match p {
                EventPayload::IoChunk(c) if c.stream == StreamKind::Stdout => c.content.as_ref(),
                _ => None,
            })
            .flat_map(|content| content.as_slice().to_vec())
            .collect();
        assert_eq!(String::from_utf8_lossy(&recorded), "tail split-secr");
    }

    /// Kills a test's process group when the test ends, however it ends.
    struct KillGroup(i32);

    impl Drop for KillGroup {
        fn drop(&mut self) {
            let _ = signals::signal_group(self.0, nix::sys::signal::Signal::SIGKILL);
        }
    }

    /// A process the exec left running in the background holds its stdout and stderr open. The
    /// exec still ends soon after its leader: the channel's end, the exit and the freed slot all
    /// arrive within the drain window, not when the background process ends, and that process
    /// is left running.
    #[tokio::test]
    async fn an_exec_ends_while_a_process_it_left_running_holds_its_output() {
        let mut rt = runtime();
        Arc::make_mut(&mut rt.config).exec_drain_ms = 100;
        let mut rx = rt.bus.subscribe();
        let (out_tx, mut out_rx) = mpsc::channel(64);
        let started = Instant::now();
        let accepted = rt
            .exec_attached(
                exec_args(
                    "/bin/sh",
                    &[
                        "-c",
                        "(sleep 30 & echo \"bg=$!\") ; echo leader-done; exit 0",
                    ],
                ),
                None,
                None,
                ChannelId::new("chan_bg"),
                out_tx,
            )
            .expect("spawn");
        let _cleanup = KillGroup(accepted.pgid);

        let payloads = collect_until_exit(&mut rx).await;
        let exited_after = started.elapsed();
        match payloads.last() {
            Some(EventPayload::ProcessExited(e)) => assert_eq!(e.exit_code, Some(0)),
            other => panic!("expected exit, got {other:?}"),
        }
        assert!(
            exited_after < Duration::from_secs(5),
            "the exit took {exited_after:?}"
        );
        let stdout = String::from_utf8(stream_bytes(&payloads, StreamKind::Stdout)).expect("utf-8");
        assert!(stdout.ends_with("leader-done\n"), "stdout: {stdout:?}");
        let background: i32 = stdout
            .lines()
            .find_map(|line| line.strip_prefix("bg="))
            .and_then(|pid| pid.parse().ok())
            .expect("the background pid");

        let mut attached = Vec::new();
        let end = loop {
            let message = tokio::time::timeout(Duration::from_secs(1), out_rx.recv())
                .await
                .expect("the channel ends with the exit")
                .expect("frame");
            let ServerMessage::Stream(frame) = message else {
                panic!("unexpected message {message:?}");
            };
            match frame.payload {
                sealant_protocol::StreamPayload::Data { data } => {
                    attached.extend_from_slice(data.as_slice());
                }
                sealant_protocol::StreamPayload::End(end) => break end,
                other => panic!("unexpected payload {other:?}"),
            }
        };
        assert_eq!(end.exit_code, Some(0));
        assert_eq!(String::from_utf8_lossy(&attached), stdout);
        assert_eq!(rt.registry.len(), 0);
        assert_eq!(rt.status.counts().0, 0, "the process slot is free");
        assert!(
            is_running(background),
            "the background process is left running"
        );
    }

    /// A client that stops reading an attached exec's channel holds its output back while the
    /// process runs, but not its exit: once the process has exited, the exit is reported and the
    /// process leaves the registry within the post-exit drain, not when the client reads again.
    #[tokio::test]
    async fn an_attached_exec_whose_client_stopped_reading_still_reports_its_exit() {
        let mut rt = runtime();
        Arc::make_mut(&mut rt.config).exec_drain_ms = 100;
        let mut rx = rt.bus.subscribe();
        // A connection whose client reads nothing: its one slot is already taken.
        let (out_tx, mut out_rx) = mpsc::channel(1);
        out_tx
            .try_send(ServerMessage::Stream(StreamFrame::data(
                ChannelId::new("other"),
                0,
                b"unread".as_slice(),
            )))
            .expect("fill the queue");
        let started = Instant::now();
        let accepted = rt
            .exec_attached(
                exec_args("/bin/sh", &["-c", "echo out; exit 3"]),
                None,
                None,
                ChannelId::new("chan_stalled"),
                out_tx,
            )
            .expect("spawn");
        let _cleanup = KillGroup(accepted.pgid);

        let payloads = collect_until_exit(&mut rx).await;
        match payloads.last() {
            Some(EventPayload::ProcessExited(e)) => assert_eq!(e.exit_code, Some(3)),
            other => panic!("expected exit, got {other:?}"),
        }
        // The post-exit drain is 10 windows of 100 ms.
        let settled = started.elapsed();
        assert!(
            settled < Duration::from_secs(3),
            "the exit took {settled:?}"
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            while !rt.registry.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the process leaves the registry");
        assert_eq!(rt.status.counts().0, 0, "the process slot is free");
        // What the client finds when it reads again: what was queued before, then the channel's
        // `End`, which waited for room rather than being dropped, saying how the process ended
        // and that its output was not sent.
        assert!(
            matches!(out_rx.recv().await, Some(ServerMessage::Stream(f)) if f.channel_id == ChannelId::new("other"))
        );
        let end = tokio::time::timeout(Duration::from_secs(1), out_rx.recv())
            .await
            .expect("the End comes once there is room");
        match end {
            Some(ServerMessage::Stream(StreamFrame {
                channel_id,
                payload: sealant_protocol::StreamPayload::End(end),
                ..
            })) => {
                assert_eq!(channel_id, ChannelId::new("chan_stalled"));
                assert_eq!(end.exit_code, Some(3));
                assert!(
                    end.error
                        .is_some_and(|e| e.contains("took none of the output"))
                );
            }
            other => panic!("expected the channel's End, got {other:?}"),
        }
    }

    /// What an exec that writes `OUT` bytes of `o` to stdout and `ERR` of `e` to stderr, each
    /// under a pipe's buffer so it exits at once, sends on its two windowed channels.
    const OUT: usize = 48 * 1024;
    const ERR: usize = 40 * 1024;
    const OUT_AND_ERR: &str = "head -c 49152 /dev/zero | tr '\\0' o; \
                               head -c 40960 /dev/zero | tr '\\0' e >&2";

    /// Start that exec with its stdout and stderr on channels of their own, each paced by a
    /// 16 KiB window, on a connection with room to spare. Returns its id and both windows. Read
    /// in 4 KiB chunks (`io_chunk_bytes`), so the windows hold most of it back.
    fn exec_windowed(
        rt: &ProcessRuntime,
        out_tx: mpsc::Sender<ServerMessage>,
    ) -> (ExecAccepted, Arc<OutputWindow>, Arc<OutputWindow>) {
        let (stdout, stderr) = (
            Arc::new(OutputWindow::new(16 * 1024)),
            Arc::new(OutputWindow::new(16 * 1024)),
        );
        let sink = AttachSink::new(ChannelId::new("out"), out_tx)
            .with_window(Some(stdout.clone()))
            .with_stderr(ChannelId::new("err"), Some(stderr.clone()));
        let accepted = rt
            .exec_tracked(
                exec_args("/bin/sh", &["-c", OUT_AND_ERR]),
                None,
                None,
                Some(sink),
                || || {},
            )
            .expect("spawn");
        (accepted, stdout, stderr)
    }

    /// Wait until the process is reaped: it is no longer live, though its output still waits.
    async fn until_reaped(rt: &ProcessRuntime, id: &ProcessId) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while rt.registry.get(id).is_some_and(|entry| entry.is_live()) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the process exits");
    }

    /// A client of a windowed attached exec that stops reading near the end of its output and
    /// comes back long after the process exited, past what the post-exit drain allows a full
    /// connection queue, still gets all of stdout and stderr and the exit, with no error: the
    /// wait for its credits is its pace, not a stall.
    #[tokio::test]
    async fn a_windowed_exec_keeps_its_tail_for_a_client_that_pauses_after_the_exit() {
        let mut rt = runtime();
        // The post-exit drain is 10 windows of 100 ms.
        Arc::make_mut(&mut rt.config).exec_drain_ms = 100;
        Arc::make_mut(&mut rt.config).io_chunk_bytes = 4 * 1024;
        let (out_tx, mut out_rx) = mpsc::channel(256);
        let (accepted, stdout, stderr) = exec_windowed(&rt, out_tx);
        let _cleanup = KillGroup(accepted.pgid);
        until_reaped(&rt, &accepted.process_id).await;
        tokio::time::sleep(Duration::from_millis(2500)).await;

        let (mut out, mut err) = (Vec::new(), Vec::new());
        let mut ends = HashMap::new();
        while ends.len() < 2 {
            let message = tokio::time::timeout(Duration::from_secs(5), out_rx.recv())
                .await
                .expect("the rest comes as the client reads")
                .expect("frame");
            let ServerMessage::Stream(frame) = message else {
                continue;
            };
            let (bytes, window) = if frame.channel_id == ChannelId::new("out") {
                (&mut out, &stdout)
            } else {
                (&mut err, &stderr)
            };
            match frame.payload {
                sealant_protocol::StreamPayload::Data { data } => {
                    bytes.extend_from_slice(data.as_slice());
                    window.grant(data.as_slice().len() as u64);
                }
                sealant_protocol::StreamPayload::End(end) => {
                    ends.insert(frame.channel_id, end);
                }
                sealant_protocol::StreamPayload::WindowUpdate { .. } => {}
            }
        }
        assert_eq!(out.len(), OUT, "all of stdout");
        assert!(out.iter().all(|b| *b == b'o'));
        assert_eq!(err.len(), ERR, "all of stderr");
        assert!(err.iter().all(|b| *b == b'e'));
        let exit = &ends[&ChannelId::new("out")];
        assert_eq!(exit.exit_code, Some(0));
        assert_eq!(exit.error, None);
        assert_eq!(ends[&ChannelId::new("err")].error, None);
    }

    /// A windowed exec whose client stopped reading after the exit waits for it no longer once
    /// its channel goes (its window closes: the channel or the connection is gone) or the exec
    /// is killed: the process leaves the registry at once, its slot free, and a kill never
    /// signals the reaped pid.
    #[tokio::test]
    async fn a_windowed_exec_paused_after_the_exit_ends_when_its_channel_goes_or_it_is_killed() {
        for kill in [false, true] {
            let mut rt = runtime();
            // Long enough that no drain ends it within the test.
            Arc::make_mut(&mut rt.config).exec_drain_ms = 2_000;
            Arc::make_mut(&mut rt.config).io_chunk_bytes = 4 * 1024;
            let (out_tx, mut out_rx) = mpsc::channel(256);
            let (accepted, stdout, stderr) = exec_windowed(&rt, out_tx);
            let _cleanup = KillGroup(accepted.pgid);
            until_reaped(&rt, &accepted.process_id).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(
                rt.registry.get(&accepted.process_id).is_some(),
                "kill {kill}: its output still waits for the client"
            );
            if kill {
                rt.kill(&accepted.process_id)
                    .expect("a kill after the exit gives up on the output");
            } else {
                stdout.close();
                stderr.close();
            }
            tokio::time::timeout(Duration::from_secs(1), async {
                while !rt.registry.is_empty() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("kill {kill}: the process leaves the registry"));
            assert_eq!(rt.status.counts().0, 0, "kill {kill}: the slot is free");
            let exit = loop {
                match out_rx.recv().await {
                    Some(ServerMessage::Stream(StreamFrame {
                        channel_id,
                        payload: sealant_protocol::StreamPayload::End(end),
                        ..
                    })) if channel_id == ChannelId::new("out") => break end,
                    Some(_) => {}
                    None => panic!("kill {kill}: no End"),
                }
            };
            assert_eq!(exit.exit_code, Some(0), "kill {kill}");
        }
    }

    #[tokio::test]
    async fn enforces_process_limit() {
        let rt = runtime();
        let max = rt.config.limits.max_processes;
        for _ in 0..max {
            rt.status.inc_processes();
        }
        let error = rt
            .exec(exec_args("/bin/echo", &["x"]), None, None)
            .expect_err("limit should reject");
        assert_eq!(error.code(), ControlErrorCode::PolicyDenied);
    }

    #[tokio::test]
    async fn capture_is_binary_safe() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        // Emit bytes including NUL and a high byte via printf.
        rt.exec(
            exec_args("/bin/sh", &["-c", r"printf 'a\000b\377c'"]),
            None,
            None,
        )
        .expect("spawn");
        let payloads = collect_until_exit(&mut rx).await;
        let stdout: Vec<u8> = payloads
            .iter()
            .filter_map(|p| match p {
                EventPayload::IoChunk(c) if c.stream == StreamKind::Stdout => {
                    c.content.as_ref().map(|b| b.as_slice().to_vec())
                }
                _ => None,
            })
            .flatten()
            .collect();
        assert_eq!(stdout, vec![b'a', 0x00, b'b', 0xff, b'c']);
    }

    #[tokio::test]
    async fn nonzero_exit_code_is_reported() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        rt.exec(exec_args("/bin/sh", &["-c", "exit 42"]), None, None)
            .expect("spawn");
        let payloads = collect_until_exit(&mut rx).await;
        match payloads.last() {
            Some(EventPayload::ProcessExited(e)) => assert_eq!(e.exit_code, Some(42)),
            other => panic!("expected exit, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn timeout_terminates_a_hung_process() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        let mut args = exec_args("/bin/sh", &["-c", "sleep 30"]);
        args.timeout_millis = Some(150);
        rt.exec(args, None, None).expect("spawn");
        let payloads = collect_until_exit(&mut rx).await;
        match payloads.last() {
            Some(EventPayload::ProcessExited(e)) => {
                assert_eq!(e.reason, ExitReason::Timeout);
                assert_eq!(e.signal, Some(nix::sys::signal::Signal::SIGTERM as i32));
            }
            other => panic!("expected timeout exit, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn command_not_found_is_reported() {
        let rt = runtime();
        let err = rt
            .exec(exec_args("/nonexistent/binary-xyz", &[]), None, None)
            .unwrap_err();
        assert_eq!(
            err.code(),
            sealant_protocol::ControlErrorCode::ProcessStartFailed
        );
    }

    fn stream_bytes(payloads: &[EventPayload], kind: StreamKind) -> Vec<u8> {
        payloads
            .iter()
            .filter_map(|p| match p {
                EventPayload::IoChunk(c) if c.stream == kind => {
                    c.content.as_ref().map(|b| b.as_slice().to_vec())
                }
                _ => None,
            })
            .flatten()
            .collect()
    }

    #[tokio::test]
    async fn stdin_streaming_echoes_through_cat() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        let mut args = exec_args("/bin/cat", &[]);
        args.stdin = true;
        let accepted = rt.exec(args, None, None).expect("spawn");
        rt.write_stdin(&accepted.process_id, b"hello stdin\n")
            .await
            .expect("write");
        rt.close_stdin(&accepted.process_id).await.expect("close");
        let payloads = collect_until_exit(&mut rx).await;
        assert_eq!(
            stream_bytes(&payloads, StreamKind::Stdout),
            b"hello stdin\n"
        );
        match payloads.last() {
            Some(EventPayload::ProcessExited(e)) => assert_eq!(e.exit_code, Some(0)),
            other => panic!("expected exit, got {other:?}"),
        }
    }

    /// Whether `pid` is a live, running process — not gone and not a zombie.
    fn is_running(pid: i32) -> bool {
        #[cfg(target_os = "linux")]
        {
            match std::fs::read_to_string(format!("/proc/{pid}/stat")) {
                Err(_) => false, // gone
                Ok(stat) => {
                    // Format: "pid (comm) state ...". comm may contain spaces and ')', so the state
                    // char is the first non-space after the LAST ')'.
                    let state = stat
                        .rsplit(')')
                        .next()
                        .and_then(|rest| rest.trim_start().chars().next());
                    !matches!(state, Some('Z') | None)
                }
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            // No /proc; macOS reaps zombies promptly, so existence ≈ running.
            nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok()
        }
    }

    #[tokio::test]
    async fn killing_process_group_reaps_grandchild() {
        use nix::sys::signal::kill;
        use nix::unistd::Pid;

        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        // sh backgrounds a sleep (same process group, no job control) and blocks on wait.
        let accepted = rt
            .exec(
                exec_args("/bin/sh", &["-c", "sleep 30 & echo $!; wait"]),
                None,
                None,
            )
            .expect("spawn");

        // Capture the grandchild pid printed to stdout.
        let grandchild = loop {
            let env = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("no timeout")
                .expect("event");
            if let EventPayload::IoChunk(c) = &env.payload
                && c.stream == StreamKind::Stdout
                && let Some(content) = &c.content
                && let Ok(pid) = String::from_utf8_lossy(content.as_slice())
                    .trim()
                    .parse::<i32>()
            {
                break pid;
            }
        };
        assert!(
            kill(Pid::from_raw(grandchild), None).is_ok(),
            "grandchild should be alive before kill"
        );

        rt.kill(&accepted.process_id).expect("kill");

        // Drain to the managed process exit.
        loop {
            let env = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("no timeout")
                .expect("event");
            if matches!(env.payload, EventPayload::ProcessExited(_)) {
                break;
            }
        }

        // The grandchild must be terminated by the process-group kill — no orphan left running.
        // Under PID 1 (e.g. a container with no reaper) a killed orphan can briefly remain a
        // zombie; a zombie is terminated, not running, so gone-or-zombie both pass.
        let mut terminated = false;
        for _ in 0..200 {
            if !is_running(grandchild) {
                terminated = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            terminated,
            "grandchild {grandchild} should be terminated by the group kill"
        );
        assert_eq!(rt.registry.len(), 0);
    }

    #[tokio::test]
    async fn ignored_sigterm_escalates_to_sigkill() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        // Ignore SIGTERM and spin; the timeout path must escalate to an untrappable SIGKILL.
        let mut args = exec_args("/bin/sh", &["-c", "trap '' TERM; while true; do :; done"]);
        args.timeout_millis = Some(150);
        rt.exec(args, None, None).expect("spawn");
        let payloads = collect_until_exit(&mut rx).await;
        match payloads.last() {
            Some(EventPayload::ProcessExited(e)) => {
                assert_eq!(e.reason, ExitReason::Timeout);
                assert_eq!(e.signal, Some(nix::sys::signal::Signal::SIGKILL as i32));
            }
            other => panic!("expected sigkill timeout exit, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn concurrent_stdout_and_stderr_are_captured() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        rt.exec(
            exec_args("/bin/sh", &["-c", "printf out >&1; printf err >&2"]),
            None,
            None,
        )
        .expect("spawn");
        let payloads = collect_until_exit(&mut rx).await;
        assert_eq!(stream_bytes(&payloads, StreamKind::Stdout), b"out");
        assert_eq!(stream_bytes(&payloads, StreamKind::Stderr), b"err");
    }

    #[tokio::test]
    async fn large_stdout_is_chunked_with_monotonic_offsets() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        rt.exec(
            exec_args(
                "/bin/sh",
                &["-c", "head -c 1000000 /dev/zero | tr '\\0' 'A'"],
            ),
            None,
            None,
        )
        .expect("spawn");
        let payloads = collect_until_exit(&mut rx).await;

        let out = stream_bytes(&payloads, StreamKind::Stdout);
        assert_eq!(out.len(), 1_000_000);
        assert!(out.iter().all(|&b| b == b'A'));

        // Offsets must be contiguous and cover the whole stream.
        let mut expected = 0u64;
        for payload in &payloads {
            if let EventPayload::IoChunk(c) = payload
                && c.stream == StreamKind::Stdout
            {
                assert_eq!(c.stream_offset.get(), expected);
                expected += c.byte_count;
            }
        }
        assert_eq!(expected, 1_000_000);
    }
}
