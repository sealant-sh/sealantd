//! Interactive session lifecycle: registry, open/write/resize/close, and output capture.

use std::collections::HashMap;
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::process::ExitStatusExt;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use nix::sys::signal::Signal as NixSignal;
use nix::unistd::Pid;
use sealant_process::SessionMark;
use sealant_process::secret_env::SecretEnv;
use sealant_protocol::SESSION_ENV;
use sealant_protocol::{
    Base64Bytes, CaptureMethod, ChannelId, Confidence, ControlError, EventPayload, ExecutionId,
    ExitReason, OpenSessionArgs, ProcessExited, ProcessId, ProcessStarted, ServerMessage,
    SessionId, SessionList, SessionMode, SessionOpened, SessionOutput, SessionOutputChunk,
    SessionState, SessionSummary, Signal, StreamEnd, StreamFrame, StreamKind,
};
use sealant_runtime_core::{
    Clock, FinishReason, IdGenerator, MaskedChunk, Redactor, RuntimeConfig, RuntimeStatus,
    new_secret,
};
use sealant_telemetry::{Correlation, EventBus, StreamRecorder};
use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::{ChildStderr, ChildStdin, ChildStdout};
use tokio::sync::{mpsc, oneshot, watch};

use sealant_runtime_core::OutputWindow;

use crate::journal::SessionJournal;
use crate::pipe::{self, PipeChild};
use crate::pty::{self, PtyChild};

/// Default terminal type advertised to the child when the caller does not specify one.
const DEFAULT_TERM: &str = "xterm-256color";

/// The leader's input side, by session mode. Output is owned by the capture task in both modes.
#[derive(Debug)]
pub enum LeaderIo {
    /// PTY: the master, owned by capture and borrowed by input and resize while the leader lives.
    Pty {
        /// The PTY master.
        master: Weak<AsyncFd<OwnedFd>>,
    },
    /// Pipe: the child's stdin, held until the leader exits (or the pipe breaks).
    Pipe {
        /// The stdin pipe; `None` once it has been closed.
        stdin: tokio::sync::Mutex<Option<ChildStdin>>,
    },
}

/// A live session: a leader running under a PTY or over plain pipes.
#[derive(Debug)]
pub struct SessionEntry {
    /// Session id.
    pub session_id: SessionId,
    /// Logical process id of the session leader.
    pub process_id: ProcessId,
    /// OS pid of the session leader (also its session id / process-group id).
    pub pid: i32,
    /// How the leader is wired.
    pub mode: SessionMode,
    /// The leader's input path (and, for PTY, the resize handle).
    pub io: LeaderIo,
    /// Associated execution, when any.
    pub execution_id: Option<ExecutionId>,
    /// Dropping a sender cancels only that channel's journal subscription, even during a send,
    /// and ends it silently (a detach). Sending [`Ended`] ends it with an `End` that says why.
    attached: Mutex<HashMap<ChannelId, oneshot::Sender<Ended>>>,
    /// Wakes journal subscribers after an append or exit. A journal write failure is sticky.
    output_changed: watch::Sender<Option<String>>,
    /// The durable, redacted output journal (the reattach/scrollback read surface).
    pub journal: Arc<Mutex<SessionJournal>>,
    /// Wall-clock start time (unix micros).
    pub started_at_micros: i64,
    /// `Some((exit_code, signal))` once the leader has exited.
    exit: Mutex<Option<(Option<i32>, Option<i32>)>>,
    /// True from the moment the leader is reaped, before its output has drained.
    exited: watch::Sender<bool>,
    /// Who the leader runs as, and the secret its processes carry in [`SESSION_ENV`].
    mark: SessionMark,
    /// The masked record of forwarded input. Held across each write and its record, so the record
    /// keeps the order the leader got the bytes in; `None` once the leader exited.
    input: tokio::sync::Mutex<Option<StreamRecorder>>,
    cols: AtomicU16,
    rows: AtomicU16,
    /// Holds capture to the slowest attachment, for a session opened with `pace_output`.
    pace: Option<OutputPace>,
}

/// The most journal bytes a paced session reads ahead of its slowest attachment. With the
/// default 16 MiB segments, rotation stays far from the attachment.
const PACE_HEADROOM_MAX: u64 = 4 * 1024 * 1024;

/// How a paced session (`OpenSessionArgs::pace_output`) holds its capture to its attachments:
/// capture reads the terminal only while the slowest one is less than `headroom` journal bytes
/// behind, so the leader waits in its writes, as under sshd, and rotation never passes that
/// attachment.
#[derive(Debug)]
struct OutputPace {
    /// A quarter of a journal segment, at most [`PACE_HEADROOM_MAX`]. Retention is at least the
    /// rest of a segment, so the attachment stays retained.
    headroom: u64,
    state: watch::Sender<PaceState>,
}

#[derive(Debug, Default)]
struct PaceState {
    /// Each attachment's next unsent sequence, by its number.
    readers: HashMap<u64, u64>,
    /// The next attachment's number.
    next_reader: u64,
    /// Whether anything has attached: until then, the hold is at sequence 0, so what the leader
    /// writes first waits for its reader.
    attached: bool,
    /// The session was closed or its leader exited: capture no longer waits.
    released: bool,
}

impl PaceState {
    /// The sequence capture is held to, or `None` while it reads freely: released, or every
    /// attachment has gone.
    fn floor(&self) -> Option<u64> {
        if self.released {
            return None;
        }
        self.readers
            .values()
            .min()
            .copied()
            .or((!self.attached).then_some(0))
    }
}

impl SessionEntry {
    /// Let capture read freely from now on, for good.
    fn release_pace(&self) {
        if let Some(pace) = &self.pace {
            pace.state
                .send_if_modified(|state| !std::mem::replace(&mut state.released, true));
        }
    }

    /// Hold capture to a new attachment starting at `cursor`, returning its number.
    fn join_pace(&self, cursor: u64) -> Option<u64> {
        let pace = self.pace.as_ref()?;
        let mut reader = 0;
        pace.state.send_modify(|state| {
            reader = state.next_reader;
            state.next_reader += 1;
            state.attached = true;
            state.readers.insert(reader, cursor);
        });
        Some(reader)
    }

    /// Record that attachment `reader` has sent everything before `cursor`.
    fn advance_pace(&self, reader: Option<u64>, cursor: u64) {
        if let (Some(reader), Some(pace)) = (reader, &self.pace) {
            pace.state.send_if_modified(|state| {
                state
                    .readers
                    .get_mut(&reader)
                    .is_some_and(|at| std::mem::replace(at, cursor) != cursor)
            });
        }
    }

    /// Stop holding capture to attachment `reader`.
    fn leave_pace(&self, reader: Option<u64>) {
        if let (Some(reader), Some(pace)) = (reader, &self.pace) {
            pace.state
                .send_if_modified(|state| state.readers.remove(&reader).is_some());
        }
    }

    /// How many bytes capture may read now. Waits while a paced session's slowest attachment is
    /// the headroom behind; an unpaced or released session never waits.
    async fn capture_allowance(&self) -> usize {
        let Some(pace) = &self.pace else {
            return usize::MAX;
        };
        let mut changes = pace.state.subscribe();
        loop {
            let Some(floor) = changes.borrow_and_update().floor() else {
                return usize::MAX;
            };
            let ahead = self
                .journal
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .bytes_since(floor);
            // `None`: that attachment was passed before it joined, and ends on its next read.
            let Some(ahead) = ahead else {
                return usize::MAX;
            };
            if let Some(room) = pace.headroom.checked_sub(ahead).filter(|room| *room > 0) {
                return usize::try_from(room).unwrap_or(usize::MAX);
            }
            if changes.changed().await.is_err() {
                return usize::MAX;
            }
        }
    }
    /// Lifecycle state plus exit codes, when exited.
    #[must_use]
    pub fn exit_status(&self) -> Option<(Option<i32>, Option<i32>)> {
        *self.exit.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn mark_exited(&self, exit_code: Option<i32>, signal: Option<i32>) {
        *self.exit.lock().unwrap_or_else(|e| e.into_inner()) = Some((exit_code, signal));
        self.exited.send_replace(true);
        self.output_changed.send_modify(|_| {});
    }

    /// Whether the leader has exited: true as soon as it is reaped, which can be well before
    /// [`SessionEntry::exit_status`] says so, once its output has drained.
    #[must_use]
    pub fn exit_watch(&self) -> watch::Receiver<bool> {
        self.exited.subscribe()
    }

    /// Who the leader runs as and the marker its processes carry.
    #[must_use]
    pub fn mark(&self) -> SessionMark {
        self.mark.clone()
    }

    /// A summary of this session.
    #[must_use]
    pub fn summary(&self) -> SessionSummary {
        let exit = self.exit_status();
        let (first_seq, next_seq) = {
            let journal = self.journal.lock().unwrap_or_else(|e| e.into_inner());
            (journal.first_seq(), journal.next_seq())
        };
        SessionSummary {
            session_id: self.session_id.clone(),
            process_id: self.process_id.clone(),
            pid: self.pid,
            cols: self.cols.load(Ordering::Relaxed),
            rows: self.rows.load(Ordering::Relaxed),
            execution_id: self.execution_id.clone(),
            state: if exit.is_some() {
                SessionState::Exited
            } else {
                SessionState::Running
            },
            exit_code: exit.and_then(|(code, _)| code),
            signal: exit.and_then(|(_, sig)| sig),
            started_at_micros: self.started_at_micros,
            first_journal_sequence: first_seq,
            next_journal_sequence: next_seq,
            mode: self.mode,
        }
    }
}

/// Cap on retained exited-session tombstones; the oldest is evicted (journal files deleted).
const MAX_FINISHED_SESSIONS: usize = 128;

/// Why the daemon ended an output subscription its client did not detach: the error its `End`
/// carries.
#[derive(Debug, Clone, Copy)]
struct Ended(&'static str);

/// A finished session's tombstone was evicted past [`MAX_FINISHED_SESSIONS`].
const EVICTED: Ended = Ended("session output journal evicted");

/// A finished session was closed, which drops its tombstone and journal.
const REMOVED: Ended = Ended("session closed; its output journal was removed");

/// Drop a finished session's tombstone: end each subscription still reading its journal with
/// `why`, then delete the journal's files.
fn drop_tombstone(entry: &SessionEntry, why: Ended) {
    let attached: Vec<_> = entry
        .attached
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .drain()
        .map(|(_, cancel)| cancel)
        .collect();
    for cancel in attached {
        let _ = cancel.send(why);
    }
    entry
        .journal
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove_files();
}

/// Thread-safe registry of interactive sessions.
///
/// Running sessions live in `running`; when a leader exits its entry moves to `finished` as a
/// tombstone (state, exit code, journal) so clients can still observe the exit and replay the
/// scrollback. Tombstones are dropped on an explicit `closeSession` or by FIFO eviction.
///
/// One lock holds both, so the move from `running` to `finished` is a single step: every lookup
/// finds a session in one or the other, never in neither.
#[derive(Debug, Default)]
pub struct SessionRegistry {
    sessions: Mutex<Sessions>,
    /// Runs inside [`SessionRegistry::finish`], after a session leaves `running` and before it
    /// lands in `finished`, so a test can look it up mid-move.
    #[cfg(test)]
    on_move: std::sync::OnceLock<MoveHook>,
}

#[derive(Debug, Default)]
struct Sessions {
    running: HashMap<SessionId, Arc<SessionEntry>>,
    finished: Vec<Arc<SessionEntry>>,
}

#[cfg(test)]
struct MoveHook(Box<dyn Fn(&SessionId) + Send + Sync>);

#[cfg(test)]
impl std::fmt::Debug for MoveHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MoveHook")
    }
}

impl SessionRegistry {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Sessions> {
        self.sessions.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn insert(&self, entry: Arc<SessionEntry>) {
        self.lock().running.insert(entry.session_id.clone(), entry);
    }

    /// Look up a session — running first, then exited tombstones.
    #[must_use]
    pub fn get(&self, id: &SessionId) -> Option<Arc<SessionEntry>> {
        let sessions = self.lock();
        sessions
            .running
            .get(id)
            .or_else(|| sessions.finished.iter().find(|e| &e.session_id == id))
            .cloned()
    }

    /// Look up a *running* session only.
    #[must_use]
    pub fn get_running(&self, id: &SessionId) -> Option<Arc<SessionEntry>> {
        self.lock().running.get(id).cloned()
    }

    /// Move a running session to the finished tombstones (evicting the oldest beyond the cap).
    fn finish(&self, id: &SessionId) -> Option<Arc<SessionEntry>> {
        let mut sessions = self.lock();
        let entry = sessions.running.remove(id)?;
        #[cfg(test)]
        if let Some(hook) = self.on_move.get() {
            (hook.0)(id);
        }
        sessions.finished.push(entry.clone());
        if sessions.finished.len() > MAX_FINISHED_SESSIONS {
            drop_tombstone(&sessions.finished.remove(0), EVICTED);
        }
        Some(entry)
    }

    /// Drop an exited session's tombstone (and its journal files). Returns whether one existed.
    fn remove_finished(&self, id: &SessionId) -> bool {
        let mut sessions = self.lock();
        let Some(pos) = sessions.finished.iter().position(|e| &e.session_id == id) else {
            return false;
        };
        drop_tombstone(&sessions.finished.remove(pos), REMOVED);
        true
    }

    /// Number of running sessions.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().running.len()
    }

    /// Whether there are no running sessions.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lock().running.is_empty()
    }

    /// Summaries of all sessions: running first, then retained exited tombstones.
    #[must_use]
    pub fn list(&self) -> Vec<SessionSummary> {
        let sessions = self.lock();
        sessions
            .running
            .values()
            .chain(&sessions.finished)
            .map(|e| e.summary())
            .collect()
    }

    /// Snapshot of all running session entries.
    #[must_use]
    pub fn entries(&self) -> Vec<Arc<SessionEntry>> {
        self.lock().running.values().cloned().collect()
    }

    /// Snapshot of every session entry: running, then retained exited tombstones.
    fn all_entries(&self) -> Vec<Arc<SessionEntry>> {
        let sessions = self.lock();
        sessions
            .running
            .values()
            .chain(&sessions.finished)
            .cloned()
            .collect()
    }

    /// All running session leader pids.
    #[must_use]
    pub fn pids(&self) -> Vec<i32> {
        self.lock().running.values().map(|e| e.pid).collect()
    }
}

/// Runs and supervises interactive PTY sessions.
#[derive(Debug, Clone)]
pub struct SessionRuntime {
    /// Session registry.
    pub registry: Arc<SessionRegistry>,
    /// Telemetry bus.
    pub bus: Arc<EventBus>,
    /// Id generator.
    pub idgen: Arc<IdGenerator>,
    /// Live counters.
    pub status: Arc<RuntimeStatus>,
    /// Clock.
    pub clock: Arc<Clock>,
    /// Configuration.
    pub config: Arc<RuntimeConfig>,
    /// Extra environment injected into every session child last (e.g. egress-proxy routing).
    pub extra_env: Arc<std::sync::Mutex<Vec<(String, String)>>>,
    /// Secret redaction applied to output before it reaches the journal, telemetry, or a sink.
    pub redactor: Arc<Redactor>,
}

/// After `close()` sends the hangup, how long the leader may linger before its group is killed.
const CLOSE_KILL_GRACE: Duration = Duration::from_secs(2);

fn signal_session(pid: i32, signal: NixSignal) {
    // The session leader is its own process-group leader (setsid), so signal the whole group.
    let _ = nix::sys::signal::killpg(Pid::from_raw(pid), signal);
}

/// Map a protocol signal onto the host signal for group delivery.
fn to_nix_signal(signal: Signal) -> NixSignal {
    match signal {
        Signal::Hup => NixSignal::SIGHUP,
        Signal::Int => NixSignal::SIGINT,
        Signal::Quit => NixSignal::SIGQUIT,
        Signal::Term => NixSignal::SIGTERM,
        Signal::Kill => NixSignal::SIGKILL,
        Signal::Usr1 => NixSignal::SIGUSR1,
        Signal::Usr2 => NixSignal::SIGUSR2,
        Signal::Stop => NixSignal::SIGSTOP,
        Signal::Cont => NixSignal::SIGCONT,
    }
}

impl SessionRuntime {
    /// Open an interactive session.
    ///
    /// # Errors
    /// Returns a [`ControlError`] if the PTY cannot be allocated or the shell cannot start.
    pub fn open(&self, args: OpenSessionArgs) -> Result<SessionOpened, ControlError> {
        self.open_tracked(args, || || {})
    }

    /// [`SessionRuntime::open`], calling `track` once the session is admitted, just before its
    /// leader is spawned, so nothing the leader does comes before it. The release `track`
    /// returns is called once the leader is finished: reaped, its output drained, its exit
    /// published. A refused open never calls `track`; one whose spawn fails drops the release
    /// uncalled.
    ///
    /// # Errors
    /// As [`SessionRuntime::open`].
    pub fn open_tracked<R: FnOnce() + Send + 'static>(
        &self,
        mut args: OpenSessionArgs,
        track: impl FnOnce() -> R,
    ) -> Result<SessionOpened, ControlError> {
        // Enforce the session limit before allocating a PTY; overflow is rejected cleanly.
        let active = self.status.counts().1;
        if active >= self.config.limits.max_sessions {
            return Err(ControlError::new(
                sealant_protocol::ControlErrorCode::PolicyDenied,
                format!(
                    "session limit reached ({}/{})",
                    active, self.config.limits.max_sessions
                ),
            ));
        }
        if args.pace_output && args.mode == SessionMode::Pipe {
            return Err(ControlError::invalid_argument(
                "paceOutput applies to a PTY session, not a pipe session".to_owned(),
            ));
        }
        let secret_env = SecretEnv::parse(std::mem::take(&mut args.secret_env), &args.env)?;
        let shell = args
            .shell
            .clone()
            .unwrap_or_else(|| self.config.default_shell.clone());
        let cwd = args
            .cwd
            .clone()
            .map_or_else(|| self.config.workspace_root.clone(), Into::into);
        let term = args.term.clone().unwrap_or_else(|| DEFAULT_TERM.to_owned());
        // A named user: resolved here and admitted only if the runtime's people include it,
        // its private directories made, its identity set in the leader before exec
        // ([`sealant_process::identity`]).
        let run_as = args
            .user
            .as_deref()
            .map(|user| sealant_process::identity::RunAs::resolve(user, &self.config.people))
            .transpose()
            .map_err(ControlError::invalid_argument)?;
        if let Some(user) = &run_as {
            user.prepare_dirs().map_err(|e| {
                ControlError::new(
                    sealant_protocol::ControlErrorCode::ProcessStartFailed,
                    format!("the private directories of user {}: {e}", user.name),
                )
            })?;
        }
        // A person's leader inherits none of the launcher's tokens or the daemon's own keys.
        let inherited = |key: &str| {
            run_as.is_none()
                || !(sealant_process::identity::withheld_from_person(key)
                    || self.config.person_withheld.iter().any(|k| k == key))
        };
        let mut env: Vec<(String, String)> = self
            .config
            .child_env
            .iter()
            .filter(|v| inherited(&v.key))
            .map(|v| (v.key.clone(), v.value.clone()))
            .collect();
        // The user's identity over the daemon's child environment and the image's person
        // environment (`sealant_process::identity::PERSON_ENV_FILE`), under the caller's overlay.
        if let Some(user) = &run_as {
            let base_path = env
                .iter()
                .rev()
                .find(|(key, _)| key == "PATH")
                .map(|(_, value)| value.clone());
            env.extend(sealant_process::identity::person_env(base_path.as_deref()));
            env.extend(user.env());
        }
        env.extend(args.env.iter().map(|v| (v.key.clone(), v.value.clone())));
        // Addressed to this leader, so set as given: a name the runtime sets was refused.
        env.extend(secret_env.vars().map(|(k, v)| (k.to_owned(), v.to_owned())));
        env.extend(
            self.extra_env
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .filter(|(key, _)| inherited(key))
                .cloned(),
        );
        let marker = new_secret().map_err(|e| {
            ControlError::internal(format!("no secret for the session's marker: {e}"))
        })?;
        env.retain(|(key, _)| key != SESSION_ENV);
        env.push((SESSION_ENV.to_owned(), marker.clone()));
        let (uid, gid) = run_as.as_ref().map_or_else(
            || {
                (
                    nix::unistd::geteuid().as_raw(),
                    nix::unistd::getegid().as_raw(),
                )
            },
            |user| (user.uid, user.gid),
        );

        // Admitted: from here the leader may run, so whatever tracks it starts first.
        let release = track();
        // Spawn the leader in the requested shape. Both shapes yield a child to wait on, an input
        // handle for `write_input`, and an output source for the single capture reader.
        let spawn = tracing::info_span!(
            "sealantd.session.spawn",
            otel.status_code = tracing::field::Empty,
            sealantd.session_mode = ?args.mode,
        )
        .entered();
        let (child, pid, spawned_pid, io, outputs, method) = match args.mode {
            SessionMode::Pty => {
                let PtyChild {
                    master,
                    child,
                    pid,
                    spawned,
                } = pty::spawn(
                    &shell,
                    &args.args,
                    &cwd,
                    &env,
                    (args.cols, args.rows),
                    &term,
                    run_as.as_ref(),
                )
                .map_err(|e| {
                    spawn.record("otel.status_code", "ERROR");
                    ControlError::new(
                        sealant_protocol::ControlErrorCode::PtyAllocationFailed,
                        format!("{shell}: {e}"),
                    )
                })?;
                let master = Arc::new(master);
                (
                    child,
                    pid,
                    spawned,
                    LeaderIo::Pty {
                        master: Arc::downgrade(&master),
                    },
                    LeaderOutputs::Pty { master },
                    CaptureMethod::Pty,
                )
            }
            SessionMode::Pipe => {
                let PipeChild {
                    stdin,
                    stdout,
                    stderr,
                    child,
                    pid,
                    spawned,
                } = pipe::spawn(&shell, &args.args, &cwd, &env, run_as.as_ref()).map_err(|e| {
                    spawn.record("otel.status_code", "ERROR");
                    ControlError::new(
                        sealant_protocol::ControlErrorCode::ProcessStartFailed,
                        format!("{shell}: {e}"),
                    )
                })?;
                (
                    child,
                    pid,
                    spawned,
                    LeaderIo::Pipe {
                        stdin: tokio::sync::Mutex::new(Some(stdin)),
                    },
                    LeaderOutputs::Pipe { stdout, stderr },
                    CaptureMethod::Pipe,
                )
            }
        };

        let session_id = self.idgen.session_id();
        let process_id = self.idgen.process_id();
        let execution_id = args
            .execution_id
            .clone()
            .or_else(|| self.config.default_execution_id.clone());

        drop(spawn);

        // The durable output journal is a product guarantee (reattach + scrollback); a session
        // that cannot journal must not open.
        let journal_span = tracing::info_span!("sealantd.session.create_journal").entered();
        let journal_dir = self.config.session_journal_dir.clone().unwrap_or_else(|| {
            std::env::temp_dir().join(format!("sealantd-journals-{}", self.config.runtime_id))
        });
        let journal = SessionJournal::create(
            &journal_dir,
            session_id.as_str(),
            self.config.session_journal_segment_bytes,
        )
        .map_err(|e| {
            signal_session(pid, NixSignal::SIGKILL);
            ControlError::internal(format!(
                "session journal create failed under {}: {e}",
                journal_dir.display()
            ))
        })?;
        drop(journal_span);
        let pace = args.pace_output.then(|| OutputPace {
            headroom: (journal.segment_limit() / 4).min(PACE_HEADROOM_MAX),
            state: watch::Sender::new(PaceState::default()),
        });

        // A PTY echoes a multi-line secret with CRLF line ends, and a terminal sends one typed or
        // pasted with CR. Output, pipe stderr and input each mask through their own state, with
        // this leader's patterns: the readers and the input record hold them until they end.
        let redactor = secret_env.mask(&self.redactor);
        drop(secret_env);
        let (patterns, input_patterns) = match args.mode {
            SessionMode::Pty => (
                Arc::new(redactor.with_line_ends(b"\r\n")),
                Arc::new(redactor.with_line_ends(b"\r")),
            ),
            SessionMode::Pipe => (redactor.clone(), redactor),
        };
        let correlation = Correlation::new()
            .execution(execution_id.clone())
            .session(Some(session_id.clone()))
            .process(process_id.clone());
        let (input_method, input_stream) = match args.mode {
            SessionMode::Pty => (CaptureMethod::Pty, StreamKind::PtyInput),
            SessionMode::Pipe => (CaptureMethod::Pipe, StreamKind::Stdin),
        };
        let entry = Arc::new(SessionEntry {
            session_id: session_id.clone(),
            process_id: process_id.clone(),
            pid,
            mode: args.mode,
            io,
            execution_id: execution_id.clone(),
            attached: Mutex::new(HashMap::new()),
            output_changed: watch::Sender::new(None),
            journal: Arc::new(Mutex::new(journal)),
            started_at_micros: self.clock.wall_now().get(),
            exit: Mutex::new(None),
            exited: watch::Sender::new(false),
            mark: SessionMark { uid, gid, marker },
            input: tokio::sync::Mutex::new(Some(StreamRecorder::new(
                self.bus.clone(),
                self.status.clone(),
                correlation.clone(),
                input_method,
                input_stream,
                input_patterns.stream(),
            ))),
            cols: AtomicU16::new(args.cols),
            rows: AtomicU16::new(args.rows),
            pace,
        });
        self.registry.insert(entry.clone());
        self.status.inc_sessions();

        self.bus.publish(
            &correlation,
            method,
            Confidence::Observed,
            // The arguments' count and lengths, never their text: they can carry secrets.
            EventPayload::ProcessStarted(ProcessStarted::new(
                pid,
                pid,
                false,
                shell,
                &args.args,
                cwd.display().to_string(),
                self.clock.wall_now(),
            )),
        );

        // Capture the leader's output until it closes or the leader exits. This is the SINGLE
        // output reader per session: it records every chunk before waking the independent journal
        // subscribers. A slow subscriber never holds up this reader, unless the session was
        // opened with `pace_output`, which holds it to the slowest one. PTY: the master. Pipe:
        // stdout — stderr gets its own telemetry-only reader so diagnostics never interleave.
        let fanout = Fanout {
            bus: self.bus.clone(),
            correlation: correlation.clone(),
            entry: entry.clone(),
            redactor: patterns,
            status: self.status.clone(),
        };
        let chunk_size = self.config.io_chunk_bytes;
        let (leader_exited_tx, leader_exited_rx) = oneshot::channel();
        let capture = match outputs {
            LeaderOutputs::Pty { master } => tokio::spawn(async move {
                capture_output(
                    master,
                    chunk_size,
                    CaptureContext {
                        fanout,
                        leader_exited_rx,
                    },
                )
                .await;
            }),
            // Stdout and stderr drain side by side, and both end before the exit is published.
            LeaderOutputs::Pipe { stdout, stderr } => tokio::spawn(async move {
                tokio::join!(
                    capture_pipe_output(stdout, chunk_size, fanout.clone()),
                    capture_stderr(stderr, chunk_size, fanout),
                );
            }),
        };

        // Wait for the leader to exit, then publish the final result.
        let waiter_bus = self.bus.clone();
        let waiter_registry = self.registry.clone();
        let waiter_status = self.status.clone();
        let waiter_session = session_id.clone();
        let waiter_entry = entry.clone();
        let mut child = child;
        tokio::spawn(async move {
            let start = Instant::now();
            let status_result = child.wait().await;
            // Forwards bound to the session end now, before its output has drained.
            waiter_entry.exited.send_replace(true);
            // Reaped: hand the pid back to the orphan reaper before anything slower runs.
            drop(spawned_pid);
            let _ = leader_exited_tx.send(());
            let _ = capture.await;
            // No input is forwarded once the leader exited: the input stream is cut, and what the
            // record still holds is masked if it could begin a secret, before the exit. No
            // tombstone keeps the mask patterns.
            let input = waiter_entry.input.lock().await.take();
            if let Some(mut recorder) = input {
                recorder.end(FinishReason::Cutoff);
            }
            let (exit_code, signal, reason) = classify(&status_result);
            waiter_bus.publish(
                &correlation,
                method,
                Confidence::Observed,
                EventPayload::ProcessExited(ProcessExited {
                    exit_code,
                    signal,
                    reason,
                    duration_micros: start.elapsed().as_micros() as u64,
                }),
            );
            // Capture drained the leader's output into the journal. Each subscriber drains its
            // own remaining bytes before sending End; none holds up session settlement.
            let entry = waiter_registry.get_running(&waiter_session);
            if let Some(entry) = &entry {
                entry.mark_exited(exit_code, signal);
            }
            release();
            waiter_registry.finish(&waiter_session);
            waiter_status.dec_sessions();
        });

        Ok(SessionOpened {
            session_id,
            process_id,
            pid,
        })
    }

    /// Write bytes to a session's input: the PTY master, or the leader's stdin pipe.
    ///
    /// # Errors
    /// Returns a [`ControlError`] if the session is unknown, its leader exited, or the write fails.
    pub async fn write_input(
        &self,
        session_id: &SessionId,
        data: &[u8],
    ) -> Result<(), ControlError> {
        let entry = self
            .registry
            .get_running(session_id)
            .ok_or_else(|| ControlError::session_not_found(session_id.to_string()))?;
        let mut input = entry.input.lock().await;
        let mut exited = entry.exit_watch();
        // A leader that exited takes no input, even while its output still drains and a helper
        // holds its input open.
        let Some(recorder) = input.as_mut().filter(|_| !*exited.borrow()) else {
            return Err(ControlError::session_not_found(session_id.to_string()));
        };
        // Each part the leader accepts is recorded as it is written, so what was forwarded is in
        // the record even when the rest fails. A write the leader's exit leaves blocked (a helper
        // holds the input and never reads) is abandoned, so it cannot hold the record open.
        let mut rest = data;
        while !rest.is_empty() {
            let written = tokio::select! {
                biased;
                _ = exited.wait_for(|exited| *exited) => {
                    Err(ControlError::session_not_found(session_id.to_string()))
                }
                written = forward_input(&entry, session_id, rest) => written,
            };
            match written {
                Ok(n) => {
                    recorder.read(&rest[..n]);
                    rest = &rest[n..];
                }
                Err(error) => {
                    // The input stream was cut: what the record holds could begin a secret.
                    recorder.end(FinishReason::Cutoff);
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    /// Attach an independent reliable output channel to a session's PTY.
    ///
    /// Each subscription reads the journal in sequence, replaying retained history when requested
    /// and then following live appends. Its awaited outbound sends backpressure only that
    /// subscription, never the PTY reader or another attachment. A subscriber that falls behind
    /// the retained journal ends with an error instead of silently dropping output. With a
    /// `window` (`channel.output-window.v1`), the subscription also waits for its client's
    /// credits before each frame; the PTY and the journal never do, unless the session was opened
    /// with `pace_output`: then capture stops reading the PTY while the slowest subscription is
    /// [`OutputPace::headroom`] behind, so none falls past the journal.
    ///
    /// Returns where the subscription starts in the journal, and what the journal held then.
    ///
    /// # Errors
    /// Returns a [`ControlError`] if the session is unknown.
    pub async fn attach(
        &self,
        session_id: &SessionId,
        channel_id: ChannelId,
        out_tx: mpsc::Sender<ServerMessage>,
        from_sequence: Option<u64>,
        window: Option<Arc<OutputWindow>>,
    ) -> Result<AttachCursor, ControlError> {
        self.attach_tracked(session_id, channel_id, out_tx, from_sequence, window, None)
            .await
    }

    /// [`SessionRuntime::attach`], dropping `ended`, when given, once the subscription is over
    /// for good: its `End` sent, or its detach, its connection or its session's removal ended it.
    ///
    /// # Errors
    /// As [`SessionRuntime::attach`].
    pub async fn attach_tracked(
        &self,
        session_id: &SessionId,
        channel_id: ChannelId,
        out_tx: mpsc::Sender<ServerMessage>,
        from_sequence: Option<u64>,
        window: Option<Arc<OutputWindow>>,
        ended: Option<oneshot::Sender<()>>,
    ) -> Result<AttachCursor, ControlError> {
        let entry = self
            .registry
            .get(session_id)
            .ok_or_else(|| ControlError::session_not_found(session_id.to_string()))?;
        let changed = entry.output_changed.subscribe();
        let attached = {
            let journal = entry.journal.lock().unwrap_or_else(|e| e.into_inner());
            let (first, next) = (journal.first_seq(), journal.next_seq());
            AttachCursor {
                start: from_sequence.map_or(next, |from| from.clamp(first, next)),
                first,
                next,
            }
        };
        let cursor = attached.start;
        let (cancel, mut cancelled) = oneshot::channel();
        // Register before spawning so an immediate detach cannot miss its subscription.
        entry
            .attached
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(channel_id.clone(), cancel);
        let reader = entry.join_pace(cursor);
        tokio::spawn(async move {
            let subscription = Subscription {
                channel_id: &channel_id,
                out_tx: &out_tx,
                window: window.as_deref(),
                reader,
            };
            let removed = tokio::select! {
                biased;
                // A detach drops the sender: the client asked, and hears nothing more.
                why = &mut cancelled => why.ok(),
                _ = out_tx.closed() => None,
                () = follow_journal(&entry, subscription, cursor, changed) => None,
            };
            entry.leave_pace(reader);
            drop(cancelled);
            {
                let mut attached = entry.attached.lock().unwrap_or_else(|e| e.into_inner());
                // A reused channel id may already belong to a new subscription.
                if attached
                    .get(&channel_id)
                    .is_some_and(oneshot::Sender::is_closed)
                {
                    attached.remove(&channel_id);
                }
            }
            // The daemon dropped the journal under it: say so, or its client waits forever.
            if let Some(Ended(why)) = removed {
                let exit = entry.exit_status().unwrap_or((None, None));
                let end = StreamEnd {
                    exit_code: exit.0,
                    signal: exit.1,
                    error: Some(why.to_owned()),
                };
                let frame = StreamFrame::end(channel_id.clone(), u64::MAX, end);
                let _ = out_tx.send(ServerMessage::Stream(frame)).await;
            }
            drop(ended);
        });
        Ok(attached)
    }

    /// Whether the session currently has no output subscriptions.
    /// A missing session counts as clear.
    #[must_use]
    pub fn attachment_is_clear(&self, session_id: &SessionId) -> bool {
        self.registry.get(session_id).is_none_or(|entry| {
            entry
                .attached
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
        })
    }

    /// Detach only the named output subscription, cancelling any blocked send or replay.
    /// Detaching an unknown or stale channel is a no-op.
    pub fn detach(&self, channel_id: &ChannelId) {
        // A settled session can still have a subscriber draining its final journal bytes.
        for entry in self.registry.all_entries() {
            if entry
                .attached
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(channel_id)
                .is_some()
            {
                return;
            }
        }
    }

    /// Resize a session's PTY.
    ///
    /// # Errors
    /// Returns a [`ControlError`] if the session is unknown or the ioctl fails.
    pub fn resize(&self, session_id: &SessionId, cols: u16, rows: u16) -> Result<(), ControlError> {
        let entry = self
            .registry
            .get(session_id)
            .ok_or_else(|| ControlError::session_not_found(session_id.to_string()))?;
        let LeaderIo::Pty { master } = &entry.io else {
            return Err(ControlError::invalid_argument(
                "pipe-mode session has no terminal to resize".to_owned(),
            ));
        };
        let master = master
            .upgrade()
            .ok_or_else(|| ControlError::session_not_found(session_id.to_string()))?;
        pty::resize(&master, cols, rows)
            .map_err(|e| ControlError::invalid_argument(format!("pty resize failed: {e}")))?;
        entry.cols.store(cols, Ordering::Relaxed);
        entry.rows.store(rows, Ordering::Relaxed);
        Ok(())
    }

    /// Close a session. Running: hang up its terminal (SIGHUP; the wait task publishes the exit
    /// and leaves an exited tombstone). Exited: drop the tombstone and its journal files.
    ///
    /// # Errors
    /// Returns a [`ControlError`] if the session is unknown.
    pub fn close(&self, session_id: &SessionId) -> Result<(), ControlError> {
        if let Some(entry) = self.registry.get_running(session_id) {
            // A paced leader blocked in a write must reach the hangup, and capture its end.
            entry.release_pace();
            signal_session(entry.pid, NixSignal::SIGHUP);
            // SIGHUP alone is not a reliable teardown: an interactive shell parked at its prompt
            // can absorb it without exiting (dash, for one, defers pending-signal processing
            // until the current input read completes — a read that will never complete once the
            // client is gone). A close means "this session ends", so escalate to SIGKILL after a
            // grace window if the leader is still running — same ladder as `terminate_all`.
            let registry = self.registry.clone();
            let session_id = session_id.clone();
            let pid = entry.pid;
            tokio::spawn(async move {
                tokio::time::sleep(CLOSE_KILL_GRACE).await;
                if registry
                    .get_running(&session_id)
                    .is_some_and(|entry| entry.pid == pid)
                {
                    signal_session(pid, NixSignal::SIGKILL);
                }
            });
            return Ok(());
        }
        if self.registry.remove_finished(session_id) {
            return Ok(());
        }
        Err(ControlError::session_not_found(session_id.to_string()))
    }

    /// Deliver a signal to a running session's process group.
    ///
    /// # Errors
    /// Returns a [`ControlError`] if the session is unknown or already exited.
    pub fn signal(&self, session_id: &SessionId, signal: Signal) -> Result<(), ControlError> {
        let entry = self
            .registry
            .get_running(session_id)
            .ok_or_else(|| ControlError::session_not_found(session_id.to_string()))?;
        signal_session(entry.pid, to_nix_signal(signal));
        Ok(())
    }

    /// Read a batch of a session's durable output journal from `from_sequence` (clamped to the
    /// first retained record), bounded by `max_bytes` of payload.
    ///
    /// # Errors
    /// Returns a [`ControlError`] if the session is unknown (running and exited both read fine).
    pub fn read_output(
        &self,
        session_id: &SessionId,
        from_sequence: u64,
        max_bytes: Option<u64>,
    ) -> Result<SessionOutput, ControlError> {
        /// Per-response payload cap: stay comfortably under the control frame limit.
        const DEFAULT_MAX_BYTES: u64 = 1024 * 1024;
        let entry = self
            .registry
            .get(session_id)
            .ok_or_else(|| ControlError::session_not_found(session_id.to_string()))?;
        let budget = max_bytes
            .unwrap_or(DEFAULT_MAX_BYTES)
            .clamp(1, DEFAULT_MAX_BYTES);
        let exit = entry.exit_status();
        let (chunks, first_available, journal_end) = {
            let journal = entry.journal.lock().unwrap_or_else(|e| e.into_inner());
            (
                journal.read_from(from_sequence, budget),
                journal.first_seq(),
                journal.next_seq(),
            )
        };
        let next_sequence = chunks.last().map_or_else(
            || from_sequence.clamp(first_available, journal_end),
            |c| c.sequence + 1,
        );
        Ok(SessionOutput {
            session_id: session_id.clone(),
            chunks: chunks
                .into_iter()
                .map(|c| SessionOutputChunk {
                    sequence: c.sequence,
                    data: Base64Bytes::new(c.data),
                })
                .collect(),
            next_sequence,
            first_available_sequence: first_available,
            state: if exit.is_some() {
                SessionState::Exited
            } else {
                SessionState::Running
            },
            exit_code: exit.and_then(|(code, _)| code),
            signal: exit.and_then(|(_, sig)| sig),
        })
    }

    /// List active sessions.
    #[must_use]
    pub fn list(&self) -> SessionList {
        SessionList {
            sessions: self.registry.list(),
        }
    }

    /// Hang up and then kill all sessions on shutdown.
    pub async fn terminate_all(&self, grace: Duration) {
        for entry in self.registry.entries() {
            entry.release_pace();
        }
        let pids = self.registry.pids();
        if pids.is_empty() {
            return;
        }
        for pid in &pids {
            signal_session(*pid, NixSignal::SIGHUP);
        }
        let deadline = Instant::now() + grace;
        while !self.registry.is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        for pid in self.registry.pids() {
            signal_session(pid, NixSignal::SIGKILL);
        }
        let hard = Instant::now() + Duration::from_secs(2);
        while !self.registry.is_empty() && Instant::now() < hard {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

fn classify(
    result: &io::Result<std::process::ExitStatus>,
) -> (Option<i32>, Option<i32>, ExitReason) {
    match result {
        Ok(status) => {
            let code = status.code();
            let signal = status.signal();
            let reason = if code.is_some() {
                ExitReason::Exited
            } else if signal.is_some() {
                ExitReason::Signaled
            } else {
                ExitReason::Lost
            };
            (code, signal, reason)
        }
        Err(_) => (None, None, ExitReason::Lost),
    }
}

/// Write a first part of `data` to the leader (the PTY master, or its stdin pipe), returning how
/// many bytes it took.
async fn forward_input(
    entry: &SessionEntry,
    session_id: &SessionId,
    data: &[u8],
) -> Result<usize, ControlError> {
    match &entry.io {
        LeaderIo::Pty { master } => {
            let master = master
                .upgrade()
                .ok_or_else(|| ControlError::session_not_found(session_id.to_string()))?;
            pty::write(&master, data)
                .await
                .map_err(|e| ControlError::invalid_argument(format!("pty input write failed: {e}")))
        }
        LeaderIo::Pipe { stdin } => {
            let mut guard = stdin.lock().await;
            let Some(pipe) = guard.as_mut() else {
                return Err(ControlError::invalid_argument(
                    "session stdin is closed".to_owned(),
                ));
            };
            let written = match pipe.write(data).await {
                Ok(0) => Err(io::ErrorKind::WriteZero.into()),
                written => written,
            };
            if let Err(e) = &written {
                // A broken pipe means the leader stopped reading; drop our end so the next
                // write fails fast instead of blocking on a dead reader.
                if e.kind() == io::ErrorKind::BrokenPipe {
                    *guard = None;
                }
            }
            written.map_err(|e| ControlError::invalid_argument(format!("stdin write failed: {e}")))
        }
    }
}

/// The leader's output source, handed to the single capture reader at open.
/// Attachments tail its durable journal independently, never competing for reads of the PTY.
enum LeaderOutputs {
    Pty {
        master: Arc<AsyncFd<OwnedFd>>,
    },
    Pipe {
        stdout: ChildStdout,
        stderr: ChildStderr,
    },
}

/// Everything a captured chunk fans out to: the durable journal, the telemetry tap, and the
/// independent journal subscribers, plus the patterns each reader masks its own stream with.
/// Shared by the PTY and pipe readers so both modes have the same delivery guarantees.
#[derive(Clone)]
struct Fanout {
    bus: Arc<EventBus>,
    correlation: Correlation,
    entry: Arc<SessionEntry>,
    redactor: Arc<Redactor>,
    status: Arc<RuntimeStatus>,
}

struct CaptureContext {
    fanout: Fanout,
    leader_exited_rx: oneshot::Receiver<()>,
}

impl Fanout {
    /// A recorder for one of the session's output streams, masking with its own state.
    fn recorder(&self, method: CaptureMethod, stream: StreamKind) -> StreamRecorder {
        StreamRecorder::new(
            self.bus.clone(),
            self.status.clone(),
            self.correlation.clone(),
            method,
            stream,
            self.redactor.stream(),
        )
    }

    /// Deliver the next raw output bytes: masked once, journaled (minting the wire sequence), then
    /// published as telemetry, then made available to every journal subscriber.
    async fn deliver(&self, recorder: &mut StreamRecorder, raw: &[u8]) {
        let _ = recorder.read_journaled(raw, |chunk| self.journal(chunk));
        // A continuously readable PTY must still let the waiter and subscribers run, even when
        // no connection's outbound queue is involved in capture anymore.
        tokio::task::consume_budget().await;
    }

    /// Deliver what the output's masker still holds at its end, the same way.
    async fn finish(&self, recorder: &mut StreamRecorder, end: FinishReason) {
        let _ = recorder.end_journaled(end, |chunk| self.journal(chunk));
    }

    /// Append a masked chunk to the durable journal; the sequence minted here is the wire
    /// sequence for both live frames and replays. A chunk that records nothing mints none.
    fn journal(&self, chunk: &MaskedChunk) -> Option<u64> {
        let entry = &self.entry;
        let seq = {
            let mut journal = entry.journal.lock().unwrap_or_else(|e| e.into_inner());
            journal.append(chunk)
        };
        match seq {
            Ok(seq) => {
                if seq.is_some() {
                    entry.output_changed.send_modify(|_| {});
                }
                seq
            }
            Err(error) => {
                tracing::error!(%error, session = %entry.session_id,
                    "session journal append failed; output recording degraded");
                self.status.add_degradation("session-journal-append-failed");
                entry.output_changed.send_replace(Some(
                    "session output journal could not be written".to_owned(),
                ));
                None
            }
        }
    }
}

/// How long the post-exit drain waits before re-checking a quiet PTY. Bytes the leader wrote
/// right before exiting can still be in flight through the kernel's tty flip-buffer work when we
/// look (a plain `FIONREAD`/`read` sees nothing yet), so one quiet check is not proof the stream
/// is drained — two checks this far apart are.
const POST_EXIT_QUIET_RECHECK: Duration = Duration::from_millis(2);

/// Cap on bytes drained after the leader exits. The leader's own undelivered output is bounded by
/// kernel PTY buffering (well under this), so the cap only ever cuts a HELPER that keeps writing
/// after the leader died — bounding how far such a helper can extend the attachment (the session
/// belongs to its leader) without putting any time limit on delivering the leader's bytes to a
/// slow consumer.
const POST_EXIT_DRAIN_BUDGET: usize = 256 * 1024;

/// Post-exit drain state: how much more we are willing to read, and whether the last poll found
/// the PTY quiet (two consecutive quiet polls end the drain).
struct PostExitDrain {
    budget: usize,
    saw_quiet: bool,
}

async fn capture_output(master: Arc<AsyncFd<OwnedFd>>, chunk_size: usize, context: CaptureContext) {
    let CaptureContext {
        fanout,
        mut leader_exited_rx,
    } = context;
    let mut recorder = fanout.recorder(CaptureMethod::Pty, StreamKind::PtyOutput);
    let mut buf = vec![0u8; chunk_size.max(1)];
    let mut post_exit: Option<PostExitDrain> = None;
    // The terminal's own end (EOF, or EIO once it hangs up) is the stream's end; a drain that
    // stops before it (the byte budget, two quiet polls) is a cutoff.
    let end = loop {
        let read_result = match &mut post_exit {
            Some(drain) => {
                if drain.budget == 0 {
                    break FinishReason::Cutoff;
                }
                let read_size = drain.budget.min(buf.len());
                match pty::try_read(&master, &mut buf[..read_size]) {
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        if drain.saw_quiet {
                            break FinishReason::Cutoff;
                        }
                        drain.saw_quiet = true;
                        tokio::time::sleep(POST_EXIT_QUIET_RECHECK).await;
                        continue;
                    }
                    other => {
                        drain.saw_quiet = false;
                        other
                    }
                }
            }
            None => tokio::select! {
                biased;
                _ = &mut leader_exited_rx => {
                    // The drain reads at most its budget more, well inside a default journal's
                    // retention past the headroom.
                    fanout.entry.release_pace();
                    post_exit = Some(PostExitDrain {
                        budget: POST_EXIT_DRAIN_BUDGET,
                        saw_quiet: false,
                    });
                    continue;
                }
                result = async {
                    // A paced session reads only as far as its slowest attachment allows; the
                    // leader exiting ends the wait.
                    let allowed = fanout.entry.capture_allowance().await.min(buf.len());
                    pty::read(&master, &mut buf[..allowed]).await
                } => result,
            },
        };
        match read_result {
            Ok(0) => break FinishReason::Eof,
            Ok(n) => {
                if let Some(drain) = &mut post_exit {
                    drain.budget = drain.budget.saturating_sub(n);
                }
                fanout.deliver(&mut recorder, &buf[..n]).await;
            }
            // Post-exit WouldBlock never reaches here — the drain arm handles it with a quiet
            // re-check above.
            Err(e) if pty::is_eof_error(&e) => break FinishReason::Eof,
            Err(_) => break FinishReason::Cutoff,
        }
    };
    fanout.finish(&mut recorder, end).await;
}

/// After the leader exits, how long a quiet pipe is given before the drain ends. Pipes have no
/// flip-buffer race like the PTY, but a helper that inherited stdout or stderr may still be
/// writing; one quiet window this long is treated as drained (the byte budget bounds a chatty
/// helper).
const POST_EXIT_PIPE_QUIET: Duration = Duration::from_millis(20);

/// Reads one of a pipe-mode leader's output pipes until it ends: at EOF, or, once the leader has
/// exited, after a quiet window or the drain budget, which are cutoffs (a helper may still hold
/// the pipe). Stdout and stderr each drain through one, so both end before the exit is published.
struct PipeDrain<R> {
    reader: R,
    exited: watch::Receiver<bool>,
    budget: Option<usize>,
}

impl<R: AsyncRead + Unpin> PipeDrain<R> {
    fn new(reader: R, entry: &SessionEntry) -> Self {
        Self {
            reader,
            exited: entry.exit_watch(),
            budget: None,
        }
    }

    /// The next read's length, or how the pipe ended.
    async fn read(&mut self, buf: &mut [u8]) -> Result<usize, FinishReason> {
        let read = loop {
            match self.budget {
                Some(0) => return Err(FinishReason::Cutoff),
                Some(budget) => {
                    let read_size = budget.min(buf.len());
                    let read = tokio::time::timeout(
                        POST_EXIT_PIPE_QUIET,
                        self.reader.read(&mut buf[..read_size]),
                    );
                    match read.await {
                        Ok(read) => break read,
                        Err(_quiet) => return Err(FinishReason::Cutoff),
                    }
                }
                None => tokio::select! {
                    biased;
                    _ = self.exited.wait_for(|exited| *exited) => {
                        self.budget = Some(POST_EXIT_DRAIN_BUDGET);
                    }
                    read = self.reader.read(buf) => break read,
                },
            }
        };
        match read {
            Ok(0) => Err(FinishReason::Eof),
            Ok(n) => {
                if let Some(budget) = &mut self.budget {
                    *budget = budget.saturating_sub(n);
                }
                Ok(n)
            }
            Err(_) => Err(FinishReason::Cutoff),
        }
    }
}

/// Pipe-mode stdout reader: the same single-reader fan-out as the PTY path, reading the stdout
/// pipe.
async fn capture_pipe_output(stdout: ChildStdout, chunk_size: usize, fanout: Fanout) {
    let mut recorder = fanout.recorder(CaptureMethod::Pipe, StreamKind::Stdout);
    let mut drain = PipeDrain::new(stdout, &fanout.entry);
    let mut buf = vec![0u8; chunk_size.max(1)];
    let end = loop {
        match drain.read(&mut buf).await {
            Ok(n) => fanout.deliver(&mut recorder, &buf[..n]).await,
            Err(end) => break end,
        }
    };
    fanout.finish(&mut recorder, end).await;
}

/// Pipe-mode stderr reader: telemetry only. Diagnostics are recorded (redacted) as `stderr`
/// `IoChunk`s so the record keeps them, but they never enter the journal or the attach channel —
/// those carry the protocol stream alone.
async fn capture_stderr(stderr: ChildStderr, chunk_size: usize, fanout: Fanout) {
    let mut recorder = fanout.recorder(CaptureMethod::Pipe, StreamKind::Stderr);
    let mut drain = PipeDrain::new(stderr, &fanout.entry);
    let mut buf = vec![0u8; chunk_size.max(1)];
    let end = loop {
        match drain.read(&mut buf).await {
            Ok(n) => recorder.read(&buf[..n]),
            Err(end) => break end,
        }
    };
    recorder.end(end);
}

/// Replay and tail from one cursor. Only this task waits for its connection's outbound queue;
/// the capture reader merely appends and wakes it. Batches keep per-subscriber memory bounded.
/// Where an output subscription starts in a session's journal ([`SessionRuntime::attach`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AttachCursor {
    /// The sequence of the first data frame the subscription sends.
    pub start: u64,
    /// The oldest sequence the journal held at attach.
    pub first: u64,
    /// The sequence the journal's next record takes, as of attach.
    pub next: u64,
}

/// Where one output subscription sends, and what paces it.
struct Subscription<'a> {
    channel_id: &'a ChannelId,
    out_tx: &'a mpsc::Sender<ServerMessage>,
    /// The client's credits, when it asked for them.
    window: Option<&'a OutputWindow>,
    /// Its number among a paced session's attachments, which hold capture to it.
    reader: Option<u64>,
}

async fn follow_journal(
    entry: &SessionEntry,
    subscription: Subscription<'_>,
    mut cursor: u64,
    mut changed: watch::Receiver<Option<String>>,
) {
    const REPLAY_BATCH_BYTES: u64 = 256 * 1024;
    let Subscription {
        channel_id,
        out_tx,
        window,
        reader,
    } = subscription;
    let error = loop {
        let failure = changed.borrow_and_update().clone();
        if failure.is_some() {
            break failure;
        }
        // Observe exit before the journal snapshot: an exit observed afterwards could overtake
        // the final append and make us send End before those bytes.
        let exited = entry.exit_status();
        let (first, next, chunks) = {
            let journal = entry.journal.lock().unwrap_or_else(|e| e.into_inner());
            (
                journal.first_seq(),
                journal.next_seq(),
                journal.read_from(cursor, REPLAY_BATCH_BYTES),
            )
        };
        if cursor < first {
            break Some(
                "output attachment fell behind the retained journal; attach again".to_owned(),
            );
        }
        if chunks.is_empty() {
            if cursor < next {
                break Some("session output journal could not be read".to_owned());
            }
            if exited.is_some() {
                break None;
            }
            if changed.changed().await.is_err() {
                return;
            }
            continue;
        }
        for chunk in chunks {
            // Only this subscription waits for its client's credits. A wait long enough for the
            // journal to rotate past `cursor` ends it with the error above on its next read; in
            // a paced session, capture waits with it instead.
            if let Some(window) = window
                && window.spend(chunk.data.as_slice().len()).await.is_err()
            {
                return;
            }
            let frame =
                StreamFrame::data(channel_id.clone(), chunk.sequence, chunk.data.as_slice());
            if out_tx.send(ServerMessage::Stream(frame)).await.is_err() {
                return;
            }
            cursor = chunk.sequence + 1;
            entry.advance_pace(reader, cursor);
        }
    };
    let exit = entry.exit_status().unwrap_or((None, None));
    let frame = StreamFrame::end(
        channel_id.clone(),
        u64::MAX,
        StreamEnd {
            exit_code: exit.0,
            signal: exit.1,
            error,
        },
    );
    let _ = out_tx.send(ServerMessage::Stream(frame)).await;
}

#[cfg(test)]
mod tests {
    #![expect(clippy::disallowed_types, reason = "the tests read io.chunk events")]
    use super::*;
    use sealant_protocol::{EventEnvelope, EventPayload, IoChunk};
    use sealant_runtime_core::new_runtime_id;
    use tokio::sync::broadcast::Receiver;

    fn runtime() -> SessionRuntime {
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
        config.default_shell = "/bin/sh".to_owned();
        config.shutdown_grace_ms = 500;
        SessionRuntime {
            registry: Arc::new(SessionRegistry::new()),
            bus,
            idgen,
            status: Arc::new(RuntimeStatus::new()),
            clock,
            config: Arc::new(config),
            extra_env: Arc::new(std::sync::Mutex::new(Vec::new())),
            redactor: Arc::new(Redactor::default()),
        }
    }

    fn session_args(args: &[&str], cols: u16, rows: u16) -> OpenSessionArgs {
        OpenSessionArgs {
            pace_output: false,
            user: None,
            execution_id: None,
            shell: Some("/bin/sh".to_owned()),
            args: args.iter().map(|s| (*s).to_owned()).collect(),
            cwd: None,
            env: vec![],
            secret_env: vec![],
            cols,
            rows,
            term: None,
            mode: SessionMode::Pty,
        }
    }

    /// A session's process group, owned by the test (sealantd#183): a helper its leader started
    /// outlives the leader, and nothing else ends it. [`Self::end`] kills what is left and waits
    /// until the group is empty; dropping the guard does the same when the test fails first.
    struct GroupGuard {
        pgid: i32,
    }

    impl GroupGuard {
        /// Whether any process is left in the group (a zombie not yet reaped counts).
        fn alive(&self) -> bool {
            nix::sys::signal::killpg(Pid::from_raw(self.pgid), None).is_ok()
        }

        /// Kill every process left in the group and wait until none is; `false` when one is
        /// still there after ten seconds. A process the group's leader started is not this
        /// test's child: once killed, init reaps it. A leader is, and the runtime reaps it: on a
        /// single-threaded runtime it cannot while this waits, so end a live leader's group on
        /// a multi-threaded one.
        fn end(&self) -> bool {
            if self.alive() {
                let _ = nix::sys::signal::killpg(Pid::from_raw(self.pgid), NixSignal::SIGKILL);
            }
            let until = Instant::now() + Duration::from_secs(10);
            while self.alive() {
                if Instant::now() >= until {
                    return false;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            true
        }
    }

    impl Drop for GroupGuard {
        fn drop(&mut self) {
            let _ = self.end();
        }
    }

    /// One open descriptor of a process, as `/proc` names it: what it points at and the identity
    /// of its open file (mount, inode, `tty-index` of a PTY master).
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct OpenFd {
        fd: u32,
        target: String,
        mnt_id: u64,
        ino: u64,
        tty_index: Option<u32>,
        /// The descriptor's `flags` (octal in fdinfo), `O_CLOEXEC` included.
        flags: u32,
    }

    impl OpenFd {
        /// A PTY master: `/dev/ptmx`, or its devpts alias `/dev/pts/ptmx`.
        fn is_master(&self) -> bool {
            self.target == "/dev/ptmx" || self.target.ends_with("/pts/ptmx")
        }

        /// Marked close-on-exec.
        fn close_on_exec(&self) -> bool {
            self.flags & 0o2_000_000 != 0
        }

        /// A PTY master or a PTY slave.
        fn is_terminal(&self) -> bool {
            self.is_master() || self.target.starts_with("/dev/pts/")
        }

        /// The same open file as `other`: the same target on the same mount and inode, and for a
        /// master the same PTY. The descriptor number may differ.
        fn same_file(&self, other: &Self) -> bool {
            self.target == other.target
                && self.mnt_id == other.mnt_id
                && self.ino == other.ino
                && self.tty_index == other.tty_index
        }
    }

    /// Every open descriptor of `pid`. A descriptor that cannot be read fails the test: it never
    /// reads as absent. One that is gone between the listing and its read (the process closed
    /// it meanwhile: the test process's other threads, a program starting up) makes the whole
    /// set be read again, up to a hundred times.
    fn open_fds(pid: i32) -> Vec<OpenFd> {
        for _ in 0..100 {
            if let Some(fds) = read_fds(pid) {
                return fds;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!("the descriptors of {pid} kept changing while they were read");
    }

    /// One read of `pid`'s descriptors; `None` when one was gone before it could be read.
    fn read_fds(pid: i32) -> Option<Vec<OpenFd>> {
        let dir = format!("/proc/{pid}/fd");
        let mut fds = Vec::new();
        for entry in std::fs::read_dir(&dir).unwrap_or_else(|e| panic!("list {dir}: {e}")) {
            let entry = entry.unwrap_or_else(|e| panic!("list {dir}: {e}"));
            let name = entry.file_name();
            let fd: u32 = name
                .to_str()
                .and_then(|n| n.parse().ok())
                .unwrap_or_else(|| panic!("{dir}: {name:?} is not a descriptor"));
            let target = match std::fs::read_link(entry.path()) {
                Ok(target) => target.to_string_lossy().into_owned(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
                Err(e) => panic!("read {dir}/{fd}: {e}"),
            };
            let info = match std::fs::read_to_string(format!("/proc/{pid}/fdinfo/{fd}")) {
                Ok(info) => info,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
                Err(e) => panic!("read /proc/{pid}/fdinfo/{fd}: {e}"),
            };
            let field = |key: &str| {
                info.lines()
                    .find_map(|line| line.strip_prefix(key))
                    .map(str::trim)
            };
            let number = |key: &str| -> u64 {
                field(key)
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_else(|| panic!("/proc/{pid}/fdinfo/{fd} has no {key}: {info}"))
            };
            let flags = field("flags:")
                .and_then(|v| u32::from_str_radix(v, 8).ok())
                .unwrap_or_else(|| panic!("/proc/{pid}/fdinfo/{fd} has no flags: {info}"));
            let mut open = OpenFd {
                fd,
                mnt_id: number("mnt_id:"),
                ino: number("ino:"),
                tty_index: None,
                flags,
                target,
            };
            if open.is_master() {
                open.tty_index = Some(
                    field("tty-index:")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or_else(|| panic!("master {dir}/{fd} has no tty-index: {info}")),
                );
            }
            fds.push(open);
        }
        Some(fds)
    }

    /// The terminal descriptors (PTY masters and slaves) `pid` holds.
    fn terminal_fds(pid: i32) -> Vec<OpenFd> {
        open_fds(pid)
            .into_iter()
            .filter(OpenFd::is_terminal)
            .collect()
    }

    async fn output_until_exit(rx: &mut Receiver<EventEnvelope>) -> Vec<u8> {
        let mut out = Vec::new();
        loop {
            let env = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("no timeout")
                .expect("event");
            match env.payload {
                EventPayload::IoChunk(c) if c.stream == StreamKind::PtyOutput => {
                    if let Some(content) = c.content {
                        out.extend_from_slice(content.as_slice());
                    }
                }
                EventPayload::ProcessExited(_) => break,
                _ => {}
            }
        }
        out
    }

    async fn wait_for_output(
        rx: &mut Receiver<EventEnvelope>,
        needle: &str,
        within: Duration,
    ) -> bool {
        let mut acc = String::new();
        let deadline = Instant::now() + within;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            match tokio::time::timeout(remaining, rx.recv()).await {
                Ok(Ok(env)) => {
                    if let EventPayload::IoChunk(c) = &env.payload
                        && c.stream == StreamKind::PtyOutput
                        && let Some(content) = &c.content
                    {
                        acc.push_str(&String::from_utf8_lossy(content.as_slice()));
                    }
                    if acc.contains(needle) {
                        return true;
                    }
                }
                _ => return false,
            }
        }
    }

    #[tokio::test]
    async fn session_runs_under_a_controlling_tty() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        let opened = rt
            .open(session_args(&["-c", "test -t 0 && echo ISTTY"], 80, 24))
            .expect("open");
        assert!(opened.session_id.as_str().starts_with("ses_"));
        let out = output_until_exit(&mut rx).await;
        assert!(
            String::from_utf8_lossy(&out).contains("ISTTY"),
            "stdin should be a tty; got {:?}",
            String::from_utf8_lossy(&out)
        );
        assert_eq!(rt.registry.len(), 0);
        assert_eq!(rt.status.counts().1, 0);
    }

    #[tokio::test]
    async fn initial_window_size_is_applied() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        rt.open(session_args(&["-c", "stty size"], 120, 40))
            .expect("open");
        let out = output_until_exit(&mut rx).await;
        assert!(
            String::from_utf8_lossy(&out).contains("40 120"),
            "stty size should report rows cols; got {:?}",
            String::from_utf8_lossy(&out)
        );
    }

    #[tokio::test]
    async fn pty_output_is_binary_safe() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        rt.open(session_args(&["-c", r"printf '\000\377AB'"], 80, 24))
            .expect("open");
        let out = output_until_exit(&mut rx).await;
        assert!(
            out.windows(4).any(|w| w == [0x00, 0xff, b'A', b'B']),
            "raw bytes should round-trip; got {out:?}"
        );
    }

    /// Collect attach-stream bytes from an `out_tx` receiver until the End frame, returning the
    /// reassembled output and the End's exit code. Asserts per-channel seq monotonicity.
    async fn attach_output_until_end(
        rx: &mut mpsc::Receiver<ServerMessage>,
        channel: &ChannelId,
    ) -> (Vec<u8>, Option<i32>) {
        let mut out = Vec::new();
        let mut last_seq: Option<u64> = None;
        loop {
            let msg = tokio::time::timeout(Duration::from_secs(10), rx.recv())
                .await
                .expect("no timeout")
                .expect("frame");
            if let ServerMessage::Stream(frame) = msg {
                assert_eq!(&frame.channel_id, channel);
                match frame.payload {
                    sealant_protocol::StreamPayload::Data { data } => {
                        // seq is per-channel monotonic for data frames.
                        if let Some(prev) = last_seq {
                            assert_eq!(frame.seq, prev + 1, "seq gap in attach stream");
                        }
                        last_seq = Some(frame.seq);
                        out.extend_from_slice(data.as_slice());
                    }
                    sealant_protocol::StreamPayload::End(end) => {
                        return (out, end.exit_code);
                    }
                    sealant_protocol::StreamPayload::WindowUpdate { .. } => {}
                }
            }
        }
    }

    #[tokio::test]
    async fn attach_streams_pty_output_losslessly_to_channel() {
        let rt = runtime();
        let channel = ChannelId::new("chan_attach_1");
        // Small queue + a deliberately slow consumer: the backpressured send must NOT drop bytes
        // (the entire point vs the lossy IoChunk broadcast). The shell prints a known marker.
        let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(2);

        let opened = rt
            .open(session_args(
                &["-c", "printf 'LINE1\\nLINE2\\nDONE\\n'"],
                80,
                24,
            ))
            .expect("open");
        rt.attach(&opened.session_id, channel.clone(), out_tx, None, None)
            .await
            .expect("attach");

        let (bytes, _exit) = attach_output_until_end(&mut out_rx, &channel).await;
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.contains("LINE1"), "got: {text:?}");
        assert!(text.contains("LINE2"), "got: {text:?}");
        assert!(text.contains("DONE"), "got: {text:?}");
    }

    #[tokio::test]
    async fn attach_ends_when_leader_exits_with_inherited_slave_open() {
        let rt = runtime();
        let channel = ChannelId::new("chan_inherited_slave");
        let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(8);

        // The background process ignores the controlling-terminal hangup and keeps its inherited
        // stdout open after the shell (the session leader) exits. The attachment still belongs to
        // the leader and must not wait for that helper process to finish.
        let opened = rt
            .open(session_args(
                &[
                    "-c",
                    "trap '' HUP; sleep 5 & printf 'LEADER_DONE\\n'; exit 0",
                ],
                80,
                24,
            ))
            .expect("open");
        rt.attach(&opened.session_id, channel.clone(), out_tx, None, None)
            .await
            .expect("attach");

        let (bytes, exit_code) = tokio::time::timeout(
            Duration::from_secs(1),
            attach_output_until_end(&mut out_rx, &channel),
        )
        .await
        .expect("attach should end promptly when the session leader exits");

        assert!(
            String::from_utf8_lossy(&bytes).contains("LEADER_DONE"),
            "leader output should be drained before the attachment ends"
        );
        assert_eq!(exit_code, Some(0));
    }

    /// A helper that ignores the hangup and keeps writing after the leader exits does not hold
    /// the attachment open: the drain after the exit stops at its byte budget, and the
    /// attachment ends though the helper never stops writing. Held in bytes, as the drain is,
    /// not in time: a starved runner delivers the budget slowly, but a helper that holds the
    /// attachment open never stops writing into it (SLNT-979).
    #[tokio::test]
    async fn attach_end_is_not_extended_by_a_writing_helper() {
        let rt = runtime();
        let channel = ChannelId::new("chan_writing_helper");
        let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(8);

        let opened = rt
            .open(session_args(
                &["-c", "trap '' HUP; yes HELPER & sleep 0.1; exit 0"],
                80,
                24,
            ))
            .expect("open");
        // The helper ignores the hangup and may outlive the leader: the test ends it
        // (sealantd#183).
        let group = GroupGuard { pgid: opened.pid };
        let entry = rt.registry.get(&opened.session_id).expect("the session");
        rt.attach(&opened.session_id, channel.clone(), out_tx, None, None)
            .await
            .expect("attach");
        let end = tokio::spawn(async move {
            loop {
                let message = out_rx.recv().await.expect("frames until the end");
                if let ServerMessage::Stream(frame) = message {
                    assert_eq!(frame.channel_id, channel);
                    if let sealant_protocol::StreamPayload::End(end) = frame.payload {
                        return end;
                    }
                }
            }
        });
        tokio::pin!(end);

        // From the leader's exit on, what the session records is the drain. Read just after the
        // exit, the journal's end can still lie before the drain begins (the capture learns of
        // the exit after the exit watch does): up to one more budget's worth.
        entry
            .exit_watch()
            .wait_for(|exited| *exited)
            .await
            .expect("the leader exits");
        let from = entry
            .journal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .next_seq();
        let bound = 2 * POST_EXIT_DRAIN_BUDGET;
        let mut changed = entry.output_changed.subscribe();
        let end = loop {
            let after: usize = entry
                .journal
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .read_from(from, bound as u64 + 1)
                .iter()
                .map(|chunk| chunk.data.len())
                .sum();
            assert!(
                after <= bound,
                "helper output extends the attachment after the leader exit: {after} bytes \
                 recorded since, and no end"
            );
            tokio::select! {
                end = &mut end => break end.expect("the attachment's reader"),
                _ = changed.changed() => {}
            }
        };

        // The session's own end, not a reader overtaken by retention.
        assert_eq!(end.error, None);
        assert_eq!(end.exit_code, Some(0));
        assert!(
            group.end(),
            "a process of the test's session is left over after it"
        );
    }

    /// The children of `pid`, from every process's parent in `/proc`.
    fn children(pid: i32) -> Vec<i32> {
        std::fs::read_dir("/proc")
            .expect("/proc")
            .filter_map(|entry| {
                let child: i32 = entry.ok()?.file_name().to_str()?.parse().ok()?;
                let stat = std::fs::read_to_string(format!("/proc/{child}/stat")).ok()?;
                // `pid (comm) state ppid …`: the comm may hold spaces, so read after its `)`.
                let ppid: i32 = stat
                    .rsplit_once(')')?
                    .1
                    .split_whitespace()
                    .nth(1)?
                    .parse()
                    .ok()?;
                (ppid == pid).then_some(child)
            })
            .collect()
    }

    /// Wait until `pid` runs `program` and sleeps in it: its exec has finished, and so has the
    /// program's start (which opens and closes files of its own). The kernel names the process
    /// (`comm`: the program, or the path it was run by) only after it has closed the descriptors
    /// marked close-on-exec, and a process read before that (a spawn can return as soon as the
    /// exec has replaced the child's memory) can still list a descriptor it is about to close.
    async fn exec_done(pid: i32, program: &str) {
        let until = Instant::now() + Duration::from_secs(10);
        loop {
            let comm = std::fs::read_to_string(format!("/proc/{pid}/comm"))
                .unwrap_or_else(|e| panic!("read /proc/{pid}/comm: {e}"));
            let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))
                .unwrap_or_else(|e| panic!("read /proc/{pid}/stat: {e}"));
            // `pid (comm) state …`: the state follows the comm's closing parenthesis.
            let sleeping = stat
                .rsplit_once(')')
                .and_then(|(_, rest)| rest.split_whitespace().next())
                == Some("S");
            if comm.trim_end().rsplit('/').next() == Some(program) && sleeping {
                return;
            }
            assert!(
                Instant::now() < until,
                "{pid} runs {program} and sleeps in it within ten seconds (comm {comm:?}, \
                 stat {stat:?})"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Where a terminal descriptor a process holds comes from: a session's master or slave, one
    /// the test process held before it opened any session, or neither.
    fn origin(fd: &OpenFd, sessions: &[(&str, &OpenFd, &OpenFd)], before: &[OpenFd]) -> String {
        for (name, master, slave) in sessions {
            if fd.same_file(master) {
                return format!("the {name} session's master");
            }
            if fd.same_file(slave) {
                return format!("the {name} session's slave");
            }
        }
        if before.iter().any(|b| fd.same_file(b)) {
            return "a descriptor the test process held before it opened a session".to_owned();
        }
        "a terminal descriptor of no session of this test".to_owned()
    }

    /// A PTY's descriptors stay with the session it belongs to (sealantd#183). While sessions
    /// are open, no process sealantd starts holds a terminal descriptor beyond its stdin, stdout
    /// and stderr: not a session's leader (its own master included), nor what a leader runs, nor
    /// a command run as `exec` runs it, nor a git run as the capture engine runs it. The check
    /// holds whatever the descriptor is; each one found is named by where it came from: a
    /// session's master or slave (matched by mount, inode and PTY, not by PTY number alone),
    /// one the test process held before it opened a session, or neither.
    ///
    /// The order follows sealantd's: the start marking first, then a master opened without
    /// close-on-exec. Sessions and the command spawn the default way, which keeps that master
    /// from every child; the git spawns as a helper, which needs it marked first. A spawn that
    /// runs as a person or what a request names, misfiled as a helper, meets the unmarked master
    /// and the sweep's check fails the test.
    // Two workers: the leaders and the command are this test's children, and the runtime reaps
    // them on one while the guards wait on the other.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_ptys_descriptors_stay_with_its_session() {
        use sealant_process::spawn::CommandGateExt;

        // What sealantd does first: whatever its launcher left open is marked close-on-exec.
        sealant_process::spawn::mark_at_start().expect("the start marking");
        // A master opened after that without close-on-exec, as sealantd would open one that
        // lacked the flag. No child spawned the default way gets it (sealant_process::spawn).
        let own: i32 = std::process::id().try_into().expect("a pid");
        let unflagged =
            nix::pty::posix_openpt(nix::fcntl::OFlag::O_RDWR | nix::fcntl::OFlag::O_NOCTTY)
                .expect("open a master without close-on-exec");
        // What the test process holds before any session: whatever its launcher passed it, and
        // the master above.
        let before = open_fds(own);
        assert!(
            before
                .iter()
                .any(|fd| fd.is_master() && !fd.close_on_exec()),
            "the test process holds a master without close-on-exec before any session: {before:?}"
        );

        let rt = runtime();
        let first = rt
            .open(session_args(&["-c", "exec sleep 30"], 80, 24))
            .expect("open the first session");
        let first_group = GroupGuard { pgid: first.pid };
        let second = rt
            .open(session_args(&["-c", "sleep 30 & wait"], 80, 24))
            .expect("open the second session");
        let second_group = GroupGuard { pgid: second.pid };

        exec_done(first.pid, "sleep").await;
        exec_done(second.pid, "sh").await;
        // Each session's slave is its leader's stdin; its master is the descriptor the runtime
        // holds for it. Not "a master the test process did not hold before": other tests in
        // this process open and close PTYs, and a PTY number one of them held when the test
        // looked can be the session's by now (sealantd#190).
        let master_fd = |opened: &SessionOpened| -> u32 {
            use std::os::fd::AsRawFd;
            let entry = rt.registry.get(&opened.session_id).expect("the session");
            let LeaderIo::Pty { master } = &entry.io else {
                panic!("a PTY session: {:?}", entry.io)
            };
            let master = master.upgrade().expect("the session's master is open");
            master.as_raw_fd().try_into().expect("a descriptor")
        };
        let masters = [master_fd(&first), master_fd(&second)];
        let now = open_fds(own);
        let session = |leader: i32, master: u32| {
            let slave = open_fds(leader)
                .into_iter()
                .find(|fd| fd.fd == 0)
                .expect("the leader's stdin");
            let index: u32 = slave
                .target
                .strip_prefix("/dev/pts/")
                .and_then(|n| n.parse().ok())
                .unwrap_or_else(|| panic!("the leader's stdin is a pty slave: {slave:?}"));
            // The positive control: the oracle reads the master sealantd holds for the session
            // as a master on the leader's PTY, and it is close-on-exec whatever a spawn does.
            let master = now
                .iter()
                .find(|fd| fd.fd == master)
                .unwrap_or_else(|| panic!("the test process holds descriptor {master}: {now:?}"));
            assert!(
                master.is_master() && master.tty_index == Some(index),
                "the session's master is a master on /dev/pts/{index}: {master:?}"
            );
            assert!(
                master.close_on_exec(),
                "the session's master is close-on-exec: {master:?}"
            );
            (master.clone(), slave)
        };
        let (first_master, first_slave) = session(first.pid, masters[0]);
        let (second_master, second_slave) = session(second.pid, masters[1]);
        let sessions = [
            ("first", &first_master, &first_slave),
            ("second", &second_master, &second_slave),
        ];

        let until = Instant::now() + Duration::from_secs(10);
        let second_child = loop {
            if let Some(child) = children(second.pid).first() {
                break *child;
            }
            assert!(
                Instant::now() < until,
                "the second session's leader started its child"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        };

        // A command, as `exec` runs one.
        let processes = sealant_process::ProcessRuntime {
            registry: Arc::new(sealant_process::ProcessRegistry::new()),
            bus: rt.bus.clone(),
            idgen: rt.idgen.clone(),
            status: rt.status.clone(),
            clock: rt.clock.clone(),
            config: rt.config.clone(),
            extra_env: Arc::new(std::sync::Mutex::new(Vec::new())),
            redactor: rt.redactor.clone(),
        };
        let command = processes
            .exec(
                sealant_protocol::ExecArgs {
                    execution_id: None,
                    session_id: None,
                    executable: "/bin/sleep".to_owned(),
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
                    user: None,
                    output_window_bytes: None,
                },
                None,
                None,
            )
            .expect("exec a command");
        let command_group = GroupGuard { pgid: command.pgid };

        for (pid, program) in [
            (first.pid, "sleep"),
            (second.pid, "sh"),
            (second_child, "sleep"),
            (command.pid, "sleep"),
        ] {
            exec_done(pid, program).await;
        }
        let held_by = |who: &str, pid: i32, slave: Option<&OpenFd>| -> Vec<String> {
            terminal_fds(pid)
                .into_iter()
                // A session's processes have its slave as stdin, stdout and stderr, nothing else.
                .filter(|fd| !(fd.fd <= 2 && slave.is_some_and(|s| fd.same_file(s))))
                .map(|fd| format!("{who} holds {}: {fd:?}", origin(&fd, &sessions, &before)))
                .collect()
        };
        let inherited: Vec<&OpenFd> = before.iter().filter(|fd| fd.is_terminal()).collect();
        let held: Vec<String> = [
            ("the first session's leader", first.pid, Some(&first_slave)),
            (
                "the second session's leader",
                second.pid,
                Some(&second_slave),
            ),
            (
                "the second session's leader's child",
                second_child,
                Some(&second_slave),
            ),
            ("a command run as exec runs it", command.pid, None),
        ]
        .into_iter()
        .flat_map(|(who, pid, slave)| held_by(who, pid, slave))
        .collect();
        assert!(
            held.is_empty(),
            "terminal descriptors where none belongs:\n{}\n(the test process held these \
             terminal descriptors before it opened a session: {inherited:?})",
            held.join("\n")
        );

        // A helper spawn needs every descriptor close-on-exec: in tests the sweep before it
        // panics on one without the flag. Marked now, the master stands for one sealantd opened
        // with it.
        nix::fcntl::fcntl(
            &unflagged,
            nix::fcntl::FcntlArg::F_SETFD(nix::fcntl::FdFlag::FD_CLOEXEC),
        )
        .expect("mark the master close-on-exec");
        // A git, as the capture engine runs one (a helper): blocked on its stdin until the test
        // closes it.
        let git = std::process::Command::new("git")
            .args(["hash-object", "--stdin"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn_helper()
            .expect("spawn git");
        exec_done(git.pid(), "git").await;
        let held = held_by("a git run as the capture engine runs it", git.pid(), None);
        assert!(
            held.is_empty(),
            "terminal descriptors where none belongs:\n{}",
            held.join("\n")
        );

        git.communicate(None)
            .expect("git ends once its stdin closes");
        processes
            .kill(&command.process_id)
            .expect("kill the command");
        rt.close(&first.session_id)
            .expect("close the first session");
        rt.close(&second.session_id)
            .expect("close the second session");
        drop(unflagged);
        assert!(command_group.end(), "the command is left over");
        assert!(first_group.end(), "the first session is left over");
        assert!(second_group.end(), "the second session is left over");
    }

    #[tokio::test]
    async fn attach_stream_is_lossless_under_load_with_slow_consumer() {
        let rt = runtime();
        let channel = ChannelId::new("chan_attach_load");
        // Tiny queue (1) forces the producer to await on nearly every chunk: this is the
        // backpressure path. A slow consumer (sleep between recvs) would drop frames on a broadcast;
        // here every byte must survive in order.
        let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(1);

        // Emit a large, verifiable stream: 20000 numbered lines.
        let script = "i=0; while [ $i -lt 20000 ]; do echo $i; i=$((i+1)); done";
        let opened = rt
            .open(session_args(&["-c", script], 80, 24))
            .expect("open");
        rt.attach(&opened.session_id, channel.clone(), out_tx, None, None)
            .await
            .expect("attach");

        // Drain slowly: yield (and occasionally sleep) to keep the queue saturated.
        let mut out = Vec::new();
        let mut last_seq: Option<u64> = None;
        let mut count = 0u64;
        loop {
            let msg = tokio::time::timeout(Duration::from_secs(30), out_rx.recv())
                .await
                .expect("no timeout")
                .expect("frame");
            if let ServerMessage::Stream(frame) = msg {
                match frame.payload {
                    sealant_protocol::StreamPayload::Data { data } => {
                        if let Some(prev) = last_seq {
                            assert_eq!(frame.seq, prev + 1, "seq gap: drop detected");
                        }
                        last_seq = Some(frame.seq);
                        out.extend_from_slice(data.as_slice());
                        count += 1;
                        if count.is_multiple_of(7) {
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                    }
                    sealant_protocol::StreamPayload::End(_) => break,
                    sealant_protocol::StreamPayload::WindowUpdate { .. } => {}
                }
            }
        }

        // Reassemble and verify EVERY line 0..20000 is present in order — proof of zero loss.
        let text = String::from_utf8_lossy(&out);
        let numbers: Vec<u64> = text
            .split_whitespace()
            .filter_map(|s| s.parse::<u64>().ok())
            .collect();
        assert_eq!(
            numbers.len(),
            20000,
            "expected 20000 lines, got {}",
            numbers.len()
        );
        for (idx, &n) in numbers.iter().enumerate() {
            assert_eq!(n, idx as u64, "out-of-order or missing line at {idx}");
        }
    }

    #[tokio::test]
    async fn attach_emits_end_with_exit_code_on_leader_exit() {
        let rt = runtime();
        let channel = ChannelId::new("chan_attach_exit");
        let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(8);
        let opened = rt
            .open(session_args(&["-c", "exit 7"], 80, 24))
            .expect("open");
        rt.attach(&opened.session_id, channel.clone(), out_tx, None, None)
            .await
            .expect("attach");
        let (_bytes, exit) = attach_output_until_end(&mut out_rx, &channel).await;
        assert_eq!(exit, Some(7), "End must carry the leader's exit code");
    }

    #[tokio::test]
    async fn attach_runs_in_parallel_with_iochunk_telemetry() {
        // The faithful attach stream and the lossy IoChunk telemetry tap must both see the output.
        let rt = runtime();
        let mut bus_rx = rt.bus.subscribe();
        let channel = ChannelId::new("chan_attach_parallel");
        let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(16);
        let opened = rt
            .open(session_args(&["-c", "printf 'PARALLEL\\n'"], 80, 24))
            .expect("open");
        rt.attach(&opened.session_id, channel.clone(), out_tx, None, None)
            .await
            .expect("attach");

        let (attach_bytes, _exit) = attach_output_until_end(&mut out_rx, &channel).await;
        assert!(String::from_utf8_lossy(&attach_bytes).contains("PARALLEL"));

        // IoChunk telemetry should also have carried the same output in parallel.
        assert!(
            wait_for_output(&mut bus_rx, "PARALLEL", Duration::from_secs(4)).await,
            "IoChunk telemetry should still publish the same output"
        );
    }

    async fn attachment_contains(rx: &mut mpsc::Receiver<ServerMessage>, needle: &str) -> bool {
        tokio::time::timeout(Duration::from_secs(2), async {
            let mut output = Vec::new();
            while let Some(message) = rx.recv().await {
                if let ServerMessage::Stream(frame) = message
                    && let sealant_protocol::StreamPayload::Data { data } = frame.payload
                {
                    output.extend_from_slice(data.as_slice());
                    if String::from_utf8_lossy(&output).contains(needle) {
                        return true;
                    }
                }
            }
            false
        })
        .await
        .unwrap_or(false)
    }

    fn echo_session(rt: &SessionRuntime) -> SessionOpened {
        rt.open(session_args(
            &[
                "-c",
                "stty -echo; while IFS= read -r line; do printf '%s\\n' \"$line\"; done",
            ],
            80,
            24,
        ))
        .expect("open echo session")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multi_attach_both_receive_live_output() {
        let rt = runtime();
        let opened = echo_session(&rt);
        let _group = GroupGuard { pgid: opened.pid };
        let (a_tx, mut a_rx) = mpsc::channel(16);
        let (b_tx, mut b_rx) = mpsc::channel(16);
        rt.attach(&opened.session_id, ChannelId::new("a"), a_tx, Some(0), None)
            .await
            .expect("attach A");
        rt.attach(&opened.session_id, ChannelId::new("b"), b_tx, Some(0), None)
            .await
            .expect("attach B");
        rt.write_input(&opened.session_id, b"BOTH_LIVE\n")
            .await
            .expect("input");
        let (a, b) = tokio::join!(
            attachment_contains(&mut a_rx, "BOTH_LIVE"),
            attachment_contains(&mut b_rx, "BOTH_LIVE"),
        );
        assert!(a && b, "both attachments receive live output: A={a}, B={b}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multi_attach_detach_only_removes_its_own_subscription() {
        for detach_latest in [false, true] {
            let rt = runtime();
            let opened = echo_session(&rt);
            let _group = GroupGuard { pgid: opened.pid };
            let (a_tx, mut a_rx) = mpsc::channel(16);
            let (b_tx, mut b_rx) = mpsc::channel(16);
            let a = ChannelId::new("a");
            let b = ChannelId::new("b");
            rt.attach(&opened.session_id, a.clone(), a_tx, Some(0), None)
                .await
                .expect("attach A");
            rt.attach(&opened.session_id, b.clone(), b_tx, Some(0), None)
                .await
                .expect("attach B");
            rt.detach(if detach_latest { &b } else { &a });
            rt.write_input(&opened.session_id, b"STILL_LIVE\n")
                .await
                .expect("input");
            let remaining = if detach_latest { &mut a_rx } else { &mut b_rx };
            assert!(
                attachment_contains(remaining, "STILL_LIVE").await,
                "remaining attachment stays live after detaching latest={detach_latest}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multi_attach_original_terminal_survives_web_join_and_leave() {
        let rt = runtime();
        let opened = echo_session(&rt);
        let _group = GroupGuard { pgid: opened.pid };
        let (a_tx, mut a_rx) = mpsc::channel(16);
        rt.attach(
            &opened.session_id,
            ChannelId::new("laptop"),
            a_tx,
            Some(0),
            None,
        )
        .await
        .expect("attach laptop");
        rt.write_input(&opened.session_id, b"BEFORE_WEB\n")
            .await
            .expect("input");
        assert!(attachment_contains(&mut a_rx, "BEFORE_WEB").await);
        let (b_tx, mut b_rx) = mpsc::channel(16);
        let web = ChannelId::new("web");
        rt.attach(&opened.session_id, web.clone(), b_tx, Some(0), None)
            .await
            .expect("attach web");
        assert!(
            attachment_contains(&mut b_rx, "BEFORE_WEB").await,
            "web replays history"
        );
        rt.detach(&web);
        rt.write_input(&opened.session_id, b"AFTER_WEB\n")
            .await
            .expect("input");
        assert!(
            attachment_contains(&mut a_rx, "AFTER_WEB").await,
            "laptop still receives output after the web joins and leaves"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multi_attach_slow_subscriber_backpressures_only_itself() {
        let rt = runtime();
        let opened = rt
            .open(session_args(
                &[
                    "-c",
                    "stty -echo; read start; i=0; while [ $i -lt 20000 ]; do echo $i; i=$((i+1)); done; exit 7",
                ],
                80,
                24,
            ))
            .expect("open");
        let _group = GroupGuard { pgid: opened.pid };
        let a = ChannelId::new("fast");
        let b = ChannelId::new("slow");
        let (a_tx, mut a_rx) = mpsc::channel(8);
        let (b_tx, mut b_rx) = mpsc::channel(1);
        rt.attach(&opened.session_id, a.clone(), a_tx, Some(0), None)
            .await
            .expect("attach fast terminal");
        rt.attach(&opened.session_id, b.clone(), b_tx, Some(0), None)
            .await
            .expect("attach blocked terminal");
        rt.write_input(&opened.session_id, b"start\n")
            .await
            .expect("start output");
        // B's queue stays full until A has received every final byte and the exit.
        let (fast, fast_exit) = tokio::time::timeout(
            Duration::from_secs(5),
            attach_output_until_end(&mut a_rx, &a),
        )
        .await
        .expect("blocked B must not stall A or the PTY");
        assert_eq!(fast_exit, Some(7));
        assert!(String::from_utf8_lossy(&fast).contains("19999"));
        let (slow, slow_exit) = tokio::time::timeout(
            Duration::from_secs(5),
            attach_output_until_end(&mut b_rx, &b),
        )
        .await
        .expect("B resumes from its own journal cursor");
        assert_eq!(slow, fast, "both receive the same ordered, lossless stream");
        assert_eq!(slow_exit, fast_exit);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_subscriber_overtaken_by_retention_ends_instead_of_skipping_output() {
        let mut rt = runtime();
        let config = Arc::make_mut(&mut rt.config);
        config.session_journal_segment_bytes = 64 * 1024;
        config.io_chunk_bytes = 128;
        let opened = rt
            .open(session_args(
                &[
                    "-c",
                    "stty -echo; read start; echo READY; read more; i=0; while [ $i -lt 100000 ]; do echo $i; i=$((i+1)); done; echo DONE; read end",
                ],
                80,
                24,
            ))
            .expect("open");
        let _group = GroupGuard { pgid: opened.pid };
        let (tx, mut rx) = mpsc::channel(1);
        rt.attach(
            &opened.session_id,
            ChannelId::new("slow"),
            tx,
            Some(0),
            None,
        )
        .await
        .expect("attach");
        rt.write_input(&opened.session_id, b"start\n")
            .await
            .expect("start");
        assert!(attachment_contains(&mut rx, "READY").await);
        rt.write_input(&opened.session_id, b"more\n")
            .await
            .expect("produce output while the subscriber stops reading");
        let entry = rt.registry.get(&opened.session_id).expect("entry");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let output = rt
                    .read_output(&opened.session_id, 0, None)
                    .expect("journal");
                let bytes: Vec<u8> = output
                    .chunks
                    .iter()
                    .flat_map(|chunk| chunk.data.as_slice().iter().copied())
                    .collect();
                if String::from_utf8_lossy(&bytes).contains("DONE") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("PTY capture continues past retention while the subscriber is blocked");
        assert!(entry.journal.lock().expect("journal").first_seq() > 0);
        let end = tokio::time::timeout(Duration::from_secs(2), async {
            while let Some(message) = rx.recv().await {
                if let ServerMessage::Stream(frame) = message
                    && let sealant_protocol::StreamPayload::End(end) = frame.payload
                {
                    return end;
                }
            }
            panic!("attachment must end explicitly");
        })
        .await
        .expect("lagging subscription ends");
        assert!(end.error.expect("lag error").contains("fell behind"));
    }

    /// What the paced tests' leader writes: four times what their journal keeps.
    const PACED_TOTAL: usize = 512 * 1024;
    /// The pattern it repeats from its first byte.
    const PACED_PATTERN: &[u8] = b"0123456789abcdef";

    /// A runtime whose journals keep two 64 KiB segments, so a paced session's headroom is
    /// 16 KiB.
    fn small_journal_runtime() -> SessionRuntime {
        let mut rt = runtime();
        Arc::make_mut(&mut rt.config).session_journal_segment_bytes = 64 * 1024;
        rt
    }

    /// A leader that, once `before` has run, writes [`PACED_TOTAL`] bytes of the pattern through a
    /// raw terminal, so they arrive as written, and exits 0.
    fn pattern_writer(before: &str, pace_output: bool) -> OpenSessionArgs {
        let script = format!(
            "stty raw -echo; {before} yes 0123456789abcdef | tr -d '\\n' | head -c {PACED_TOTAL}"
        );
        OpenSessionArgs {
            pace_output,
            ..session_args(&["-c", &script], 80, 24)
        }
    }

    fn expected_pattern() -> Vec<u8> {
        PACED_PATTERN
            .iter()
            .copied()
            .cycle()
            .take(PACED_TOTAL)
            .collect()
    }

    /// Read an attachment to its end as a slow SSH client does: grant each frame's credits back
    /// once read, resting 5 ms after every 32 KiB.
    async fn read_slowly(
        rx: &mut mpsc::Receiver<ServerMessage>,
        window: &OutputWindow,
    ) -> (Vec<u8>, StreamEnd) {
        let mut out = Vec::new();
        let mut since_rest = 0;
        loop {
            let message = tokio::time::timeout(Duration::from_secs(30), rx.recv())
                .await
                .expect("a frame within 30 s")
                .expect("the attachment ends with End");
            let ServerMessage::Stream(frame) = message else {
                continue;
            };
            match frame.payload {
                sealant_protocol::StreamPayload::Data { data } => {
                    out.extend_from_slice(data.as_slice());
                    since_rest += data.as_slice().len();
                    if since_rest >= 32 * 1024 {
                        since_rest = 0;
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    window.grant(data.as_slice().len() as u64);
                }
                sealant_protocol::StreamPayload::End(end) => return (out, end),
                sealant_protocol::StreamPayload::WindowUpdate { .. } => {}
            }
        }
    }

    /// Attach from the journal's start with a 32 KiB window before the writer starts, read nothing
    /// until it has run 300 ms, then read slowly to the end.
    async fn slow_reader_of_pattern(pace_output: bool) -> (Vec<u8>, StreamEnd) {
        let rt = small_journal_runtime();
        let opened = rt
            .open(pattern_writer("sleep 0.2;", pace_output))
            .expect("open");
        let _group = GroupGuard { pgid: opened.pid };
        let window = Arc::new(OutputWindow::new(32 * 1024));
        let (tx, mut rx) = mpsc::channel(4);
        rt.attach(
            &opened.session_id,
            ChannelId::new("ssh"),
            tx,
            Some(0),
            Some(window.clone()),
        )
        .await
        .expect("attach");
        tokio::time::sleep(Duration::from_millis(500)).await;
        read_slowly(&mut rx, &window).await
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_paced_session_delivers_everything_to_a_slow_reader_past_the_journal() {
        let (out, end) = slow_reader_of_pattern(true).await;
        assert_eq!(end.error, None);
        assert_eq!(end.exit_code, Some(0));
        assert_eq!(out.len(), PACED_TOTAL);
        assert!(out == expected_pattern(), "the bytes arrive as written");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unpaced_session_passes_a_slow_reader_by() {
        let (out, end) = slow_reader_of_pattern(false).await;
        assert!(
            end.error
                .as_deref()
                .is_some_and(|error| error.contains("fell behind")),
            "{end:?}"
        );
        assert!(out.len() < PACED_TOTAL);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_paced_session_holds_its_output_for_its_first_attach() {
        let rt = small_journal_runtime();
        let opened = rt.open(pattern_writer("", true)).expect("open");
        let _group = GroupGuard { pgid: opened.pid };
        tokio::time::sleep(Duration::from_millis(300)).await;
        let entry = rt.registry.get(&opened.session_id).expect("entry");
        {
            let journal = entry.journal.lock().expect("journal");
            assert_eq!(
                journal.first_seq(),
                0,
                "nothing was dropped before the attach"
            );
            let held = journal.bytes_since(0).expect("retained");
            assert!(held > 0 && held < 32 * 1024, "held {held} bytes");
        }
        assert_eq!(entry.exit_status(), None, "the writer waits for its reader");
        let window = Arc::new(OutputWindow::new(32 * 1024));
        let (tx, mut rx) = mpsc::channel(4);
        rt.attach(
            &opened.session_id,
            ChannelId::new("ssh"),
            tx,
            Some(0),
            Some(window.clone()),
        )
        .await
        .expect("attach");
        let (out, end) = read_slowly(&mut rx, &window).await;
        assert_eq!((end.error, end.exit_code), (None, Some(0)));
        assert!(out == expected_pattern(), "the bytes arrive as written");
    }

    /// Wait up to five seconds for a session's exit to be published.
    async fn exited_within_5s(rt: &SessionRuntime, session_id: &SessionId) -> bool {
        tokio::time::timeout(Duration::from_secs(5), async {
            while rt
                .registry
                .get(session_id)
                .is_some_and(|entry| entry.exit_status().is_none())
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn closing_a_paced_session_ends_it_before_anything_attached() {
        let rt = small_journal_runtime();
        let opened = rt
            .open(OpenSessionArgs {
                pace_output: true,
                ..session_args(&["-c", "yes"], 80, 24)
            })
            .expect("open");
        let _group = GroupGuard { pgid: opened.pid };
        tokio::time::sleep(Duration::from_millis(200)).await;
        rt.close(&opened.session_id).expect("close");
        assert!(exited_within_5s(&rt, &opened.session_id).await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn closing_a_paced_session_ends_it_and_its_stalled_attachment() {
        let rt = small_journal_runtime();
        let opened = rt
            .open(OpenSessionArgs {
                pace_output: true,
                ..session_args(&["-c", "yes"], 80, 24)
            })
            .expect("open");
        let _group = GroupGuard { pgid: opened.pid };
        // A client that never grants credits back.
        let (tx, mut rx) = mpsc::channel(64);
        rt.attach(
            &opened.session_id,
            ChannelId::new("ssh"),
            tx,
            Some(0),
            Some(Arc::new(OutputWindow::new(4 * 1024))),
        )
        .await
        .expect("attach");
        tokio::time::sleep(Duration::from_millis(200)).await;
        rt.close(&opened.session_id).expect("close");
        assert!(exited_within_5s(&rt, &opened.session_id).await);
        rt.detach(&ChannelId::new("ssh"));
        let ended = tokio::time::timeout(Duration::from_secs(5), async {
            while rx.recv().await.is_some() {}
        })
        .await;
        assert!(ended.is_ok(), "the attachment ends");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_paced_session_runs_free_once_its_last_attachment_detaches() {
        let rt = small_journal_runtime();
        let opened = rt.open(pattern_writer("", true)).expect("open");
        let _group = GroupGuard { pgid: opened.pid };
        let (tx, _rx) = mpsc::channel(64);
        rt.attach(
            &opened.session_id,
            ChannelId::new("ssh"),
            tx,
            Some(0),
            Some(Arc::new(OutputWindow::new(4 * 1024))),
        )
        .await
        .expect("attach");
        tokio::time::sleep(Duration::from_millis(200)).await;
        let entry = rt.registry.get(&opened.session_id).expect("entry");
        assert_eq!(entry.exit_status(), None, "the writer waits for its reader");
        rt.detach(&ChannelId::new("ssh"));
        assert!(exited_within_5s(&rt, &opened.session_id).await);
        assert_eq!(entry.exit_status(), Some((Some(0), None)));
    }

    #[test]
    fn a_pipe_session_cannot_be_paced() {
        let rt = runtime();
        let error = rt
            .open(OpenSessionArgs {
                pace_output: true,
                mode: SessionMode::Pipe,
                ..session_args(&["-c", "true"], 0, 0)
            })
            .expect_err("refused");
        assert!(error.message.contains("PTY"), "{error:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn detach_cancels_backpressured_replay_of_an_exited_session() {
        let rt = runtime();
        let opened = rt
            .open(session_args(
                &[
                    "-c",
                    "i=0; while [ $i -lt 10000 ]; do echo $i; i=$((i+1)); done",
                ],
                80,
                24,
            ))
            .expect("open");
        let _group = GroupGuard { pgid: opened.pid };
        let entry = rt.registry.get(&opened.session_id).expect("entry");
        tokio::time::timeout(Duration::from_secs(5), async {
            while entry.exit_status().is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("session settles without any subscriber");
        let channel = ChannelId::new("blocked_replay");
        let (tx, mut rx) = mpsc::channel(1);
        tokio::time::timeout(
            Duration::from_secs(1),
            rt.attach(&opened.session_id, channel.clone(), tx, Some(0), None),
        )
        .await
        .expect("attach must not wait for a blocked replay")
        .expect("attach");
        tokio::time::timeout(Duration::from_secs(1), async {
            while rx.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("replay filled its queue");
        rt.detach(&channel);
        tokio::time::timeout(Duration::from_secs(1), async {
            while rx.recv().await.is_some() {}
        })
        .await
        .expect("detach cancels the blocked sender, including on a tombstone");
        assert!(rt.attachment_is_clear(&opened.session_id));
    }

    /// A session moving from running to its tombstone is never missing: a lookup made in the
    /// middle of the move either waits for it or finds the session. Attach, output reads, resize
    /// and close all look sessions up this way.
    #[tokio::test]
    async fn a_session_is_found_while_it_moves_to_its_tombstone() {
        let rt = runtime();
        let (seen_tx, seen_rx) = oneshot::channel();
        let seen_tx = Mutex::new(Some(seen_tx));
        let registry = Arc::downgrade(&rt.registry);
        let hook = MoveHook(Box::new(move |id: &SessionId| {
            let Some(seen_tx) = seen_tx.lock().expect("hook").take() else {
                return;
            };
            let (step_tx, step_rx) = std::sync::mpsc::channel();
            let registry = registry.upgrade().expect("registry");
            let id = id.clone();
            // Look the session up from another thread while the move is under way. When the move
            // holds the registry, the lookup waits for it, so let the move finish first; when it
            // does not, look up now, inside the move.
            std::thread::spawn(move || {
                let waits = matches!(
                    registry.sessions.try_lock(),
                    Err(std::sync::TryLockError::WouldBlock)
                );
                if waits {
                    step_tx.send(()).expect("step");
                }
                let found = registry.get(&id).is_some();
                let listed = registry.list().iter().any(|s| s.session_id == id);
                if !waits {
                    step_tx.send(()).expect("step");
                }
                let _ = seen_tx.send((found, listed));
            });
            step_rx.recv().expect("the lookup thread steps");
        }));
        rt.registry.on_move.set(hook).expect("one hook");
        let opened = rt
            .open(session_args(&["-c", "exit 0"], 80, 24))
            .expect("open");
        let _group = GroupGuard { pgid: opened.pid };
        let (found, listed) = tokio::time::timeout(Duration::from_secs(10), seen_rx)
            .await
            .expect("the session settles")
            .expect("the lookup ran");
        assert!(found, "a lookup during the move found no session");
        assert!(listed, "a list during the move left the session out");
    }

    #[tokio::test]
    async fn detach_clears_the_attachment() {
        let rt = runtime();
        let channel = ChannelId::new("chan_detach");
        let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(8);
        // A long-lived session so we can detach while it is still running.
        let opened = rt
            .open(session_args(&["-c", "sleep 30"], 80, 24))
            .expect("open");
        rt.attach(&opened.session_id, channel.clone(), out_tx, None, None)
            .await
            .expect("attach");
        rt.detach(&channel);
        // After detach, the session entry must have no attachment.
        let entry = rt.registry.get(&opened.session_id).expect("entry");
        assert!(
            entry
                .attached
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty(),
            "detach should clear the attachment"
        );
        // Clean up the session.
        rt.close(&opened.session_id).expect("close");
        // Drain any residual frames without asserting (reader is aborted).
        let _ = tokio::time::timeout(Duration::from_millis(200), out_rx.recv()).await;
    }

    #[tokio::test]
    async fn resize_propagates_and_close_releases() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        let opened = rt.open(session_args(&[], 80, 24)).expect("open");

        rt.write_input(&opened.session_id, b"stty size\n")
            .await
            .expect("write");
        assert!(
            wait_for_output(&mut rx, "24 80", Duration::from_secs(4)).await,
            "initial size 24 80 expected"
        );

        rt.resize(&opened.session_id, 132, 50).expect("resize");
        rt.write_input(&opened.session_id, b"stty size\n")
            .await
            .expect("write");
        assert!(
            wait_for_output(&mut rx, "50 132", Duration::from_secs(4)).await,
            "resized size 50 132 expected"
        );

        rt.close(&opened.session_id).expect("close");
        let mut released = false;
        // Budget covers the close() SIGKILL escalation (2s grace) plus loaded-machine margin —
        // an interactive shell at its prompt can absorb the HUP, so release may take the ladder.
        for _ in 0..500 {
            if rt.registry.is_empty() {
                released = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(released, "session resources should be released after close");
        assert_eq!(rt.status.counts().1, 0);
    }

    /// Poll `read_output` until its reassembled text contains `needle` (or time out).
    async fn journal_contains(rt: &SessionRuntime, id: &SessionId, needle: &str) -> bool {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            let out = rt.read_output(id, 0, None).expect("read_output");
            let text: String = out
                .chunks
                .iter()
                .map(|c| String::from_utf8_lossy(c.data.as_slice()).to_string())
                .collect();
            if text.contains(needle) {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        false
    }

    /// The product path: attach, disconnect, write more, reattach with `from_sequence: 0`, and
    /// receive the FULL scrollback (both markers) with contiguous journal sequences, then live
    /// output continues on the same channel.
    #[tokio::test]
    async fn reattach_replays_full_scrollback_from_sequence_zero() {
        let rt = runtime();
        let opened = rt.open(session_args(&[], 80, 24)).expect("open");

        // First client: live attach, produce a marker, then die (drop the receiver).
        let (tx1, rx1) = mpsc::channel::<ServerMessage>(64);
        rt.attach(&opened.session_id, ChannelId::new("c1"), tx1, None, None)
            .await
            .expect("attach 1");
        rt.write_input(&opened.session_id, b"echo FIRST_MARKER\n")
            .await
            .expect("write 1");
        assert!(
            journal_contains(&rt, &opened.session_id, "FIRST_MARKER").await,
            "first marker must reach the journal"
        );
        drop(rx1);

        // Output produced while nobody is attached must still land in the journal.
        rt.write_input(&opened.session_id, b"echo SECOND_MARKER\n")
            .await
            .expect("write 2");
        assert!(
            journal_contains(&rt, &opened.session_id, "SECOND_MARKER").await,
            "detached-window output must be journaled, not dropped"
        );

        // Reattach with full replay; then produce live output on the same channel.
        let (tx2, mut rx2) = mpsc::channel::<ServerMessage>(64);
        rt.attach(&opened.session_id, ChannelId::new("c2"), tx2, Some(0), None)
            .await
            .expect("reattach");
        rt.write_input(&opened.session_id, b"echo THIRD_MARKER\n")
            .await
            .expect("write 3");

        let mut text = String::new();
        let mut last_seq: Option<u64> = None;
        let deadline = Instant::now() + Duration::from_secs(10);
        while !text.contains("THIRD_MARKER") && Instant::now() < deadline {
            let Ok(Some(msg)) = tokio::time::timeout(Duration::from_secs(5), rx2.recv()).await
            else {
                break;
            };
            if let ServerMessage::Stream(frame) = msg
                && let sealant_protocol::StreamPayload::Data { data } = frame.payload
            {
                if let Some(prev) = last_seq {
                    assert_eq!(frame.seq, prev + 1, "replay+live must be contiguous");
                } else {
                    assert_eq!(frame.seq, 0, "replay must start at sequence 0");
                }
                last_seq = Some(frame.seq);
                text.push_str(&String::from_utf8_lossy(data.as_slice()));
            }
        }
        let first = text.find("FIRST_MARKER");
        let second = text.find("SECOND_MARKER");
        let third = text.find("THIRD_MARKER");
        assert!(
            first.is_some() && second.is_some() && third.is_some(),
            "all three markers must arrive on the reattached channel; got {text:?}"
        );
        assert!(first < second && second < third, "markers must be in order");

        rt.close(&opened.session_id).expect("close");
    }

    /// signalSession delivers to the group; the exited session stays observable as a tombstone
    /// (state, signal, scrollback) until an explicit close drops it.
    #[tokio::test]
    async fn signal_terminates_and_tombstone_reports_exit_and_scrollback() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        let opened = rt
            .open(session_args(&["-c", "echo READY; sleep 30"], 80, 24))
            .expect("open");
        assert!(
            wait_for_output(&mut rx, "READY", Duration::from_secs(4)).await,
            "session should print READY"
        );
        rt.signal(&opened.session_id, Signal::Term).expect("signal");

        // The waiter marks the exit; running set drains, tombstone appears.
        let deadline = Instant::now() + Duration::from_secs(5);
        while !rt.registry.is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            rt.registry.is_empty(),
            "running set should drain after SIGTERM"
        );

        let out = rt
            .read_output(&opened.session_id, 0, None)
            .expect("tombstone must be readable");
        assert_eq!(out.state, SessionState::Exited);
        assert_eq!(out.signal, Some(libc::SIGTERM), "signal 15 expected");
        let text: String = out
            .chunks
            .iter()
            .map(|c| String::from_utf8_lossy(c.data.as_slice()).to_string())
            .collect();
        assert!(
            text.contains("READY"),
            "scrollback must survive exit: {text:?}"
        );

        let summaries = rt.list().sessions;
        let summary = summaries
            .iter()
            .find(|s| s.session_id == opened.session_id)
            .expect("tombstone listed");
        assert_eq!(summary.state, SessionState::Exited);

        // Close drops the tombstone.
        rt.close(&opened.session_id).expect("close tombstone");
        assert!(rt.registry.get(&opened.session_id).is_none());
        assert!(rt.read_output(&opened.session_id, 0, None).is_err());
    }

    /// A secret env value of the parser's minimum length reaches the leader and is masked in
    /// the journal.
    #[tokio::test]
    async fn a_secret_env_value_of_the_minimum_length_is_masked_in_the_journal() {
        use sealant_process::secret_env::MIN_VALUE_BYTES;
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        let value = "fk-pw-0123456789"[..MIN_VALUE_BYTES].to_owned();
        let script = r#"printf 'len=%s pw=%s end' "${#PGPASSWORD}" "$PGPASSWORD""#;
        let opened = rt
            .open(OpenSessionArgs {
                pace_output: false,
                secret_env: vec![sealant_protocol::SecretEnvVar {
                    key: "PGPASSWORD".to_owned(),
                    value,
                }],
                ..session_args(&["-c", script], 80, 24)
            })
            .expect("open");
        output_until_exit(&mut rx).await;
        let journal: String = rt
            .read_output(&opened.session_id, 0, None)
            .expect("read journal")
            .chunks
            .iter()
            .map(|c| String::from_utf8_lossy(c.data.as_slice()).into_owned())
            .collect();
        assert_eq!(
            journal,
            format!("len={MIN_VALUE_BYTES} pw=***REDACTED*** end")
        );
    }

    /// Secrets are redacted before the journal (the readable surface), telemetry, and live sinks.
    #[tokio::test]
    async fn output_is_redacted_before_it_is_readable() {
        let mut rt = runtime();
        rt.redactor = Arc::new(Redactor::new(vec!["super-secret-value-123".to_owned()]));
        let mut rx = rt.bus.subscribe();
        let opened = rt
            .open(session_args(
                &["-c", "printf 'token=super-secret-value-123 end\n'"],
                80,
                24,
            ))
            .expect("open");
        let out_bytes = output_until_exit(&mut rx).await;
        let telemetry_text = String::from_utf8_lossy(&out_bytes);
        assert!(
            !telemetry_text.contains("super-secret-value-123"),
            "telemetry must be redacted"
        );

        let out = rt
            .read_output(&opened.session_id, 0, None)
            .expect("read journal");
        let journal_text: String = out
            .chunks
            .iter()
            .map(|c| String::from_utf8_lossy(c.data.as_slice()).to_string())
            .collect();
        assert!(
            !journal_text.contains("super-secret-value-123"),
            "journal must never hold raw secrets: {journal_text:?}"
        );
        assert!(
            journal_text.contains("***REDACTED***"),
            "journal should carry the mask: {journal_text:?}"
        );
    }

    const SPLIT_SECRET: &str = "split-secret-value-42";

    fn masking_runtime() -> SessionRuntime {
        let mut rt = runtime();
        rt.redactor = Arc::new(Redactor::new(vec![SPLIT_SECRET.to_owned()]));
        rt
    }

    /// Every `io.chunk` of `stream` published before the leader's exit.
    async fn chunks_until_exit(
        rx: &mut Receiver<EventEnvelope>,
        stream: StreamKind,
    ) -> Vec<IoChunk> {
        let mut chunks = Vec::new();
        loop {
            let env = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("no timeout")
                .expect("event");
            match env.payload {
                EventPayload::IoChunk(c) if c.stream == stream => chunks.push(c),
                EventPayload::ProcessExited(_) => return chunks,
                _ => {}
            }
        }
    }

    /// Every `io.chunk` of `stream` until what they record holds `needle`.
    async fn chunks_until_recorded(
        rx: &mut Receiver<EventEnvelope>,
        stream: StreamKind,
        needle: &str,
    ) -> Vec<IoChunk> {
        let mut chunks = Vec::new();
        while !recorded(&chunks).contains(needle) {
            let env = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("the chunk arrives")
                .expect("event");
            if let EventPayload::IoChunk(c) = env.payload
                && c.stream == stream
            {
                chunks.push(c);
            }
        }
        chunks
    }

    fn recorded(chunks: &[IoChunk]) -> String {
        chunks
            .iter()
            .map(|c| String::from_utf8_lossy(c.content.as_ref().expect("content").as_slice()))
            .collect()
    }

    /// A secret the leader writes in two parts reaches neither the journal nor the telemetry.
    /// The leader writes the second part only once the first was captured, so the split is real.
    /// Each output event names the journal record its bytes are in.
    #[tokio::test]
    async fn a_secret_split_across_reads_never_reaches_the_journal() {
        let rt = masking_runtime();
        let mut rx = rt.bus.subscribe();
        let opened = rt
            .open(session_args(
                &[
                    "-c",
                    "stty -echo; printf 'pw=split-secr'; read -r go; printf 'et-value-42 end'",
                ],
                80,
                24,
            ))
            .expect("open");
        let mut chunks = chunks_until_recorded(&mut rx, StreamKind::PtyOutput, "pw=").await;
        rt.write_input(&opened.session_id, b"\r").await.expect("go");
        chunks.extend(chunks_until_exit(&mut rx, StreamKind::PtyOutput).await);
        assert_eq!(recorded(&chunks), "pw=***REDACTED*** end");
        let offsets: Vec<u64> = chunks.iter().map(|c| c.stream_offset.get()).collect();
        assert_eq!(offsets, [0, 3]);
        let named: Vec<Option<u64>> = chunks.iter().map(|c| c.journal_sequence).collect();
        assert_eq!(
            named,
            [Some(0), Some(1)],
            "each event names the journal record that holds its bytes"
        );
        let journal = rt
            .read_output(&opened.session_id, 0, None)
            .expect("read journal");
        let records: Vec<(u64, String)> = journal
            .chunks
            .iter()
            .map(|c| {
                (
                    c.sequence,
                    String::from_utf8_lossy(c.data.as_slice()).into_owned(),
                )
            })
            .collect();
        assert_eq!(
            records,
            [(0, "pw=".to_owned()), (1, "***REDACTED*** end".to_owned())]
        );
    }

    /// Read attach data frames into `shown` until it ends with `tail`, or two seconds pass.
    async fn shown_until(
        rx: &mut mpsc::Receiver<ServerMessage>,
        shown: &mut Vec<u8>,
        tail: &[u8],
    ) -> bool {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !shown.ends_with(tail) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            match tokio::time::timeout(remaining, rx.recv()).await {
                Ok(Some(ServerMessage::Stream(frame))) => {
                    if let sealant_protocol::StreamPayload::Data { data } = frame.payload {
                        shown.extend_from_slice(data.as_slice());
                    }
                }
                Ok(Some(_)) => {}
                _ => return false,
            }
        }
        true
    }

    /// The live terminal never waits on the token heuristic for bytes that are not yet a token:
    /// a frame that ends in cursor-up shows its last byte, and `ls` typed a byte at a time shows
    /// its `s` before the next keystroke.
    #[tokio::test]
    async fn the_live_terminal_shows_each_byte_without_waiting_for_the_next() {
        let rt = runtime();
        let (out_tx, mut out_rx) = mpsc::channel::<ServerMessage>(64);
        let opened = rt
            .open(session_args(
                &["-c", "printf 'frame\\033[2A'; read -r line"],
                80,
                24,
            ))
            .expect("open");
        rt.attach(
            &opened.session_id,
            ChannelId::new("chan_keys"),
            out_tx,
            Some(0),
            None,
        )
        .await
        .expect("attach");
        let mut shown = Vec::new();
        assert!(
            shown_until(&mut out_rx, &mut shown, b"frame\x1b[2A").await,
            "the frame's last byte is shown: {:?}",
            String::from_utf8_lossy(&shown)
        );
        for key in [&b"l"[..], b"s"] {
            rt.write_input(&opened.session_id, key).await.expect("type");
            assert!(
                shown_until(&mut out_rx, &mut shown, key).await,
                "{:?} is shown before the next keystroke: {:?}",
                String::from_utf8_lossy(key),
                String::from_utf8_lossy(&shown)
            );
        }
        rt.close(&opened.session_id).expect("close");
    }

    /// A terminal sends a multi-line secret's line ends as CR (Enter, a paste); the input record
    /// masks it as sent.
    #[tokio::test]
    async fn pty_input_masks_a_multiline_secret_sent_with_cr() {
        let mut rt = runtime();
        rt.redactor = Arc::new(Redactor::new(vec!["line-one\nline-two".to_owned()]));
        let mut rx = rt.bus.subscribe();
        let opened = rt
            .open(session_args(&["-c", "read -r a; read -r b"], 80, 24))
            .expect("open");
        rt.write_input(&opened.session_id, b"line-one\rline-two\r")
            .await
            .expect("type");
        let input = chunks_until_exit(&mut rx, StreamKind::PtyInput).await;
        assert_eq!(recorded(&input), "***REDACTED***\r");
    }

    /// A PTY writes a multi-line secret's line ends as CRLF; the record masks it as written.
    #[tokio::test]
    async fn a_multiline_secret_is_masked_as_the_terminal_writes_it() {
        let mut rt = runtime();
        rt.redactor = Arc::new(Redactor::new(vec!["line-one\nline-two".to_owned()]));
        let mut rx = rt.bus.subscribe();
        rt.open(session_args(
            &["-c", "printf 'pw=line-one\nline-two end'"],
            80,
            24,
        ))
        .expect("open");
        let chunks = chunks_until_exit(&mut rx, StreamKind::PtyOutput).await;
        assert_eq!(recorded(&chunks), "pw=***REDACTED*** end");
    }

    /// The drain after the leader's exit stops while a helper still holds stdout: what could
    /// still begin a secret is masked, not recorded as written.
    #[tokio::test]
    async fn a_drain_cutoff_masks_a_held_prefix_of_a_secret() {
        let rt = masking_runtime();
        let mut rx = rt.bus.subscribe();
        rt.open(pipe_args(&["-c", "sleep 2 & printf 'pw=split-secr'"]))
            .expect("open");
        let chunks = chunks_until_exit(&mut rx, StreamKind::Stdout).await;
        assert_eq!(recorded(&chunks), "pw=***REDACTED***");
    }

    /// Pipe stderr masks through its own state: a secret split across its writes is masked, and
    /// neither it nor its marker enters the stdout journal.
    #[tokio::test]
    async fn pipe_stderr_masks_its_own_stream_and_stays_out_of_the_journal() {
        let rt = masking_runtime();
        let mut rx = rt.bus.subscribe();
        let opened = rt
            .open(pipe_args(&[
                "-c",
                "printf 'split-secr' >&2; printf 'out-a '; sleep 0.2; \
                 printf 'et-value-42\n' >&2; printf 'out-b'",
            ]))
            .expect("open");
        let stderr = chunks_until_exit(&mut rx, StreamKind::Stderr).await;
        assert_eq!(recorded(&stderr), "***REDACTED***\n");
        let journal: String = rt
            .read_output(&opened.session_id, 0, None)
            .expect("read journal")
            .chunks
            .iter()
            .map(|c| String::from_utf8_lossy(c.data.as_slice()).into_owned())
            .collect();
        assert_eq!(journal, "out-a out-b");
    }

    /// Pipe stderr ends before the exit is published, even while a helper holds it open: its
    /// drain is bounded like stdout's, and a held prefix of a secret at that cutoff is masked.
    #[tokio::test]
    async fn pipe_stderr_ends_before_the_exit_while_a_helper_holds_it() {
        let rt = masking_runtime();
        let mut rx = rt.bus.subscribe();
        rt.open(pipe_args(&[
            "-c",
            "printf 'split-secr' >&2; sleep 0.1; sleep 2 &",
        ]))
        .expect("open");
        let stderr = chunks_until_exit(&mut rx, StreamKind::Stderr).await;
        assert_eq!(recorded(&stderr), "***REDACTED***");
    }

    /// Input is forwarded as it comes, and its record masks a secret typed across writes. The
    /// leader got the secret whole: its echo is masked in the output.
    #[tokio::test]
    async fn input_evidence_masks_a_secret_typed_across_writes() {
        let rt = masking_runtime();
        let mut rx = rt.bus.subscribe();
        let opened = rt.open(pipe_args(&["-c", ECHO_LOOP])).expect("open");
        rt.write_input(&opened.session_id, b"split-secr")
            .await
            .expect("first write");
        rt.write_input(&opened.session_id, b"et-value-42\n")
            .await
            .expect("second write");
        let mut input = Vec::new();
        let mut echoed = false;
        while !echoed {
            let env = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("no timeout")
                .expect("event");
            match env.payload {
                EventPayload::IoChunk(c) if c.stream == StreamKind::Stdin => input.push(c),
                EventPayload::IoChunk(c) if c.stream == StreamKind::Stdout => {
                    let content = c.content.expect("content");
                    echoed = String::from_utf8_lossy(content.as_slice()).contains("***REDACTED***");
                }
                _ => {}
            }
        }
        assert_eq!(recorded(&input), "***REDACTED***\n");
        let offsets: Vec<u64> = input.iter().map(|c| c.stream_offset.get()).collect();
        assert_eq!(offsets, [0]);
        assert_eq!(
            input[0]
                .transform
                .as_ref()
                .and_then(|t| t.original_byte_count),
            Some(22)
        );
        rt.close(&opened.session_id).expect("close");
    }

    /// A write the leader cuts short records every part it took, masked, and never the part of a
    /// secret written before it: the leader reads the secret's line and exits while the rest of
    /// the write, more than a pipe holds, is still going in.
    #[tokio::test]
    async fn an_input_write_the_leader_cuts_short_records_no_raw_part_of_a_secret() {
        let rt = masking_runtime();
        let mut rx = rt.bus.subscribe();
        let opened = rt.open(pipe_args(&["-c", "read -r line"])).expect("open");
        rt.write_input(&opened.session_id, b"split-secr")
            .await
            .expect("first write");
        let mut rest = b"et-value-42\n".to_vec();
        rest.resize(rest.len() + 256 * 1024, b'x');
        assert!(
            rt.write_input(&opened.session_id, &rest).await.is_err(),
            "the leader exits before taking it all"
        );
        let input = recorded(&chunks_until_exit(&mut rx, StreamKind::Stdin).await);
        assert!(
            input.starts_with("***REDACTED***\nx"),
            "{:?}",
            &input[..input.len().min(40)]
        );
        assert!(!input.contains("split"), "no raw part of the secret");
    }

    /// A leader that exited takes no input while its output still drains: here an attach that
    /// stopped reading holds the drain open, and a helper holds the leader's stdin.
    #[tokio::test]
    async fn no_input_is_written_once_the_leader_exited() {
        let rt = runtime();
        let opened = rt
            .open(pipe_args(&[
                "-c",
                "exec 3<&0; sleep 5 <&3 & printf one; sleep 0.1; printf two; sleep 0.1; printf three",
            ]))
            .expect("open");
        let (out_tx, _out_rx) = mpsc::channel::<ServerMessage>(1);
        rt.attach(
            &opened.session_id,
            ChannelId::new("chan_stalled"),
            out_tx,
            Some(0),
            None,
        )
        .await
        .expect("attach");
        let entry = rt
            .registry
            .get_running(&opened.session_id)
            .expect("running");
        tokio::time::timeout(Duration::from_secs(5), entry.exit_watch().wait_for(|e| *e))
            .await
            .expect("the leader exits")
            .expect("exit watch");
        assert!(
            rt.registry.get_running(&opened.session_id).is_some(),
            "the output still drains"
        );
        assert!(rt.write_input(&opened.session_id, b"late\n").await.is_err());
    }

    /// The leader's exit cuts the input stream: what the record still holds, a prefix of a
    /// secret here, is masked before the exit, and the session takes no input after it.
    #[tokio::test]
    async fn held_input_is_recorded_before_the_exit() {
        let rt = masking_runtime();
        let mut rx = rt.bus.subscribe();
        let opened = rt.open(pipe_args(&["-c", "sleep 0.3"])).expect("open");
        rt.write_input(&opened.session_id, b"hello split-secr")
            .await
            .expect("write");
        let input = chunks_until_exit(&mut rx, StreamKind::Stdin).await;
        let records: Vec<(u64, String)> = input
            .iter()
            .map(|c| {
                let content = c.content.as_ref().expect("content");
                (
                    c.stream_offset.get(),
                    String::from_utf8_lossy(content.as_slice()).into_owned(),
                )
            })
            .collect();
        assert_eq!(
            records,
            [(0, "hello ".to_owned()), (6, "***REDACTED***".to_owned())]
        );
        assert!(rt.write_input(&opened.session_id, b"late").await.is_err());
    }

    // ---------- pipe mode ----------

    /// A stdin→stdout echo loop in shell builtins only (no `cat` on PATH is assumed).
    const ECHO_LOOP: &str = "while IFS= read -r line; do echo \"$line\"; done";

    /// Wait until the session's leader has exited and its entry is a tombstone.
    async fn until_finished(rt: &SessionRuntime, id: &SessionId) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while rt.registry.get_running(id).is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the session finishes");
    }

    /// A replay of a finished session's journal that its client reads slowly is still running
    /// when the daemon drops that journal, by a close of the session or by evicting its tombstone
    /// past the cap: the attachment ends with an `End` that says so, carrying the exit, rather
    /// than leaving its client waiting on a channel that never ends.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_a_finished_sessions_journal_ends_its_replay_with_an_error() {
        for evict in [false, true] {
            let mut rt = runtime();
            Arc::make_mut(&mut rt.config).io_chunk_bytes = 4 * 1024;
            let opened = rt
                .open(pipe_args(&["-c", "head -c 65536 /dev/zero"]))
                .expect("open");
            until_finished(&rt, &opened.session_id).await;
            // One credit: the first frame goes, the rest waits for credits never granted.
            let (tx, mut rx) = mpsc::channel(64);
            rt.attach(
                &opened.session_id,
                ChannelId::new("replay"),
                tx,
                Some(0),
                Some(Arc::new(OutputWindow::new(1))),
            )
            .await
            .expect("attach");
            let first = tokio::time::timeout(Duration::from_secs(5), rx.recv())
                .await
                .expect("the first frame")
                .expect("frame");
            assert!(matches!(
                first,
                ServerMessage::Stream(StreamFrame {
                    payload: sealant_protocol::StreamPayload::Data { .. },
                    ..
                })
            ));
            if evict {
                let later: Vec<_> = (0..MAX_FINISHED_SESSIONS)
                    .map(|_| rt.open(pipe_args(&["-c", "true"])).expect("open"))
                    .collect();
                for session in &later {
                    until_finished(&rt, &session.session_id).await;
                }
                assert!(
                    rt.registry.get(&opened.session_id).is_none(),
                    "the oldest tombstone is evicted"
                );
            } else {
                rt.close(&opened.session_id)
                    .expect("close the finished session");
            }
            let end = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    match rx.recv().await {
                        Some(ServerMessage::Stream(StreamFrame {
                            payload: sealant_protocol::StreamPayload::End(end),
                            ..
                        })) => return end,
                        Some(_) => {}
                        None => panic!("evict {evict}: the attachment ended without an End"),
                    }
                }
            })
            .await
            .unwrap_or_else(|_| panic!("evict {evict}: no End"));
            assert_eq!(end.exit_code, Some(0), "evict {evict}");
            assert!(
                end.error.as_deref().is_some_and(|e| e.contains("journal")),
                "evict {evict}: {:?}",
                end.error
            );
        }
    }

    fn pipe_args(args: &[&str]) -> OpenSessionArgs {
        OpenSessionArgs {
            pace_output: false,
            user: None,
            mode: SessionMode::Pipe,
            ..session_args(args, 0, 0)
        }
    }

    /// Accumulate `stream` telemetry chunks until `needle` appears (or `within` elapses).
    async fn wait_for_stream(
        rx: &mut Receiver<EventEnvelope>,
        stream: StreamKind,
        needle: &str,
        within: Duration,
    ) -> bool {
        let mut acc = String::new();
        let deadline = Instant::now() + within;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }
            match tokio::time::timeout(remaining, rx.recv()).await {
                Ok(Ok(env)) => {
                    if let EventPayload::IoChunk(c) = &env.payload
                        && c.stream == stream
                        && let Some(content) = &c.content
                    {
                        acc.push_str(&String::from_utf8_lossy(content.as_slice()));
                    }
                    if acc.contains(needle) {
                        return true;
                    }
                }
                _ => return false,
            }
        }
    }

    /// A pipe session has no controlling terminal; stdout reaches the attach channel and the
    /// journal, stderr reaches telemetry only, and the summary reports the mode.
    #[tokio::test]
    async fn pipe_session_has_no_tty_and_keeps_stderr_off_the_channel() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        let opened = rt
            .open(pipe_args(&[
                "-c",
                "if [ -t 1 ]; then echo tty; else echo notty; fi; echo DIAG >&2; echo DONE",
            ]))
            .expect("open pipe session");
        let (tx, mut out_rx) = mpsc::channel(64);
        let channel = ChannelId::new("chan_pipe_1");
        rt.attach(&opened.session_id, channel.clone(), tx, Some(0), None)
            .await
            .expect("attach");
        let (out, exit_code) = attach_output_until_end(&mut out_rx, &channel).await;
        let text = String::from_utf8_lossy(&out);
        assert!(
            text.contains("notty"),
            "no controlling tty expected: {text:?}"
        );
        assert!(
            text.contains("DONE"),
            "stdout must reach the channel: {text:?}"
        );
        assert!(
            !text.contains("DIAG"),
            "stderr must never enter the protocol stream: {text:?}"
        );
        assert_eq!(exit_code, Some(0));

        assert!(
            wait_for_stream(&mut rx, StreamKind::Stderr, "DIAG", Duration::from_secs(4)).await,
            "stderr must be recorded as telemetry"
        );

        let out = rt
            .read_output(&opened.session_id, 0, None)
            .expect("journal readable");
        let journal: String = out
            .chunks
            .iter()
            .map(|c| String::from_utf8_lossy(c.data.as_slice()).to_string())
            .collect();
        assert!(journal.contains("DONE") && !journal.contains("DIAG"));

        let summary = rt
            .list()
            .sessions
            .into_iter()
            .find(|s| s.session_id == opened.session_id)
            .expect("listed");
        assert_eq!(summary.mode, SessionMode::Pipe);
        assert_eq!((summary.cols, summary.rows), (0, 0));
    }

    /// stdin writes reach the leader and are recorded as `stdin`; resize is rejected; the
    /// tombstone keeps the scrollback.
    #[tokio::test]
    async fn pipe_session_stdin_round_trips_and_resize_is_rejected() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        let opened = rt.open(pipe_args(&["-c", ECHO_LOOP])).expect("open cat");

        rt.write_input(&opened.session_id, b"hello pipe\n")
            .await
            .expect("write stdin");
        assert!(
            wait_for_stream(
                &mut rx,
                StreamKind::Stdout,
                "hello pipe",
                Duration::from_secs(4)
            )
            .await,
            "stdin must be echoed back on stdout"
        );
        let mut rx2 = rt.bus.subscribe();
        rt.write_input(&opened.session_id, b"second\n")
            .await
            .expect("write stdin");
        assert!(
            wait_for_stream(
                &mut rx2,
                StreamKind::Stdin,
                "second",
                Duration::from_secs(4)
            )
            .await,
            "stdin must be recorded as evidence"
        );

        let err = rt
            .resize(&opened.session_id, 100, 40)
            .expect_err("pipe sessions have no terminal");
        assert!(err.message.contains("no terminal"), "{err:?}");

        rt.close(&opened.session_id).expect("close");
        let deadline = Instant::now() + Duration::from_secs(5);
        while !rt.registry.is_empty() && Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            rt.registry.is_empty(),
            "running set should drain after close"
        );
        let out = rt
            .read_output(&opened.session_id, 0, None)
            .expect("tombstone readable");
        assert_eq!(out.state, SessionState::Exited);
        let text: String = out
            .chunks
            .iter()
            .map(|c| String::from_utf8_lossy(c.data.as_slice()).to_string())
            .collect();
        assert!(text.contains("hello pipe"), "scrollback survives: {text:?}");
    }

    /// Reattaching a pipe session from a sequence replays exactly once, then live-tails.
    #[tokio::test]
    async fn pipe_session_reattach_replays_then_tails() {
        let rt = runtime();
        let mut rx = rt.bus.subscribe();
        let opened = rt.open(pipe_args(&["-c", ECHO_LOOP])).expect("open cat");
        rt.write_input(&opened.session_id, b"one\n")
            .await
            .expect("write");
        assert!(wait_for_stream(&mut rx, StreamKind::Stdout, "one", Duration::from_secs(4)).await);

        let (tx, mut out_rx) = mpsc::channel(64);
        let channel = ChannelId::new("chan_pipe_2");
        rt.attach(&opened.session_id, channel.clone(), tx, Some(0), None)
            .await
            .expect("attach");
        rt.write_input(&opened.session_id, b"two\n")
            .await
            .expect("write");
        // Let the leader echo before hanging it up: close() ends the session, it does not flush
        // pending input through the shell.
        assert!(wait_for_stream(&mut rx, StreamKind::Stdout, "two", Duration::from_secs(4)).await);
        rt.close(&opened.session_id).expect("close");
        let (out, _) = attach_output_until_end(&mut out_rx, &channel).await;
        assert_eq!(String::from_utf8_lossy(&out), "one\ntwo\n");
    }
}
