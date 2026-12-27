//! The capture engine inside the daemon (ADR-0015): the cadence runner (watcher-fed small and
//! bulk clocks, the shipper worker), lease heartbeats with the fence that pauses the harness
//! (`SIGSTOP`, never kill), the `capture.*` / `lease.epoch` control commands, and the re-plan
//! that moves a standby executor onto the worktree the control plane assigned it.
//!
//! A session can hold repositories beside its main worktree (ADR-0016). Each is a
//! [`CaptureRuntime`] of its own — engine, shipper, lease, heartbeat, fence — that the main one
//! holds and commands: `capture.now`, both flushes and the re-plan go to every root, and the
//! answers add up. What one root's lease or registrar does to it stays with it: only the main
//! root's fence pauses the harness.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use sealant_capture::manifest::DirFormat;
use sealant_capture::registrar::{
    HeadInfo, HeartbeatRequest, PlanGetRequest, PlanGetResponse, PlanRemote, PlanRepository,
    PlanSource, RegistrarError,
};
use sealant_capture::{
    BlobSink, CadenceRunner, CaptureEngine, CaptureKind as EngineKind, Class, MaterializeClass,
    Materializer, Registrar,
};
use sealant_protocol::{
    CaptureClass, CaptureClassSnaps, CaptureKind, CaptureOverdue, CaptureReplanned,
    CaptureRepositoryOutcome, CaptureRepositoryReplanned, CaptureRepositoryStaged,
    CaptureRootStatus, CaptureStaged, CaptureStatusReport, ControlError, ControlErrorCode,
    LeaseEpochReport, ProcessId, Signal,
};

use crate::boot::capture::{CaptureBoot, PlanTerms, SharedMinter, SourceLayout, plain_root};
use crate::boot::remotes;
use crate::boot::repositories::{
    self, OnDisk, RepositoryError, RepositoryOpener, Surveyed, UnavailableRoot,
};
use crate::boot::sources;
use crate::runtime::Runtime;

/// The error a capture command gets on a workspace without a capture store.
#[must_use]
pub fn not_enabled() -> ControlError {
    ControlError::feature_unavailable(
        "capture store is not enabled (SEALANT_WORKSPACE_SOURCE=capture)".to_owned(),
    )
}

fn engine_kind(kind: CaptureKind) -> EngineKind {
    match kind {
        CaptureKind::Auto => EngineKind::Auto,
        CaptureKind::Turn => EngineKind::Turn,
        CaptureKind::Checkpoint => EngineKind::Checkpoint,
        CaptureKind::Suspend => EngineKind::Suspend,
        CaptureKind::Final => EngineKind::Final,
    }
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// The capture step running past its bound, if one is ([`CaptureStatusReport::overdue`]): a
/// snap, or a `git` it waits on ([`sealant_process::activity`], [`sealant_capture::bounds`]).
fn overdue() -> Option<CaptureOverdue> {
    let ms = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
    sealant_process::activity::overdue().map(|o| CaptureOverdue {
        step: o.step,
        started_unix_ms: o.started.duration_since(UNIX_EPOCH).map_or(0, ms),
        running_ms: ms(o.running),
        bound_ms: ms(o.bound),
    })
}

/// The status of a root no engine captures: nothing staged, nothing saved.
fn without_engine(worktree_id: String, epoch: u64, reason: &str) -> CaptureStatusReport {
    CaptureStatusReport {
        epoch,
        worktree_id,
        head_n: None,
        pending: 0,
        staged_bytes: 0,
        uploaded_objects: 0,
        uploaded_bytes: 0,
        registered: 0,
        fenced: false,
        paused: false,
        last_snap_unix_ms: None,
        refused: Vec::new(),
        pending_bulk: 0,
        pending_bytes: 0,
        complete: false,
        incomplete_reason: Some(reason.to_owned()),
        unreadable: None,
        carried: None,
        unreadable_paths: Vec::new(),
        register_refused: None,
        register_refused_n: None,
        register_missing: Vec::new(),
        register_refusals: None,
        repairing: false,
        bulk_building: false,
        snaps: Vec::new(),
        launch: None,
        boot_id: None,
        boot_generation: None,
        observation: None,
        overdue: None,
        owner_map: false,
        roots: Vec::new(),
    }
}

/// What the last final flush on this executor came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FinalOutcome {
    /// No final flush has run.
    NotRun,
    /// A final flush is running (stopping the writers, snapping, shipping), and the disk is
    /// not known to be as a completed one left it.
    Running,
    /// Every writer stopped and both classes snapped after that: complete once nothing is
    /// pending (the ship worker keeps going after a flush that returned at its deadline).
    /// `shipping` is why that flush returned with captures pending (`deadline`,
    /// `ship-failed`), reported while they are.
    Snapped { shipping: Option<&'static str> },
    /// It cannot complete as it went; the reason code.
    Incomplete(&'static str),
    /// A standby no session claimed and no writer was admitted on ([`crate::unclaimed`]):
    /// nothing on this disk is a session's. Nothing was snapped or shipped, the placeholder's
    /// queue was dropped, and nothing is admitted again: complete, with nothing pending.
    NothingToSave,
}

/// How a report judges whether the disk is still as the last final flush captured it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Currency {
    /// As that flush's own answer: its snaps read every class after every writer stopped.
    AsSnapped,
    /// Now: only a class the watcher sees can be vouched for since those snaps.
    Now,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Every root of the session, for the census each takes before it seals: a root's snap runs git,
/// and a census taken meanwhile would find it alive after the writers stopped.
#[derive(Default)]
struct SessionCensus {
    roots: Mutex<Vec<Weak<CaptureRuntime>>>,
    one: Mutex<()>,
}

impl SessionCensus {
    /// Run `census` for the root at `root` while no other root's engine runs: each is waited for
    /// in turn, and held. One census at a time, so two roots never wait for each other's engine.
    fn take<R>(&self, root: &Path, census: impl FnOnce() -> R) -> R {
        fn holding<R>(others: &[Arc<CaptureRuntime>], census: impl FnOnce() -> R) -> R {
            match others {
                [] => census(),
                [first, rest @ ..] => first.runner.with_engine(|_| holding(rest, census)),
            }
        }
        let _one = lock(&self.one);
        let others: Vec<Arc<CaptureRuntime>> = lock(&self.roots)
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|other| other.root() != root)
            .collect();
        holding(&others, census)
    }
}

/// The part of a plan one root moves onto.
struct RootPlan<'a> {
    worktree_id: &'a str,
    epoch: u64,
    head: Option<&'a HeadInfo>,
    get_urls: &'a std::collections::BTreeMap<String, String>,
    remotes: &'a [PlanRemote],
    sources: &'a [PlanSource],
}

/// The capture engine of one root and its background loops; the main root's also holds the
/// session's repositories (see the module docs).
pub struct CaptureRuntime {
    /// The repository's name; empty for the main root.
    name: String,
    /// The disk was taken as it was found: a checkpoint is staged as soon as the engine starts.
    adopted: bool,
    /// The main root's: the session's repositories, each captured by an engine of its own.
    repositories: Mutex<Vec<Arc<CaptureRuntime>>>,
    /// The main root's: the repositories the plan names that no engine captures.
    unavailable: Mutex<Vec<UnavailableRoot>>,
    /// The main root's: how a re-plan brings up a repository the session gains.
    opener: Option<RepositoryOpener>,
    /// One re-plan at a time, and no final flush meanwhile: the roots it flushes stay the same.
    replanning: Mutex<()>,
    census: Arc<SessionCensus>,
    /// The runtime this engine started on, for the repositories a re-plan starts later.
    runtime: Mutex<Weak<Runtime>>,
    /// The daemon's shutdown deadline, once one was set.
    cutoff: Mutex<Option<Instant>>,
    /// The plan no longer names this repository: its heartbeats end.
    stopped: AtomicBool,
    runner: CadenceRunner,
    registrar: Arc<dyn Registrar>,
    sink: Arc<dyn BlobSink>,
    minter: Option<SharedMinter>,
    /// The worktree and lease epoch this executor acts under; a re-plan moves them.
    identity: Mutex<(String, u64)>,
    /// Where content the plan names beside the worktree lands.
    layout: SourceLayout,
    paused: AtomicBool,
    last_snap_unix_ms: AtomicU64,
    /// What each class's last snap could not read (never waits on a build in progress).
    reads: Arc<sealant_capture::ReadReports>,
    harness: Mutex<Option<ProcessId>>,
    /// The boot left a disk that continued the chain as it was (`CaptureBoot::resumed`).
    resumed: bool,
    /// The last final flush's outcome, reported as `complete` / `incomplete_reason`.
    final_outcome: Mutex<FinalOutcome>,
    /// The executor `plan.get` named (the launch); a re-plan moves it.
    launch: Mutex<Option<String>>,
    /// Where each answer stands ([`sealant_capture::position`]), shared with the engine's seals.
    observer: Arc<sealant_capture::position::Observer>,
    /// Whether a session ever became this executor's writer ([`crate::unclaimed`]).
    unclaimed: crate::unclaimed::Unclaimed,
    /// The boot ran under an owner map ([`CaptureStatusReport::owner_map`]).
    owner_map: bool,
}

impl std::fmt::Debug for CaptureRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (worktree_id, epoch) = self.identity();
        f.debug_struct("CaptureRuntime")
            .field("worktree_id", &worktree_id)
            .field("epoch", &epoch)
            .field("cadence", &self.runner.snapshot())
            .finish_non_exhaustive()
    }
}

impl CaptureRuntime {
    /// Wrap a materialized boot, its repositories included.
    #[must_use]
    pub fn new(boot: CaptureBoot) -> Arc<Self> {
        Self::assemble(boot, &Arc::default())
    }

    fn assemble(mut boot: CaptureBoot, census: &Arc<SessionCensus>) -> Arc<Self> {
        let session = std::mem::take(&mut boot.session);
        let mut shipper = boot
            .engine
            .shipper(boot.sink.clone(), boot.registrar.clone());
        // One final flush begun marks the registers and the URLs minted for it alike
        // (`flush: final`; decision 35).
        if let Some(minter) = &boot.minter {
            shipper = shipper.with_preserving(minter.preserving());
        }
        let shipper = Arc::new(shipper);
        let resumed = boot.resumed;
        let reads = boot.engine.read_reports();
        let launch = boot.engine.config().executor.clone();
        let observer = boot.engine.observer();
        let unclaimed = crate::unclaimed::Unclaimed::load(&boot.layout.staging_dir);
        let owner_map = boot.engine.config().owners.is_some();
        let runtime = Arc::new(Self {
            name: session.name,
            adopted: session.adopted,
            repositories: Mutex::new(
                session
                    .repositories
                    .into_iter()
                    .map(|repository| Self::assemble(repository, census))
                    .collect(),
            ),
            unavailable: Mutex::new(session.unavailable),
            opener: session.opener,
            replanning: Mutex::new(()),
            census: Arc::clone(census),
            runtime: Mutex::new(Weak::new()),
            cutoff: Mutex::new(None),
            stopped: AtomicBool::new(false),
            runner: CadenceRunner::new(boot.engine, shipper),
            resumed,
            registrar: boot.registrar,
            sink: boot.sink,
            minter: boot.minter,
            identity: Mutex::new((boot.worktree_id, boot.epoch)),
            layout: boot.layout,
            paused: AtomicBool::new(false),
            last_snap_unix_ms: AtomicU64::new(0),
            reads,
            harness: Mutex::new(None),
            final_outcome: Mutex::new(FinalOutcome::NotRun),
            launch: Mutex::new(launch),
            observer,
            unclaimed,
            owner_map,
        });
        lock(&census.roots).push(Arc::downgrade(&runtime));
        runtime
    }

    /// The root this engine captures.
    fn root(&self) -> &Path {
        &self.layout.working_directory
    }

    /// The session's repositories an engine captures (none of a repository's own).
    #[must_use]
    pub fn repositories(&self) -> Vec<Arc<Self>> {
        lock(&self.repositories).clone()
    }

    /// Run `f` on every root at once — each has an engine, a queue and a registrar of its own, and
    /// one that is slow or refused holds no other back — and answer the main root's and each
    /// repository's.
    fn each_root<R: Send>(&self, f: impl Fn(&Self) -> R + Sync) -> (R, Vec<(Arc<Self>, R)>) {
        let repositories = self.repositories();
        if repositories.is_empty() {
            return (f(self), Vec::new());
        }
        std::thread::scope(|scope| {
            let running: Vec<_> = repositories
                .iter()
                .map(|repository| scope.spawn(|| f(repository)))
                .collect();
            let main = f(self);
            let answers = running
                .into_iter()
                .map(|handle| {
                    handle
                        .join()
                        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
                })
                .collect::<Vec<_>>();
            (main, repositories.iter().cloned().zip(answers).collect())
        })
    }

    /// A writer the control API is about to admit (`what`: an exec, a session, …): from now on
    /// this executor may hold a session's work ([`crate::unclaimed::Unclaimed::claim`]).
    ///
    /// # Errors
    /// The executor was released with nothing to save, or it could not say durably that it
    /// no longer is: the writer must not start.
    pub fn admit_writer(&self, what: &str) -> Result<(), ControlError> {
        self.unclaimed.claim(what).map_err(|reason| {
            ControlError::new(ControlErrorCode::PolicyDenied, reason)
                .with_detail(serde_json::json!({ "reason": "nothing-to-save" }))
        })
    }

    /// Whether a final flush found nothing to save on this executor: a standby no session
    /// claimed and no writer was admitted on ([`crate::unclaimed`]). The daemon then exits
    /// [`crate::runtime::EXIT_NOTHING_TO_SAVE`].
    #[must_use]
    pub fn nothing_to_save(&self) -> bool {
        self.unclaimed.released()
    }

    fn identity(&self) -> (String, u64) {
        self.identity
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Start the cadence runner (watcher, class clocks, ship worker) and the heartbeat loop.
    /// `harness` is the process the fence pauses and resumes.
    pub fn start(self: &Arc<Self>, runtime: Arc<Runtime>, harness: ProcessId) {
        self.start_with(runtime, Some(harness));
    }

    /// [`Self::start`] with no harness to pause on a fence: a recovery boot runs none, and a boot
    /// starts the engine this way before any user code runs, attaching the harness once it is
    /// launched ([`Self::attach_harness`]).
    pub fn start_without_harness(self: &Arc<Self>, runtime: Arc<Runtime>) {
        self.start_with(runtime, None);
    }

    /// The harness this boot launched after the engine started ([`Self::start_without_harness`]
    /// runs first, before any user code): the process the fence pauses and resumes from now
    /// on. A fence that paused the engine before the harness existed pauses it at once.
    pub fn attach_harness(&self, runtime: &Runtime, harness: ProcessId) {
        *self.harness.lock().unwrap_or_else(|e| e.into_inner()) = Some(harness.clone());
        if self.paused.load(Ordering::Relaxed)
            && let Err(error) = runtime.signal_process(&harness, Signal::Stop)
        {
            tracing::warn!(%error, "could not pause the harness");
        }
    }

    fn start_with(self: &Arc<Self>, runtime: Arc<Runtime>, harness: Option<ProcessId>) {
        *self.harness.lock().unwrap_or_else(|e| e.into_inner()) = harness;
        *lock(&self.runtime) = Arc::downgrade(&runtime);
        let cadence = self.runner.with_engine(|e| e.config().cadence);

        // Scheduled snaps stop once the daemon is hard-stopping, and once a final flush stopped
        // every writer: its forced snaps are the last, and a scheduled one after them (a bulk
        // build resuming after the forced one, the clocks firing on what the watcher saw) only
        // kept a build running past `complete`. Forced ones (flush, turn) still run.
        let rt = runtime.clone();
        self.runner.start(Some(Arc::new(move || {
            !rt.shutdown().is_hard() && !rt.writers_stopped()
        })));
        // No process alive at a final flush's seal (review 2026-09-28, sixth pass, #1).
        let rt = runtime.clone();
        let session = Arc::clone(&self.census);
        let root = self.root().to_path_buf();
        self.runner.set_census(Some(Arc::new(move || {
            session.take(&root, || rt.census_writers())
        })));
        // A disk the boot resumed may have changed after its last snap, while no watcher ran:
        // both classes are snapped on their quiet clocks, as after any change. So is what an
        // adopted repository holds that no capture does (its checkpoint takes the small class).
        if self.resumed || self.adopted {
            self.runner
                .signal(sealant_capture::ChangeSignal::Changed(Class::Small));
            self.runner
                .signal(sealant_capture::ChangeSignal::Changed(Class::Bulk));
        }

        // Heartbeat and fence (amendment decision 8): pause on a 409 or once the lease TTL
        // elapses without a successful heartbeat; resume when a later heartbeat succeeds with
        // the same epoch.
        let this = Arc::clone(self);
        let rt = runtime.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(cadence.heartbeat);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut last_ok = Instant::now();
            loop {
                ticker.tick().await;
                if this.stopped.load(Ordering::Relaxed) {
                    return;
                }
                let registrar = this.registrar.clone();
                let (worktree_id, epoch) = this.identity();
                let req = HeartbeatRequest { worktree_id, epoch };
                let result =
                    tokio::task::spawn_blocking(move || registrar.lease_heartbeat(&req)).await;
                match result {
                    Ok(Ok(_)) => {
                        last_ok = Instant::now();
                        if this.paused.load(Ordering::Relaxed) && !this.runner.shipper().is_fenced()
                        {
                            this.resume(&rt);
                        }
                    }
                    Ok(Err(error @ RegistrarError::Fenced { .. })) => {
                        // A fence answered to an identity a re-plan replaced meanwhile is stale.
                        if this.identity().1 != epoch {
                            continue;
                        }
                        tracing::warn!(repository = %this.name, %error, "lease fenced; its captures stop, and a main root's harness pauses");
                        this.runner
                            .shipper()
                            .status
                            .fenced
                            .store(true, Ordering::Relaxed);
                        this.pause(&rt);
                    }
                    // 404 (or 409) `lease-lost`: the lease is not live. Pause now, adopt no
                    // epoch, and resume when a heartbeat under this identity succeeds again
                    // (Mend round 4).
                    Ok(Err(error @ RegistrarError::LeaseLost)) => {
                        if this.identity().1 != epoch {
                            continue;
                        }
                        tracing::warn!(repository = %this.name, %error, "lease lost; a main root's harness pauses");
                        this.pause(&rt);
                    }
                    Ok(Err(error)) => {
                        tracing::warn!(repository = %this.name, %error, "lease heartbeat failed");
                        if last_ok.elapsed() >= cadence.lease_ttl {
                            this.pause(&rt);
                        }
                    }
                    Err(error) => tracing::warn!(%error, "heartbeat task failed"),
                }
            }
        });

        for repository in self.repositories() {
            repository.start_with(runtime.clone(), None);
            if repository.adopted {
                tokio::task::spawn_blocking(move || {
                    if let Err(error) = repository.snap_root(CaptureKind::Checkpoint) {
                        tracing::error!(repository = %repository.name, %error, "the adopted repository's checkpoint failed; its next snap takes it");
                    }
                });
            }
        }
    }

    fn pause(&self, runtime: &Runtime) {
        if self.paused.swap(true, Ordering::Relaxed) {
            return;
        }
        let harness = self
            .harness
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(id) = harness
            && let Err(error) = runtime.signal_process(&id, Signal::Stop)
        {
            tracing::warn!(%error, "could not pause the harness");
        }
    }

    fn resume(&self, runtime: &Runtime) {
        if !self.paused.swap(false, Ordering::Relaxed) {
            return;
        }
        let harness = self
            .harness
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(id) = harness
            && let Err(error) = runtime.signal_process(&id, Signal::Cont)
        {
            tracing::warn!(%error, "could not resume the harness");
        }
        tracing::info!(repository = %self.name, "lease heartbeat succeeded; resumed");
    }

    /// Take a small-class snap ahead of the timers (a turn boundary, a checkpoint) and stage
    /// it; the worker ships it. A bulk build in progress yields to it. Every root is snapped at
    /// once, so a checkpoint holds the session's repositories at one moment; a repository whose
    /// snap fails is said in its entry. Blocking.
    ///
    /// # Errors
    /// Returns [`ControlError`] when the main root's snap fails.
    pub fn snap(&self, kind: CaptureKind) -> Result<CaptureStaged, ControlError> {
        if self.nothing_to_save() {
            return self.snap_root(kind);
        }
        let (main, repositories) = self.each_root(|root| root.snap_root(kind));
        let repositories = repositories
            .into_iter()
            .map(|(repository, staged)| {
                let (worktree_id, _) = repository.identity();
                let (staged, error) = match staged {
                    Ok(staged) => (Some(staged), None),
                    Err(error) => {
                        tracing::error!(repository = %repository.name, %error, "the repository's snap failed");
                        (None, Some(error.message))
                    }
                };
                CaptureRepositoryStaged {
                    name: repository.name.clone(),
                    path: repository.root().display().to_string(),
                    worktree_id,
                    n: staged.as_ref().map(|s| s.n),
                    unchanged: staged.as_ref().is_some_and(|s| s.unchanged),
                    capture_id: staged.map(|s| s.capture_id),
                    error,
                }
            })
            .collect();
        Ok(CaptureStaged {
            repositories,
            ..main?
        })
    }

    /// [`Self::snap`] of this root alone.
    fn snap_root(&self, kind: CaptureKind) -> Result<CaptureStaged, ControlError> {
        if self.nothing_to_save() {
            return Err(ControlError::new(
                ControlErrorCode::PolicyDenied,
                "nothing to snap: this standby was released with nothing to save".to_owned(),
            ));
        }
        let staged = self
            .runner
            .snap(engine_kind(kind))
            .map_err(|error| ControlError::internal(error.to_string()))?;
        self.last_snap_unix_ms
            .store(now_unix_ms(), Ordering::Relaxed);
        Ok(CaptureStaged {
            n: staged.n,
            capture_id: staged.manifest.capture_id,
            kind,
            unchanged: staged.unchanged,
            repositories: Vec::new(),
        })
    }

    /// A suspend flush: a forced small-class snap, then ship and register every capture ahead
    /// of a bulk capture still uploading, bounded by `deadline` as the caller gave it (or the
    /// shutdown grace) — never clamped to the grace when given (it once was, to 10 s, which cut
    /// every flush of a dependency tree short). The report says what is left (`pending`,
    /// `pending_bulk`, `pending_bytes`, `refused`), over every root and of each: all of them flush
    /// at once, each within `deadline`. Blocking.
    ///
    /// # Errors
    /// Returns [`ControlError`] when the main root's snap fails or its shipping stops on a fence
    /// or a conflict. A repository's does not fail the flush: its entry in the report says it.
    pub fn flush_suspend(&self, deadline: Duration) -> Result<CaptureStatusReport, ControlError> {
        if self.nothing_to_save() {
            return Ok(self.status());
        }
        let (main, repositories) = self.each_root(|root| root.flush_suspend_root(deadline));
        for (repository, flushed) in repositories {
            if let Err(error) = flushed {
                tracing::error!(repository = %repository.name, %error, "the repository's suspend flush did not finish");
            }
        }
        main?;
        Ok(self.status())
    }

    /// [`Self::flush_suspend`] of this root alone.
    fn flush_suspend_root(&self, deadline: Duration) -> Result<(), ControlError> {
        // After a complete final flush, over the disk it captured, a suspend flush is a status
        // read: it answers the final flush's report and stages nothing (a suspend capture of
        // the same tree after the final one left the chain's head reading `suspend`).
        if self.runner.sealed_and_current() {
            return Ok(());
        }
        self.runner
            .flush(EngineKind::Suspend, Some(deadline))
            .map_err(|error| ControlError::internal(error.to_string()))?;
        self.last_snap_unix_ms
            .store(now_unix_ms(), Ordering::Relaxed);
        Ok(())
    }

    /// The capture half of a final flush ([`Runtime::final_flush`] stops the writers first; when
    /// it could not stop them all, or cannot know it did, `quiesce` is why: `processes-remain`,
    /// `sweep-unavailable`): a small-class and a bulk-class snap, both forced, then ship
    /// everything, bulk included, bounded by `deadline` (none: until it is complete, or never
    /// can be). Records the outcome and reports it as `complete` / `incomplete_reason`: the
    /// quiesce's reason first, else `snapshot-failed`, `fenced`, `conflict`, `deadline` or
    /// `ship-failed`. Never an error: an incomplete flush is an answer, not a failure to answer.
    /// Every root is flushed at once, each within `deadline`, and the answer is complete only when
    /// every one is. Blocking.
    pub fn flush_final(
        &self,
        deadline: Option<Duration>,
        quiesce: Option<&'static str>,
    ) -> CaptureStatusReport {
        // A re-plan bringing a repository in is waited for: its root is flushed too.
        let _roots = lock(&self.replanning);
        // A standby no session claimed and no writer was admitted on: nothing here is a
        // session's, and its placeholder's captures can never register (the registrar refuses
        // every write for it). Nothing is snapped or waited for (Docker end to end, round 8,
        // F7: the launch waited 12 minutes on them, failed, and needed a discard).
        if self.unclaimed.release() {
            for repository in self.repositories() {
                repository.release_with_nothing_to_save();
            }
            self.release_with_nothing_to_save();
        } else {
            self.each_root(|root| root.flush_final_root(deadline, quiesce));
        }
        // The flush's own answer: its snaps, taken after every writer stopped, read every
        // class as it was — a class that polls included (before, a polled class made every
        // final flush answer `changed`, and a daemon whose bulk class polled never exited 0).
        self.report(Currency::AsSnapped)
    }

    /// [`Self::flush_final`] of this root alone.
    fn flush_final_root(&self, deadline: Option<Duration>, quiesce: Option<&'static str>) {
        // The chain is sealed ([`sealant_capture::FinalSeal`]) only when every writer stopped.
        let flushed = self.runner.flush_final_sealing(deadline, quiesce.is_none());
        self.last_snap_unix_ms
            .store(now_unix_ms(), Ordering::Relaxed);
        let outcome = match (quiesce, &flushed.incomplete) {
            (Some(reason), _) => FinalOutcome::Incomplete(reason),
            (None, None) => FinalOutcome::Snapped { shipping: None },
            // Shipping did not finish by the deadline: the worker keeps shipping, and the
            // flush is complete once it has (`capture.status`, or the same flush again).
            (
                None,
                Some(
                    incomplete @ (sealant_capture::Incomplete::Deadline { .. }
                    | sealant_capture::Incomplete::ShipFailed(_)),
                ),
            ) => FinalOutcome::Snapped {
                shipping: Some(incomplete.reason()),
            },
            (None, Some(incomplete)) => FinalOutcome::Incomplete(incomplete.reason()),
        };
        if let Some(incomplete) = &flushed.incomplete {
            tracing::error!(repository = %self.name, reason = incomplete.reason(), %incomplete, "final capture flush incomplete");
        }
        *self.final_outcome.lock().unwrap_or_else(|e| e.into_inner()) = outcome;
    }

    /// [`Self::flush_final`] on a standby released with nothing to save: the loops, the watcher
    /// and the ship worker stop (nothing more is staged or shipped under the placeholder), its
    /// queue is dropped, and the outcome says so.
    fn release_with_nothing_to_save(&self) {
        self.runner.stop();
        match self.runner.staging().discard_all() {
            Ok(dropped) => tracing::warn!(
                dropped,
                "final capture: nothing to save — a standby no session claimed and no writer was \
                 admitted on; its placeholder's captures were dropped"
            ),
            Err(error) => tracing::error!(
                %error,
                "final capture: nothing to save, but the placeholder's queue could not be dropped"
            ),
        }
        *self.final_outcome.lock().unwrap_or_else(|e| e.into_inner()) = FinalOutcome::NothingToSave;
    }

    /// A final flush begins ([`Runtime::final_flush`], before it stops the writers):
    /// `capture.status` reads `in-progress` until it ends — unless the last one completed, the
    /// disk is as it left it and the chain still ends on its final capture
    /// ([`CadenceRunner::sealed_and_current`]), when this one snaps nothing and the status stays
    /// `complete` throughout.
    pub fn begin_final(&self) {
        for repository in self.repositories() {
            repository.begin_final();
        }
        // From here the executor is ending: what it ships while its writers are stopped, and
        // after, preserves work already admitted (`flush: final`; decision 35).
        self.runner.shipper().preserving().begin();
        let mut outcome = self.final_outcome.lock().unwrap_or_else(|e| e.into_inner());
        let current = matches!(*outcome, FinalOutcome::Snapped { .. })
            && self.runner.sealed_and_current()
            && self.runner.final_sealed();
        if !current && *outcome != FinalOutcome::NothingToSave {
            *outcome = FinalOutcome::Running;
        }
    }

    /// The daemon's shutdown deadline ([`Runtime::shutdown_final_flush`]): no flush ships past
    /// `at`, whatever deadline its caller gave (a control plane's final flush without one
    /// included), and what is left stays staged.
    pub fn set_shutdown_cutoff(&self, at: Instant) {
        // Kept first: a repository a re-plan is bringing in takes it from here.
        *lock(&self.cutoff) = Some(at);
        self.runner.shipper().set_cutoff(at);
        for repository in self.repositories() {
            repository.set_shutdown_cutoff(at);
        }
    }

    /// Record a final flush that could not finish for a reason outside the engine (its task
    /// failed).
    pub fn record_final_incomplete(&self, reason: &'static str) {
        for repository in self.repositories() {
            repository.record_final_incomplete(reason);
        }
        *self.final_outcome.lock().unwrap_or_else(|e| e.into_inner()) =
            FinalOutcome::Incomplete(reason);
    }

    /// Fetch the plan again and bring the workspace to it (`capture.replan`). A standby booted
    /// on the project base under a placeholder identity; once the control plane assigns it a
    /// worktree the plan names that worktree, its lease epoch and its chain head, and the head
    /// is materialized as a delta over what is on disk. No snap runs meanwhile; entries staged
    /// under the old identity are dropped, the fence lifted, the cadence resumes. Idempotent:
    /// a plan naming what the executor already has changes nothing. Blocking.
    ///
    /// Then each repository the plan names (ADR-0016): one with an engine moves the same way, and
    /// one without is brought in while everything else runs on — its head materialized into an
    /// empty path, or the repository found there adopted. One the plan no longer names stops.
    ///
    /// # Errors
    /// Returns [`ControlError`] when the channel refuses the plan or the main root's head cannot
    /// be materialized; the identity is unchanged then, and no repository was touched. A
    /// repository that fails is said in its entry of the answer.
    pub fn replan(&self) -> Result<CaptureReplanned, ControlError> {
        let _one = lock(&self.replanning);
        let (mut replanned, plan, surveyed) = self.replan_main()?;
        replanned.repositories = self.replan_repositories(&plan, surveyed);
        replanned.unchanged &= replanned
            .repositories
            .iter()
            .all(|r| r.outcome == CaptureRepositoryOutcome::Unchanged);
        Ok(replanned)
    }

    /// The main root's part of a re-plan: the plan, asked for while no snap of it runs, what it
    /// names beside the main root, and what was done here.
    fn replan_main(
        &self,
    ) -> Result<(CaptureReplanned, PlanGetResponse, Vec<Surveyed>), ControlError> {
        let internal = |error: &dyn std::fmt::Display| ControlError::internal(error.to_string());
        let running: Vec<PathBuf> = self
            .repositories()
            .iter()
            .map(|r| r.root().to_path_buf())
            .collect();
        let (answer, regained) = self.runner.with_engine_mut(|engine| {
            // Epoch 0: the plan of an executor that holds nothing yet; the registrar answers
            // the lease it holds for this executor, or claims the worktree for it.
            let plan = self
                .registrar
                .plan_get(&PlanGetRequest::booting(None))
                .map_err(|e| internal(&format!("capture plan.get failed: {e}")))?;
            repositories::refuse_sources_inside(&plan).map_err(|e| internal(&e))?;
            let surveyed =
                repositories::survey(&plan, self.root(), &self.layout.workspace_root, &running);
            let own = RootPlan {
                worktree_id: &plan.worktree_id,
                epoch: plan.epoch,
                head: plan.head.as_ref(),
                get_urls: &plan.get_urls,
                remotes: &plan.remotes,
                sources: &plan.sources,
            };
            let nested = repositories::names_nested(&surveyed, self.root());
            let terms = PlanTerms::of(&plan);
            let plain = self.admit(engine, &own, &terms, nested)?;
            // Before anything is written: what is under a repository's root is its engine's.
            let regained = engine.set_excluded(repositories::nested_roots(&surveyed, self.root()));
            let replanned = self.move_onto(engine, &own, &terms, plain)?;
            Ok::<_, ControlError>(((replanned, plan, surveyed), regained))
        })?;
        // What the main root captures changed with the roots under it: both classes are snapped.
        if regained {
            for class in [Class::Small, Class::Bulk] {
                self.runner
                    .signal(sealant_capture::ChangeSignal::Changed(class));
            }
        }
        Ok(answer)
    }

    /// Whether this root is a plain one under `plan`, once the plan may be moved onto at all.
    ///
    /// # Errors
    /// The store cannot hold what a capture holds, or the plan is for a plain root and the disk
    /// holds a repository.
    fn admit(
        &self,
        engine: &CaptureEngine,
        plan: &RootPlan<'_>,
        terms: &PlanTerms,
        nested: bool,
    ) -> Result<bool, ControlError> {
        // Only an identity this root does not have yet can change what kind of root it is.
        let plain = if self.identity() == (plan.worktree_id.to_owned(), plan.epoch) {
            engine.config().plain
        } else {
            plain_root(plan.head, nested || engine.config().plain)
        };
        if plain && !engine.config().plain && self.root().join(".git").exists() {
            return Err(ControlError::new(
                ControlErrorCode::PolicyDenied,
                format!(
                    "capture re-plan refused: the plan's main root holds the session's \
                     repositories and is none itself, and {} is one (this executor booted \
                     under a plan that named no repositories); nothing was materialized",
                    self.root().display()
                ),
            )
            .with_detail(serde_json::json!({ "reason": "root-is-a-repository" })));
        }
        // No writer admission without full fidelity (decision 16; review 2026-09-28, fifth
        // pass, #5): a standby claimed onto a store that cannot hold what a capture holds
        // is refused before it touches the disk, and no harness is started on it.
        let mut assigned = engine.config().clone();
        assigned.plain = plain;
        assigned.set_store_features(&terms.manifest_features);
        // The repository the claimed session's writers get included: the head's, and the
        // one on this disk (review 2026-09-28, tenth pass).
        let head_git = plan.head.map(|h| &h.manifest.sections.git);
        if let Some(gap) = assigned.admission_gap(head_git, self.root()) {
            tracing::error!(
                %gap,
                repository = %self.name,
                worktree = %plan.worktree_id,
                "capture re-plan refused: the store cannot hold what a capture holds"
            );
            return Err(ControlError::new(
                ControlErrorCode::PolicyDenied,
                format!(
                    "capture re-plan refused: {gap}; no user code is admitted over this \
                     store (nothing was materialized)"
                ),
            )
            .with_detail(serde_json::json!({
                "reason": "store-unfit",
                "unread": assigned.unread_features,
            })));
        }
        Ok(plain)
    }

    /// Move this root onto `plan`: nothing when it is there already, else its head materialized
    /// over the disk and the engine continued from it under the plan's identity.
    fn move_onto(
        &self,
        engine: &mut CaptureEngine,
        plan: &RootPlan<'_>,
        terms: &PlanTerms,
        plain: bool,
    ) -> Result<CaptureReplanned, ControlError> {
        let internal = |error: &dyn std::fmt::Display| ControlError::internal(error.to_string());
        let (worktree_id, epoch) = self.identity();
        let same_identity = plan.worktree_id == worktree_id && plan.epoch == epoch;
        let same_head = plan.head.map(|h| h.capture_id.as_str())
            == engine.previous().map(|p| p.capture_id.as_str());
        // Under an identity this executor holds, only it moves the chain: a head behind the newest
        // capture staged here is this disk's own past, with captures still to ship after it (a
        // re-plan for a repository added while the session runs). Materialized over the disk it
        // would take the session's work back.
        let behind = engine
            .previous()
            .is_some_and(|newest| plan.head.is_none_or(|head| head.n < newest.manifest.n));
        let head_n = plan.head.map(|h| h.n);
        let head_capture_id = plan.head.map(|h| h.capture_id.clone());
        if same_identity && (same_head || behind) {
            return Ok(CaptureReplanned {
                worktree_id,
                epoch,
                head_n,
                head_capture_id,
                files_written: 0,
                bytes_written: 0,
                files_skipped: 0,
                bytes_skipped: 0,
                removed: 0,
                unchanged: true,
                repositories: Vec::new(),
            });
        }
        engine.set_plain(plain);
        // The claim: from here this executor may hold the session's work, said on the disk
        // before the disk is touched ([`crate::unclaimed`]). A standby released with nothing
        // to save takes no claim.
        self.unclaimed
            .claim("capture re-plan")
            .map_err(|reason| ControlError::new(ControlErrorCode::PolicyDenied, reason))?;
        tracing::info!(
            repository = %self.name,
            from_worktree = %worktree_id,
            from_epoch = epoch,
            worktree = %plan.worktree_id,
            epoch = plan.epoch,
            head = ?head_n,
            "capture re-plan"
        );
        if let Some(minter) = &self.minter {
            minter.reset(plan.worktree_id, plan.epoch, plan.get_urls.clone());
        }
        let (previous, report) = match plan.head {
            Some(head) => {
                let targets = engine.materialize_targets();
                let mut manifest = Materializer::new(self.sink.as_ref(), targets)
                    .fetch_manifest(&head.manifest_key, &head.capture_id)
                    .map_err(|e| internal(&format!("capture head manifest: {e}")))?;
                // The plan's answer decides the bulk section restored here; another
                // platform's is carried on the chain, as at boot.
                let platform = engine.config().platform.clone();
                crate::boot::capture::continue_bulk(
                    &mut manifest.manifest.sections,
                    &head.manifest.sections.bulk,
                    &platform,
                );
                let report = engine
                    .materialize_delta(
                        self.sink.as_ref(),
                        &manifest.manifest,
                        MaterializeClass::All,
                    )
                    .map_err(|e| internal(&format!("capture materialize failed: {e}")))?;
                tracing::info!(
                    files = report.files,
                    bytes = report.bytes,
                    files_skipped = report.files_skipped,
                    bytes_skipped = report.bytes_skipped,
                    removed = report.removed,
                    git_packs = report.git_packs,
                    git_paths_changed = ?report.git_paths_changed,
                    fsck = ?report.fsck,
                    "capture head materialized over the disk"
                );
                // What a recovery boot on this disk binds to.
                sealant_capture::materialize::DiskState::record_capture(
                    &engine.materialize_targets().index_dir,
                    sealant_capture::materialize::MaterializedCapture {
                        capture_id: head.capture_id.clone(),
                        epoch: plan.epoch,
                        executor: terms.executor.clone(),
                    },
                )
                .map_err(|e| internal(&format!("capture materialize record: {e}")))?;
                (Some(manifest), report)
            }
            None => {
                tracing::warn!("capture chain is empty after re-plan; continuing from capture 0");
                (None, Default::default())
            }
        };
        engine
            .rebase(plan.worktree_id, plan.epoch, previous)
            .map_err(|e| internal(&format!("capture engine rebase: {e}")))?;
        // The executor a completed final flush is sealed under, as this plan names it, and
        // nothing else: a seal never carries over from the placeholder's plan to another
        // launch (cross-repo decision 5). A plan that names none seals nothing.
        engine.set_executor(terms.executor.clone());
        *self.launch.lock().unwrap_or_else(|e| e.into_inner()) = terms.executor.clone();
        // The registrar of the assigned worktree decides whether dir objects travel in
        // dir packs from the next snap on, and whether it can hold what a capture holds
        // (a final flush over a store that cannot is never complete).
        engine.set_dir_format(DirFormat::for_registrar(terms.manifest_format));
        engine.set_store_features(&terms.manifest_features);
        // A standby executor boots under a placeholder worktree, so the sources of the
        // session it is assigned arrive with this plan, not the boot's.
        sources::apply(self.sink.as_ref(), plan.sources, &self.layout)
            .map_err(|e| internal(&format!("capture sources: {e}")))?;
        // Likewise its remotes: the placeholder has none, and the repository here was built
        // by this executor, never cloned. A base (a head that carries no `.git/config`) gets
        // the ones it lacks; a head that carries one is a session's own configuration, and
        // it is authoritative (review 2026-09-28, fourth pass, #8).
        if !report.git_config && !plain {
            remotes::apply(&self.layout.working_directory, plan.remotes)
                .map_err(|e| internal(&format!("capture remotes: {e}")))?;
        }
        self.runner.shipper().reset_after_replan(head_n);
        *self.identity.lock().unwrap_or_else(|e| e.into_inner()) =
            (plan.worktree_id.to_owned(), plan.epoch);
        Ok(CaptureReplanned {
            worktree_id: plan.worktree_id.to_owned(),
            epoch: plan.epoch,
            head_n,
            head_capture_id,
            files_written: report.files,
            bytes_written: report.bytes,
            files_skipped: report.files_skipped,
            bytes_skipped: report.bytes_skipped,
            removed: report.removed,
            unchanged: false,
            repositories: Vec::new(),
        })
    }

    /// The repositories' part of a re-plan ([`Self::replan`]).
    fn replan_repositories(
        &self,
        plan: &PlanGetResponse,
        surveyed: Vec<Surveyed>,
    ) -> Vec<CaptureRepositoryReplanned> {
        let terms = PlanTerms::of(plan);
        // The ones the plan no longer names: the engine stops, the directory stays (and is the
        // main root's again when it lies under it).
        let (kept, gone): (Vec<_>, Vec<_>) = self.repositories().into_iter().partition(|r| {
            surveyed
                .iter()
                .any(|(named, _)| Path::new(&named.path) == r.root())
        });
        *lock(&self.repositories) = kept.clone();
        lock(&self.unavailable).clear();
        let mut answers: Vec<CaptureRepositoryReplanned> = gone
            .into_iter()
            .map(|repository| {
                repository.stop();
                let (worktree_id, epoch) = repository.identity();
                CaptureRepositoryReplanned {
                    name: repository.name.clone(),
                    path: repository.root().display().to_string(),
                    worktree_id,
                    epoch,
                    outcome: CaptureRepositoryOutcome::Stopped,
                    head_n: None,
                    head_capture_id: None,
                    error_code: None,
                    error: None,
                }
            })
            .collect();
        for (named, looked) in surveyed {
            let mut answer = CaptureRepositoryReplanned {
                name: named.name.clone(),
                path: named.path.clone(),
                worktree_id: named.worktree_id.clone(),
                epoch: named.epoch,
                outcome: CaptureRepositoryOutcome::Failed,
                head_n: named.head.as_ref().map(|h| h.n),
                head_capture_id: named.head.as_ref().map(|h| h.capture_id.clone()),
                error_code: None,
                error: None,
            };
            let running = kept.iter().find(|r| r.root() == Path::new(&named.path));
            let done = match (running, looked) {
                (_, Err(error)) => Err((error.code(), error.to_string())),
                (Some(repository), Ok(_)) => repository.replan_running(&named, &terms),
                (None, Ok(found)) => self.bring_in(&named, found, &terms, &mut answer),
            };
            match done {
                Ok(outcome) => answer.outcome = outcome,
                Err((code, error)) => {
                    tracing::error!(repository = %named.name, code, %error, "capture re-plan: the repository failed");
                    if code == "not_a_repository" {
                        lock(&self.unavailable).push(UnavailableRoot::of(&named, false));
                    }
                    answer.error_code = Some(code.to_owned());
                    answer.error = Some(error);
                }
            }
            answers.push(answer);
        }
        answers
    }

    /// A re-plan of a repository this engine captures already.
    fn replan_running(
        &self,
        named: &PlanRepository,
        terms: &PlanTerms,
    ) -> Result<CaptureRepositoryOutcome, (&'static str, String)> {
        let own = RootPlan {
            worktree_id: &named.worktree_id,
            epoch: named.epoch,
            head: named.head.as_ref(),
            get_urls: &named.get_urls,
            remotes: &named.remotes,
            sources: &[],
        };
        self.runner
            .with_engine_mut(|engine| {
                self.admit(engine, &own, terms, false)?;
                self.move_onto(engine, &own, terms, false)
            })
            .map(|moved| {
                if moved.unchanged {
                    CaptureRepositoryOutcome::Unchanged
                } else {
                    CaptureRepositoryOutcome::Materialised
                }
            })
            .map_err(|error| {
                let code = if error.code == ControlErrorCode::PolicyDenied {
                    "store_unfit"
                } else {
                    "restore_failed"
                };
                (code, error.message)
            })
    }

    /// Bring in a repository the plan names that no engine captures yet, beside the running
    /// session.
    fn bring_in(
        &self,
        named: &PlanRepository,
        found: OnDisk,
        terms: &PlanTerms,
        answer: &mut CaptureRepositoryReplanned,
    ) -> Result<CaptureRepositoryOutcome, (&'static str, String)> {
        let failed = |error: RepositoryError| (error.code(), error.to_string());
        // From here this executor may hold the session's work ([`crate::unclaimed`]).
        self.unclaimed
            .claim("a repository of the session")
            .map_err(|reason| failed(RepositoryError::Restore(reason)))?;
        let opener = self.opener.as_ref().ok_or_else(|| {
            failed(RepositoryError::Restore(
                "this executor's boot kept no way to open a repository".to_owned(),
            ))
        })?;
        let boot = opener.open(named, found, terms).map_err(failed)?;
        let resumed = boot.resumed;
        let repository = Self::assemble(boot, &self.census);
        lock(&self.repositories).push(Arc::clone(&repository));
        // After it is in the list: a cutoff set meanwhile reached it there, or is read here.
        if let Some(at) = *lock(&self.cutoff) {
            repository.set_shutdown_cutoff(at);
        }
        if let Some(runtime) = lock(&self.runtime).upgrade() {
            repository.start_with(runtime, None);
        }
        if repository.adopted {
            // The store holds the repository from the moment the session does.
            let staged = repository
                .snap_root(CaptureKind::Checkpoint)
                .map_err(|error| ("snapshot_failed", error.message))?;
            answer.head_n = Some(staged.n);
            answer.head_capture_id = Some(staged.capture_id);
            return Ok(CaptureRepositoryOutcome::Adopted);
        }
        Ok(if resumed {
            CaptureRepositoryOutcome::Resumed
        } else {
            CaptureRepositoryOutcome::Materialised
        })
    }

    /// The plan no longer names this repository: nothing of it is snapped, shipped or kept
    /// leased any more. What was staged stays on the disk.
    fn stop(&self) {
        self.stopped.store(true, Ordering::Relaxed);
        self.runner.stop();
        tracing::warn!(
            repository = %self.name,
            pending = self.runner.staging().pending().map_or(0, |p| p.len()),
            "the plan no longer names this repository: its engine stopped, the directory is left"
        );
    }

    /// Current state.
    #[must_use]
    pub fn status(&self) -> CaptureStatusReport {
        self.report(Currency::Now)
    }

    /// The state, its currency judged as `currency` says, at its position in this executor's
    /// order (cross-repo decision 17): computed under the observation number it carries, so a
    /// later number never describes an older state. Every answer — `capture.status`, a flush's —
    /// is one of these.
    fn report(&self, currency: Currency) -> CaptureStatusReport {
        self.observer.observe(|at| {
            let launch = self
                .launch
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone();
            let own = CaptureStatusReport {
                launch,
                boot_id: Some(at.boot_id),
                boot_generation: Some(at.boot_generation),
                observation: Some(at.observation),
                ..self.observed(currency)
            };
            self.with_repositories(own, currency)
        })
    }

    /// The main root's report `own` with the session's repositories: each root's own beside it,
    /// what is left summed, and complete only when every root is.
    fn with_repositories(
        &self,
        own: CaptureStatusReport,
        currency: Currency,
    ) -> CaptureStatusReport {
        let repositories = self.repositories();
        let unavailable = lock(&self.unavailable).clone();
        if repositories.is_empty() && unavailable.is_empty() {
            return own;
        }
        let mut roots = vec![CaptureRootStatus {
            name: self.name.clone(),
            path: self.root().display().to_string(),
            status: own.clone(),
        }];
        roots.extend(repositories.iter().map(|repository| CaptureRootStatus {
            name: repository.name.clone(),
            path: repository.root().display().to_string(),
            status: repository.report(currency),
        }));
        let mut total = own;
        for root in &roots[1..] {
            let status = &root.status;
            total.pending += status.pending;
            total.pending_bulk += status.pending_bulk;
            total.pending_bytes += status.pending_bytes;
            total.staged_bytes += status.staged_bytes;
            total.bulk_building |= status.bulk_building;
            total.repairing |= status.repairing;
            for class in &status.refused {
                if !total.refused.contains(class) {
                    total.refused.push(*class);
                }
            }
            if total.complete && !status.complete {
                total.complete = false;
                total
                    .incomplete_reason
                    .clone_from(&status.incomplete_reason);
            }
        }
        for root in unavailable {
            let reason = if root.holds_work {
                "unavailable"
            } else {
                "not_a_repository"
            };
            if root.holds_work && total.complete {
                total.complete = false;
                total.incomplete_reason = Some(reason.to_owned());
            }
            roots.push(CaptureRootStatus {
                name: root.name,
                path: root.path.display().to_string(),
                status: without_engine(root.worktree_id, root.epoch, reason),
            });
        }
        total.roots = roots;
        total
    }

    /// [`Self::report`]'s content. Takes no position and waits for no engine.
    fn observed(&self, currency: Currency) -> CaptureStatusReport {
        // The final flush's outcome first, then the queue: a flush sets its outcome once it has
        // shipped, so the queue read after it is at least as new. Read the other way round, a
        // queue read while the flush ran met the outcome it set on its way out, and the report
        // said `pending` between `in-progress` and `complete`.
        let outcome = *self.final_outcome.lock().unwrap_or_else(|e| e.into_inner());
        let ship = self.runner.shipper().status.snapshot();
        let staging = self.runner.staging();
        let queued = staging.pending().unwrap_or_default();
        let pending = queued.len() as u64;
        let pending_bulk = queued
            .iter()
            .filter(|e| e.class == Some(Class::Bulk))
            .count() as u64;
        // A bulk build in progress has staged packs no queued capture lists yet: they are on
        // this disk only, and a drain that read `pending_bytes` 0 mid-build stopped too early.
        let cadence = self.runner.snapshot();
        let bulk_building = cadence.bulk_running || cadence.bulk_in_progress;
        let pending_bytes = staging.pending_bytes(&queued)
            + if bulk_building {
                staging.unqueued_bytes(&queued).unwrap_or(0)
            } else {
                0
            };
        let staged_bytes = staging.staged_bytes().unwrap_or(0);
        let last = self.last_snap_unix_ms.load(Ordering::Relaxed);
        let (worktree_id, epoch) = self.identity();
        // Each class's snaps: a class whose last snap failed has changes on this disk only.
        let (small_health, bulk_health) = self.runner.snap_health();
        let captures_bulk = self.runner.captures_bulk();
        let snap_failing = small_health.failing() || (captures_bulk && bulk_health.failing());
        let snaps: Vec<CaptureClassSnaps> = [
            (CaptureClass::Small, small_health),
            (CaptureClass::Bulk, bulk_health),
        ]
        .into_iter()
        .filter(|(class, _)| *class == CaptureClass::Small || captures_bulk)
        .map(|(class, health)| CaptureClassSnaps {
            class,
            snaps_failed: health.failed,
            last_snap_error: health.last_error,
            snap_failing_since_unix_ms: health.failing_since.map(|at| {
                at.duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis() as u64)
            }),
        })
        .collect();
        // Complete only after a final flush stopped every writer and snapped both classes, and
        // only once everything is registered: nothing pending or being built, the lease not
        // fenced, no class whose last snap failed.
        let incomplete_reason = match outcome {
            FinalOutcome::NotRun => Some("not-final"),
            FinalOutcome::Running => Some("in-progress"),
            FinalOutcome::Incomplete(reason) => Some(reason),
            // Nothing of a session's: complete once nothing is left queued (the queue was
            // dropped; one that could not be is pending, and says so).
            FinalOutcome::NothingToSave if pending > 0 => Some("pending"),
            FinalOutcome::NothingToSave => None,
            FinalOutcome::Snapped { .. } if ship.fenced => Some("fenced"),
            FinalOutcome::Snapped { .. } if snap_failing => Some("snapshot-failed"),
            FinalOutcome::Snapped { shipping } if pending > 0 => {
                Some(shipping.unwrap_or("pending"))
            }
            // A capture staged after the final one (a turn boundary): the chain no longer ends
            // on the final capture until the next final flush seals it.
            FinalOutcome::Snapped { .. } if !self.runner.chain_sealed() => Some("pending"),
            // A capture being built after the final one: staged, not queued yet.
            FinalOutcome::Snapped { .. } if bulk_building => Some("pending"),
            // Everything registered, but not the capture that seals the completed flush on the
            // chain (the flush returned at its deadline before it could stage it): the final
            // flush asked again stages it.
            FinalOutcome::Snapped { .. } if !self.runner.final_sealed() => Some("sealing"),
            // Complete means current (cross-repo decision 7): a change the watcher delivered
            // after the flush's first snap, an overflow, a class that polls, a repair asked
            // for, a bulk build paused mid-way — anything that makes a final flush asked again
            // snap again — and what is on this disk is no longer all in the store. The same
            // predicate the repeated final flush decides by; it snaps and answers complete.
            FinalOutcome::Snapped { .. } if !self.runner.final_is_current_as_snapped() => {
                Some("changed")
            }
            // Nothing seen changed, but a class polls (a directory it could not watch, an
            // overflow): read after the flush that snapped it, whether it is still as that
            // flush captured it is unknown until a final flush asked again snaps it.
            FinalOutcome::Snapped { .. }
                if currency == Currency::Now && !self.runner.every_class_watched() =>
            {
                Some("unwatched")
            }
            FinalOutcome::Snapped { .. } => None,
        };
        let reads = self.reads.current();
        let refusal = self.runner.shipper().register_refusal();
        CaptureStatusReport {
            epoch,
            worktree_id,
            head_n: ship.head_n,
            pending,
            staged_bytes,
            uploaded_objects: ship.uploaded_objects,
            uploaded_bytes: ship.uploaded_bytes,
            registered: ship.registered,
            fenced: ship.fenced,
            paused: self.paused.load(Ordering::Relaxed),
            last_snap_unix_ms: (last != 0).then_some(last),
            refused: [
                ship.refused_small.then_some(CaptureClass::Small),
                ship.refused_bulk.then_some(CaptureClass::Bulk),
            ]
            .into_iter()
            .flatten()
            .collect(),
            pending_bulk,
            pending_bytes,
            complete: incomplete_reason.is_none(),
            incomplete_reason: incomplete_reason.map(str::to_owned),
            unreadable: Some(reads.unreadable),
            carried: Some(reads.carried),
            unreadable_paths: reads.paths,
            register_refused: refusal.as_ref().map(|r| r.reason.clone()),
            register_refused_n: refusal.as_ref().map(|r| r.n),
            register_missing: refusal
                .map(|r| r.missing.into_iter().take(20).collect())
                .unwrap_or_default(),
            register_refusals: Some(ship.register_refusals),
            repairing: ship.repair_pending,
            bulk_building,
            snaps,
            launch: None,
            boot_id: None,
            boot_generation: None,
            observation: None,
            overdue: overdue(),
            owner_map: self.owner_map,
            roots: Vec::new(),
        }
    }

    /// The cadence runner (its counters, a manual signal).
    #[must_use]
    pub fn runner(&self) -> &CadenceRunner {
        &self.runner
    }

    /// Where the engine's schedules and its flushes' deadlines read the time: the real clock, or
    /// a test's manual one.
    #[must_use]
    pub fn clock(&self) -> &sealant_capture::Clock {
        self.runner.clock()
    }

    /// The lease epoch.
    #[must_use]
    pub fn lease_epoch(&self) -> LeaseEpochReport {
        let (worktree_id, epoch) = self.identity();
        LeaseEpochReport {
            epoch,
            worktree_id,
            fenced: self.runner.shipper().is_fenced(),
        }
    }
}

#[cfg(test)]
mod repository_tests;

#[cfg(test)]
mod tests {
    use sealant_process::CommandGateExt;
    use std::path::Path;
    use std::process::Command as Proc;
    use std::time::Instant;

    use sealant_capture::registrar::{HeadInfo, PlanRemote, PlanSource};
    use sealant_capture::sink::BlobSource;
    use sealant_capture::{
        BlobSink, CaptureConfig, CaptureEngine, CaptureKind as EngineKind, Class, Clock,
        InMemoryRegistrar, LocalDir, ManualClock, Materializer, SnapRequest,
    };
    use sealant_protocol::{
        CaptureFlushKind, Command, CommandResult, ControlRequest, RequestId, ResponseOutcome,
    };
    use sealant_runtime_core::{RuntimeConfig, new_runtime_id};
    use sha2::{Digest, Sha256};

    use super::*;
    use crate::boot::capture::boot_from;
    use crate::boot::config::CaptureSourceConfig;
    use crate::shutdown::ShutdownSignal;

    fn git(root: &Path, args: &[&str]) {
        let out = Proc::new("git")
            .current_dir(root)
            .env("GIT_OPTIONAL_LOCKS", "0")
            .args(args)
            .stdin(std::process::Stdio::null())
            .output_gated()
            .expect("git");
        assert!(out.status.success(), "git {args:?}");
    }

    /// The executor the test registrar's token is scoped to (a test engine seals under it only
    /// when its configuration names it).
    const EXECUTOR: &str = "exec-hooks";

    fn boot(base: &Path) -> (CaptureBoot, Arc<InMemoryRegistrar>) {
        boot_with(base, |store| store)
    }

    /// [`boot`] over the sink `wrap` makes of the local store.
    fn boot_with(
        base: &Path,
        wrap: impl FnOnce(Arc<dyn BlobSink>) -> Arc<dyn BlobSink>,
    ) -> (CaptureBoot, Arc<InMemoryRegistrar>) {
        boot_tuned(base, wrap, |_| {})
    }

    /// [`boot_with`], its engine's configuration as `tune` leaves it.
    fn boot_tuned(
        base: &Path,
        wrap: impl FnOnce(Arc<dyn BlobSink>) -> Arc<dyn BlobSink>,
        tune: impl FnOnce(&mut CaptureConfig),
    ) -> (CaptureBoot, Arc<InMemoryRegistrar>) {
        let root = base.join("ws");
        std::fs::create_dir_all(root.join("src")).unwrap();
        git(&root, &["init", "-q", "-b", "main"]);
        git(&root, &["config", "user.email", "t@t"]);
        git(&root, &["config", "user.name", "t"]);
        std::fs::write(root.join("src/lib.rs"), "pub fn f() {}\n").unwrap();
        git(&root, &["add", "-A"]);
        git(&root, &["commit", "-q", "-m", "one"]);
        let registrar =
            Arc::new(InMemoryRegistrar::new("wt-hooks", 1, None).with_executor(EXECUTOR));
        let sink = wrap(Arc::new(LocalDir::new(&base.join("store")).unwrap()));
        let mut config = CaptureConfig::new("wt-hooks", 1, &root);
        tune(&mut config);
        let engine = CaptureEngine::open(config, None).unwrap();
        let dyn_registrar: Arc<dyn Registrar> = registrar.clone();
        (
            CaptureBoot {
                engine,
                sink,
                registrar: dyn_registrar,
                minter: None,
                worktree_id: "wt-hooks".to_owned(),
                epoch: 1,
                layout: SourceLayout {
                    workspace_root: base.to_path_buf(),
                    working_directory: root.clone(),
                    staging_dir: root.join(".sealantd/capture"),
                },
                resumed: false,
                session: Default::default(),
            },
            registrar,
        )
    }

    /// A store that refuses every PUT (403, not retried) until `opens` on `clock`, then takes
    /// them: an upload that cannot finish before then, whatever a flush does meanwhile.
    struct Gate {
        inner: Arc<dyn BlobSink>,
        opens: Instant,
        clock: Clock,
    }

    impl BlobSink for Gate {
        fn put_if_absent(
            &self,
            key: &str,
            source: BlobSource<'_>,
        ) -> Result<sealant_capture::sink::PutOutcome, sealant_capture::sink::SinkError> {
            if self.clock.now() < self.opens {
                return Err(sealant_capture::sink::SinkError::Http {
                    method: "PUT",
                    key: key.to_owned(),
                    status: 403,
                });
            }
            self.inner.put_if_absent(key, source)
        }

        fn get(&self, key: &str) -> Result<Vec<u8>, sealant_capture::sink::SinkError> {
            self.inner.get(key)
        }

        fn exists(&self, key: &str) -> Result<bool, sealant_capture::sink::SinkError> {
            self.inner.exists(key)
        }
    }

    /// The most a test moves a manual clock while it waits for one request ([`on_clock`]).
    const CLOCK_LIMIT: Duration = Duration::from_secs(600);

    /// [`boot_tuned`] on `manual`: the engine's schedules and its flushes' deadlines read it.
    fn boot_on_clock(
        base: &Path,
        manual: &ManualClock,
        wrap: impl FnOnce(Arc<dyn BlobSink>) -> Arc<dyn BlobSink>,
        tune: impl FnOnce(&mut CaptureConfig),
    ) -> (CaptureBoot, Arc<InMemoryRegistrar>) {
        boot_tuned(base, wrap, |config| {
            config.clock = manual.clock();
            tune(config);
        })
    }

    /// `request` dispatched on `runtime`, as a task of its own.
    fn dispatch(
        runtime: &Arc<Runtime>,
        request: ControlRequest,
    ) -> impl std::future::Future<Output = sealant_protocol::ControlResponse> + Send + 'static {
        let runtime = Arc::clone(runtime);
        async move { runtime.dispatch(request).await }
    }

    /// A final flush on `runtime` ([`Runtime::final_flush`]), as a task of its own.
    fn final_flush(
        runtime: &Arc<Runtime>,
        grace_ms: u64,
    ) -> impl std::future::Future<Output = CaptureStatusReport> + Send + 'static {
        let runtime = Arc::clone(runtime);
        async move { runtime.final_flush(None, Some(grace_ms)).await.unwrap() }
    }

    /// Run `request` (a flush) while moving `manual`: once the flush entered the clock (it waits
    /// on it from then on), settle and move to the next time a thread waits for, until the flush
    /// left the clock or the request ended. Returns its outcome and how long it took in virtual
    /// time. Nothing moves the clock before the flush entered it (the quiesce, a request that
    /// never reaches a flush), nor after it left.
    async fn on_clock<T: Send + 'static>(
        manual: &ManualClock,
        request: impl std::future::Future<Output = T> + Send + 'static,
    ) -> (T, Duration) {
        let entries = manual.entries();
        let start = manual.now();
        let task = tokio::spawn(request);
        let clock = manual.clone();
        let (task, took) = tokio::task::spawn_blocking(move || {
            let limit = start + CLOCK_LIMIT;
            loop {
                if task.is_finished() {
                    return (task, clock.now() - start);
                }
                if clock.entries() == entries {
                    std::thread::sleep(Duration::from_millis(1));
                    continue;
                }
                clock.settle();
                if clock.entered() == 0 {
                    return (task, clock.now() - start);
                }
                assert!(
                    clock.now() < limit,
                    "the request did not finish in {CLOCK_LIMIT:?} of the clock"
                );
                clock.advance_next(limit);
            }
        })
        .await
        .unwrap();
        (task.await.unwrap(), took)
    }

    /// Move `manual` once: to the next time a thread waits for, or to `limit` when that is
    /// sooner ([`ManualClock::advance_next`]).
    fn step(manual: &ManualClock, limit: Instant) {
        tokio::task::block_in_place(|| manual.advance_next(limit));
    }

    fn flush_report(resp: sealant_protocol::ControlResponse) -> CaptureStatusReport {
        let ResponseOutcome::Ok {
            result: Some(CommandResult::CaptureStatus(report)),
        } = resp.outcome
        else {
            panic!("capture.flush: {:?}", resp.outcome);
        };
        *report
    }

    /// The daemon used to clamp every flush's deadline to its shutdown grace (10 s, never
    /// configured), so a flush the caller gave 30 s ended at 10 s with the capture still staged.
    /// Here the store takes nothing for 11 s: a suspend flush with a 30 s deadline keeps going
    /// past 10 s and returns with the capture registered, under the default grace.
    ///
    /// On a manual clock (sealantd#164): the store opens, the flush's retries and its deadline
    /// are all in virtual time, so the flush returns at the first retry at or after 11 s
    /// whatever CPU the test gets.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_flush_deadline_is_honoured_past_the_ten_second_grace() {
        let tmp = tempfile::tempdir().unwrap();
        let manual = ManualClock::new();
        let opens = manual.now() + Duration::from_millis(11_000);
        let clock = manual.clock();
        let (boot, registrar) = boot_on_clock(
            tmp.path(),
            &manual,
            |inner| {
                Arc::new(Gate {
                    inner,
                    opens,
                    clock,
                })
            },
            |_| {},
        );
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = tmp.path().join("ws");
        assert_eq!(config.shutdown_grace_ms, 10_000, "the default grace");
        let runtime = Runtime::new(
            config.clone(),
            Arc::new(ShutdownSignal::new(config.shutdown_grace_ms)),
        );
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));

        let (resp, took) = on_clock(
            &manual,
            dispatch(
                &runtime,
                ControlRequest::new(
                    RequestId::new("r1"),
                    Command::CaptureFlush {
                        kind: CaptureFlushKind::Suspend,
                        deadline_ms: Some(30_000),
                        grace_ms: None,
                    },
                ),
            ),
        )
        .await;
        let report = flush_report(resp);
        assert!(manual.now() >= opens, "returned once the store took it");
        assert!(
            took > Duration::from_millis(10_500),
            "past the old clamp: {took:?}"
        );
        assert!(took < Duration::from_secs(25), "{took:?}");
        // Exactly: the store refuses each try at once, and the flush tries again every 200 ms
        // (`RetryPolicy::backoff`) until it opens at 11 s.
        assert_eq!(
            took,
            Duration::from_secs(11),
            "the first try once it opened"
        );
        assert_eq!(report.pending, 0, "{report:?}");
        assert_eq!(report.pending_bytes, 0, "{report:?}");
        assert_eq!(registrar.chain().len(), 1);
    }

    /// Without a deadline a suspend flush is bounded by the shutdown grace, as it always was
    /// (here configured to 2 s), and reports what is left, `pending_bytes` included. A final
    /// flush without a deadline is bounded by nothing: it snaps the bulk class too and returns
    /// once everything is registered, however long the store refuses.
    ///
    /// The grace has to hold the suspend flush's snap and its first refused pass: a pass that
    /// ends past the grace answers with its error (on a loaded runner a 300 ms grace was spent
    /// before the pass ended, and the flush answered the store's 403). The store opens well
    /// after the grace.
    ///
    /// On a manual clock (sealantd#162: the grace ran out in real time during a slow snap and
    /// the flush answered the store's 403): the grace, the store opening and the retries are in
    /// virtual time, where the snap and every refused pass take none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn without_a_deadline_suspend_takes_the_grace_and_final_takes_what_it_needs() {
        let tmp = tempfile::tempdir().unwrap();
        let manual = ManualClock::new();
        let opens = manual.now() + Duration::from_secs(6);
        let clock = manual.clock();
        let (boot, registrar) = boot_on_clock(
            tmp.path(),
            &manual,
            |inner| {
                Arc::new(Gate {
                    inner,
                    opens,
                    clock,
                })
            },
            |_| {},
        );
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = tmp.path().join("ws");
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(2_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        // Started, as every boot does: a runner that watches nothing cannot say the disk is
        // still as its final flush captured it, and never answers complete.
        capture.start_without_harness(runtime.clone());

        let (resp, took) = on_clock(
            &manual,
            dispatch(
                &runtime,
                ControlRequest::new(
                    RequestId::new("r1"),
                    Command::CaptureFlush {
                        kind: CaptureFlushKind::Suspend,
                        deadline_ms: None,
                        grace_ms: None,
                    },
                ),
            ),
        )
        .await;
        let report = flush_report(resp);
        assert!(
            took < Duration::from_millis(4_500),
            "the grace bounds it: {took:?}"
        );
        assert_eq!(took, Duration::from_secs(2), "the grace, exactly");
        assert!(manual.now() < opens, "the store still refuses");
        assert_eq!(report.pending, 1, "{report:?}");
        assert_eq!(report.pending_bulk, 0, "{report:?}");
        assert!(report.pending_bytes > 0, "{report:?}");
        assert!(!report.complete);
        assert_eq!(report.incomplete_reason.as_deref(), Some("not-final"));
        assert_eq!(capture.status().pending_bytes, report.pending_bytes);
        assert!(registrar.chain().is_empty());

        let (resp, took) = on_clock(
            &manual,
            dispatch(
                &runtime,
                ControlRequest::new(
                    RequestId::new("r2"),
                    Command::CaptureFlush {
                        kind: CaptureFlushKind::Final,
                        deadline_ms: None,
                        grace_ms: None,
                    },
                ),
            ),
        )
        .await;
        let report = flush_report(resp);
        assert!(manual.now() >= opens);
        // Exactly: refused at 2 s, it tries again after 400 ms, doubling (`RetryPolicy`): at
        // 2.4, 3.2 and 4.8 s, still refused, then at 8 s, after the store opened at 6 s.
        assert_eq!(took, Duration::from_secs(6), "the first try once it opened");
        assert_eq!(
            (report.pending, report.pending_bulk, report.pending_bytes),
            (0, 0, 0),
            "{report:?}"
        );
        assert!(report.refused.is_empty());
        assert!(report.complete, "{report:?}");
        let chain = registrar.chain();
        assert_eq!(chain.last().unwrap().manifest.kind, EngineKind::Final);
        assert!(
            chain
                .last()
                .unwrap()
                .manifest
                .sections
                .bulk
                .section()
                .is_some(),
            "the final flush snapped and shipped the bulk class"
        );
        assert!(chain.iter().any(|h| h.manifest.kind == EngineKind::Final));
    }

    fn wait_chain(registrar: &InMemoryRegistrar, n: usize) -> Vec<HeadInfo> {
        let start = Instant::now();
        loop {
            let chain = registrar.chain();
            if chain.len() >= n {
                return chain;
            }
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "chain reaches {n}"
            );
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    /// `capture.now {kind: turn}`, `capture.flush`, `runtime.gracefulShutdown` and the signal
    /// listener's `final_flush` each force a small-class snap ahead of the timers (the tree
    /// is quiet throughout: no scheduled snap would fire).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn control_hooks_force_a_small_snap_ahead_of_the_timers() {
        let tmp = tempfile::tempdir().unwrap();
        let (boot, registrar) = boot(tmp.path());
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = tmp.path().join("ws");
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(5_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        capture.start(runtime.clone(), ProcessId::new("p-harness"));
        let before = capture.runner().snapshot();
        assert_eq!(before.small_snaps, 0);

        // Turn boundary: staged now, shipped by the worker.
        let resp = runtime
            .dispatch(ControlRequest::new(
                RequestId::new("r1"),
                Command::CaptureNow {
                    kind: CaptureKind::Turn,
                },
            ))
            .await;
        let ResponseOutcome::Ok {
            result: Some(CommandResult::CaptureStaged(staged)),
        } = resp.outcome
        else {
            panic!("capture.now: {:?}", resp.outcome);
        };
        assert_eq!(staged.kind, CaptureKind::Turn);
        assert!(!staged.unchanged);
        let chain = wait_chain(&registrar, 1);
        assert_eq!(chain[0].manifest.kind, EngineKind::Turn);
        assert_eq!(capture.runner().snapshot().forced, 1);

        // Flush: a suspend snap, then everything pending registered before it returns.
        let resp = runtime
            .dispatch(ControlRequest::new(
                RequestId::new("r2"),
                Command::CaptureFlush {
                    kind: CaptureFlushKind::Suspend,
                    deadline_ms: None,
                    grace_ms: None,
                },
            ))
            .await;
        let ResponseOutcome::Ok {
            result: Some(CommandResult::CaptureStatus(report)),
        } = resp.outcome
        else {
            panic!("capture.flush: {:?}", resp.outcome);
        };
        assert_eq!(report.pending, 0);
        assert_eq!(report.pending_bulk, 0);
        let chain = registrar.chain();
        assert_eq!(chain.len(), 2);
        assert_eq!(chain[1].manifest.kind, EngineKind::Suspend);

        // The signal listener's path (SIGTERM / SIGINT): a final snap, and a bulk snap — the
        // bulk class had never been captured, so the chain now records it (empty here) — both
        // registered before the flush returns.
        let report = runtime
            .final_flush(None, None)
            .await
            .expect("a capture engine");
        assert!(report.complete, "{report:?}");
        assert_eq!(report.incomplete_reason, None);
        let chain = registrar.chain();
        assert_eq!(chain.len(), 4);
        assert_eq!(chain[2].manifest.kind, EngineKind::Final);
        assert_eq!(
            chain[3].manifest.kind,
            EngineKind::Final,
            "a final flush's bulk snap is a final one"
        );
        assert!(chain[3].manifest.sections.bulk.section().is_some());
        assert!(capture.runner().staging().pending().unwrap().is_empty());

        // `runtime.gracefulShutdown` flushes before requesting the shutdown: the same final
        // flush again, over a disk nothing changed since, so it stages nothing.
        let resp = runtime
            .dispatch(ControlRequest::new(
                RequestId::new("r3"),
                Command::RuntimeGracefulShutdown {
                    grace_millis: Some(1_000),
                },
            ))
            .await;
        assert!(matches!(
            resp.outcome,
            ResponseOutcome::Ok {
                result: Some(CommandResult::ShutdownAccepted(_))
            }
        ));
        assert_eq!(
            registrar.chain().len(),
            4,
            "a final flush over a final capture of an unchanged disk stages nothing"
        );
        assert!(capture.status().complete);
        // Both classes are watched (the bulk class with no bulk directory yet), so the repeat
        // final flush snaps nothing at all: three forced snaps (turn, suspend, final).
        let snap = capture.runner().snapshot();
        assert_eq!(snap.forced, 3, "{snap:?}");
        assert_eq!(snap.small_snaps, 3, "no scheduled snap fired: {snap:?}");
    }

    /// A class the registrar refused for the session's byte quota is named in `capture.status`,
    /// and a re-plan lifts it (the refusal belonged to the previous epoch).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn capture_status_names_the_refused_classes() {
        let tmp = tempfile::tempdir().unwrap();
        let (boot, _registrar) = boot(tmp.path());
        let capture = CaptureRuntime::new(boot);
        assert!(capture.status().refused.is_empty());

        capture
            .runner()
            .shipper()
            .status
            .refused_bulk
            .store(true, Ordering::Relaxed);
        assert_eq!(capture.status().refused, vec![CaptureClass::Bulk]);

        capture.runner().shipper().reset_after_replan(Some(0));
        assert!(capture.status().refused.is_empty());

        // Register refusals (422 `missing-objects` / `unrestorable`) and a capture waiting to be
        // rebuilt from disk are reported too.
        let status = capture.status();
        assert_eq!(status.register_refusals, Some(0));
        assert!(!status.repairing);
        assert_eq!(status.register_refused, None);
        let ship = &capture.runner().shipper().status;
        ship.register_refusals.store(2, Ordering::Relaxed);
        ship.repair_pending.store(true, Ordering::Relaxed);
        let status = capture.status();
        assert_eq!(status.register_refusals, Some(2));
        assert!(status.repairing);
    }

    /// What the last snap could not read is in `capture.status`: how many paths, how many were
    /// carried, and their names; a later snap that reads everything clears it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn capture_status_counts_unreadable_and_carried_paths() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let (boot, _registrar) = boot(tmp.path());
        let root = boot.layout.working_directory.clone();
        let probe = tmp.path().join("probe");
        std::fs::write(&probe, b"p").unwrap();
        std::fs::set_permissions(&probe, std::fs::Permissions::from_mode(0o000)).unwrap();
        if std::fs::File::open(&probe).is_ok() {
            eprintln!("skipped: permission bits do not bind this process");
            return;
        }
        std::fs::create_dir_all(root.join("notes")).unwrap();
        std::fs::write(root.join("notes/n.md"), "work\n").unwrap();
        let capture = CaptureRuntime::new(boot);
        assert_eq!(capture.status().unreadable, Some(0));
        capture.snap(CaptureKind::Turn).unwrap();

        let notes = root.join("notes");
        std::fs::set_permissions(&notes, std::fs::Permissions::from_mode(0o000)).unwrap();
        let snapped = capture.snap(CaptureKind::Turn);
        std::fs::set_permissions(&notes, std::fs::Permissions::from_mode(0o755)).unwrap();
        snapped.unwrap();
        let status = capture.status();
        assert_eq!(status.unreadable, Some(1), "{status:?}");
        assert_eq!(status.carried, Some(1), "{status:?}");
        assert_eq!(status.unreadable_paths, vec!["tree/notes".to_owned()]);

        capture.snap(CaptureKind::Turn).unwrap();
        let status = capture.status();
        assert_eq!((status.unreadable, status.carried), (Some(0), Some(0)));
        assert!(status.unreadable_paths.is_empty());
    }

    /// Docker end to end, round 3: every automatic snap failed for the rest of the session and
    /// every suspend flush was refused, while `capture.status` read `pending 0`, `unreadable 0`,
    /// and nothing surfaced it. A snap that fails for any reason is now in `snaps` — counted,
    /// its error and the moment the class started failing kept until one succeeds — and an
    /// executor whose class's last snap failed is not `complete`, even after a final flush.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn capture_status_reports_a_class_whose_snaps_fail() {
        let tmp = tempfile::tempdir().unwrap();
        let (boot, _registrar) = boot(tmp.path());
        let root = boot.layout.working_directory.clone();
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = root.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(2_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        // Started, as every boot does: a runner that watches nothing cannot say the disk is
        // still as its final flush captured it, and never answers complete.
        capture.start_without_harness(runtime.clone());
        let small = |status: &CaptureStatusReport| {
            status
                .snaps
                .iter()
                .find(|s| s.class == CaptureClass::Small)
                .cloned()
                .expect("the small class is reported")
        };
        let status = capture.status();
        assert_eq!(small(&status).snaps_failed, 0, "{status:?}");
        assert_eq!(small(&status).last_snap_error, None);
        assert!(status.snaps.iter().any(|s| s.class == CaptureClass::Bulk));

        // Something every snap of the class trips over (here the repository itself).
        let head = std::fs::read(root.join(".git/HEAD")).unwrap();
        std::fs::write(root.join(".git/HEAD"), "not a ref\n").unwrap();
        let before = now_unix_ms();
        assert!(capture.snap(CaptureKind::Turn).is_err());
        assert!(capture.snap(CaptureKind::Turn).is_err());
        let status = capture.status();
        let failing = small(&status);
        assert_eq!(failing.snaps_failed, 2, "{status:?}");
        assert!(failing.last_snap_error.is_some(), "{status:?}");
        let since = failing.snap_failing_since_unix_ms.expect("failing since");
        assert!(since >= before, "{since} {before}");
        assert!(!status.complete);

        // A final flush over it is incomplete, and says why.
        let report = runtime.final_flush(None, Some(2_000)).await.unwrap();
        assert!(!report.complete, "{report:?}");
        assert_eq!(report.incomplete_reason.as_deref(), Some("snapshot-failed"));
        assert_eq!(small(&report).snaps_failed, 3, "{report:?}");

        // Once a snap succeeds, the class is healthy again; the count stays. The watcher
        // delivers the repair first: a final flush that raced it answered `changed`.
        std::fs::write(root.join(".git/HEAD"), &head).unwrap();
        watcher_saw_small_change(&capture).await;
        let report = runtime.final_flush(None, Some(2_000)).await.unwrap();
        assert!(report.complete, "{report:?}");
        let healthy = small(&report);
        assert_eq!(healthy.snaps_failed, 3, "{report:?}");
        assert_eq!(healthy.last_snap_error, None);
        assert_eq!(healthy.snap_failing_since_unix_ms, None);

        // A snap that fails after the final flush was complete takes `complete` back.
        std::fs::write(root.join(".git/HEAD"), "not a ref\n").unwrap();
        assert!(capture.snap(CaptureKind::Turn).is_err());
        let status = capture.status();
        assert!(!status.complete, "{status:?}");
        assert_eq!(status.incomplete_reason.as_deref(), Some("snapshot-failed"));
        std::fs::write(root.join(".git/HEAD"), &head).unwrap();
    }

    /// A bulk build in progress has staged packs no queued capture lists: `capture.status`
    /// says a build is running and counts those bytes, so a drain never reads "nothing pending"
    /// mid-build (Docker end to end: `pending 0 / pending_bulk 0` with 463 MB staged).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn capture_status_reports_a_bulk_build_in_progress() {
        use std::sync::atomic::AtomicUsize;
        let tmp = tempfile::tempdir().unwrap();
        let (boot, _registrar) = boot(tmp.path());
        let root = boot.layout.working_directory.clone();
        std::fs::write(root.join(".gitignore"), "node_modules/\n").unwrap();
        for p in 0..20 {
            let dir = root.join(format!("node_modules/pkg{p}"));
            std::fs::create_dir_all(&dir).unwrap();
            for f in 0..20 {
                std::fs::write(
                    dir.join(format!("m{f}.js")),
                    format!("module.exports = [{p}, {f}];\n").repeat(200),
                )
                .unwrap();
            }
        }
        let capture = CaptureRuntime::new(boot);
        capture.snap(CaptureKind::Turn).unwrap();
        capture.runner().shipper().ship_pending().unwrap();
        let idle = capture.status();
        assert!(!idle.bulk_building, "{idle:?}");
        assert_eq!((idle.pending, idle.pending_bytes), (0, 0));

        // A bulk build that yields part-way (a small capture wanted the engine).
        let calls = AtomicUsize::new(0);
        let outcome = capture.runner().with_engine_mut(|engine| {
            engine.snap_preemptible(
                SnapRequest {
                    kind: EngineKind::Auto,
                    class: Class::Bulk,
                    seq: 99,
                },
                &|| calls.fetch_add(1, Ordering::SeqCst) > 100,
            )
        });
        assert!(
            matches!(outcome, Ok(sealant_capture::SnapOutcome::Preempted)),
            "{outcome:?}"
        );
        let status = capture.status();
        assert!(status.bulk_building, "{status:?}");
        assert_eq!(
            (status.pending, status.pending_bulk),
            (0, 0),
            "not queued yet"
        );
        assert!(
            status.pending_bytes > 0,
            "what the build staged is counted: {status:?}"
        );
    }

    /// A path no capture has read yet that cannot be read now has nothing to carry: an automatic
    /// snap leaves it out, and `capture.status` counts it (not carried) so the control plane can
    /// name it; the next snap that can read it captures it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn capture_status_counts_a_never_captured_unreadable_path() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let (boot, registrar) = boot(tmp.path());
        let root = boot.layout.working_directory.clone();
        let probe = tmp.path().join("probe");
        std::fs::write(&probe, b"p").unwrap();
        std::fs::set_permissions(&probe, std::fs::Permissions::from_mode(0o000)).unwrap();
        if std::fs::File::open(&probe).is_ok() {
            eprintln!("skipped: permission bits do not bind this process");
            return;
        }
        let fresh = root.join("fresh.md");
        std::fs::write(&fresh, "never read yet\n").unwrap();
        std::fs::set_permissions(&fresh, std::fs::Permissions::from_mode(0o000)).unwrap();
        let capture = CaptureRuntime::new(boot);
        let snapped = capture.snap(CaptureKind::Turn);
        std::fs::set_permissions(&fresh, std::fs::Permissions::from_mode(0o644)).unwrap();
        snapped.expect("an automatic capture does not fail on it");
        let status = capture.status();
        assert_eq!(status.unreadable, Some(1), "{status:?}");
        assert_eq!(status.carried, Some(0), "nothing to carry: {status:?}");
        assert_eq!(status.unreadable_paths, vec!["tree/fresh.md".to_owned()]);

        capture.snap(CaptureKind::Turn).unwrap();
        let status = capture.status();
        assert_eq!(status.unreadable, Some(0), "{status:?}");
        capture.runner().shipper().ship_pending().unwrap();
        let head = registrar.head().expect("registered");
        let tree = head
            .manifest
            .sections
            .git
            .worktree_tree_id()
            .map(str::to_owned)
            .expect("a worktree tree");
        let out = Proc::new("git")
            .current_dir(&root)
            .args(["cat-file", "-p", &format!("{tree}:fresh.md")])
            .stdin(std::process::Stdio::null())
            .output_gated()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            "never read yet\n",
            "captured once it can be read"
        );
    }

    /// The standby flow end to end: the project base is captured for `wt-real` (epoch 1); a
    /// standby boots against the placeholder `standby-1` (epoch 7) and materializes that base;
    /// the session then moves the chain on (an edit, a new bulk file) and the control plane
    /// assigns the standby the real worktree; `capture.replan` fetches the plan, materializes
    /// the head as a delta, takes the identity, and the next capture continues the chain under
    /// `captures/wt-real/1/`. A second `capture.replan` changes nothing.
    /// A registrar whose `plan.get` stops answering `git_trees` once `lossy` is set: the store
    /// of the worktree a standby is assigned is one that cannot hold what a capture holds.
    struct LossyAfter {
        inner: Arc<InMemoryRegistrar>,
        lossy: std::sync::atomic::AtomicBool,
        /// The manifest feature the store stops reading once `lossy`.
        drops: &'static str,
    }

    impl Registrar for LossyAfter {
        fn plan_get(
            &self,
            req: &sealant_capture::registrar::PlanGetRequest,
        ) -> Result<sealant_capture::registrar::PlanGetResponse, sealant_capture::RegistrarError>
        {
            let mut plan = self.inner.plan_get(req)?;
            if self.lossy.load(Ordering::SeqCst) {
                plan.manifest_features.retain(|f| f != self.drops);
            }
            Ok(plan)
        }
        fn upload_urls(
            &self,
            req: &sealant_capture::registrar::UploadUrlsRequest,
        ) -> Result<sealant_capture::registrar::UploadUrlsResponse, sealant_capture::RegistrarError>
        {
            self.inner.upload_urls(req)
        }
        fn upload_complete(
            &self,
            req: &sealant_capture::registrar::UploadCompleteRequest,
        ) -> Result<
            sealant_capture::registrar::UploadCompleteResponse,
            sealant_capture::RegistrarError,
        > {
            self.inner.upload_complete(req)
        }
        fn capture_register(
            &self,
            req: &sealant_capture::registrar::RegisterRequest,
        ) -> Result<sealant_capture::registrar::RegisterResponse, sealant_capture::RegistrarError>
        {
            self.inner.capture_register(req)
        }
        fn lease_heartbeat(
            &self,
            req: &sealant_capture::registrar::HeartbeatRequest,
        ) -> Result<sealant_capture::registrar::HeartbeatResponse, sealant_capture::RegistrarError>
        {
            self.inner.lease_heartbeat(req)
        }
        fn change_summary(
            &self,
            req: &sealant_capture::registrar::ChangeSummaryRequest,
        ) -> Result<(), sealant_capture::RegistrarError> {
            self.inner.change_summary(req)
        }
    }

    /// No writer admission without full fidelity (decision 16; review 2026-09-28, fifth pass,
    /// #5), a standby included: a re-plan onto a worktree whose store cannot hold what a
    /// capture holds is refused before it touches the disk (`policy-denied`, detail reason
    /// `store-unfit`), and the standby keeps its placeholder identity — no harness is started
    /// on it. Before, the re-plan materialized the head and admitted the session's code over a
    /// store every periodic capture of it was lossy for.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replan_onto_a_store_that_cannot_hold_a_capture_is_refused() {
        replan_onto_an_unfit_store(&[], "git_trees");
    }

    /// The repository included (review 2026-09-28, tenth pass): a standby on a reftable base
    /// re-planned onto a store that does not read `ref_format` is refused the same way, before
    /// the head is materialized. Before, `ref_format` was left out of the admission gate: the
    /// re-plan materialized the head and admitted the session's code, and only its final
    /// flush said incomplete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replan_onto_a_store_that_cannot_hold_the_repository_is_refused() {
        replan_onto_an_unfit_store(&["--ref-format=reftable"], "ref_format");
    }

    /// A standby booted over a store that reads every feature, re-planned onto one that stops
    /// reading `drops` (the source repository made with `git init` and `init`): refused.
    fn replan_onto_an_unfit_store(init: &[&str], drops: &'static str) {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        std::fs::create_dir_all(&src).unwrap();
        let mut args = vec!["init", "-q", "-b", "main"];
        args.extend_from_slice(init);
        git(&src, &args);
        git(&src, &["config", "user.email", "t@t"]);
        git(&src, &["config", "user.name", "t"]);
        std::fs::write(src.join("lib.rs"), "pub fn f() {}\n").unwrap();
        git(&src, &["add", "-A"]);
        git(&src, &["commit", "-q", "-m", "one"]);
        let sink: Arc<dyn BlobSink> = Arc::new(LocalDir::new(&tmp.path().join("store")).unwrap());
        let inner = Arc::new(InMemoryRegistrar::new("wt-real", 1, None));
        let registrar = Arc::new(LossyAfter {
            inner: inner.clone(),
            lossy: std::sync::atomic::AtomicBool::new(false),
            drops,
        });
        let dyn_registrar: Arc<dyn Registrar> = registrar.clone();
        let mut source = CaptureEngine::open(CaptureConfig::new("wt-real", 1, &src), None).unwrap();
        let shipper = source.shipper(sink.clone(), dyn_registrar.clone());
        source
            .snap(SnapRequest {
                kind: EngineKind::Checkpoint,
                class: Class::Small,
                seq: 1,
            })
            .unwrap();
        shipper.ship_pending().unwrap();

        // A standby boots against the placeholder, whose store reads every feature.
        inner.set_worktree_id("standby-1");
        inner.set_live_epoch(7);
        let ws = tmp.path().join("ws");
        let boot = boot_from(
            dyn_registrar.clone(),
            Some(sink.clone()),
            &CaptureSourceConfig {
                endpoint: "http://unused".to_owned(),
                worktree_id: None,
                harness_home: None,
                raise_inotify_limit: false,
                allow_plaintext: false,
                ca_pem: None,
                ca_file: None,
                object_ca_pem: None,
                object_ca_file: None,
                recovery: false,
                launch_id: None,
                owners: None,
                dial: sealant_capture::Dial::Tcp,
            },
            &ws,
            tmp.path(),
        )
        .unwrap();
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(5_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));

        // The worktree it is assigned moved on, and its store cannot hold what a capture holds.
        inner.set_worktree_id("wt-real");
        inner.set_live_epoch(1);
        std::fs::write(src.join("lib.rs"), "pub fn f() { g() }\n").unwrap();
        source
            .snap(SnapRequest {
                kind: EngineKind::Checkpoint,
                class: Class::Small,
                seq: 2,
            })
            .unwrap();
        shipper.ship_pending().unwrap();
        registrar
            .lossy
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let refused = capture.replan().expect_err("refused");
        assert_eq!(
            refused.code(),
            sealant_protocol::ControlErrorCode::PolicyDenied
        );
        assert!(refused.message.contains(drops), "{refused}");
        assert_eq!(
            refused.detail.as_ref().and_then(|d| d["reason"].as_str()),
            Some("store-unfit")
        );
        // Nothing was materialized, and the standby is still the placeholder's.
        assert_eq!(
            std::fs::read_to_string(ws.join("lib.rs")).unwrap(),
            "pub fn f() {}\n"
        );
        assert_eq!(capture.lease_epoch().worktree_id, "standby-1");
    }

    /// A standby booted on its project's base under the placeholder (the launcher named no
    /// worktree), whose registrar refuses every write for it, as Mend's channel does for a
    /// standby: a pre-claim capture of its own boot's setup is staged and can never register.
    /// The runtime, the capture, the disk and the registrar.
    fn standby_with_placeholder_staging(
        tmp: &Path,
    ) -> (
        Arc<Runtime>,
        Arc<CaptureRuntime>,
        std::path::PathBuf,
        Arc<InMemoryRegistrar>,
    ) {
        let src = tmp.join("src");
        std::fs::create_dir_all(&src).unwrap();
        git(&src, &["init", "-q", "-b", "main"]);
        git(&src, &["config", "user.email", "t@t"]);
        git(&src, &["config", "user.name", "t"]);
        std::fs::write(src.join(".gitignore"), "warm/\n").unwrap();
        std::fs::write(src.join("lib.rs"), "pub fn f() {}\n").unwrap();
        git(&src, &["add", "-A"]);
        git(&src, &["commit", "-q", "-m", "one"]);
        let sink: Arc<dyn BlobSink> = Arc::new(LocalDir::new(&tmp.join("store")).unwrap());
        let registrar =
            Arc::new(InMemoryRegistrar::new("wt-real", 1, None).with_executor("standby:1"));
        let dyn_registrar: Arc<dyn Registrar> = registrar.clone();
        let mut source = CaptureEngine::open(CaptureConfig::new("wt-real", 1, &src), None).unwrap();
        let shipper = source.shipper(sink.clone(), dyn_registrar.clone());
        source
            .snap(SnapRequest {
                kind: EngineKind::Checkpoint,
                class: Class::Small,
                seq: 1,
            })
            .unwrap();
        shipper.ship_pending().unwrap();

        registrar.set_worktree_id("standby-1");
        registrar.set_live_epoch(7);
        registrar.set_lease_alive(false);
        let ws = tmp.join("ws");
        let boot = boot_from(
            dyn_registrar,
            Some(sink),
            &CaptureSourceConfig {
                endpoint: "http://unused".to_owned(),
                worktree_id: None,
                harness_home: None,
                raise_inotify_limit: false,
                allow_plaintext: false,
                ca_pem: None,
                ca_file: None,
                object_ca_pem: None,
                object_ca_file: None,
                recovery: false,
                launch_id: None,
                owners: None,
                dial: sealant_capture::Dial::Tcp,
            },
            &ws,
            tmp,
        )
        .unwrap();
        assert!(
            crate::unclaimed::read(&ws.join(".sealantd/capture")).is_some(),
            "a standby's boot says it is unclaimed"
        );
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(300)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        capture.start_without_harness(runtime.clone());
        // What the standby's own boot wrote (dotfiles, a warmed cache): captured, never shipped.
        std::fs::create_dir_all(ws.join("warm")).unwrap();
        std::fs::write(ws.join("warm/cache.bin"), vec![7u8; 68 * 1024]).unwrap();
        capture.snap(CaptureKind::Checkpoint).unwrap();
        assert!(capture.status().pending > 0);
        (runtime, capture, ws, registrar)
    }

    fn final_flush_request(id: &str, deadline_ms: u64) -> ControlRequest {
        ControlRequest::new(
            RequestId::new(id),
            Command::CaptureFlush {
                kind: CaptureFlushKind::Final,
                deadline_ms: Some(deadline_ms),
                grace_ms: Some(100),
            },
        )
    }

    /// Docker end to end, round 8, F7: a claimed standby whose re-plan failed (its `plan.get`
    /// refused here; timed out there) and that never admitted a writer answers its final flush
    /// at once: nothing to save — complete, nothing pending, its placeholder's queue dropped —
    /// and the daemon ends (76). Nothing is admitted after that. Before, the flush waited on
    /// captures the registrar refuses forever (`lease-lost`) and ended incomplete at its
    /// deadline, and the launch failed 12 minutes later and needed a discard.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_standby_whose_replan_failed_has_nothing_to_save() {
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, capture, ws, registrar) = standby_with_placeholder_staging(tmp.path());

        // The claim's re-plan fails before it touches anything; the registrar still answers
        // `lease-lost` for every write of the placeholder, as Mend's channel does.
        // (Every `plan.get` from here on: the ship worker asks too, after a `lease-lost`.)
        registrar.refuse_plans_leased(1_000_000);
        let failed = capture.replan().expect_err("the re-plan fails");
        assert!(failed.message.contains("plan.get"), "{failed}");
        assert_eq!(capture.lease_epoch().worktree_id, "standby-1");
        assert!(crate::unclaimed::read(&ws.join(".sealantd/capture")).is_some());

        let start = Instant::now();
        let report = flush_report(runtime.dispatch(final_flush_request("f1", 5_000)).await);
        assert!(report.complete, "nothing to save: {report:?}");
        assert_eq!(report.incomplete_reason, None, "{report:?}");
        assert_eq!(report.pending, 0, "{report:?}");
        assert_eq!(report.pending_bytes, 0, "{report:?}");
        assert!(!report.fenced && report.refused.is_empty(), "{report:?}");
        assert_eq!(report.launch.as_deref(), Some("standby:1"));
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "answered at once, never waiting on the placeholder's captures: {:?}",
            start.elapsed()
        );
        assert!(runtime.capture_nothing_to_save());
        assert!(!runtime.capture_incomplete());
        tokio::time::timeout(Duration::from_secs(1), runtime.shutdown().wait())
            .await
            .expect("the daemon ends on its own");
        // The marker stays: a recovery boot on this disk exits 76 too.
        assert!(crate::unclaimed::read(&ws.join(".sealantd/capture")).is_some());
        assert!(
            registrar.chain().iter().all(|h| h.n <= 1),
            "nothing registered"
        );

        // Asked again, the same answer; and no writer or claim is admitted any more.
        let again = flush_report(runtime.dispatch(final_flush_request("f2", 5_000)).await);
        assert!(again.complete, "{again:?}");
        assert!(capture.admit_writer("exec").is_err());
        assert!(capture.replan().is_err());
        assert!(capture.snap(CaptureKind::Checkpoint).is_err());
        assert_eq!(capture.status().pending, 0);
    }

    /// Once any writer was admitted, a standby is never nothing to save: an exec through the
    /// control API removes the marker before it starts, and the final flush then waits on what
    /// is staged as it always did (here the registrar refuses it: incomplete at the deadline).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_standby_that_admitted_a_writer_is_never_nothing_to_save() {
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, capture, ws, _registrar) = standby_with_placeholder_staging(tmp.path());
        let exec = runtime
            .dispatch(ControlRequest::new(
                RequestId::new("x1"),
                Command::Exec(sealant_protocol::ExecArgs {
                    user: None,
                    execution_id: None,
                    session_id: None,
                    executable: "/bin/sh".to_owned(),
                    args: vec!["-c".to_owned(), "echo work > user-work.txt".to_owned()],
                    cwd: Some(ws.display().to_string()),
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
                }),
            ))
            .await;
        assert!(
            matches!(exec.outcome, ResponseOutcome::Ok { .. }),
            "{:?}",
            exec.outcome
        );
        assert!(
            crate::unclaimed::read(&ws.join(".sealantd/capture")).is_none(),
            "the marker is gone before the writer ran"
        );
        let report = flush_report(runtime.dispatch(final_flush_request("f1", 1_500)).await);
        assert!(!report.complete, "{report:?}");
        assert!(!runtime.capture_nothing_to_save());
        assert!(runtime.capture_incomplete());
        assert!(capture.status().pending > 0);
    }

    /// A re-plan that acts on its plan claims the standby first, whatever happens after: here
    /// the head it would materialize is not in the store, so the re-plan fails after the claim,
    /// and the final flush is never nothing to save.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replan_that_acted_claims_the_standby_even_when_it_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, capture, ws, registrar) = standby_with_placeholder_staging(tmp.path());
        registrar.set_worktree_id("wt-real");
        registrar.set_live_epoch(1);
        // The head's manifest is gone from the store: the materialize fails.
        std::fs::remove_dir_all(tmp.path().join("store/captures/wt-real/1")).unwrap();
        capture.replan().expect_err("the head cannot be fetched");
        assert!(crate::unclaimed::read(&ws.join(".sealantd/capture")).is_none());
        let report = flush_report(runtime.dispatch(final_flush_request("f1", 1_500)).await);
        assert!(!report.complete, "{report:?}");
        assert!(!runtime.capture_nothing_to_save());
    }

    /// A standby a writer was admitted on, whose daemon then starts again on the same disk (a
    /// container restart, not a recovery): the new boot never writes the marker again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restarted_standby_that_admitted_a_writer_stays_claimed() {
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, capture, ws, registrar) = standby_with_placeholder_staging(tmp.path());
        capture.admit_writer("exec").unwrap();
        assert!(crate::unclaimed::read(&ws.join(".sealantd/capture")).is_none());
        capture.runner.stop();
        drop(runtime);
        registrar.set_lease_alive(true);
        let sink: Arc<dyn BlobSink> = Arc::new(LocalDir::new(&tmp.path().join("store")).unwrap());
        let dyn_registrar: Arc<dyn Registrar> = registrar.clone();
        let again = boot_from(
            dyn_registrar,
            Some(sink),
            &CaptureSourceConfig {
                endpoint: "http://unused".to_owned(),
                worktree_id: None,
                harness_home: None,
                raise_inotify_limit: false,
                allow_plaintext: false,
                ca_pem: None,
                ca_file: None,
                object_ca_pem: None,
                object_ca_file: None,
                recovery: false,
                launch_id: None,
                owners: None,
                dial: sealant_capture::Dial::Tcp,
            },
            &ws,
            tmp.path(),
        )
        .unwrap();
        assert!(crate::unclaimed::read(&again.layout.staging_dir).is_none());
        assert!(!CaptureRuntime::new(again).unclaimed.release());
    }

    /// A boot that named its worktree (every session's launch) is never an unclaimed standby,
    /// and neither is a standby boot on a disk that already held capture state (a restart that
    /// does not resume it: its first boot may have admitted a writer since).
    #[test]
    fn a_boot_that_named_its_worktree_writes_no_marker() {
        a_boot_writes_no_marker(Some("wt-real"), "standby:1", false);
    }

    #[test]
    fn a_standby_boot_on_a_disk_with_capture_state_writes_no_marker() {
        a_boot_writes_no_marker(None, "standby:1", true);
    }

    /// A session's boot that names no worktree (the channel names it): its harness writes the
    /// session's work, and it is never an unclaimed standby.
    #[test]
    fn a_session_boot_that_named_no_worktree_writes_no_marker() {
        a_boot_writes_no_marker(None, "launch-1", false);
    }

    fn a_boot_writes_no_marker(worktree_id: Option<&str>, launch: &str, capture_state: bool) {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        std::fs::create_dir_all(&src).unwrap();
        git(&src, &["init", "-q", "-b", "main"]);
        git(&src, &["config", "user.email", "t@t"]);
        git(&src, &["config", "user.name", "t"]);
        std::fs::write(src.join("lib.rs"), "pub fn f() {}\n").unwrap();
        git(&src, &["add", "-A"]);
        git(&src, &["commit", "-q", "-m", "one"]);
        let sink: Arc<dyn BlobSink> = Arc::new(LocalDir::new(&tmp.path().join("store")).unwrap());
        let registrar = Arc::new(InMemoryRegistrar::new("wt-real", 1, None).with_executor(launch));
        let dyn_registrar: Arc<dyn Registrar> = registrar.clone();
        let mut source = CaptureEngine::open(CaptureConfig::new("wt-real", 1, &src), None).unwrap();
        let shipper = source.shipper(sink.clone(), dyn_registrar.clone());
        source
            .snap(SnapRequest {
                kind: EngineKind::Checkpoint,
                class: Class::Small,
                seq: 1,
            })
            .unwrap();
        shipper.ship_pending().unwrap();
        if worktree_id.is_none() {
            registrar.set_worktree_id("standby-1");
            registrar.set_live_epoch(7);
        }
        if capture_state {
            std::fs::create_dir_all(tmp.path().join("ws/.sealantd/capture")).unwrap();
        }
        let boot = boot_from(
            dyn_registrar,
            Some(sink),
            &CaptureSourceConfig {
                endpoint: "http://unused".to_owned(),
                worktree_id: worktree_id.map(str::to_owned),
                harness_home: None,
                raise_inotify_limit: false,
                allow_plaintext: false,
                ca_pem: None,
                ca_file: None,
                object_ca_pem: None,
                object_ca_file: None,
                recovery: false,
                launch_id: None,
                owners: None,
                dial: sealant_capture::Dial::Tcp,
            },
            &tmp.path().join("ws"),
            tmp.path(),
        )
        .unwrap();
        assert!(crate::unclaimed::read(&boot.layout.staging_dir).is_none());
        assert!(!CaptureRuntime::new(boot).unclaimed.release());
    }

    /// `capture.status` says whether the boot ran under an owner map, so a control plane that
    /// expects the per-person layout can refuse an executor whose restore ran without one. The
    /// map names this test's own uid and gid (root's work otherwise).
    #[test]
    fn the_status_says_whether_the_boot_ran_under_an_owner_map() {
        let (uid, gid) = if nix::unistd::geteuid().is_root() {
            (1, 1)
        } else {
            (
                nix::unistd::geteuid().as_raw(),
                nix::unistd::getegid().as_raw(),
            )
        };
        let mapped = sealant_capture::owners::OwnerMap {
            gid,
            worktree: uid,
            people: std::collections::BTreeMap::new(),
        };
        for owners in [None, Some(mapped)] {
            let tmp = tempfile::tempdir().unwrap();
            let src = tmp.path().join("src");
            std::fs::create_dir_all(&src).unwrap();
            git(&src, &["init", "-q", "-b", "main"]);
            git(&src, &["config", "user.email", "t@t"]);
            git(&src, &["config", "user.name", "t"]);
            std::fs::write(src.join("lib.rs"), "pub fn f() {}\n").unwrap();
            git(&src, &["add", "-A"]);
            git(&src, &["commit", "-q", "-m", "one"]);
            let sink: Arc<dyn BlobSink> =
                Arc::new(LocalDir::new(&tmp.path().join("store")).unwrap());
            let registrar: Arc<dyn Registrar> =
                Arc::new(InMemoryRegistrar::new("wt-real", 1, None).with_executor("launch-1"));
            let mut source =
                CaptureEngine::open(CaptureConfig::new("wt-real", 1, &src), None).unwrap();
            let shipper = source.shipper(sink.clone(), registrar.clone());
            source
                .snap(SnapRequest {
                    kind: EngineKind::Checkpoint,
                    class: Class::Small,
                    seq: 1,
                })
                .unwrap();
            shipper.ship_pending().unwrap();
            let expected = owners.is_some();
            let ws = tmp.path().join("ws");
            let boot = boot_from(
                registrar,
                Some(sink),
                &CaptureSourceConfig {
                    endpoint: "http://unused".to_owned(),
                    worktree_id: Some("wt-real".to_owned()),
                    harness_home: None,
                    raise_inotify_limit: false,
                    allow_plaintext: false,
                    ca_pem: None,
                    ca_file: None,
                    object_ca_pem: None,
                    object_ca_file: None,
                    recovery: false,
                    launch_id: None,
                    owners,
                    dial: sealant_capture::Dial::Tcp,
                },
                &ws,
                tmp.path(),
            )
            .unwrap();
            let capture = CaptureRuntime::new(boot);
            assert_eq!(capture.status().owner_map, expected);
            capture.runner.stop();
            if expected {
                use std::os::unix::fs::MetadataExt;
                let root = std::fs::metadata(&ws).unwrap();
                assert_eq!((root.uid(), root.gid()), (uid, gid));
                assert_ne!(root.mode() & 0o2000, 0, "the worktree root is setgid");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn replan_moves_a_standby_onto_its_worktree() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        std::fs::create_dir_all(src.join("node_modules/pkg")).unwrap();
        git(&src, &["init", "-q", "-b", "main"]);
        git(&src, &["config", "user.email", "t@t"]);
        git(&src, &["config", "user.name", "t"]);
        std::fs::write(src.join(".gitignore"), "node_modules/\n").unwrap();
        std::fs::write(src.join("lib.rs"), "pub fn f() {}\n").unwrap();
        for i in 0..50 {
            std::fs::write(
                src.join(format!("node_modules/pkg/m{i}.js")),
                format!("module.exports = {i};\n").repeat(40),
            )
            .unwrap();
        }
        git(&src, &["add", "-A"]);
        git(&src, &["commit", "-q", "-m", "one"]);
        // A base as Mend registers one carries no repository configuration of a session's (so
        // the plan's remotes are the ones a re-plan sets).
        std::fs::remove_file(src.join(".git/config")).unwrap();
        let store = Arc::new(LocalDir::new(&tmp.path().join("store")).unwrap());
        let sink: Arc<dyn BlobSink> = store.clone();
        // The base chain belongs to wt-real at epoch 1.
        let registrar = Arc::new(InMemoryRegistrar::new("wt-real", 1, None));
        let dyn_registrar: Arc<dyn Registrar> = registrar.clone();
        let mut source = CaptureEngine::open(CaptureConfig::new("wt-real", 1, &src), None).unwrap();
        let shipper = source.shipper(sink.clone(), dyn_registrar.clone());
        for (class, seq) in [(Class::Small, 1), (Class::Bulk, 2)] {
            source
                .snap(SnapRequest {
                    kind: EngineKind::Checkpoint,
                    class,
                    seq,
                })
                .unwrap();
        }
        shipper.ship_pending().unwrap();
        let base = registrar.head().unwrap();
        assert_eq!(base.n, 1);

        // A standby boots against the placeholder and materializes the base.
        registrar.set_worktree_id("standby-1");
        registrar.set_live_epoch(7);
        let ws = tmp.path().join("ws");
        let boot = boot_from(
            dyn_registrar.clone(),
            Some(sink.clone()),
            &CaptureSourceConfig {
                endpoint: "http://unused".to_owned(),
                worktree_id: None,
                harness_home: None,
                raise_inotify_limit: false,
                allow_plaintext: false,
                ca_pem: None,
                ca_file: None,
                object_ca_pem: None,
                object_ca_file: None,
                recovery: false,
                launch_id: None,
                owners: None,
                dial: sealant_capture::Dial::Tcp,
            },
            &ws,
            tmp.path(),
        )
        .unwrap();
        assert_eq!((boot.worktree_id.as_str(), boot.epoch), ("standby-1", 7));
        assert_eq!(
            std::fs::read_to_string(ws.join("lib.rs")).unwrap(),
            "pub fn f() {}\n"
        );
        assert!(ws.join("node_modules/pkg/m49.js").exists());
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(5_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        capture.start(runtime.clone(), ProcessId::new("p-harness"));
        assert_eq!(capture.lease_epoch().worktree_id, "standby-1");

        // The chain moves on under wt-real while the standby waits.
        registrar.set_worktree_id("wt-real");
        registrar.set_live_epoch(1);
        std::fs::write(src.join("lib.rs"), "pub fn f() { g() }\n").unwrap();
        git(
            &src,
            &[
                "-c",
                "user.email=t@t",
                "-c",
                "user.name=t",
                "commit",
                "-q",
                "-am",
                "two",
            ],
        );
        std::fs::write(src.join("node_modules/pkg/extra.js"), "extra\n").unwrap();
        std::fs::remove_file(src.join("node_modules/pkg/m0.js")).unwrap();
        for (class, seq) in [(Class::Small, 3), (Class::Bulk, 4)] {
            source
                .snap(SnapRequest {
                    kind: EngineKind::Checkpoint,
                    class,
                    seq,
                })
                .unwrap();
        }
        shipper.ship_pending().unwrap();
        let head = registrar.head().unwrap();
        assert_eq!(head.n, 3);

        // The session's own content beside the worktree arrives with the plan that assigns the
        // worktree: a standby booted under the placeholder, so the boot's plan had none.
        let tree = tmp.path().join("publish");
        std::fs::create_dir_all(&tree).unwrap();
        std::fs::write(tree.join("NOTES.md"), "team docs\n").unwrap();
        let archive = tmp.path().join("docs.tar.gz");
        assert!(
            Proc::new("tar")
                .args([
                    "-czf".as_ref(),
                    archive.as_os_str(),
                    "-C".as_ref(),
                    tree.as_os_str(),
                    ".".as_ref()
                ])
                .stdin(std::process::Stdio::null())
                .output_gated()
                .expect("tar -czf")
                .status
                .success()
        );
        let bytes = std::fs::read(&archive).unwrap();
        let sha256 = format!("{:x}", Sha256::digest(&bytes));
        let key = format!("projects/p/sources/{sha256}");
        sink.put_if_absent(&key, BlobSource::Bytes(&bytes)).unwrap();
        let docs = tmp.path().join("home/docs");
        registrar.set_sources(vec![PlanSource {
            name: "docs".to_owned(),
            path: docs.display().to_string(),
            key,
            sha256,
            bytes: bytes.len() as u64,
            read_only: true,
        }]);
        registrar.set_remotes(vec![PlanRemote {
            name: "origin".to_owned(),
            url: "git@example.invalid:acme/api.git".to_owned(),
        }]);

        // Claim: the plan now names wt-real at epoch 1 with head n=3.
        let resp = runtime
            .dispatch(ControlRequest::new(
                RequestId::new("r1"),
                Command::CaptureReplan,
            ))
            .await;
        let ResponseOutcome::Ok {
            result: Some(CommandResult::CaptureReplanned(replanned)),
        } = resp.outcome
        else {
            panic!("capture.replan: {:?}", resp.outcome);
        };
        eprintln!("replanned: {replanned:?}");
        assert_eq!(replanned.worktree_id, "wt-real");
        assert_eq!(replanned.epoch, 1);
        assert_eq!(replanned.head_n, Some(3));
        assert_eq!(
            replanned.head_capture_id.as_deref(),
            Some(head.capture_id.as_str())
        );
        assert!(!replanned.unchanged);
        // extra.js plus the `.git` bookkeeping a commit touches (index, reflogs, COMMIT_EDITMSG).
        assert!(
            (1..=8).contains(&replanned.files_written),
            "extra.js and .git bookkeeping: {replanned:?}"
        );
        assert!(
            replanned.files_skipped >= 49,
            "the untouched bulk files: {replanned:?}"
        );
        assert_eq!(replanned.removed, 1, "m0.js: {replanned:?}");
        assert!(replanned.bytes_skipped > replanned.bytes_written * 10);
        assert_eq!(
            std::fs::read_to_string(ws.join("lib.rs")).unwrap(),
            "pub fn f() { g() }\n"
        );
        assert!(ws.join("node_modules/pkg/extra.js").exists());
        assert!(!ws.join("node_modules/pkg/m0.js").exists());
        assert_eq!(
            std::fs::read_to_string(docs.join("NOTES.md")).unwrap(),
            "team docs\n",
            "the assigned worktree's sources land on the re-plan"
        );
        let origin = std::process::Command::new("git")
            .arg("-C")
            .arg(&ws)
            .args(["remote", "get-url", "origin"])
            .stdin(std::process::Stdio::null())
            .output_gated()
            .expect("git remote get-url");
        assert_eq!(
            String::from_utf8_lossy(&origin.stdout).trim(),
            "git@example.invalid:acme/api.git",
            "the assigned worktree's remotes are set on the re-plan"
        );
        let lease = capture.lease_epoch();
        assert_eq!(
            (lease.worktree_id.as_str(), lease.epoch, lease.fenced),
            ("wt-real", 1, false)
        );
        assert_eq!(capture.status().head_n, Some(3));

        // The next capture continues the chain as wt-real at epoch 1 from the head.
        std::fs::write(ws.join("agent.txt"), "written by the session\n").unwrap();
        let resp = runtime
            .dispatch(ControlRequest::new(
                RequestId::new("r2"),
                Command::CaptureNow {
                    kind: CaptureKind::Turn,
                },
            ))
            .await;
        let ResponseOutcome::Ok {
            result: Some(CommandResult::CaptureStaged(staged)),
        } = resp.outcome
        else {
            panic!("capture.now: {:?}", resp.outcome);
        };
        assert_eq!(staged.n, 4);
        let chain = wait_chain(&registrar, 5);
        let next = &chain[4].manifest;
        assert_eq!(
            (next.worktree_id.as_str(), next.epoch, next.n),
            ("wt-real", 1, 4)
        );
        assert_eq!(next.parent.as_deref(), Some(head.capture_id.as_str()));
        assert!(
            next.sections
                .workspace
                .packs
                .iter()
                .all(|k| k.starts_with("captures/wt-real/1/"))
        );
        assert!(
            next.sections
                .git
                .packs
                .iter()
                .any(|k| k.starts_with("captures/wt-real/1/")),
            "the session's commit pack ships under its own prefix"
        );
        assert_eq!(
            next.sections.bulk, head.manifest.sections.bulk,
            "bulk carried from the head"
        );

        // Same plan again: nothing to do.
        let resp = runtime
            .dispatch(ControlRequest::new(
                RequestId::new("r3"),
                Command::CaptureReplan,
            ))
            .await;
        let ResponseOutcome::Ok {
            result: Some(CommandResult::CaptureReplanned(again)),
        } = resp.outcome
        else {
            panic!("capture.replan: {:?}", resp.outcome);
        };
        assert!(again.unchanged);
        assert_eq!(again.head_n, Some(4));
        assert_eq!(capture.status().pending, 0);
    }

    fn sh(script: &str, cwd: &Path) -> sealant_protocol::ExecArgs {
        sealant_protocol::ExecArgs {
            user: None,
            execution_id: None,
            session_id: None,
            executable: "/bin/sh".to_owned(),
            args: vec!["-c".to_owned(), script.to_owned()],
            cwd: Some(cwd.display().to_string()),
            // `sleep` from this process's PATH (the child's base environment has none).
            env: vec![sealant_protocol::EnvVar {
                key: "PATH".to_owned(),
                value: std::env::var("PATH").unwrap_or_default(),
            }],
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

    /// A writer that keeps writing (`counter.txt`, every 20 ms) and writes its last word from
    /// its `SIGTERM` handler (`term.txt`).
    const WRITER: &str = "trap 'echo last words > term.txt; exit 0' TERM; i=0; \
                          while true; do i=$((i+1)); echo $i > counter.txt; sleep 0.02; done";

    /// A runtime with a capture engine over a fresh workspace, and the writer running in it as
    /// the harness. Returns the runtime, the capture, the registrar, and the workspace.
    async fn with_writer(
        base: &Path,
    ) -> (
        Arc<Runtime>,
        Arc<CaptureRuntime>,
        Arc<InMemoryRegistrar>,
        std::path::PathBuf,
    ) {
        let (boot, registrar) = boot(base);
        let ws = base.join("ws");
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(5_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        let harness = runtime
            .spawn_managed(sh(WRITER, &ws))
            .expect("spawn the writer");
        capture.start(runtime.clone(), harness.process_id);
        let start = Instant::now();
        while !ws.join("counter.txt").exists() {
            assert!(start.elapsed() < Duration::from_secs(10), "the writer runs");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        (runtime, capture, registrar, ws)
    }

    /// The head, materialized into a fresh directory under `base`.
    fn restore_head(base: &Path, registrar: &InMemoryRegistrar, name: &str) -> std::path::PathBuf {
        let store = LocalDir::new(&base.join("store")).unwrap();
        let fresh = base.join(name);
        Materializer::new(
            &store,
            sealant_capture::MaterializeTargets::new(&fresh, None),
        )
        .materialize(
            &registrar.head().expect("a head").manifest,
            sealant_capture::MaterializeClass::All,
        )
        .unwrap();
        fresh
    }

    /// Review finding #2: the daemon snapped, then terminated its processes, so a writer that
    /// wrote during the upload or from its `SIGTERM` handler lost it. A final `capture.flush`
    /// now closes admission, terminates every managed process and waits for it, and only then
    /// snaps: the head holds the handler's file and the counter's last value, byte for byte,
    /// nothing runs any more, and nothing new is admitted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_final_flush_stops_the_writers_before_it_snaps() {
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, _capture, registrar, ws) = with_writer(tmp.path()).await;

        let report = flush_report(
            runtime
                .dispatch(ControlRequest::new(
                    RequestId::new("r1"),
                    Command::CaptureFlush {
                        kind: CaptureFlushKind::Final,
                        deadline_ms: None,
                        grace_ms: Some(5_000),
                    },
                ))
                .await,
        );
        assert!(report.complete, "{report:?}");
        assert_eq!(report.incomplete_reason, None);
        assert_eq!(report.pending, 0);
        assert_eq!(
            runtime.health_report().active_processes,
            0,
            "the writer is gone"
        );
        assert!(!runtime.capture_incomplete());

        let fresh = restore_head(tmp.path(), &registrar, "fresh");
        assert_eq!(
            std::fs::read_to_string(fresh.join("term.txt"))
                .ok()
                .as_deref(),
            Some("last words\n"),
            "what the writer wrote on SIGTERM is in the head"
        );
        assert_eq!(
            std::fs::read_to_string(fresh.join("counter.txt")).unwrap(),
            std::fs::read_to_string(ws.join("counter.txt")).unwrap(),
            "the head is the disk as the writer left it"
        );

        // Admission is closed for good: no exec, no session, no re-plan.
        let refused = runtime
            .dispatch(ControlRequest::new(
                RequestId::new("r2"),
                Command::Exec(sh("echo late > late.txt", &ws)),
            ))
            .await;
        assert!(
            matches!(refused.outcome, ResponseOutcome::Error { .. }),
            "{:?}",
            refused.outcome
        );
        assert!(runtime.spawn_managed(sh("true", &ws)).is_err());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!ws.join("late.txt").exists());
    }

    /// Finding #2 on the daemon's own way out: `runtime.gracefulShutdown` (and SIGTERM/SIGINT,
    /// and the harness exiting, which run the same `final_flush`) used to snap first and
    /// terminate after. The writer's `SIGTERM` handler now runs before the last snap.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn graceful_shutdown_stops_the_writers_before_the_final_capture() {
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, capture, registrar, ws) = with_writer(tmp.path()).await;

        let resp = runtime
            .dispatch(ControlRequest::new(
                RequestId::new("r1"),
                Command::RuntimeGracefulShutdown {
                    grace_millis: Some(5_000),
                },
            ))
            .await;
        assert!(matches!(
            resp.outcome,
            ResponseOutcome::Ok {
                result: Some(CommandResult::ShutdownAccepted(_))
            }
        ));
        assert!(capture.status().complete, "{:?}", capture.status());
        assert!(!runtime.capture_incomplete());
        let fresh = restore_head(tmp.path(), &registrar, "fresh");
        assert_eq!(
            std::fs::read_to_string(fresh.join("term.txt"))
                .ok()
                .as_deref(),
            Some("last words\n")
        );
        assert_eq!(
            std::fs::read_to_string(fresh.join("counter.txt")).unwrap(),
            std::fs::read_to_string(ws.join("counter.txt")).unwrap()
        );
    }

    /// Review finding #11: once the lease was fenced, a final flush answered success with a
    /// capture still staged (the shipper read "fenced" as "done"). Every final flush on a
    /// fenced lease now answers `complete: false`, `incomplete_reason: "fenced"`, the capture
    /// stays staged, and the daemon would exit with `EXIT_CAPTURE_INCOMPLETE`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_final_flush_on_a_fenced_lease_is_incomplete() {
        let tmp = tempfile::tempdir().unwrap();
        let (boot, registrar) = boot(tmp.path());
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = tmp.path().join("ws");
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(1_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        registrar.set_live_epoch(2);

        for rid in ["r1", "r2"] {
            let report = flush_report(
                runtime
                    .dispatch(ControlRequest::new(
                        RequestId::new(rid),
                        Command::CaptureFlush {
                            kind: CaptureFlushKind::Final,
                            deadline_ms: None,
                            grace_ms: None,
                        },
                    ))
                    .await,
            );
            assert!(!report.complete, "{rid}: {report:?}");
            assert_eq!(report.incomplete_reason.as_deref(), Some("fenced"), "{rid}");
            assert!(report.pending > 0, "{rid}: still staged: {report:?}");
        }
        assert!(registrar.chain().is_empty());
        assert!(runtime.capture_incomplete());
        assert!(capture.status().fenced);
    }

    /// A final flush whose deadline passes while the store refuses every PUT is
    /// `complete: false`, `incomplete_reason: "ship-failed"` (it answered like a finished flush
    /// before, with the capture still staged), and a final flush without a deadline then
    /// completes it once the store takes it.
    ///
    /// On a manual clock (sealantd#161: a slow start let the deadline pass before the ship
    /// failed, and the reason read `deadline`): the store opening, the deadline and the retries
    /// are in virtual time, where the snaps and every refused pass take none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_final_flush_that_cannot_ship_by_its_deadline_is_incomplete() {
        let tmp = tempfile::tempdir().unwrap();
        let manual = ManualClock::new();
        let opens = manual.now() + Duration::from_millis(1_500);
        let clock = manual.clock();
        let (boot, _registrar) = boot_on_clock(
            tmp.path(),
            &manual,
            |inner| {
                Arc::new(Gate {
                    inner,
                    opens,
                    clock,
                })
            },
            |_| {},
        );
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = tmp.path().join("ws");
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(1_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        // Started, as every boot does: a runner that watches nothing cannot say the disk is
        // still as its final flush captured it, and never answers complete.
        capture.start_without_harness(runtime.clone());

        let flush = |rid: &'static str, deadline_ms| {
            dispatch(
                &runtime,
                ControlRequest::new(
                    RequestId::new(rid),
                    Command::CaptureFlush {
                        kind: CaptureFlushKind::Final,
                        deadline_ms,
                        grace_ms: None,
                    },
                ),
            )
        };
        let (resp, took) = on_clock(&manual, flush("r1", Some(300))).await;
        let report = flush_report(resp);
        assert!(!report.complete, "{report:?}");
        assert_eq!(report.incomplete_reason.as_deref(), Some("ship-failed"));
        assert!(report.pending > 0 && report.pending_bytes > 0, "{report:?}");
        assert!(runtime.capture_incomplete());
        assert_eq!(took, Duration::from_millis(300), "the deadline, exactly");
        assert!(manual.now() < opens, "the store still refuses");

        let (resp, took) = on_clock(&manual, flush("r2", None)).await;
        let report = flush_report(resp);
        assert!(manual.now() >= opens, "complete once the store took it");
        // Exactly: from 300 ms it tries again after 400 ms, then 800 ms (`RetryPolicy`), and the
        // store opens at 1.5 s, the second try.
        assert_eq!(
            took,
            Duration::from_millis(1_200),
            "the first try once it opened"
        );
        assert!(report.complete, "{report:?}");
        assert_eq!(report.pending, 0);
        assert!(!runtime.capture_incomplete());
    }

    /// A fake Docker Engine on a Unix socket: `GET /containers/json` lists what runs, `POST
    /// /containers/{id}/stop?t=N` records the stop and, unless the container is `stubborn`,
    /// stops it.
    #[derive(Default)]
    struct FakeDocker {
        running: Vec<String>,
        stubborn: Vec<String>,
        stops: Vec<String>,
        /// What a container does while it stops ([`ContainerExit`]).
        exit: Option<ContainerExit>,
    }

    /// A container that prints `last` into `log` `delay` into its stop (what `docker logs -f`
    /// would stream) and exits `delay` after that; and a container `late` that starts once `trigger`
    /// exists (a process started it on its way out).
    #[derive(Clone)]
    struct ContainerExit {
        delay: Duration,
        log: std::path::PathBuf,
        last: &'static str,
        trigger: std::path::PathBuf,
        late: &'static str,
    }

    fn fake_docker(socket: &Path, running: &[&str], stubborn: &[&str]) -> Arc<Mutex<FakeDocker>> {
        fake_docker_with(socket, running, stubborn, None)
    }

    fn fake_docker_with(
        socket: &Path,
        running: &[&str],
        stubborn: &[&str],
        exit: Option<ContainerExit>,
    ) -> Arc<Mutex<FakeDocker>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let state = Arc::new(Mutex::new(FakeDocker {
            running: running.iter().map(|s| (*s).to_owned()).collect(),
            stubborn: stubborn.iter().map(|s| (*s).to_owned()).collect(),
            stops: Vec::new(),
            exit,
        }));
        let listener = tokio::net::UnixListener::bind(socket).unwrap();
        let shared = state.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut conn, _)) = listener.accept().await else {
                    return;
                };
                let state = shared.clone();
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut chunk = [0u8; 1024];
                    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        match conn.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&chunk[..n]),
                        }
                    }
                    let head = String::from_utf8_lossy(&buf).to_string();
                    let mut words = head.split_whitespace();
                    let (method, path) = (words.next().unwrap_or(""), words.next().unwrap_or(""));
                    let exit = state.lock().unwrap().exit.clone();
                    if let Some(exit) = &exit
                        && method == "POST"
                        && path.starts_with("/containers/")
                        && path.split('/').nth(2) != Some(exit.late)
                    {
                        tokio::time::sleep(exit.delay).await;
                        let mut log = std::fs::OpenOptions::new()
                            .append(true)
                            .open(&exit.log)
                            .unwrap();
                        std::io::Write::write_all(&mut log, exit.last.as_bytes()).unwrap();
                        // Its last lines out, the container takes a moment more to exit.
                        tokio::time::sleep(exit.delay).await;
                    }
                    let (status, body) = {
                        let mut st = state.lock().unwrap();
                        if let Some(exit) = &exit
                            && exit.trigger.exists()
                            && !st.stops.iter().any(|s| s.contains(exit.late))
                            && !st.running.iter().any(|r| r == exit.late)
                        {
                            st.running.push(exit.late.to_owned());
                        }
                        if method == "GET" && path == "/containers/json" {
                            let list: Vec<_> = st
                                .running
                                .iter()
                                .map(|id| serde_json::json!({"Id": id}))
                                .collect();
                            ("200 OK", serde_json::to_string(&list).unwrap())
                        } else if method == "POST" && path.starts_with("/containers/") {
                            st.stops.push(path.to_owned());
                            let id = path.split('/').nth(2).unwrap_or("").to_owned();
                            if !st.stubborn.contains(&id) {
                                st.running.retain(|r| *r != id);
                            }
                            ("204 No Content", String::new())
                        } else {
                            ("404 Not Found", String::new())
                        }
                    };
                    let answer = format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = conn.write_all(answer.as_bytes()).await;
                });
            }
        });
        state
    }

    /// A runtime with a capture engine over a fresh workspace and nothing running.
    fn quiet_runtime(base: &Path) -> (Arc<Runtime>, Arc<CaptureRuntime>, Arc<InMemoryRegistrar>) {
        let (boot, registrar) = boot(base);
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = base.join("ws");
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        (runtime, capture, registrar)
    }

    /// A container of the workspace's own Docker daemon (Docker-in-MicroVM, a dind sidecar) can
    /// bind-mount the worktree and keeps writing after the last snap unless it is stopped:
    /// the final flush stops every running container (`docker stop -t <grace>`) before it
    /// snaps, and is complete once the daemon reports none running.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_final_flush_stops_every_container_of_the_workspace_docker_daemon() {
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, capture, _registrar) = quiet_runtime(tmp.path());
        // Started, as every boot does: a runner that watches nothing cannot say the disk is
        // still as its final flush captured it, and never answers complete.
        capture.start_without_harness(runtime.clone());
        let socket = tmp.path().join("docker.sock");
        let docker = fake_docker(&socket, &["c1", "c2"], &[]);
        runtime.set_workspace_docker(Some(crate::docker::DockerEndpoint::Unix(socket)));

        let report = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(report.complete, "{report:?}");
        let docker = docker.lock().unwrap();
        let mut stops = docker.stops.clone();
        stops.sort();
        assert_eq!(
            stops,
            ["/containers/c1/stop?t=3", "/containers/c2/stop?t=3"],
            "every container, with the flush's grace"
        );
        assert!(docker.running.is_empty());
    }

    /// Docker end to end, round 2: the workspace daemon's containers were stopped at the same
    /// time as the processes, so what a container printed while it stopped — streamed into the
    /// worktree by a workspace process (`docker logs -f > file`) — lost its tail: the process
    /// streaming it was already gone. The containers now stop first (with the grace), then the
    /// processes, then the containers are checked again: one a process started on its way out
    /// is stopped too.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn containers_stop_before_the_processes_that_stream_them() {
        // The follower replaces its copy whole (a copy into a new file, renamed over it), as a
        // stream appends: `cp` straight onto it truncated it first, and a stop that landed
        // between the truncation and the write left it empty. On its way out it copies once
        // more, as `docker logs -f` drains what the container printed before it exited.
        const FOLLOWER: &str = "follow() { cp container.log followed.tmp && \
                                mv followed.tmp followed.txt; }; \
                                trap 'follow; touch start-late; exit 0' TERM; \
                                while true; do follow; sleep 0.02; done";
        let tmp = tempfile::tempdir().unwrap();
        let (boot, registrar) = boot(tmp.path());
        let ws = tmp.path().join("ws");
        std::fs::write(ws.join("container.log"), "first line\n").unwrap();
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        let socket = tmp.path().join("docker.sock");
        let docker = fake_docker_with(
            &socket,
            &["c1"],
            &[],
            Some(ContainerExit {
                delay: Duration::from_millis(300),
                log: ws.join("container.log"),
                last: "last line\n",
                trigger: ws.join("start-late"),
                late: "late",
            }),
        );
        runtime.set_workspace_docker(Some(crate::docker::DockerEndpoint::Unix(socket)));
        let harness = runtime
            .spawn_managed(sh(FOLLOWER, &ws))
            .expect("spawn the follower");
        capture.start(runtime.clone(), harness.process_id);
        let start = Instant::now();
        while !ws.join("followed.txt").exists() {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "the follower runs"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let report = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(report.complete, "{report:?}");
        let fresh = restore_head(tmp.path(), &registrar, "fresh");
        assert_eq!(
            std::fs::read_to_string(fresh.join("followed.txt")).unwrap(),
            "first line\nlast line\n",
            "what the container printed as it stopped reached the worktree before its follower \
             stopped"
        );
        let docker = docker.lock().unwrap();
        assert_eq!(
            docker.stops,
            ["/containers/c1/stop?t=3", "/containers/late/stop?t=3"],
            "the container a process started on its way out is stopped too"
        );
        assert!(docker.running.is_empty());
    }

    /// Docker end to end, round 2: `bulk_building` was true 0.6–11.4 s after a final flush
    /// answered `complete: true` — a scheduled bulk build resumed after the forced one, or the
    /// clocks fired on what the watcher saw after the last snap. Once a final flush stopped
    /// every writer, nothing snaps on a schedule any more (a forced snap still does), and a
    /// capture being built or staged after the final one is not complete until it has shipped.
    ///
    /// On a manual clock: the class timers fire on it (50 ms quiet, 200 ms maximum interval),
    /// and the test waits 300 ms of it after each change, so each timer would have fired had a
    /// snap been allowed, whatever CPU the test gets. Every read is racy (`racy_window`): the
    /// bulk build after the final one reads all its files whatever time passed since they were
    /// written. With the default 2 s window a runner that reached the final flush's bulk snap
    /// more than 2 s after writing them trusted their stat, the later build read one file, and
    /// it staged before its 11th yield check (sealantd#167: `cargo test` 10 of 10 under load).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn after_a_final_flush_nothing_snaps_on_a_schedule() {
        let tmp = tempfile::tempdir().unwrap();
        let manual = ManualClock::new();
        let (boot, _registrar) = boot_on_clock(
            tmp.path(),
            &manual,
            |store| store,
            |config| {
                config.cadence.quiet = Duration::from_millis(50);
                config.cadence.max_interval = Duration::from_millis(200);
                config.cadence.bulk_quiet = Duration::from_millis(50);
                config.cadence.bulk_max_interval = Duration::from_millis(200);
                config.racy_window = Duration::MAX;
            },
        );
        let ws = boot.layout.working_directory.clone();
        std::fs::write(ws.join(".gitignore"), "node_modules/\n").unwrap();
        std::fs::create_dir_all(ws.join("node_modules/pkg")).unwrap();
        for f in 0..50 {
            std::fs::write(
                ws.join(format!("node_modules/pkg/m{f}.js")),
                format!("module.exports = {f};\n").repeat(100),
            )
            .unwrap();
        }
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        let harness = runtime
            .spawn_managed(sh("exec sleep 3600", &ws))
            .expect("spawn");
        capture.start(runtime.clone(), harness.process_id);

        let (report, _) = on_clock(&manual, final_flush(&runtime, 3_000)).await;
        assert!(report.complete, "{report:?}");
        assert!(capture.status().complete, "current until something changes");
        let after_final = capture.runner().snapshot();

        // Something changes after the last snap anyway, in both classes, and the clocks see it.
        // Nothing snaps on a schedule, and the executor is no longer complete: what changed is
        // on this disk only (review 2026-09-28 #15: status said complete through all of it).
        std::fs::write(ws.join("after.txt"), "after the final flush\n").unwrap();
        std::fs::write(ws.join("node_modules/pkg/late.js"), "late\n").unwrap();
        // The watcher's events for those writes are in the class clocks before the clock moves.
        capture.runner().settle_watcher().unwrap();
        for _ in 0..5 {
            capture
                .runner()
                .signal(sealant_capture::ChangeSignal::Changed(Class::Small));
            capture
                .runner()
                .signal(sealant_capture::ChangeSignal::Changed(Class::Bulk));
            let from = manual.now();
            while manual.now() < from + Duration::from_millis(300) {
                step(&manual, from + Duration::from_millis(300));
            }
            let status = capture.status();
            assert!(!status.bulk_building, "{status:?}");
            assert!(!status.complete, "{status:?}");
            assert_eq!(status.incomplete_reason.as_deref(), Some("changed"));
        }
        let later = capture.runner().snapshot();
        assert_eq!(
            (later.small_snaps, later.bulk_snaps),
            (after_final.small_snaps, after_final.bulk_snaps),
            "no scheduled snap after the final flush: {later:?}"
        );

        // A bulk capture being built after the final one is not complete until it is done.
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let outcome = capture.runner().with_engine_mut(|engine| {
            engine.snap_preemptible(
                SnapRequest {
                    kind: EngineKind::Auto,
                    class: Class::Bulk,
                    seq: 99,
                },
                &|| calls.fetch_add(1, Ordering::SeqCst) > 10,
            )
        });
        assert!(
            matches!(outcome, Ok(sealant_capture::SnapOutcome::Preempted)),
            "{outcome:?}"
        );
        let building = capture.status();
        assert!(building.bulk_building, "{building:?}");
        assert!(!building.complete, "{building:?}");
        assert_eq!(building.incomplete_reason.as_deref(), Some("pending"));

        // The final flush again: the build is finished, shipped, and the executor complete.
        let (again, _) = on_clock(&manual, final_flush(&runtime, 3_000)).await;
        assert!(again.complete, "{again:?}");
        assert!(!again.bulk_building, "{again:?}");
        let saved = capture.runner().snapshot();
        assert!(
            saved.small_snaps > after_final.small_snaps,
            "the final flush asked again snapped what changed: {saved:?}"
        );
        assert!(capture.status().complete);

        // An overflow after it (events lost) invalidates it the same way.
        capture
            .runner()
            .signal(sealant_capture::ChangeSignal::Overflow);
        let status = capture.status();
        assert!(!status.complete, "{status:?}");
        assert_eq!(status.incomplete_reason.as_deref(), Some("changed"));
    }

    /// A container that is still running after its stop, or a daemon that is known and cannot
    /// be reached, leaves the flush incomplete (`processes-remain`): nobody knows it stopped
    /// writing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_container_left_running_or_an_unreachable_daemon_is_incomplete() {
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, _capture, _registrar) = quiet_runtime(tmp.path());
        let socket = tmp.path().join("docker.sock");
        let docker = fake_docker(&socket, &["c1", "stuck"], &["stuck"]);
        runtime.set_workspace_docker(Some(crate::docker::DockerEndpoint::Unix(socket)));
        let report = runtime.final_flush(None, Some(1_000)).await.unwrap();
        assert!(!report.complete, "{report:?}");
        assert_eq!(
            report.incomplete_reason.as_deref(),
            Some("processes-remain")
        );
        assert_eq!(docker.lock().unwrap().running, ["stuck"]);

        let tmp = tempfile::tempdir().unwrap();
        let (runtime, _capture, _registrar) = quiet_runtime(tmp.path());
        runtime.set_workspace_docker(Some(crate::docker::DockerEndpoint::Unix(
            tmp.path().join("no-daemon.sock"),
        )));
        let report = runtime.final_flush(None, Some(1_000)).await.unwrap();
        assert!(!report.complete, "{report:?}");
        assert_eq!(
            report.incomplete_reason.as_deref(),
            Some("processes-remain")
        );
    }

    /// Whether `pid` is a live process (not gone, not a zombie).
    fn alive(pid: i32) -> bool {
        std::fs::read_to_string(format!("/proc/{pid}/stat"))
            .ok()
            .and_then(|line| crate::sweep::parse_stat(&line))
            .is_some_and(|info| info.state != 'Z')
    }

    /// A Docker API on `socket` that answers only while `daemon` holds a live pid: no
    /// container running. Gone, it closes each connection unanswered, as a dead `dockerd`'s
    /// socket would leave the client.
    fn docker_api_of(socket: &Path, daemon: Arc<std::sync::atomic::AtomicI32>) {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::UnixListener::bind(socket).unwrap();
        tokio::spawn(async move {
            while let Ok((mut conn, _)) = listener.accept().await {
                let pid = daemon.load(Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let _ = conn.read(&mut buf).await;
                    if pid > 0 && alive(pid) {
                        let _ = conn
                            .write_all(
                                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]",
                            )
                            .await;
                    }
                });
            }
        });
    }

    /// A microVM guest's own `dockerd` is a service of the daemon, not a managed process: the
    /// final flush stops its containers, terminates every writer while sparing the daemon and
    /// its tree, asks it a second time, and only then stops it — complete. Run as a managed
    /// process (as before), the daemon died with the writers, the second check found its
    /// socket dead, counted that as a writer still running and called the flush incomplete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_guest_owned_docker_daemon_lives_through_the_second_container_check() {
        use std::sync::atomic::{AtomicI32, Ordering};
        // The daemon stand-in: a parent with a child of its own, as dockerd with containerd.
        const DAEMON: &str = "sleep 600 & wait";
        let mark = format!("docker-service-{}", std::process::id());

        // As a service: complete, and the daemon is gone after.
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, capture, _registrar) = quiet_runtime(tmp.path());
        runtime.set_sweep_mark(Some(mark.clone()));
        capture.start_without_harness(runtime.clone());
        let daemon = Arc::new(AtomicI32::new(0));
        let socket = tmp.path().join("docker.sock");
        docker_api_of(&socket, daemon.clone());
        let mut command = tokio::process::Command::new("/bin/sh");
        command
            .args(["-c", DAEMON])
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env(crate::runtime::SWEEP_MARK_ENV, &mark);
        let pid = runtime.start_docker_service(&mut command).unwrap();
        daemon.store(pid, Ordering::SeqCst);
        runtime.set_workspace_docker(Some(crate::docker::DockerEndpoint::Unix(socket)));
        let report = runtime.final_flush(None, Some(1_000)).await.unwrap();
        assert!(report.complete, "{report:?}");
        assert!(
            !alive(pid),
            "the service is stopped once the containers are checked"
        );

        // As a managed process: the sweep kills it before the second check.
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, capture, _registrar) = quiet_runtime(tmp.path());
        runtime.set_sweep_mark(Some(mark.clone()));
        capture.start_without_harness(runtime.clone());
        let daemon = Arc::new(AtomicI32::new(0));
        let socket = tmp.path().join("docker.sock");
        docker_api_of(&socket, daemon.clone());
        let mut args = sh(DAEMON, tmp.path());
        args.env.push(sealant_protocol::EnvVar {
            key: crate::runtime::SWEEP_MARK_ENV.to_owned(),
            value: mark.clone(),
        });
        let managed = runtime.spawn_managed(args).unwrap();
        daemon.store(managed.pid, Ordering::SeqCst);
        runtime.set_workspace_docker(Some(crate::docker::DockerEndpoint::Unix(socket)));
        let report = runtime.final_flush(None, Some(1_000)).await.unwrap();
        assert!(!report.complete, "{report:?}");
        assert_eq!(
            report.incomplete_reason.as_deref(),
            Some("processes-remain")
        );
    }

    /// Milestone 1, Gate 3: a host-vm workspace hard-killed seconds after a `git commit`. The
    /// edited files were synced; every object the commit wrote is an empty file, and the
    /// branch and the index name them. The recovery's final flush was `snapshot-failed`
    /// (`pack-objects`: "object file … is empty") and the daemon exited 75 with the edit
    /// unsaved. It is now complete, and the head restores every file byte for byte.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_final_flush_after_a_hard_kill_that_tore_a_commit_is_complete() {
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, capture, registrar) = quiet_runtime(tmp.path());
        let root = tmp.path().join("ws");
        std::fs::write(root.join("src/lib.rs"), "pub fn edited() {}\n").unwrap();
        git(&root, &["add", "src/lib.rs"]);
        git(&root, &["commit", "-q", "-m", "two"]);
        let listed = Proc::new("git")
            .current_dir(&root)
            .args(["rev-list", "--objects", "--no-object-names", "HEAD^..HEAD"])
            .stdin(std::process::Stdio::null())
            .output_gated()
            .unwrap();
        let torn = String::from_utf8(listed.stdout).unwrap();
        assert!(torn.lines().count() >= 3, "{torn}");
        for id in torn.lines() {
            let path = root.join(".git/objects").join(&id[..2]).join(&id[2..]);
            std::fs::remove_file(&path).unwrap();
            std::fs::File::create(&path).unwrap();
        }
        std::fs::write(root.join("src/new.rs"), "// written after the commit\n").unwrap();
        // The index newer than every file: its entries are clean by stat, as on a real disk.
        std::fs::File::options()
            .write(true)
            .open(root.join(".git/index"))
            .unwrap()
            .set_modified(std::time::SystemTime::now() + Duration::from_secs(5))
            .unwrap();

        capture.start_without_harness(runtime.clone());
        let report = runtime.final_flush(None, Some(2_000)).await.unwrap();
        assert!(report.complete, "{report:?}");
        let fresh = restore_head(tmp.path(), &registrar, "restored");
        assert_eq!(
            std::fs::read(fresh.join("src/lib.rs")).unwrap(),
            b"pub fn edited() {}\n"
        );
        assert_eq!(
            std::fs::read(fresh.join("src/new.rs")).unwrap(),
            b"// written after the commit\n"
        );
    }

    /// A microVM recovery boot (`sealantd --vm`, `sealantd.mode=recover`) starts no `dockerd`,
    /// but the runner's boot env is the first boot's and names the guest daemon's socket. Left
    /// in place, the final flush would wait on that socket as on an active writer — up to the
    /// grace and the Docker client's 30 s slack, then call the flush incomplete. The recovery
    /// clears the endpoint, so the flush stops no container, waits on nothing, and completes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_vm_recovery_clears_the_docker_endpoint_so_its_final_flush_never_waits_on_dockerd() {
        use crate::boot::config::EnvSource as _;
        use crate::vm::env::{Extras, VmEnv, assemble, clear_recovery_docker};
        use crate::vm::protocol::{PROTOCOL_VERSION, VmBootConfig, VmMode};

        let tmp = tempfile::tempdir().unwrap();
        // A socket a hung daemon holds: it accepts and never answers.
        let socket = tmp.path().join("docker.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((connection, _)) = listener.accept().await {
                held.push(connection);
            }
        });
        let docker_host = format!("unix://{}", socket.display());
        let boot_env: std::collections::BTreeMap<String, String> = [
            ("SEALANT_WORKSPACE_SOURCE", "capture"),
            ("SEALANT_CAPTURE_ENDPOINT", "http://mend:3106/channel"),
            ("SEALANT_HARNESS_LAUNCH_COMMAND", "claude"),
            ("SEALANT_OS_FAMILY", "ubuntu"),
            (
                crate::docker::WORKSPACE_DOCKER_HOST_ENV,
                docker_host.as_str(),
            ),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();

        // The clearing itself: a recovery configuration whose environment still names the
        // daemon comes out with none.
        let mut raw = VmEnv(boot_env.clone());
        raw.0.insert("SEALANT_RECOVERY".to_owned(), "1".to_owned());
        let named = crate::boot::BootConfig::load(&raw).unwrap();
        assert!(named.recovery && named.workspace_docker.is_some());
        assert_eq!(
            clear_recovery_docker(named, VmMode::Recover).workspace_docker,
            None
        );

        // And the whole path from the runner's frame.
        let boot = VmBootConfig {
            version: PROTOCOL_VERSION,
            mode: VmMode::Recover,
            config: Default::default(),
            boot_env,
            secret_env: Default::default(),
            dotfiles_archive: None,
            executor_ca_pem: None,
            network_config: None,
            dockerd: true,
            telemetry: None,
        };
        let env = assemble(&boot, &Extras::default());
        assert_eq!(
            env.get("SEALANT_CAPTURE_DIAL").as_deref(),
            Some("vsock:2:1025")
        );
        let config = clear_recovery_docker(
            crate::boot::BootConfig::load(&env).unwrap(),
            VmMode::Recover,
        );
        assert!(config.recovery);
        assert_eq!(config.workspace_docker, None);

        let (runtime, capture, _registrar) = quiet_runtime(tmp.path());
        capture.start_without_harness(runtime.clone());
        runtime.set_workspace_docker(config.workspace_docker.clone());
        let report = tokio::time::timeout(
            Duration::from_secs(20),
            runtime.final_flush(None, Some(1_000)),
        )
        .await
        .expect("the final flush must not wait on a dockerd that is not running")
        .unwrap();
        assert!(report.complete, "{report:?}");

        // The hazard the clearing removes: the same flush with the endpoint left in place is
        // still waiting on the hung daemon well after the cleared one finished.
        let other = tempfile::tempdir().unwrap();
        let (runtime, capture, _registrar) = quiet_runtime(other.path());
        capture.start_without_harness(runtime.clone());
        runtime.set_workspace_docker(Some(crate::docker::DockerEndpoint::Unix(socket)));
        assert!(
            tokio::time::timeout(
                Duration::from_secs(5),
                runtime.final_flush(None, Some(1_000))
            )
            .await
            .is_err(),
            "a final flush with the endpoint in place waits on the hung daemon"
        );
    }

    /// Without `PR_SET_CHILD_SUBREAPER`, and not PID 1 of its PID namespace, the daemon cannot
    /// see an orphaned writer: every final flush is incomplete (`sweep-unavailable`), however
    /// well everything else went.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn without_a_subreaper_every_final_flush_is_incomplete() {
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, _capture, registrar) = quiet_runtime(tmp.path());
        runtime.set_subreaper_for_test(false);
        assert!(runtime.sweep_unavailable());
        for _ in 0..2 {
            let report = runtime.final_flush(None, None).await.unwrap();
            assert!(!report.complete, "{report:?}");
            assert_eq!(
                report.incomplete_reason.as_deref(),
                Some("sweep-unavailable")
            );
            assert_eq!(report.pending, 0, "everything still ships: {report:?}");
        }
        assert!(!registrar.chain().is_empty());
        assert!(runtime.capture_incomplete());
    }

    /// A store that spends `delay` of `clock` on every PUT.
    struct Slow {
        inner: Arc<dyn BlobSink>,
        delay: Duration,
        clock: Clock,
    }

    impl BlobSink for Slow {
        fn put_if_absent(
            &self,
            key: &str,
            source: BlobSource<'_>,
        ) -> Result<sealant_capture::sink::PutOutcome, sealant_capture::sink::SinkError> {
            self.clock.sleep(self.delay);
            self.inner.put_if_absent(key, source)
        }

        fn get(&self, key: &str) -> Result<Vec<u8>, sealant_capture::sink::SinkError> {
            self.inner.get(key)
        }

        fn exists(&self, key: &str) -> Result<bool, sealant_capture::sink::SinkError> {
            self.inner.exists(key)
        }
    }

    /// Every `complete` / `incomplete_reason` reading of `capture.status`, every millisecond, from
    /// another thread until the returned flag is set (and one after); the readings come back
    /// from the handle.
    type Readings = Vec<(bool, Option<String>)>;

    fn watch_status(
        capture: &Arc<CaptureRuntime>,
    ) -> (Arc<AtomicBool>, std::thread::JoinHandle<Readings>) {
        watch_status_on_clock(capture, Clock::real())
    }

    fn watch_status_on_clock(
        capture: &Arc<CaptureRuntime>,
        clock: Clock,
    ) -> (Arc<AtomicBool>, std::thread::JoinHandle<Readings>) {
        let stop = Arc::new(AtomicBool::new(false));
        let (flag, capture) = (stop.clone(), capture.clone());
        let (ready, started) = std::sync::mpsc::sync_channel(0);
        let handle = std::thread::spawn(move || {
            let _entered = clock.enter();
            ready.send(()).unwrap();
            let mut seen = Vec::new();
            loop {
                // One reading after the flag, too: the state the caller stopped in.
                let done = flag.load(Ordering::SeqCst);
                let status = capture.status();
                seen.push((status.complete, status.incomplete_reason));
                if done {
                    return seen;
                }
                clock.sleep(Duration::from_millis(1));
            }
        });
        started.recv().unwrap();
        (stop, handle)
    }

    /// Docker end to end, round 3: every stop ran four final flushes (Mend's, sealant's drain, the
    /// SIGTERM handler, the boot's own on the harness's exit), and each after the first walked
    /// the bulk class again — 2.5–3 s each, `complete: false` / `bulk_building: true` meanwhile.
    /// Once a final flush snapped everything with the writers stopped and admission closed, a
    /// final flush asked again, while the watcher has seen no change, snaps nothing: it answers
    /// in milliseconds and `capture.status` reads `complete` throughout. A change the watcher
    /// sees makes the next one snap again.
    ///
    /// On a manual clock: the store refuses every PUT until 5 s, so the first final flush, given
    /// a 3 s deadline, snaps everything and returns at it, and the one asked next (no deadline)
    /// snaps nothing and completes once the store opens. The repeat flushes take none of the
    /// clock.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_final_flush_after_a_complete_one_snaps_nothing_and_stays_complete() {
        let tmp = tempfile::tempdir().unwrap();
        let manual = ManualClock::new();
        let opens = manual.now() + Duration::from_secs(5);
        let clock = manual.clock();
        let (boot, registrar) = boot_on_clock(
            tmp.path(),
            &manual,
            |inner| {
                Arc::new(Gate {
                    inner,
                    opens,
                    clock,
                })
            },
            |_| {},
        );
        let ws = boot.layout.working_directory.clone();
        std::fs::write(ws.join(".gitignore"), "node_modules/\n").unwrap();
        for p in 0..100 {
            let dir = ws.join(format!("node_modules/pkg{p}"));
            std::fs::create_dir_all(&dir).unwrap();
            for f in 0..40 {
                std::fs::write(dir.join(format!("m{f}.js")), format!("// {p} {f}\n")).unwrap();
            }
        }
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        let harness = runtime
            .spawn_managed(sh("exec sleep 3600", &ws))
            .expect("spawn");
        capture.start(runtime.clone(), harness.process_id);
        let modes = capture.runner().snapshot();
        assert_eq!(
            (modes.small_mode, modes.bulk_mode),
            (
                sealant_capture::WatchMode::Watched,
                sealant_capture::WatchMode::Watched
            ),
            "both classes are watched"
        );

        let bounded = {
            let runtime = Arc::clone(&runtime);
            async move { runtime.final_flush(Some(3_000), Some(3_000)).await.unwrap() }
        };
        let (refused, took) = on_clock(&manual, bounded).await;
        assert!(!refused.complete, "{refused:?}");
        assert_eq!(refused.incomplete_reason.as_deref(), Some("ship-failed"));
        assert_eq!(took, Duration::from_secs(3), "the deadline, exactly");
        assert!(manual.now() < opens, "the store still refuses");
        let snapped = capture.runner().snapshot();
        let (first, _) = on_clock(&manual, final_flush(&runtime, 3_000)).await;
        assert!(first.complete, "{first:?}");
        assert!(manual.now() >= opens, "complete once the store took it");
        let resumed = capture.runner().snapshot();
        assert_eq!(
            (resumed.small_snaps, resumed.bulk_snaps),
            (snapped.small_snaps, snapped.bulk_snaps),
            "the flush after the refused one snaps nothing"
        );
        let registered = registrar.chain().len();

        for _ in 0..3 {
            let (stop, watcher) = watch_status(&capture);
            let before = capture.runner().snapshot();
            let (again, took) = on_clock(&manual, final_flush(&runtime, 3_000)).await;
            let after = capture.runner().snapshot();
            stop.store(true, Ordering::SeqCst);
            let seen = watcher.join().unwrap();
            assert!(again.complete, "{again:?}");
            let not_complete: Vec<_> = seen.iter().filter(|(complete, _)| !complete).collect();
            assert!(
                not_complete.is_empty(),
                "complete throughout: {} of {} readings were not: {:?}",
                not_complete.len(),
                seen.len(),
                not_complete.first()
            );
            // It snaps nothing (and so answers in milliseconds, not the seconds a walk of the
            // bulk class takes): read from the runner's counters, not from the wall clock a
            // loaded runner stretches past any bound.
            assert_eq!(
                (after.small_snaps, after.bulk_snaps),
                (before.small_snaps, before.bulk_snaps),
                "a repeat final flush snaps nothing (it took {took:?})"
            );
            assert_eq!(took, Duration::ZERO, "a repeat final flush answers at once");
        }
        assert_eq!(
            registrar.chain().len(),
            registered,
            "nothing new was captured"
        );
        assert_eq!(runtime.quiesce_count(), 1);

        // Something changes after all (nothing sealantd admitted): the watcher sees it, and
        // the next final flush captures it.
        std::fs::write(ws.join("node_modules/pkg0/late.js"), "late\n").unwrap();
        let start = Instant::now();
        while !capture.runner().snapshot().bulk_dirty {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "the watcher sees it"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (report, _) = on_clock(&manual, final_flush(&runtime, 3_000)).await;
        assert!(report.complete, "{report:?}");
        assert_eq!(registrar.chain().len(), registered + 1);
        let fresh = restore_head(tmp.path(), &registrar, "fresh");
        assert_eq!(
            std::fs::read_to_string(fresh.join("node_modules/pkg0/late.js")).unwrap(),
            "late\n"
        );
    }

    /// sealantd#195: `capture.status` read `changed` after a complete final flush while anything
    /// else held the engine (a repeat final flush's read of it), and a final flush asked then
    /// read the disk as changed and snapped again. Whether a bulk build is paused is read from
    /// the engine's flag, never by trying the engine's lock.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn status_stays_complete_while_the_engine_is_held() {
        let tmp = tempfile::tempdir().unwrap();
        let (boot, _registrar) = boot(tmp.path());
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = boot.layout.working_directory.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        capture.start_without_harness(runtime.clone());
        let first = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(first.complete, "{first:?}");

        let runner = capture.runner();
        let before = (capture.status(), runner.final_is_current());
        let during = runner.with_engine(|_| (capture.status(), runner.final_is_current()));
        let after = (capture.status(), runner.final_is_current());
        assert!(
            before.0.complete && before.1 && after.0.complete && after.1,
            "{before:?} {after:?}"
        );
        assert!(
            during.0.complete,
            "complete while the engine is held: {:?}",
            during.0.incomplete_reason
        );
        assert!(
            during.1,
            "a final flush asked while the engine is held reads the disk as unchanged"
        );
    }

    /// Docker end to end, round 3: `incomplete_reason` read `not-final` for the whole 38 s of a
    /// running final flush, as if none had been asked for. It reads `in-progress` from the moment
    /// the flush starts (before it stops the writers) until it answers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_running_final_flush_reads_in_progress() {
        let tmp = tempfile::tempdir().unwrap();
        let manual = ManualClock::new();
        let clock = manual.clock();
        let (boot, _registrar) = boot_on_clock(
            tmp.path(),
            &manual,
            |inner| {
                Arc::new(Slow {
                    inner,
                    delay: Duration::from_millis(100),
                    clock,
                })
            },
            |_| {},
        );
        let ws = tmp.path().join("ws");
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        let harness = runtime
            .spawn_managed(sh("exec sleep 600", &ws))
            .expect("spawn");
        capture.start(runtime.clone(), harness.process_id);
        assert_eq!(
            capture.status().incomplete_reason.as_deref(),
            Some("not-final")
        );

        let (stop, watcher) = watch_status_on_clock(&capture, manual.clock());
        let (report, _) = on_clock(&manual, final_flush(&runtime, 2_000)).await;
        stop.store(true, Ordering::SeqCst);
        tokio::task::block_in_place(|| manual.advance(Duration::from_millis(1)));
        let seen = watcher.join().unwrap();
        assert!(report.complete, "{report:?}");
        // Readings taken before the flush began say `not-final`; from its first moment to its
        // answer, `in-progress`; then nothing (complete).
        let reasons: Vec<Option<String>> = seen.into_iter().map(|(_, reason)| reason).collect();
        let mut distinct: Vec<Option<&str>> = reasons.iter().map(Option::as_deref).collect();
        distinct.dedup();
        assert_eq!(
            distinct.last(),
            Some(&None),
            "complete once it answered: {distinct:?}"
        );
        let running: Vec<Option<&str>> = distinct
            .iter()
            .copied()
            .skip_while(|r| *r == Some("not-final"))
            .collect();
        assert_eq!(
            running,
            [Some("in-progress"), None],
            "`in-progress` while the flush runs, never `not-final` after it began: {distinct:?}"
        );
        assert!(
            reasons
                .iter()
                .filter(|r| r.as_deref() == Some("in-progress"))
                .count()
                > 20,
            "read many times while it ran"
        );
    }

    /// sealant's drain sends a final flush with a deadline and polls. A final flush that returns at
    /// its deadline with captures still uploading is `complete: false` (`deadline`) and ends
    /// nothing: the daemon stays up, admission stays closed, the writers stay stopped, and the
    /// ship worker keeps uploading until `capture.status` says `complete`. The same final flush
    /// asked again then answers `complete` without stopping the writers again or taking a new
    /// capture of the unchanged disk.
    ///
    /// On a manual clock: each PUT takes 150 ms of it, and the deadline is on it too, so the
    /// flush meets its deadline with captures still uploading whatever CPU the test gets (a
    /// loaded runner used to ship everything before a real-time deadline it had spent
    /// snapping).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_final_flush_past_its_deadline_resumes_to_complete() {
        let tmp = tempfile::tempdir().unwrap();
        let manual = ManualClock::new();
        let clock = manual.clock();
        let (boot, registrar) = boot_on_clock(
            tmp.path(),
            &manual,
            |inner| {
                Arc::new(Slow {
                    inner,
                    delay: Duration::from_millis(150),
                    clock,
                })
            },
            |_| {},
        );
        let ws = tmp.path().join("ws");
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        let harness = runtime
            .spawn_managed(sh("exec sleep 600", &ws))
            .expect("spawn");
        capture.start(runtime.clone(), harness.process_id);

        let flush = |rid: &'static str, deadline_ms| {
            dispatch(
                &runtime,
                ControlRequest::new(
                    RequestId::new(rid),
                    Command::CaptureFlush {
                        kind: CaptureFlushKind::Final,
                        deadline_ms,
                        grace_ms: Some(2_000),
                    },
                ),
            )
        };
        let (resp, took) = on_clock(&manual, flush("r1", Some(100))).await;
        let report = flush_report(resp);
        assert!(!report.complete, "{report:?}");
        assert_eq!(report.incomplete_reason.as_deref(), Some("deadline"));
        assert!(report.pending > 0, "{report:?}");
        assert_eq!(runtime.quiesce_count(), 1);
        // The deadline (100 ms) is asked between objects: the PUTs in flight (150 ms) end first.
        assert_eq!(
            took,
            Duration::from_millis(150),
            "past its deadline by one PUT"
        );

        // Still up, still closed, and the worker ships the rest.
        assert_eq!(runtime.state(), sealant_protocol::RuntimeState::Healthy);
        assert!(runtime.admission_is_closed());
        assert_eq!(runtime.health_report().active_processes, 0);
        let start = manual.now();
        let status = loop {
            let status = capture.status();
            if status.complete {
                break status;
            }
            assert_eq!(
                status.incomplete_reason.as_deref(),
                Some("deadline"),
                "{status:?}"
            );
            assert!(manual.now() - start < Duration::from_secs(60), "{status:?}");
            step(&manual, start + Duration::from_secs(60));
        };
        assert_eq!(
            manual.now() - start,
            Duration::from_millis(150),
            "the worker ships the rest at once, one PUT long"
        );
        assert_eq!(status.pending, 0);
        let registered = registrar.chain().len();

        let (resp, _) = on_clock(&manual, flush("r2", Some(10_000))).await;
        let report = flush_report(resp);
        assert!(report.complete, "{report:?}");
        assert_eq!(runtime.quiesce_count(), 1, "no second quiesce");
        assert_eq!(
            registrar.chain().len(),
            registered,
            "no new capture of an unchanged disk"
        );
        assert!(!runtime.capture_incomplete());
    }

    /// Cross-repo decision 1: a completed final flush is a store-side fact. The flush that
    /// completes registers a sealing capture carrying `final_seal` (complete, its epoch, its
    /// executor) and answers `complete` only once that register is acknowledged. A flush that
    /// returned at its deadline has not sealed: once the worker has shipped the rest,
    /// `capture.status` reads `sealing` (never `complete`), and the final flush asked again
    /// seals without a second quiesce; a third stages nothing.
    ///
    /// On a manual clock, as [`a_final_flush_past_its_deadline_resumes_to_complete`]: a PUT
    /// takes 150 ms of it, so nothing registers by the 100 ms deadline whatever CPU the test
    /// gets (a loaded runner used to ship everything first and read `sealing`).
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_complete_final_flush_is_sealed_in_the_store_before_it_says_complete() {
        let tmp = tempfile::tempdir().unwrap();
        let manual = ManualClock::new();
        let clock = manual.clock();
        let (boot, registrar) = boot_on_clock(
            tmp.path(),
            &manual,
            |inner| {
                Arc::new(Slow {
                    inner,
                    delay: Duration::from_millis(150),
                    clock,
                })
            },
            |config| config.executor = Some(EXECUTOR.to_owned()),
        );
        let ws = tmp.path().join("ws");
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        let harness = runtime
            .spawn_managed(sh("exec sleep 600", &ws))
            .expect("spawn");
        capture.start(runtime.clone(), harness.process_id);
        let flush = |rid: &'static str, deadline_ms| {
            dispatch(
                &runtime,
                ControlRequest::new(
                    RequestId::new(rid),
                    Command::CaptureFlush {
                        kind: CaptureFlushKind::Final,
                        deadline_ms,
                        grace_ms: Some(2_000),
                    },
                ),
            )
        };
        let (resp, took) = on_clock(&manual, flush("r1", Some(100))).await;
        let report = flush_report(resp);
        assert!(!report.complete, "{report:?}");
        assert_eq!(report.incomplete_reason.as_deref(), Some("deadline"));
        // The deadline (100 ms) is asked between objects: the PUTs in flight (150 ms) end first.
        assert_eq!(
            took,
            Duration::from_millis(150),
            "past its deadline by one PUT"
        );
        // The worker ships the rest; nothing is sealed, so nothing reads complete.
        let start = manual.now();
        let status = loop {
            let status = capture.status();
            assert!(
                !status.complete,
                "complete before the seal registered: {status:?}"
            );
            if status.pending == 0 && status.incomplete_reason.as_deref() == Some("sealing") {
                break status;
            }
            assert!(manual.now() - start < Duration::from_secs(60), "{status:?}");
            step(&manual, start + Duration::from_secs(60));
        };
        assert_eq!(
            manual.now() - start,
            Duration::from_millis(150),
            "the worker ships the rest at once, one PUT long"
        );
        assert!(registrar.seals().is_empty(), "{status:?}");
        assert!(runtime.capture_incomplete());

        // sealant, on an empty but unconfirmed queue, asks again: the flush seals and says so.
        let (resp, took) = on_clock(&manual, flush("r2", Some(30_000))).await;
        let report = flush_report(resp);
        // The sealing capture is staged and shipped: one PUT.
        assert_eq!(
            took,
            Duration::from_millis(150),
            "the sealing capture's PUT"
        );
        assert!(report.complete, "{report:?}");
        assert_eq!(runtime.quiesce_count(), 1, "no second quiesce");
        let chain = registrar.chain();
        let head = chain.last().unwrap();
        let seal = sealant_capture::FinalSeal {
            complete: true,
            epoch: 1,
            executor: EXECUTOR.to_owned(),
            boot_id: None,
            boot_generation: None,
            observation: None,
        };
        let sealed = head.manifest.final_seal.clone().unwrap();
        assert!(sealed.same_executor(&seal), "{sealed:?}");
        assert_eq!(head.manifest.kind, sealant_capture::CaptureKind::Final);
        assert_eq!(
            head.manifest.sections,
            chain[chain.len() - 2].manifest.sections,
            "the sealing capture holds the newest capture's sections"
        );
        assert_eq!(registrar.seals(), vec![(head.n, sealed.clone())]);
        // Where the seal and the answers stand (decision 17): one boot, one order, the answer
        // after the seal it reports.
        assert_eq!(report.launch.as_deref(), Some(EXECUTOR));
        assert_eq!(report.boot_id, sealed.boot_id);
        assert_eq!(report.boot_generation, sealed.boot_generation);
        assert_eq!(report.boot_generation, Some(1));
        assert!(
            report.observation > sealed.observation,
            "{report:?} {sealed:?}"
        );
        let later = capture.status();
        assert!(later.observation > report.observation);
        assert_eq!(
            report.head_n,
            Some(head.n),
            "complete after the seal registered"
        );
        assert!(capture.status().complete);
        assert!(!runtime.capture_incomplete());

        // Asked again: nothing staged, the same seal.
        let registered = chain.len();
        let (resp, _) = on_clock(&manual, flush("r3", Some(30_000))).await;
        let report = flush_report(resp);
        assert!(report.complete, "{report:?}");
        assert_eq!(registrar.chain().len(), registered);
        assert_eq!(registrar.seals().len(), 1);
    }

    /// A heartbeat answered `lease-lost` (404, Mend round 4) pauses at once — not after the lease
    /// TTL, as any other heartbeat failure — and adopts no epoch; a heartbeat that succeeds again
    /// under the same identity resumes. A re-plan refused as `worktree-leased` changes nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lost_lease_pauses_at_once_and_a_leased_replan_changes_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let (boot, registrar) = boot_tuned(
            tmp.path(),
            |store| store,
            |config| {
                config.cadence.heartbeat = Duration::from_millis(50);
                config.cadence.lease_ttl = Duration::from_secs(600);
            },
        );
        let ws = boot.layout.working_directory.clone();
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws;
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        capture.start_without_harness(runtime.clone());
        let until = |want: bool| {
            let capture = capture.clone();
            async move {
                let deadline = Instant::now() + Duration::from_secs(5);
                while capture.status().paused != want {
                    assert!(Instant::now() < deadline, "paused never became {want}");
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        };
        registrar.set_lease_alive(false);
        until(true).await;
        let status = capture.status();
        assert!(!status.fenced);
        assert_eq!((status.worktree_id.as_str(), status.epoch), ("wt-hooks", 1));
        registrar.set_lease_alive(true);
        until(false).await;
        assert_eq!(capture.status().epoch, 1);

        registrar.set_live_epoch(9);
        registrar.refuse_plans_leased(1);
        let refused = tokio::task::spawn_blocking({
            let capture = capture.clone();
            move || capture.replan()
        })
        .await
        .unwrap();
        assert!(refused.is_err());
        assert_eq!(capture.status().epoch, 1, "no epoch adopted");
        capture.runner().stop();
    }

    /// A recovery boot (sealant restarted a retained executor): admission is closed from the start
    /// and no harness runs, so nothing but the capture engine touches the disk. An exec is
    /// refused; the final flush snaps the disk as the executor left it — the work it never
    /// snapped included — ships, seals, and answers complete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_recovery_boot_admits_nothing_and_its_final_flush_saves_the_disk() {
        let tmp = tempfile::tempdir().unwrap();
        let (boot, registrar) = boot_tuned(
            tmp.path(),
            |store| store,
            |config| config.executor = Some(EXECUTOR.to_owned()),
        );
        let ws = boot.layout.working_directory.clone();
        std::fs::write(
            ws.join("src/unsaved.rs"),
            "// never snapped before the exit\n",
        )
        .unwrap();
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        runtime.close_admission();
        // A recovery in Docker: sealantd is PID 1 of the container (the unit test's mark keeps
        // the sweep to nothing). Not PID 1 and with no agent's helper list, a recovery cannot
        // see the dead daemon's orphans and is never complete.
        runtime.set_sweep_scope_for_test(crate::sweep::Scope::Namespace);
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        capture.start_without_harness(runtime.clone());

        let refused = runtime
            .spawn_managed(sh("echo late > src/late.rs", &ws))
            .expect_err("nothing is admitted");
        assert!(
            format!("{refused:?}").contains("closed admission"),
            "{refused:?}"
        );
        let report = runtime
            .final_flush(None, Some(1_000))
            .await
            .expect("a capture engine");
        assert!(report.complete, "{report:?}");
        assert!(!runtime.capture_incomplete());
        assert_eq!(registrar.seals().len(), 1);
        let fresh = restore_head(tmp.path(), &registrar, "restored");
        assert_eq!(
            std::fs::read_to_string(fresh.join("src/unsaved.rs")).unwrap(),
            "// never snapped before the exit\n"
        );
        assert!(!ws.join("src/late.rs").exists());
    }

    /// A final flush whose quiesce could not stop every writer (here: no subreaper, so an
    /// orphan could not be seen) is incomplete, and writes no seal.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_incomplete_quiesce_writes_no_seal() {
        let tmp = tempfile::tempdir().unwrap();
        let (boot, registrar) = boot_tuned(
            tmp.path(),
            |store| store,
            |config| config.executor = Some(EXECUTOR.to_owned()),
        );
        let ws = tmp.path().join("ws");
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        runtime.set_subreaper_for_test(false);
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        let report = runtime
            .final_flush(None, Some(1_000))
            .await
            .expect("a capture engine");
        assert!(!report.complete, "{report:?}");
        assert_eq!(
            report.incomplete_reason.as_deref(),
            Some("sweep-unavailable")
        );
        assert!(
            registrar
                .chain()
                .iter()
                .all(|h| h.manifest.final_seal.is_none())
        );
        assert!(registrar.seals().is_empty());
    }

    /// A runtime over a workspace with a dependency tree (both classes watched) and a harness
    /// that sleeps: the shape of a Docker end to end's executor.
    async fn watched_runtime(
        base: &Path,
    ) -> (
        Arc<Runtime>,
        Arc<CaptureRuntime>,
        Arc<InMemoryRegistrar>,
        std::path::PathBuf,
    ) {
        let (boot, registrar) = boot(base);
        let ws = boot.layout.working_directory.clone();
        std::fs::write(ws.join(".gitignore"), "node_modules/\n").unwrap();
        for p in 0..20 {
            let dir = ws.join(format!("node_modules/pkg{p}"));
            std::fs::create_dir_all(&dir).unwrap();
            for f in 0..20 {
                std::fs::write(dir.join(format!("m{f}.js")), format!("// {p} {f}\n")).unwrap();
            }
        }
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        let harness = runtime
            .spawn_managed(sh("exec sleep 3600", &ws))
            .expect("spawn");
        capture.start(runtime.clone(), harness.process_id);
        let modes = capture.runner().snapshot();
        assert_eq!(
            (modes.small_mode, modes.bulk_mode),
            (
                sealant_capture::WatchMode::Watched,
                sealant_capture::WatchMode::Watched
            ),
            "both classes are watched"
        );
        (runtime, capture, registrar, ws)
    }

    /// Docker end to end, round 4: `sealantctl capture flush --final` inside the executor, then
    /// Mend's Stop sent two suspend flushes, which staged n=22 and n=23 as `suspend` captures
    /// of the unchanged disk; the final flush after them took the no-snap path and sealed
    /// nothing, so the head's kind was `suspend` and Mend concluded the executor was lost. A
    /// suspend flush after a complete final one, over a disk nothing changed since, stages
    /// nothing: it reads the final flush's report.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_suspend_flush_after_a_complete_final_one_stages_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, capture, registrar, _ws) = watched_runtime(tmp.path()).await;

        let first = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(first.complete, "{first:?}");
        let chain = registrar.chain();
        assert_eq!(
            chain.last().unwrap().manifest.kind,
            EngineKind::Final,
            "the final flush ends the chain"
        );
        let registered = chain.len();

        for rid in ["s1", "s2"] {
            let report = flush_report(
                runtime
                    .dispatch(ControlRequest::new(
                        RequestId::new(rid),
                        Command::CaptureFlush {
                            kind: CaptureFlushKind::Suspend,
                            deadline_ms: Some(10_000),
                            grace_ms: None,
                        },
                    ))
                    .await,
            );
            assert!(report.complete, "{report:?}");
            assert_eq!(report.pending, 0, "{report:?}");
        }
        assert_eq!(
            registrar.chain().len(),
            registered,
            "a suspend flush over the final capture of an unchanged disk stages nothing"
        );

        let last = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(last.complete, "{last:?}");
        let chain = registrar.chain();
        assert_eq!(chain.len(), registered);
        assert_eq!(chain.last().unwrap().manifest.kind, EngineKind::Final);
        assert!(capture.status().complete);
    }

    /// Whatever stages a capture after a complete final flush (a turn boundary here), the chain
    /// no longer ends on a final capture: `capture.status` stops saying `complete` (`pending`,
    /// a capture staged after the final flush), and the next final flush seals the chain with
    /// a final capture before it reports `complete` — even though the disk is as the last one
    /// captured it and it snaps nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_capture_staged_after_a_final_flush_is_sealed_by_the_next() {
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, capture, registrar, _ws) = watched_runtime(tmp.path()).await;

        let first = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(first.complete, "{first:?}");
        let registered = registrar.chain().len();

        let resp = runtime
            .dispatch(ControlRequest::new(
                RequestId::new("t1"),
                Command::CaptureNow {
                    kind: CaptureKind::Turn,
                },
            ))
            .await;
        let ResponseOutcome::Ok {
            result: Some(CommandResult::CaptureStaged(staged)),
        } = resp.outcome
        else {
            panic!("capture.now: {:?}", resp.outcome);
        };
        assert!(!staged.unchanged, "a turn capture is staged");
        let chain = wait_chain(&registrar, registered + 1);
        assert_eq!(chain.last().unwrap().manifest.kind, EngineKind::Turn);
        let status = capture.status();
        assert!(!status.complete, "{status:?}");
        assert_eq!(status.incomplete_reason.as_deref(), Some("pending"));

        let start = Instant::now();
        let sealed = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(sealed.complete, "{sealed:?}");
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "nothing to snap: {:?}",
            start.elapsed()
        );
        let chain = registrar.chain();
        assert_eq!(chain.len(), registered + 2);
        assert_eq!(
            chain.last().unwrap().manifest.kind,
            EngineKind::Final,
            "the chain ends on a final capture again"
        );
        assert!(capture.status().complete);
        assert_eq!(runtime.quiesce_count(), 1);
    }

    /// Docker end to end, round 4, on a full disk: every snap failed with `No space left on
    /// device (os error 28)`, which named neither the file nor the step, and every final flush
    /// of the kept executor, its small snap failed already, walked the bulk class for 2.4 s
    /// more. The error names what was written and where; a final flush whose small snap failed
    /// is incomplete without a bulk snap.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_snap_on_a_full_disk_names_the_file_and_the_final_flush_stops_there() {
        let tmp = tempfile::tempdir().unwrap();
        let (runtime, capture, _registrar, ws) = watched_runtime(tmp.path()).await;
        // The first file the snap writes after its objects, made to fail as a full disk does:
        // a write to /dev/full is ENOSPC, for root too.
        let full = ws.join(".sealantd/capture/index/last.tmp");
        std::os::unix::fs::symlink("/dev/full", &full).unwrap();

        let bulk_snaps = capture.runner().snapshot().bulk_snaps;
        let report = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(!report.complete, "{report:?}");
        assert_eq!(
            report.incomplete_reason.as_deref(),
            Some("snapshot-failed"),
            "{report:?}"
        );
        let small = report
            .snaps
            .iter()
            .find(|s| s.class == CaptureClass::Small)
            .expect("the small class's snaps");
        let error = small.last_snap_error.as_deref().expect("a snap error");
        let expected = format!("write {}: No space left on device", full.display());
        assert!(
            error.starts_with(&expected),
            "the error names the operation and the path: {error:?}"
        );
        assert_eq!(
            capture.runner().snapshot().bulk_snaps,
            bulk_snaps,
            "no bulk snap after the small one failed"
        );
    }

    /// Docker end to end, round 4: a session's first executor boots before its `pnpm install`,
    /// so there was no bulk directory at boot, the bulk class polled for the executor's life
    /// (`capture watches registered … bulk=Polled`), and every final flush after a complete one
    /// walked the dependency tree again (a Stop took 15 s, not 6–7 s). A dependency tree made
    /// after the watcher started is watched, and a final flush after a complete one snaps
    /// nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dependency_tree_installed_after_boot_is_watched_and_a_repeat_final_snaps_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let (boot, registrar) = boot(tmp.path());
        let ws = boot.layout.working_directory.clone();
        std::fs::write(ws.join(".gitignore"), "node_modules/\n").unwrap();
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        let harness = runtime
            .spawn_managed(sh("exec sleep 3600", &ws))
            .expect("spawn");
        capture.start(runtime.clone(), harness.process_id);

        // The install, after boot: a tree made in a staging directory and renamed in, then
        // more made inside it.
        let staged = tmp.path().join("install");
        for p in 0..30 {
            let dir = staged.join(format!(".pnpm/pkg{p}@1/node_modules/pkg{p}"));
            std::fs::create_dir_all(&dir).unwrap();
            for f in 0..10 {
                std::fs::write(dir.join(format!("m{f}.js")), format!("// {p} {f}\n")).unwrap();
            }
        }
        std::fs::rename(&staged, ws.join("node_modules")).unwrap();
        std::fs::create_dir_all(ws.join("node_modules/.bin")).unwrap();
        std::fs::write(ws.join("node_modules/.bin/tool"), "#!/bin/sh\n").unwrap();
        let start = Instant::now();
        while !capture.runner().snapshot().bulk_dirty {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "the watcher sees the install"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let modes = capture.runner().snapshot();
        assert_eq!(
            (modes.small_mode, modes.bulk_mode),
            (
                sealant_capture::WatchMode::Watched,
                sealant_capture::WatchMode::Watched
            ),
            "both classes are watched"
        );

        let first = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(first.complete, "{first:?}");
        let registered = registrar.chain().len();
        let before = capture.runner().snapshot();

        let again = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(again.complete, "{again:?}");
        let after = capture.runner().snapshot();
        assert_eq!(
            (after.small_snaps, after.bulk_snaps),
            (before.small_snaps, before.bulk_snaps),
            "a repeat final flush snaps nothing"
        );
        assert_eq!(registrar.chain().len(), registered);
        let fresh = restore_head(tmp.path(), &registrar, "fresh");
        assert_eq!(
            std::fs::read_to_string(
                fresh.join("node_modules/.pnpm/pkg0@1/node_modules/pkg0/m0.js")
            )
            .unwrap(),
            "// 0 0\n"
        );
        assert!(fresh.join("node_modules/.bin/tool").exists());
    }

    /// Wait until the watcher delivered a write the test just made. It marks the small class
    /// dirty on the write's first event, and the write's other events follow: a final flush
    /// taken before they land reads them as a change after its snaps (`changed`), which on a
    /// loaded runner it did. So the wait goes on a while after the first one.
    async fn watcher_saw_small_change(capture: &CaptureRuntime) {
        let start = Instant::now();
        while !capture.runner().snapshot().small_dirty {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "the watcher sees it"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    /// Docker end to end, round 5 (session A0): the bulk class polled (a directory `pnpm install`
    /// renamed away before its watch was added), a final flush answered complete, and in the
    /// same millisecond the daemon exited 75: its exit decision re-read the live status, which
    /// a final flush queued behind its own had just reset to `in-progress`. On the review-3
    /// head it was worse: a class that polls made every final flush answer `changed`, so a
    /// daemon whose bulk class polled could never exit 0. The exit follows the outcome of the
    /// daemon's own last completed final flush; a final flush's own answer is complete when
    /// its snaps, taken after every writer stopped, captured the disk; and the status after it
    /// says the polled class leaves currency unknown (`unwatched`), not complete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_exit_follows_the_daemons_own_final_flush_when_a_class_polls() {
        let tmp = tempfile::tempdir().unwrap();
        let (boot, registrar) = boot_tuned(
            tmp.path(),
            |store| store,
            |config| config.executor = Some(EXECUTOR.to_owned()),
        );
        let ws = boot.layout.working_directory.clone();
        std::fs::write(ws.join(".gitignore"), "node_modules/\n").unwrap();
        std::fs::create_dir_all(ws.join("node_modules/pkg")).unwrap();
        std::fs::write(ws.join("node_modules/pkg/index.js"), "// one\n").unwrap();
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        let harness = runtime
            .spawn_managed(sh("exec sleep 3600", &ws))
            .expect("spawn");
        capture.start(runtime.clone(), harness.process_id);
        // A directory of the bulk class could not be watched: the class polls.
        capture
            .runner()
            .signal(sealant_capture::ChangeSignal::Unwatched(Class::Bulk));
        assert_eq!(
            capture.runner().snapshot().bulk_mode,
            sealant_capture::WatchMode::Polled
        );

        let first = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(
            first.complete,
            "a final flush over a polled class: {first:?}"
        );
        assert!(!runtime.capture_incomplete());
        assert_eq!(registrar.seals().len(), 1, "sealed");

        // A final flush queued behind that one begins: it cannot know the polled class is as
        // it was, so it snaps again, and the live status reads `in-progress` meanwhile.
        capture.begin_final();
        assert_eq!(
            capture.status().incomplete_reason.as_deref(),
            Some("in-progress")
        );
        assert!(
            !runtime.capture_incomplete(),
            "the exit follows the daemon's own last completed final flush"
        );
        let again = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(again.complete, "{again:?}");
        assert!(!runtime.capture_incomplete());

        // Read later, the status cannot claim the polled class is as the flush left it.
        let status = capture.status();
        assert!(!status.complete, "{status:?}");
        assert_eq!(status.incomplete_reason.as_deref(), Some("unwatched"));
        let fresh = restore_head(tmp.path(), &registrar, "fresh");
        assert_eq!(
            std::fs::read_to_string(fresh.join("node_modules/pkg/index.js")).unwrap(),
            "// one\n"
        );
    }

    /// Docker end to end, round 5: after `pnpm install` in a fresh session the bulk class
    /// polled for the executor's life (a package's `_tmp_` directory was renamed into place
    /// before its watch was added), ~750 MB stayed uncaptured for minutes, and every repeat
    /// final flush walked the dependency tree again (~2.6 s each). An install as `pnpm` does
    /// it — unpack into `<name>_tmp_<pid>_<n>`, rename into place, link from the top — leaves
    /// both classes watched, the final flush's answer stays current, and a repeat final flush
    /// snaps nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pnpm_install_keeps_the_bulk_class_watched_and_a_repeat_final_snaps_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let (boot, registrar) = boot(tmp.path());
        let ws = boot.layout.working_directory.clone();
        std::fs::write(ws.join(".gitignore"), "node_modules/\n").unwrap();
        std::fs::create_dir_all(ws.join("node_modules/.pnpm")).unwrap();
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        let harness = runtime
            .spawn_managed(sh("exec sleep 3600", &ws))
            .expect("spawn");
        capture.start(runtime.clone(), harness.process_id);

        let modules = ws.join("node_modules");
        for i in 0..300 {
            let store = modules.join(format!(".pnpm/p{i}@1.0.0/node_modules"));
            let staged = store.join(format!("p{i}_tmp_4242_{i}"));
            for sub in [
                "dist/cjs/internal",
                "dist/esm/internal",
                "dist/dts",
                "src/internal",
            ] {
                std::fs::create_dir_all(staged.join(sub)).unwrap();
                std::fs::write(staged.join(sub).join("index.js"), format!("// {i}\n")).unwrap();
            }
            std::fs::rename(&staged, store.join(format!("p{i}"))).unwrap();
            std::os::unix::fs::symlink(
                format!(".pnpm/p{i}@1.0.0/node_modules/p{i}"),
                modules.join(format!("p{i}")),
            )
            .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        let modes = capture.runner().snapshot();
        assert_eq!(
            (modes.small_mode, modes.bulk_mode),
            (
                sealant_capture::WatchMode::Watched,
                sealant_capture::WatchMode::Watched
            ),
            "both classes are watched after the install"
        );

        let first = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(first.complete, "{first:?}");
        assert!(capture.status().complete, "{:?}", capture.status());
        let before = capture.runner().snapshot();
        let again = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(again.complete, "{again:?}");
        let after = capture.runner().snapshot();
        assert_eq!(
            (after.small_snaps, after.bulk_snaps),
            (before.small_snaps, before.bulk_snaps),
            "a repeat final flush snaps nothing"
        );
        let fresh = restore_head(tmp.path(), &registrar, "fresh");
        assert_eq!(
            std::fs::read_to_string(
                fresh.join("node_modules/.pnpm/p299@1.0.0/node_modules/p299/dist/dts/index.js")
            )
            .unwrap(),
            "// 299\n"
        );
    }

    /// Docker end to end, round 4: a directory past `PATH_MAX` cannot be named to
    /// `inotify_add_watch`, so the small class polled and every final flush after a complete one
    /// snapped it again. It is watched through its descriptor: a repeat final flush snaps
    /// nothing, and a change in it is still captured by the next.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_directory_past_path_max_is_watched_and_a_repeat_final_snaps_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let (boot, registrar) = boot(tmp.path());
        let ws = boot.layout.working_directory.clone();
        let mut deep = ws.join("notes");
        std::fs::create_dir_all(&deep).unwrap();
        for i in 0..18 {
            deep = deep.join(format!("d{i:02}{}", "x".repeat(240)));
            sealant_capture::longpath::create_dir(&deep).unwrap();
        }
        let file = deep.join("note.txt");
        std::io::Write::write_all(
            &mut sealant_capture::longpath::create(&file).unwrap(),
            b"one\n",
        )
        .unwrap();
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = ws.clone();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        let harness = runtime
            .spawn_managed(sh("exec sleep 3600", &ws))
            .expect("spawn");
        capture.start(runtime.clone(), harness.process_id);
        let modes = capture.runner().snapshot();
        assert_eq!(
            (modes.small_mode, modes.bulk_mode),
            (
                sealant_capture::WatchMode::Watched,
                sealant_capture::WatchMode::Watched
            ),
            "both classes are watched"
        );

        let first = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(first.complete, "{first:?}");
        let registered = registrar.chain().len();
        let before = capture.runner().snapshot();
        let again = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(again.complete, "{again:?}");
        let after = capture.runner().snapshot();
        assert_eq!(
            (after.small_snaps, after.bulk_snaps),
            (before.small_snaps, before.bulk_snaps),
            "a repeat final flush snaps nothing"
        );
        assert_eq!(registrar.chain().len(), registered);

        // A change down there after all: seen, and captured by the next final flush.
        std::io::Write::write_all(
            &mut sealant_capture::longpath::create(&file).unwrap(),
            b"two\n",
        )
        .unwrap();
        watcher_saw_small_change(&capture).await;
        let last = runtime.final_flush(None, Some(3_000)).await.unwrap();
        assert!(last.complete, "{last:?}");
        assert!(registrar.chain().len() > registered);
        let fresh = restore_head(tmp.path(), &registrar, "fresh");
        let restored = fresh.join(file.strip_prefix(&ws).unwrap());
        let mut text = String::new();
        std::io::Read::read_to_string(
            &mut sealant_capture::longpath::open(&restored).unwrap(),
            &mut text,
        )
        .unwrap();
        assert_eq!(text, "two\n");
    }

    /// A final flush is complete only once the registrar says it recorded the seal (decision
    /// 22): withheld past every ask, the flush answers `sealing` and so does `capture.status`;
    /// asked again once the registrar lets it stand, it answers complete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_withheld_seal_is_not_complete_until_the_registrar_records_it() {
        let tmp = tempfile::tempdir().unwrap();
        let (boot, registrar) = boot_tuned(
            tmp.path(),
            |store| store,
            |config| config.executor = Some(EXECUTOR.to_owned()),
        );
        registrar.withhold_seals(usize::MAX);
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = tmp.path().join("ws");
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(5_000)));
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        capture.start_without_harness(runtime.clone());

        let report = runtime.final_flush(None, None).await.unwrap();
        assert!(!report.complete, "{report:?}");
        assert_eq!(report.incomplete_reason.as_deref(), Some("sealing"));
        assert!(
            registrar.head().unwrap().manifest.final_seal.is_some(),
            "the sealing capture registered"
        );
        assert!(registrar.seals().is_empty());
        let status = capture.status();
        assert!(!status.complete, "{status:?}");
        assert_eq!(status.incomplete_reason.as_deref(), Some("sealing"));

        registrar.withhold_seals(0);
        let report = runtime.final_flush(None, None).await.unwrap();
        assert!(report.complete, "{report:?}");
        assert_eq!(registrar.seals().len(), 1);
        assert!(capture.status().complete);
    }
}
