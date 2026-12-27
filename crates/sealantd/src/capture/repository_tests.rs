//! A session that holds repositories (ADR-0016): the boot, the re-plan, the fence and the flushes
//! over a registrar that keeps one chain, epoch and lease per root.

use std::path::{Path, PathBuf};
use std::process::Command as Proc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use sealant_capture::registrar::{ExistingRoot, PlanGetRequest, PlanRemote, SessionRegistrar};
use sealant_capture::sink::{BlobSource, PutOutcome, SinkError};
use sealant_capture::{
    BlobSink, CaptureConfig, CaptureEngine, CaptureKind as EngineKind, Class, InMemoryRegistrar,
    LocalDir, Registrar, SnapRequest,
};
use sealant_process::CommandGateExt;
use sealant_protocol::{
    CaptureKind, CaptureReplanned, CaptureRepositoryOutcome, CaptureRepositoryReplanned,
    CaptureStatusReport,
};
use sealant_runtime_core::{RuntimeConfig, new_runtime_id};

use super::CaptureRuntime;
use crate::boot::BootError;
use crate::boot::capture::{CaptureBoot, boot_from};
use crate::boot::config::CaptureSourceConfig;
use crate::runtime::Runtime;
use crate::shutdown::ShutdownSignal;

const LAUNCH: &str = "launch-1";

fn git(root: &Path, args: &[&str]) -> String {
    let out = Proc::new("git")
        .current_dir(root)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .args(["-c", "user.email=t@t", "-c", "user.name=t"])
        .args(args)
        .stdin(std::process::Stdio::null())
        .output_gated()
        .expect("git");
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn write(path: impl AsRef<Path>, text: &str) {
    std::fs::create_dir_all(path.as_ref().parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn read(path: impl AsRef<Path>) -> String {
    std::fs::read_to_string(path).unwrap()
}

/// A repository at `root` with one commit of `lib.rs` saying `text`.
fn repository(root: &Path, text: &str) {
    std::fs::create_dir_all(root).unwrap();
    git(root, &["init", "-q", "-b", "main"]);
    write(root.join("lib.rs"), text);
    git(root, &["add", "-A"]);
    git(root, &["commit", "-q", "-m", "one"]);
}

/// The store, refusing every PUT of one worktree's while that is held.
struct Held {
    store: LocalDir,
    prefix: String,
    held: AtomicBool,
}

impl BlobSink for Held {
    fn put_if_absent(&self, key: &str, source: BlobSource<'_>) -> Result<PutOutcome, SinkError> {
        if self.held.load(Ordering::SeqCst) && key.starts_with(&self.prefix) {
            return Err(SinkError::Http {
                method: "PUT",
                key: key.to_owned(),
                status: 403,
            });
        }
        self.store.put_if_absent(key, source)
    }

    fn get(&self, key: &str) -> Result<Vec<u8>, SinkError> {
        self.store.get(key)
    }

    fn exists(&self, key: &str) -> Result<bool, SinkError> {
        self.store.exists(key)
    }
}

/// One session: `/workspace` is `<tmp>/workspace`, and each root's chain outlives a boot.
struct Session {
    tmp: tempfile::TempDir,
    main: Arc<InMemoryRegistrar>,
    registrar: Arc<SessionRegistrar>,
    store: Arc<Held>,
}

impl Session {
    fn new() -> Self {
        Self::of_launch(LAUNCH)
    }

    fn of_launch(launch: &str) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let main = Arc::new(InMemoryRegistrar::new("wt-main", 1, None).with_executor(launch));
        Self {
            registrar: Arc::new(SessionRegistrar::new(Arc::clone(&main))),
            store: Arc::new(Held {
                store: LocalDir::new(&tmp.path().join("store")).unwrap(),
                prefix: "captures/wt-web/".to_owned(),
                held: AtomicBool::new(false),
            }),
            main,
            tmp,
        }
    }

    fn workspace(&self) -> PathBuf {
        self.tmp.path().join("workspace")
    }

    /// The main root.
    fn repo(&self) -> PathBuf {
        self.workspace().join("repo")
    }

    /// A chain for `wt-<name>`, holding a base of one commit when `text` says what it is.
    fn chain(&self, name: &str, text: Option<&str>) -> Arc<InMemoryRegistrar> {
        let worktree = format!("wt-{name}");
        let registrar = Arc::new(InMemoryRegistrar::new(&worktree, 1, None).with_executor(LAUNCH));
        if let Some(text) = text {
            self.publish(&registrar, name, text);
        }
        registrar
    }

    /// Register a repository saying `text` as the head of `registrar`, as Mend registers a base:
    /// with no configuration of its own.
    fn publish(&self, registrar: &Arc<InMemoryRegistrar>, name: &str, text: &str) {
        let src = self.tmp.path().join(format!("src-{name}"));
        repository(&src, text);
        std::fs::remove_file(src.join(".git/config")).unwrap();
        let mut engine =
            CaptureEngine::open(CaptureConfig::new(&registrar.worktree_id(), 1, &src), None)
                .unwrap();
        for (seq, class) in [(1, Class::Small), (2, Class::Bulk)] {
            engine
                .snap(SnapRequest {
                    kind: EngineKind::Checkpoint,
                    class,
                    seq,
                })
                .unwrap();
        }
        engine
            .shipper(self.store.clone(), registrar.clone())
            .ship_pending()
            .unwrap();
    }

    /// Name the repository at `path` in the plans from now on.
    fn holds(&self, path: PathBuf, existing: ExistingRoot, chain: &Arc<InMemoryRegistrar>) {
        self.registrar
            .add_repository(&path, existing, Arc::clone(chain));
    }

    fn boot(&self, recovery: bool) -> Result<CaptureBoot, BootError> {
        std::fs::create_dir_all(self.workspace()).unwrap();
        boot_from(
            self.registrar.clone(),
            Some(self.store.clone()),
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
                recovery,
                launch_id: None,
                owners: None,
                dial: sealant_capture::Dial::Tcp,
            },
            &self.repo(),
            &self.workspace(),
        )
    }

    /// Boot and start the engines, as the daemon does.
    fn start(&self) -> (Arc<Runtime>, Arc<CaptureRuntime>) {
        self.run(self.boot(false).unwrap())
    }

    fn run(&self, boot: CaptureBoot) -> (Arc<Runtime>, Arc<CaptureRuntime>) {
        let mut config = RuntimeConfig::new(new_runtime_id());
        config.workspace_root = self.workspace();
        let runtime = Runtime::new(config, Arc::new(ShutdownSignal::new(3_000)));
        runtime.set_subreaper_for_test(true);
        runtime.mark_healthy();
        let capture = CaptureRuntime::new(boot);
        assert!(runtime.install_capture(capture.clone()));
        capture.start_without_harness(runtime.clone());
        (runtime, capture)
    }
}

/// A project of `api` and `web` beside each other, neither changed yet.
fn project() -> (Session, Arc<InMemoryRegistrar>, Arc<InMemoryRegistrar>) {
    let session = Session::new();
    let api = session.chain("api", Some("api base\n"));
    let web = session.chain("web", Some("web base\n"));
    for (name, chain) in [("api", &api), ("web", &web)] {
        session.holds(session.repo().join(name), ExistingRoot::Materialise, chain);
    }
    (session, api, web)
}

async fn blocking<R: Send + 'static>(
    capture: &Arc<CaptureRuntime>,
    f: impl FnOnce(&CaptureRuntime) -> R + Send + 'static,
) -> R {
    let capture = Arc::clone(capture);
    tokio::task::spawn_blocking(move || f(&capture))
        .await
        .unwrap()
}

async fn replan(capture: &Arc<CaptureRuntime>) -> CaptureReplanned {
    blocking(capture, |c| c.replan()).await.unwrap()
}

async fn eventually(what: &str, done: impl Fn() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(20), "{what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn root_of<'a>(report: &'a CaptureStatusReport, name: &str) -> &'a CaptureStatusReport {
    &report
        .roots
        .iter()
        .find(|r| r.name == name)
        .unwrap_or_else(|| panic!("no root {name:?} in {report:?}"))
        .status
}

fn only(replanned: &CaptureReplanned) -> &CaptureRepositoryReplanned {
    let [one] = replanned.repositories.as_slice() else {
        panic!("one repository: {replanned:?}");
    };
    one
}

/// What a head's commit and worktree say `lib.rs` is, restored from the store alone.
fn restored(session: &Session, chain: &InMemoryRegistrar, name: &str) -> PathBuf {
    let to = session.tmp.path().join(name);
    sealant_capture::Materializer::new(
        session.store.as_ref(),
        sealant_capture::MaterializeTargets::new(&to, None),
    )
    .materialize(
        &chain.head().unwrap().manifest,
        sealant_capture::MaterializeClass::All,
    )
    .unwrap();
    to
}

/// The whole life of a multi-repository session: a main root that is no repository, both
/// repositories restored under it, work in every root, one final flush that says complete for all
/// of them, and a pickup on another machine that finds it all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_project_of_several_repositories_is_saved_and_picked_up_whole() {
    let (session, api, web) = project();
    api.set_remotes(vec![PlanRemote {
        name: "origin".to_owned(),
        url: "git@example.invalid:acme/api.git".to_owned(),
    }]);
    let (runtime, capture) = session.start();
    let repo = session.repo();
    assert!(!repo.join(".git").exists());
    assert_eq!(read(repo.join("api/lib.rs")), "api base\n");
    assert_eq!(read(repo.join("web/lib.rs")), "web base\n");
    assert_eq!(
        git(&repo.join("api"), &["remote", "get-url", "origin"]),
        "git@example.invalid:acme/api.git"
    );

    write(repo.join("AGENTS.md"), "api and web\n");
    write(repo.join("api/lib.rs"), "api committed\n");
    git(&repo.join("api"), &["commit", "-qam", "two"]);
    write(repo.join("web/new.rs"), "web untracked\n");

    // A checkpoint is of every root at once.
    let staged = blocking(&capture, |c| c.snap(CaptureKind::Checkpoint))
        .await
        .unwrap();
    assert_eq!(staged.n, 0);
    let names: Vec<_> = staged
        .repositories
        .iter()
        .map(|r| {
            (
                r.name.as_str(),
                r.worktree_id.as_str(),
                r.n,
                r.error.clone(),
            )
        })
        .collect();
    assert_eq!(
        names,
        [
            ("api", "wt-api", Some(2), None),
            ("web", "wt-web", Some(2), None)
        ]
    );

    let report = runtime.final_flush(None, Some(50)).await.unwrap();
    assert!(report.complete, "{report:?}");
    assert_eq!(report.worktree_id, "wt-main");
    let roots: Vec<_> = report
        .roots
        .iter()
        .map(|r| (r.name.as_str(), PathBuf::from(&r.path), r.status.complete))
        .collect();
    assert_eq!(
        roots,
        [
            ("", repo.clone(), true),
            ("api", repo.join("api"), true),
            ("web", repo.join("web"), true)
        ]
    );
    for chain in [&session.main, &api, &web] {
        let head = chain.head().unwrap();
        assert_eq!(chain.seals().last().map(|(n, _)| *n), Some(head.n));
        assert_eq!(head.manifest.worktree_id, chain.worktree_id());
    }
    assert!(
        session
            .main
            .head()
            .unwrap()
            .manifest
            .sections
            .git
            .is_absent()
    );

    // Another machine: the same chains, an empty disk.
    std::fs::remove_dir_all(session.workspace()).unwrap();
    session.boot(false).unwrap();
    assert_eq!(read(repo.join("AGENTS.md")), "api and web\n");
    assert!(!repo.join(".git").exists());
    assert_eq!(read(repo.join("api/lib.rs")), "api committed\n");
    assert_eq!(git(&repo.join("api"), &["log", "-1", "--format=%s"]), "two");
    assert_eq!(read(repo.join("web/new.rs")), "web untracked\n");
    assert_eq!(
        git(&repo.join("web"), &["status", "--porcelain"]),
        "?? new.rs"
    );
}

/// `mend repo add` while the session runs: the clone is adopted as it is, its checkpoint is the
/// chain's first capture, and the main root — with work the registrar has not taken yet — is not
/// brought back to its registered head.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repository_cloned_into_a_running_session_is_adopted() {
    let session = Session::new();
    session.publish(&session.main, "main", "main base\n");
    let (runtime, capture) = session.start();
    session.main.set_lease_alive(false);
    write(session.repo().join("lib.rs"), "main edited\n");
    write(session.repo().join("new.rs"), "main new\n");
    blocking(&capture, |c| c.snap(CaptureKind::Turn))
        .await
        .unwrap();

    let sdk = session.workspace().join("repos/sdk");
    repository(&sdk, "sdk cloned\n");
    write(sdk.join("wip.rs"), "not committed\n");
    let chain = session.chain("sdk", None);
    session.holds(sdk.clone(), ExistingRoot::Adopt, &chain);

    let replanned = replan(&capture).await;
    assert_eq!(replanned.files_written + replanned.removed, 0);
    assert_eq!(read(session.repo().join("lib.rs")), "main edited\n");
    assert_eq!(read(session.repo().join("new.rs")), "main new\n");
    assert_eq!(capture.status().roots[0].status.pending, 1);
    let adopted = only(&replanned);
    assert_eq!(adopted.outcome, CaptureRepositoryOutcome::Adopted);
    assert_eq!((adopted.head_n, &adopted.error), (Some(0), &None));
    eventually("the checkpoint registers", || chain.head().is_some()).await;
    let first = &chain.chain()[0];
    assert_eq!(Some(&first.capture_id), adopted.head_capture_id.as_ref());
    assert_eq!(first.manifest.kind, EngineKind::Checkpoint);
    assert_eq!(first.manifest.parent, None);

    // Asked again, nothing is done.
    let again = replan(&capture).await;
    assert!(again.unchanged, "{again:?}");
    assert_eq!(only(&again).outcome, CaptureRepositoryOutcome::Unchanged);

    session.main.set_lease_alive(true);
    let report = runtime.final_flush(None, Some(50)).await.unwrap();
    assert!(report.complete, "{report:?}");
    assert_eq!(
        read(restored(&session, &session.main, "main-back").join("lib.rs")),
        "main edited\n"
    );
    let back = restored(&session, &chain, "sdk-back");
    assert_eq!(read(back.join("lib.rs")), "sdk cloned\n");
    assert_eq!(read(back.join("wip.rs")), "not committed\n");
    assert_eq!(git(&back, &["log", "-1", "--format=%s"]), "one");
}

/// The chain of an adopted repository can hold a base already (Mend's capture 0): the disk
/// continues it rather than being brought back to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_adopted_repository_continues_the_chain_it_is_given() {
    let session = Session::new();
    session.publish(&session.main, "main", "main base\n");
    let (runtime, capture) = session.start();
    let chain = session.chain("sdk", Some("sdk base\n"));
    let base = chain.head().unwrap();
    let sdk = session.workspace().join("repos/sdk");
    // Not a descendant of the base, and none of its objects here.
    repository(&sdk, "sdk of today\n");
    session.holds(sdk.clone(), ExistingRoot::Adopt, &chain);
    let replanned = replan(&capture).await;
    assert_eq!(only(&replanned).head_n, Some(base.n + 1), "{replanned:?}");
    assert_eq!(read(sdk.join("lib.rs")), "sdk of today\n");
    assert!(runtime.final_flush(None, Some(50)).await.unwrap().complete);
    let next = &chain.chain()[usize::try_from(base.n).unwrap() + 1];
    assert_eq!(next.manifest.parent.as_ref(), Some(&base.capture_id));
    assert_eq!(
        read(restored(&session, &chain, "back").join("lib.rs")),
        "sdk of today\n"
    );
}

/// One re-plan, three repositories: a path that holds something else fails alone — its files stay,
/// and stay the plain main root's to save — while an empty path gets its head.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_path_that_is_no_repository_fails_only_itself() {
    let (session, api, _web) = project();
    let (runtime, capture) = session.start();
    let repo = session.repo();
    write(repo.join("notes/todo.md"), "by hand\n");
    let notes = session.chain("notes", Some("notes base\n"));
    let sdk = session.chain("sdk", Some("sdk base\n"));
    session.holds(repo.join("notes"), ExistingRoot::Adopt, &notes);
    session.holds(repo.join("sdk"), ExistingRoot::Materialise, &sdk);
    write(repo.join("api/lib.rs"), "api edited\n");

    let replanned = replan(&capture).await;
    let outcomes: Vec<_> = replanned
        .repositories
        .iter()
        .map(|r| (r.name.as_str(), r.outcome, r.error_code.as_deref()))
        .collect();
    assert_eq!(
        outcomes,
        [
            ("api", CaptureRepositoryOutcome::Unchanged, None),
            ("web", CaptureRepositoryOutcome::Unchanged, None),
            (
                "notes",
                CaptureRepositoryOutcome::Failed,
                Some("not_a_repository")
            ),
            ("sdk", CaptureRepositoryOutcome::Materialised, None),
        ]
    );
    assert_eq!(read(repo.join("notes/todo.md")), "by hand\n");
    assert_eq!(read(repo.join("sdk/lib.rs")), "sdk base\n");
    assert_eq!(read(repo.join("api/lib.rs")), "api edited\n");

    let report = runtime.final_flush(None, Some(50)).await.unwrap();
    assert!(report.complete, "{report:?}");
    assert_eq!(
        root_of(&report, "notes").incomplete_reason.as_deref(),
        Some("not_a_repository")
    );
    assert_eq!(notes.chain().len(), 2, "nothing registered under it");
    let back = restored(&session, &session.main, "main-back");
    assert_eq!(read(back.join("notes/todo.md")), "by hand\n");
    assert!(!back.join("sdk").exists());
    assert_eq!(
        read(restored(&session, &api, "api-back").join("lib.rs")),
        "api edited\n"
    );
}

/// A repository's lease goes to another executor: its captures stop and the flush says which root
/// it was, while the main root is not paused and every other root is saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repositorys_lost_lease_stops_only_that_repository() {
    let (session, api, web) = project();
    let boot = session.boot(false).unwrap();
    web.set_live_epoch(2);
    let (runtime, capture) = session.run(boot);
    // The first heartbeat of each root says how its lease stands.
    eventually("web's heartbeat is fenced", || {
        root_of(&capture.status(), "web").fenced
    })
    .await;
    write(session.repo().join("AGENTS.md"), "note\n");
    write(session.repo().join("api/lib.rs"), "api edited\n");
    write(session.repo().join("web/lib.rs"), "web edited\n");
    let status = capture.status();
    assert!(!status.fenced && !status.paused, "{status:?}");
    assert!(!root_of(&status, "api").fenced);
    assert!(root_of(&status, "web").paused);

    let report = runtime.final_flush(Some(20_000), Some(50)).await.unwrap();
    assert!(!report.complete);
    assert_eq!(report.incomplete_reason.as_deref(), Some("fenced"));
    assert!(root_of(&report, "").complete, "{report:?}");
    assert!(root_of(&report, "api").complete, "{report:?}");
    assert_eq!(
        root_of(&report, "web").incomplete_reason.as_deref(),
        Some("fenced")
    );
    assert_eq!(
        read(restored(&session, &api, "api-back").join("lib.rs")),
        "api edited\n"
    );
    assert_eq!(web.head().unwrap().n, 1, "nothing of web's registered");
}

/// A flush adds up what is left over the roots and says whose it is; the root that is behind holds
/// no other back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_sums_what_is_left_and_names_the_root_behind() {
    let (session, api, _web) = project();
    let (runtime, capture) = session.start();
    session.store.held.store(true, Ordering::SeqCst);
    write(session.repo().join("AGENTS.md"), "note\n");
    write(session.repo().join("api/lib.rs"), "api edited\n");
    write(session.repo().join("web/lib.rs"), "web edited\n");
    let report = blocking(&capture, |c| c.flush_suspend(Duration::from_millis(500)))
        .await
        .unwrap();
    let behind = root_of(&report, "web");
    assert!(behind.pending > 0 && behind.pending_bytes > 0, "{report:?}");
    assert_eq!(
        (report.pending, report.pending_bytes),
        report.roots.iter().fold((0, 0), |(n, bytes), r| (
            n + r.status.pending,
            bytes + r.status.pending_bytes
        ))
    );
    // A loaded machine may not get the others in within the deadline; they do not wait for web.
    eventually("the other roots drain", || {
        let status = capture.status();
        root_of(&status, "").pending + root_of(&status, "api").pending == 0
    })
    .await;
    for chain in [&session.main, &api] {
        assert_eq!(chain.head().unwrap().manifest.kind, EngineKind::Suspend);
    }

    let start = Instant::now();
    loop {
        let report = runtime.final_flush(Some(500), Some(50)).await.unwrap();
        assert!(!report.complete && report.pending > 0, "{report:?}");
        if root_of(&report, "").complete && root_of(&report, "api").complete {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(30), "{report:?}");
    }
    session.store.held.store(false, Ordering::SeqCst);
    let report = runtime.final_flush(None, Some(50)).await.unwrap();
    assert!(report.complete && report.pending == 0, "{report:?}");
}

/// A daemon restarted on its own disk leaves every root as it is: nothing staged or written since
/// the last capture is taken back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_on_the_same_disk_resumes_every_root() {
    let (session, _api, web) = project();
    let (_runtime, capture) = session.start();
    let repo = session.repo();
    write(repo.join("AGENTS.md"), "note\n");
    write(repo.join("web/lib.rs"), "web captured\n");
    session.store.held.store(true, Ordering::SeqCst);
    blocking(&capture, |c| c.snap(CaptureKind::Turn))
        .await
        .unwrap();
    for root in capture.repositories().iter().chain([&capture]) {
        root.runner().stop();
    }
    write(repo.join("web/lib.rs"), "web after the last capture\n");
    write(repo.join("AGENTS.md"), "note after\n");
    session.store.held.store(false, Ordering::SeqCst);

    let boot = session.boot(false).unwrap();
    assert!(boot.resumed);
    assert!(boot.session.repositories.iter().any(|r| r.resumed));
    assert_eq!(
        read(repo.join("web/lib.rs")),
        "web after the last capture\n"
    );
    assert_eq!(read(repo.join("AGENTS.md")), "note after\n");
    let (runtime, _capture) = session.run(boot);
    let report = runtime.final_flush(None, Some(50)).await.unwrap();
    assert!(report.complete, "{report:?}");
    assert_eq!(
        read(restored(&session, &web, "web-back").join("lib.rs")),
        "web after the last capture\n"
    );
}

/// A recovery saves every root it can, and is not complete while one of the session's is on the
/// disk only.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recovery_that_cannot_resume_one_repository_saves_the_rest() {
    let (session, api, web) = project();
    let (_runtime, capture) = session.start();
    let repo = session.repo();
    write(repo.join("api/lib.rs"), "api edited\n");
    write(repo.join("web/lib.rs"), "web edited\n");
    blocking(&capture, |c| c.snap(CaptureKind::Turn))
        .await
        .unwrap();
    for root in capture.repositories().iter().chain([&capture]) {
        root.runner().stop();
    }
    // Web's chain moved on without this disk.
    let other = session.tmp.path().join("other");
    repository(&other, "web of another executor\n");
    let mut engine = CaptureEngine::open(CaptureConfig::new("wt-web", 1, &other), None).unwrap();
    let moved = Arc::new(InMemoryRegistrar::new("wt-web", 1, None).with_executor(LAUNCH));
    engine
        .snap(SnapRequest {
            kind: EngineKind::Turn,
            class: Class::Small,
            seq: 9,
        })
        .unwrap();
    engine
        .shipper(session.store.clone(), moved.clone())
        .ship_pending()
        .unwrap();
    session.registrar.remove_repository("web");
    session.holds(repo.join("web"), ExistingRoot::Materialise, &moved);
    drop(web);

    let (runtime, _capture) = session.run(session.boot(true).unwrap());
    assert_eq!(read(repo.join("web/lib.rs")), "web edited\n");
    let report = runtime.final_flush(None, Some(50)).await.unwrap();
    assert_eq!(report.incomplete_reason.as_deref(), Some("unavailable"));
    assert!(root_of(&report, "").complete && root_of(&report, "api").complete);
    assert_eq!(
        read(restored(&session, &api, "api-back").join("lib.rs")),
        "api edited\n"
    );
}

/// A standby of a multi-repository project, claimed: every root moves from the placeholder's
/// identity to the session's, each onto its own head.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_claimed_standby_moves_every_root() {
    let (session, api, web) = project();
    let (runtime, capture) = session.start();
    session.main.set_worktree_id("wt-session");
    session.main.set_live_epoch(4);
    api.set_worktree_id("wt-session-api");
    api.set_live_epoch(4);
    web.set_worktree_id("wt-session-web");
    web.set_live_epoch(4);
    let replanned = replan(&capture).await;
    assert_eq!(replanned.worktree_id, "wt-session");
    assert!(
        replanned
            .repositories
            .iter()
            .all(|r| r.outcome == CaptureRepositoryOutcome::Materialised),
        "{replanned:?}"
    );
    write(session.repo().join("web/lib.rs"), "web edited\n");
    let report = runtime.final_flush(None, Some(50)).await.unwrap();
    assert!(report.complete, "{report:?}");
    let head = web.head().unwrap().manifest;
    assert_eq!(
        (head.worktree_id.as_str(), head.epoch),
        ("wt-session-web", 4)
    );
}

/// A standby no session claimed holds nothing of anyone's in any root: its release does not wait
/// for captures the registrar refuses to take for a placeholder.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unclaimed_standby_is_released_with_nothing_to_save_in_any_root() {
    let session = Session::of_launch("standby:1");
    let api = session.chain("api", Some("api base\n"));
    session.holds(session.repo().join("api"), ExistingRoot::Materialise, &api);
    let (runtime, capture) = session.start();
    session.main.set_lease_alive(false);
    api.set_lease_alive(false);
    write(session.repo().join("api/setup.log"), "by the boot itself\n");
    blocking(&capture, |c| c.snap(CaptureKind::Auto))
        .await
        .unwrap();
    assert!(capture.status().pending > 0);
    let report = runtime.final_flush(Some(5_000), Some(50)).await.unwrap();
    assert!(report.complete && report.pending == 0, "{report:?}");
    assert!(capture.nothing_to_save());
    assert_eq!(api.chain().len(), 2);
}

/// A census takes every process of the daemon's still alive for a writer, and kills it: another
/// root's snap, which runs git, is waited for first.
#[test]
fn a_census_waits_for_the_other_roots_snaps() {
    let (session, _api, _web) = project();
    let capture = CaptureRuntime::new(session.boot(false).unwrap());
    let snapping = Arc::new(AtomicBool::new(false));
    let (started, running) = std::sync::mpsc::channel();
    let web = Arc::clone(&capture.repositories()[1]);
    let busy = Arc::clone(&snapping);
    let snap = std::thread::spawn(move || {
        web.runner().with_engine(|_| {
            busy.store(true, Ordering::SeqCst);
            started.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(200));
            busy.store(false, Ordering::SeqCst);
        });
    });
    running.recv().unwrap();
    let alive = capture
        .census
        .take(capture.root(), || snapping.load(Ordering::SeqCst));
    assert!(!alive, "a snap of web ran during the main root's census");
    snap.join().unwrap();
}

/// An executor that booted without repositories made its main root a repository: a plan whose main
/// root is none cannot move onto it, and says so before anything is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_standby_with_a_repository_at_its_root_is_not_claimed_for_a_plain_one() {
    let session = Session::new();
    let (_runtime, capture) = session.start();
    assert!(session.repo().join(".git").exists());
    session.main.set_worktree_id("wt-session");
    let api = session.chain("api", Some("api base\n"));
    session.holds(session.repo().join("api"), ExistingRoot::Materialise, &api);
    let error = blocking(&capture, |c| c.replan()).await.unwrap_err();
    assert_eq!(
        error.detail.unwrap()["reason"],
        serde_json::json!("root-is-a-repository")
    );
    assert!(!session.repo().join("api").exists());
    assert_eq!(capture.status().worktree_id, "wt-main");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repository_the_plan_no_longer_names_stops_and_stays_on_disk() {
    let (session, _api, web) = project();
    let (runtime, capture) = session.start();
    session.registrar.remove_repository("web");
    let replanned = replan(&capture).await;
    let stopped = replanned
        .repositories
        .iter()
        .find(|r| r.name == "web")
        .unwrap();
    assert_eq!(stopped.outcome, CaptureRepositoryOutcome::Stopped);
    write(session.repo().join("web/lib.rs"), "web edited\n");
    let report = runtime.final_flush(None, Some(50)).await.unwrap();
    assert!(report.complete, "{report:?}");
    assert_eq!(report.roots.len(), 2);
    assert_eq!(web.head().unwrap().n, 1);
    // Under the main root, it is the main root's to save again.
    let back = restored(&session, &session.main, "back");
    assert_eq!(read(back.join("web/lib.rs")), "web edited\n");
}

/// A plan with a repository outside the places the layout gives one is a control-plane bug: the
/// boot fails before anything is written.
#[test]
fn a_plan_that_names_another_path_fails_the_boot() {
    let session = Session::new();
    let api = session.chain("api", Some("api base\n"));
    session.holds(
        session.workspace().join("elsewhere/api"),
        ExistingRoot::Materialise,
        &api,
    );
    let error = session.boot(false).expect_err("refused");
    assert!(error.to_string().contains("elsewhere/api"), "{error}");
    assert!(!session.repo().join(".git").exists());
}

/// Without repositories nothing changes: the main root is a repository, no root is listed, and an
/// answer encodes as it did. An executor that does not read the feature is told of none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_session_without_repositories_is_as_before() {
    let session = Session::new();
    session.publish(&session.main, "main", "main base\n");
    let (runtime, capture) = session.start();
    let staged = blocking(&capture, |c| c.snap(CaptureKind::Turn))
        .await
        .unwrap();
    let replanned = replan(&capture).await;
    assert!(replanned.unchanged);
    let report = runtime.final_flush(None, Some(50)).await.unwrap();
    assert!(report.complete, "{report:?}");
    for answer in [
        serde_json::to_value(&staged).unwrap(),
        serde_json::to_value(&replanned).unwrap(),
        serde_json::to_value(&report).unwrap(),
    ] {
        assert!(answer.get("roots").is_none() && answer.get("repositories").is_none());
    }

    let api = session.chain("api", Some("api base\n"));
    session.holds(
        session.workspace().join("repos/api"),
        ExistingRoot::Adopt,
        &api,
    );
    let mut older = PlanGetRequest::booting(None);
    older
        .manifest_features
        .as_mut()
        .unwrap()
        .retain(|f| f != "repositories");
    let plan = session.registrar.plan_get(&older).unwrap();
    assert!(plan.repositories.is_empty());
    let plan = serde_json::to_value(&plan).unwrap();
    assert!(plan.get("repositories").is_none());
}
