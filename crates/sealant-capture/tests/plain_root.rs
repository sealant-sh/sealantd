//! A workspace root that is no repository, holding repository roots other engines capture
//! (ADR-0016): what its captures hold, what they leave to the repositories, and what a restore
//! brings back.

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use sealant_capture::manifest::{GitSection, Manifest};
use sealant_capture::{
    CaptureConfig, CaptureEngine, CaptureKind, Class, InMemoryRegistrar, LocalDir,
    MaterializeClass, MaterializeTargets, Materializer, SnapRequest,
};
use sealant_process::CommandGateExt;

fn git(root: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .current_dir(root)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .args(args)
        .stdin(Stdio::null())
        .output_gated()
        .expect("git");
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).to_string()
}

fn repository(root: &Path) {
    fs::create_dir_all(root).unwrap();
    git(root, &["init", "-q", "-b", "main"]);
    git(root, &["config", "user.email", "t@t"]);
    git(root, &["config", "user.name", "t"]);
    fs::write(root.join("lib.rs"), "pub fn f() {}\n").unwrap();
    git(root, &["add", "-A"]);
    git(root, &["commit", "-q", "-m", "one"]);
}

/// `/workspace/repo` of a two-repository project: the generated note and its link, something the
/// agent wrote beside the repositories, a dependency tree, and the repositories.
fn project(root: &Path) -> Vec<PathBuf> {
    fs::create_dir_all(root.join("notes")).unwrap();
    fs::write(root.join("AGENTS.md"), "api and web\n").unwrap();
    symlink("AGENTS.md", root.join("CLAUDE.md")).unwrap();
    fs::write(root.join("notes/run.sh"), "#!/bin/sh\n").unwrap();
    fs::set_permissions(root.join("notes/run.sh"), fs::Permissions::from_mode(0o750)).unwrap();
    fs::create_dir_all(root.join("node_modules/pkg")).unwrap();
    fs::write(root.join("node_modules/pkg/index.js"), "1\n").unwrap();
    let repositories = vec![root.join("api"), root.join("web")];
    for r in &repositories {
        repository(r);
    }
    repositories
}

fn config(root: &Path, repositories: Vec<PathBuf>) -> CaptureConfig {
    let mut config = CaptureConfig::new("wt-project", 1, root);
    config.plain = true;
    config.excluded.set(repositories);
    config
}

fn snap(engine: &mut CaptureEngine, kind: CaptureKind, class: Class) -> (Manifest, bool) {
    let staged = engine
        .snap(SnapRequest {
            kind,
            class,
            seq: 1,
        })
        .unwrap();
    (staged.manifest.manifest, staged.unchanged)
}

/// Ship what is staged; the store and the head it registered.
fn ship(engine: &CaptureEngine, base: &Path) -> (Arc<LocalDir>, Manifest) {
    let sink = Arc::new(LocalDir::new(&base.join("store")).unwrap());
    let registrar = Arc::new(InMemoryRegistrar::new("wt-project", 1, None));
    engine
        .shipper(sink.clone(), registrar.clone())
        .ship_pending()
        .unwrap();
    (sink, registrar.head().unwrap().manifest)
}

fn restore(sink: &LocalDir, manifest: &Manifest, to: &Path, repositories: Vec<PathBuf>) {
    let targets = MaterializeTargets::new(to, None);
    targets.excluded.set(repositories);
    Materializer::new(sink, targets)
        .materialize(manifest, MaterializeClass::All)
        .unwrap();
}

#[test]
fn a_plain_root_holds_its_own_files_and_none_of_the_repositories() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("repo");
    let repositories = project(&root);
    let old = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    fs::File::open(root.join("AGENTS.md"))
        .unwrap()
        .set_modified(old)
        .unwrap();

    let mut engine = CaptureEngine::open(config(&root, repositories), None).unwrap();
    let (first, _) = snap(&mut engine, CaptureKind::Final, Class::Small);
    assert_eq!(first.sections.git, GitSection::absent());
    snap(&mut engine, CaptureKind::Final, Class::Bulk);
    let (sink, head) = ship(&engine, tmp.path());

    let back = tmp.path().join("back");
    restore(
        &sink,
        &head,
        &back,
        vec![back.join("api"), back.join("web")],
    );
    assert_eq!(
        fs::read_to_string(back.join("CLAUDE.md")).unwrap(),
        "api and web\n"
    );
    assert_eq!(
        fs::read_link(back.join("CLAUDE.md")).unwrap(),
        Path::new("AGENTS.md")
    );
    assert_eq!(
        fs::metadata(back.join("AGENTS.md"))
            .unwrap()
            .modified()
            .unwrap(),
        old
    );
    let script = fs::metadata(back.join("notes/run.sh")).unwrap();
    assert_eq!(script.mode() & 0o7777, 0o750);
    assert!(back.join("node_modules/pkg/index.js").exists());
    for absent in [".git", "api", "web"] {
        assert!(!back.join(absent).exists(), "{absent} is not this root's");
    }
}

#[test]
fn a_change_in_a_repository_is_no_change_of_the_plain_root() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("repo");
    let repositories = project(&root);
    let mut engine = CaptureEngine::open(config(&root, repositories), None).unwrap();
    snap(&mut engine, CaptureKind::Auto, Class::Small);
    fs::write(root.join("api/lib.rs"), "pub fn g() {}\n").unwrap();
    let (_, unchanged) = snap(&mut engine, CaptureKind::Auto, Class::Small);
    assert!(unchanged);
    fs::write(root.join("AGENTS.md"), "api, web and sdk\n").unwrap();
    let (_, unchanged) = snap(&mut engine, CaptureKind::Auto, Class::Small);
    assert!(!unchanged);
}

/// A re-plan over a live disk: what the head does not name goes, the repositories stay as they
/// are — also when the head, from before one was a root of its own, names files there.
#[test]
fn a_restore_over_the_disk_never_touches_a_repository_root() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("repo");
    let repositories = project(&root);
    // `web` is still files of the main root in this capture.
    let mut engine =
        CaptureEngine::open(config(&root, vec![repositories[0].clone()]), None).unwrap();
    snap(&mut engine, CaptureKind::Checkpoint, Class::Small);
    let (sink, head) = ship(&engine, tmp.path());

    let live = tmp.path().join("live");
    project(&live);
    fs::write(live.join("stale.txt"), "gone\n").unwrap();
    for r in ["api", "web"] {
        fs::write(live.join(r).join("lib.rs"), "edited\n").unwrap();
        fs::write(live.join(r).join("new.rs"), "new\n").unwrap();
    }
    restore(
        &sink,
        &head,
        &live,
        vec![live.join("api"), live.join("web")],
    );
    assert!(!live.join("stale.txt").exists());
    for r in ["api", "web"] {
        assert_eq!(
            fs::read_to_string(live.join(r).join("lib.rs")).unwrap(),
            "edited\n"
        );
        assert!(live.join(r).join("new.rs").exists());
    }
}

/// A final flush says complete only over a capture that brings everything back: a linked
/// worktree made beside a repository keeps its index and `HEAD` in that repository, which this
/// root does not hold.
#[test]
fn a_repositorys_linked_worktree_in_the_plain_root_fails_a_final_snap() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("repo");
    let repositories = project(&root);
    git(&root.join("api"), &["worktree", "add", "-q", "../api-fix"]);
    let mut engine = CaptureEngine::open(config(&root, repositories), None).unwrap();
    snap(&mut engine, CaptureKind::Auto, Class::Small);
    let error = engine
        .snap(SnapRequest {
            kind: CaptureKind::Final,
            class: Class::Small,
            seq: 2,
        })
        .expect_err("the worktree's index is in no capture of this root");
    assert!(error.to_string().contains("api-fix"), "{error}");
}

/// A repository someone makes at the plain root itself is files like any other there.
#[test]
fn a_repository_made_at_a_plain_root_comes_back_as_it_was() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("repo");
    let repositories = project(&root);
    git(&root, &["init", "-q", "-b", "main"]);
    let mut engine = CaptureEngine::open(config(&root, repositories), None).unwrap();
    let (manifest, _) = snap(&mut engine, CaptureKind::Final, Class::Small);
    assert!(manifest.sections.git.is_absent());
    let (sink, head) = ship(&engine, tmp.path());
    let back = tmp.path().join("back");
    restore(&sink, &head, &back, Vec::new());
    assert_eq!(
        git(&back, &["symbolic-ref", "HEAD"]).trim(),
        "refs/heads/main"
    );
}

#[test]
fn a_repository_root_under_a_repository_is_in_no_class_of_it() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("repo");
    repository(&root);
    repository(&root.join("sdk"));
    let config = CaptureConfig::new("wt-project", 1, &root);
    config.excluded.set(vec![root.join("sdk")]);
    let mut engine = CaptureEngine::open(config, None).unwrap();
    let (manifest, _) = snap(&mut engine, CaptureKind::Final, Class::Small);
    let tree = manifest.sections.git.worktree_tree_id().unwrap().to_owned();
    let names = git(&root, &["ls-tree", "-r", "--name-only", &tree]);
    assert_eq!(names.trim(), "lib.rs");
    assert_eq!(git(&root, &["status", "--porcelain"]), "");
    let (sink, head) = ship(&engine, tmp.path());
    let back = tmp.path().join("back");
    restore(&sink, &head, &back, Vec::new());
    assert!(back.join("lib.rs").exists());
    assert!(!back.join("sdk").exists());
}
