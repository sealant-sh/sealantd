//! The session's repositories beside the main worktree (ADR-0016): which of the plan's this
//! daemon carries, and how one is brought up — at boot after the main root, or by a
//! `capture.replan` while the session runs.
//!
//! Each is a capture root of its own, opened as the main one is ([`super::capture::open_root`])
//! under its own worktree id and lease epoch, with its own staging under its own root. It has no
//! harness home. The main root leaves every repository under it alone.

use std::collections::BTreeSet;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use sealant_capture::gitpack::GitRepo;
use sealant_capture::index::DAEMON_DIR;
use sealant_capture::registrar::{ExistingRoot, PlanGetResponse, PlanRepository};
use sealant_capture::roots::ExcludedRoots;
use sealant_capture::watch::WatchLedger;
use sealant_capture::{BlobSink, Registrar};

use crate::boot::capture::{CaptureBoot, PlanTerms, RootSpec, open_root, sink_for};
use crate::boot::config::CaptureSourceConfig;
use crate::boot::error::BootError;

/// The directory under the workspace root that holds the projects added to a session.
pub const REPOSITORIES_DIR: &str = "repos";

/// Longest repository name.
const NAME_MAX: usize = 64;

/// Why a repository of the plan is not captured.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RepositoryError {
    /// The plan names a root this daemon does not capture: a control-plane bug.
    #[error("the plan's repository {name:?} at {path:?}: {reason}")]
    Invalid {
        /// The name the plan gives.
        name: String,
        /// The path the plan gives.
        path: String,
        /// What is wrong with it.
        reason: String,
    },
    /// Something other than a git repository stands at the path. It is left as it is.
    #[error("{path} is not a git repository: {reason}")]
    NotARepository {
        /// The path.
        path: String,
        /// What was found.
        reason: String,
    },
    /// The store cannot hold what a capture of it holds.
    #[error("{0}")]
    StoreUnfit(String),
    /// Its head could not be restored, or its engine not opened.
    #[error("{0}")]
    Restore(String),
}

impl RepositoryError {
    /// The code the control plane branches on.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::Invalid { .. } => "invalid_repository",
            Self::NotARepository { .. } => "not_a_repository",
            Self::StoreUnfit(_) => "store_unfit",
            Self::Restore(_) => "restore_failed",
        }
    }
}

impl From<BootError> for RepositoryError {
    fn from(error: BootError) -> Self {
        match error {
            BootError::StoreUnfit(gap) => Self::StoreUnfit(gap),
            other => Self::Restore(other.to_string()),
        }
    }
}

/// A repository the plan names that no engine captures.
#[derive(Debug, Clone)]
pub struct UnavailableRoot {
    /// Its name.
    pub name: String,
    /// Its path.
    pub path: PathBuf,
    /// Its worktree.
    pub worktree_id: String,
    /// The epoch the plan names.
    pub epoch: u64,
    /// The disk may hold work of it that nothing saves: no final flush is complete meanwhile.
    pub holds_work: bool,
}

impl UnavailableRoot {
    pub(crate) fn of(repository: &PlanRepository, holds_work: bool) -> Self {
        Self {
            name: repository.name.clone(),
            path: PathBuf::from(&repository.path),
            worktree_id: repository.worktree_id.clone(),
            epoch: repository.epoch,
            holds_work,
        }
    }
}

/// What stands at a repository's path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnDisk {
    /// Nothing, or an empty directory: its head is materialized there.
    Empty,
    /// A git repository.
    Repository,
    /// Whatever it is, an engine of this daemon's captured it before: its staging says whether it
    /// continues the chain.
    Captured,
}

/// One repository of the plan, looked at: what stands at its path, or why it is not captured.
pub(crate) type Surveyed = (PlanRepository, Result<OnDisk, RepositoryError>);

/// Look at every repository `plan` names, touching nothing. `running` are the roots engines
/// capture already.
pub(crate) fn survey(
    plan: &PlanGetResponse,
    working_directory: &Path,
    workspace_root: &Path,
    running: &[PathBuf],
) -> Vec<Surveyed> {
    let mut paths: BTreeSet<&str> = BTreeSet::new();
    let mut worktrees: BTreeSet<&str> = BTreeSet::from([plan.worktree_id.as_str()]);
    plan.repositories
        .iter()
        .map(|repository| {
            let looked = validate(repository, working_directory, workspace_root).and_then(|()| {
                if !paths.insert(&repository.path) {
                    return Err(invalid(repository, "the plan names this path twice"));
                }
                if !worktrees.insert(&repository.worktree_id) {
                    return Err(invalid(
                        repository,
                        "another root of the session has this worktree id",
                    ));
                }
                let path = Path::new(&repository.path);
                if running.iter().any(|r| r == path) {
                    return Ok(OnDisk::Captured);
                }
                look(path)
            });
            (repository.clone(), looked)
        })
        .collect()
}

/// The surveyed roots under `working_directory` engines of their own capture: what the main root
/// leaves alone. A path that is not a repository stays the main root's, so what is there is saved.
pub(crate) fn nested_roots(surveyed: &[Surveyed], working_directory: &Path) -> Vec<PathBuf> {
    surveyed
        .iter()
        .filter(|(_, looked)| looked.is_ok())
        .map(|(repository, _)| PathBuf::from(&repository.path))
        .filter(|path| path.starts_with(working_directory))
        .collect()
}

/// Whether the plan puts repositories under `working_directory`: a multi-repository project, whose
/// main root is no repository unless its head says it is.
pub(crate) fn names_nested(surveyed: &[Surveyed], working_directory: &Path) -> bool {
    surveyed.iter().any(|(repository, looked)| {
        !matches!(looked, Err(RepositoryError::Invalid { .. }))
            && Path::new(&repository.path).starts_with(working_directory)
    })
}

/// Refuse a plan whose `sources` would land in a repository: what is laid down there would be
/// captured back as the session's work.
pub(crate) fn refuse_sources_inside(plan: &PlanGetResponse) -> Result<(), BootError> {
    for source in &plan.sources {
        let at = Path::new(&source.path);
        if let Some(repository) = plan
            .repositories
            .iter()
            .find(|r| at.starts_with(&r.path) || Path::new(&r.path).starts_with(at))
        {
            return Err(BootError::config(format!(
                "capture plan source {:?} names {:?}: a source lives outside the session's \
                 repositories ({})",
                source.name, source.path, repository.path
            )));
        }
    }
    Ok(())
}

fn invalid(repository: &PlanRepository, reason: &str) -> RepositoryError {
    RepositoryError::Invalid {
        name: repository.name.clone(),
        path: repository.path.clone(),
        reason: reason.to_owned(),
    }
}

/// The two places a repository may be: `<working directory>/<name>` and `<workspace
/// root>/repos/<name>`. The path comes from the control plane, and what is under it is swept to
/// the head, so nothing else is accepted.
fn validate(
    repository: &PlanRepository,
    working_directory: &Path,
    workspace_root: &Path,
) -> Result<(), RepositoryError> {
    let name = repository.name.as_str();
    let plain = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-');
    if name.is_empty()
        || name.len() > NAME_MAX
        || !name.chars().all(plain)
        || !name.starts_with(|c: char| c.is_ascii_alphanumeric())
    {
        return Err(invalid(
            repository,
            "the name must be at most 64 letters, digits, '.', '_' or '-', starting with a \
             letter or digit",
        ));
    }
    if repository.worktree_id.is_empty() {
        return Err(invalid(repository, "it names no worktree id"));
    }
    let path = Path::new(&repository.path);
    let places = [
        working_directory.join(name),
        workspace_root.join(REPOSITORIES_DIR).join(name),
    ];
    // `Path` equality ignores a trailing `/` and `.` components; the bytes must not have any.
    if path.components().any(|c| c == Component::ParentDir)
        || !places
            .iter()
            .any(|place| place.as_os_str() == path.as_os_str())
    {
        return Err(invalid(
            repository,
            &format!(
                "a repository's path is {} or {}",
                places[0].display(),
                places[1].display()
            ),
        ));
    }
    Ok(())
}

/// What stands at `path`.
fn look(path: &Path) -> Result<OnDisk, RepositoryError> {
    let not = |reason: String| RepositoryError::NotARepository {
        path: path.display().to_string(),
        reason,
    };
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(OnDisk::Empty),
        Err(e) => return Err(not(e.to_string())),
    };
    if !meta.is_dir() {
        return Err(not("it is not a directory".to_owned()));
    }
    let daemon = path.join(DAEMON_DIR);
    if daemon.join("capture").join("index").exists() {
        return Ok(OnDisk::Captured);
    }
    let entries = std::fs::read_dir(path).map_err(|e| not(e.to_string()))?;
    let mut empty = true;
    for entry in entries {
        empty &= entry.map_err(|e| not(e.to_string()))?.path() == daemon;
    }
    if empty {
        return Ok(OnDisk::Empty);
    }
    if std::fs::symlink_metadata(path.join(".git")).is_err() {
        return Err(not("it holds files and no .git".to_owned()));
    }
    // Git looks upward from a directory whose `.git` it cannot use: the repository it finds must
    // be this directory's.
    let prefix = GitRepo::open(path)
        .and_then(|repo| repo.run(&["rev-parse", "--show-prefix"]))
        .map_err(|e| not(e.to_string()))?;
    if !prefix.stdout.trim_ascii().is_empty() {
        return Err(not("git cannot read its .git".to_owned()));
    }
    Ok(OnDisk::Repository)
}

/// Brings repositories up: what they share with the main root's boot.
#[derive(Clone)]
pub struct RepositoryOpener {
    pub(crate) registrar: Arc<dyn Registrar>,
    /// The store read directly (a test's); `None`: presigned URLs, minted per repository.
    pub(crate) direct_sink: Option<Arc<dyn BlobSink>>,
    pub(crate) source: CaptureSourceConfig,
    pub(crate) workspace_root: PathBuf,
    pub(crate) watches: WatchLedger,
}

impl std::fmt::Debug for RepositoryOpener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RepositoryOpener")
            .field("workspace_root", &self.workspace_root)
            .finish_non_exhaustive()
    }
}

impl RepositoryOpener {
    /// Bring `repository` up on what stands at its path: resume it when its own staging continues
    /// its chain, keep a repository no engine captured when the plan says to adopt it, else
    /// materialize its head.
    pub(crate) fn open(
        &self,
        repository: &PlanRepository,
        found: OnDisk,
        terms: &PlanTerms,
    ) -> Result<CaptureBoot, RepositoryError> {
        let root = Path::new(&repository.path);
        let (sink, minter) = sink_for(
            &self.registrar,
            self.direct_sink.as_ref(),
            &self.source,
            &repository.worktree_id,
            repository.epoch,
            &repository.get_urls,
        )?;
        tracing::info!(
            repository = %repository.name,
            path = %root.display(),
            worktree = %repository.worktree_id,
            epoch = repository.epoch,
            head = ?repository.head.as_ref().map(|h| h.n),
            ?found,
            existing = ?repository.existing,
            "opening a repository of the session"
        );
        let mut boot = open_root(
            RootSpec {
                root,
                worktree_id: &repository.worktree_id,
                epoch: repository.epoch,
                head: repository.head.as_ref(),
                remotes: &repository.remotes,
                harness_home: None,
                plain: false,
                adopt: repository.existing == ExistingRoot::Adopt && found != OnDisk::Empty,
                excluded: ExcludedRoots::default(),
                watches: self.watches.clone(),
            },
            terms,
            &self.registrar,
            sink,
            minter,
            &self.source,
            &self.workspace_root,
        )?;
        boot.session.name = repository.name.clone();
        Ok(boot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sealant_process::CommandGateExt;
    use std::collections::BTreeMap;

    fn repository(name: &str, path: &str, worktree_id: &str) -> PlanRepository {
        PlanRepository {
            name: name.to_owned(),
            path: path.to_owned(),
            worktree_id: worktree_id.to_owned(),
            epoch: 1,
            head: None,
            get_urls: BTreeMap::new(),
            existing: ExistingRoot::Materialise,
            remotes: Vec::new(),
        }
    }

    /// What is under a repository's path is swept to its head, so the plan may name only the two
    /// places the layout gives one.
    #[test]
    fn a_repository_lives_beside_the_others_or_under_repos() {
        let check = |name: &str, path: &str| {
            validate(
                &repository(name, path, "wt-api"),
                Path::new("/workspace/repo"),
                Path::new("/workspace"),
            )
            .is_ok()
        };
        assert!(check("api", "/workspace/repo/api"));
        assert!(check("api", "/workspace/repos/api"));
        assert!(check("Api.v2_x-y", "/workspace/repos/Api.v2_x-y"));
        for (name, path) in [
            ("api", "/workspace/repo/web"),
            ("api", "/workspace/repo/packages/api"),
            ("api", "/workspace/api"),
            ("api", "/workspace/repo/api/"),
            ("api", "/workspace/repo/./api"),
            ("api", "repo/api"),
            ("..", "/workspace/repo/.."),
            (".git", "/workspace/repo/.git"),
            (".sealantd", "/workspace/repo/.sealantd"),
            ("a/b", "/workspace/repo/a/b"),
            ("", "/workspace/repo/"),
        ] {
            assert!(!check(name, path), "{name:?} at {path:?}");
        }
    }

    #[test]
    fn a_path_is_a_repository_only_when_its_own_git_directory_is_one() {
        let tmp = tempfile::tempdir().unwrap();
        // Inside a repository, where git would find the outer one.
        let init = |dir: &Path| {
            std::fs::create_dir_all(dir).unwrap();
            let out = std::process::Command::new("git")
                .current_dir(dir)
                .args(["init", "-q"])
                .output_gated()
                .unwrap();
            assert!(out.status.success());
        };
        init(tmp.path());
        let at = |name: &str| tmp.path().join(name);
        assert_eq!(look(&at("absent")), Ok(OnDisk::Empty));
        std::fs::create_dir_all(at("empty/.sealantd")).unwrap();
        assert_eq!(look(&at("empty")), Ok(OnDisk::Empty));
        init(&at("api"));
        assert_eq!(look(&at("api")), Ok(OnDisk::Repository));

        std::fs::create_dir_all(at("files")).unwrap();
        std::fs::write(at("files/notes.md"), "n").unwrap();
        std::fs::create_dir_all(at("broken/.git")).unwrap();
        std::fs::write(at("file"), "f").unwrap();
        std::os::unix::fs::symlink(at("api"), at("link")).unwrap();
        for name in ["files", "broken", "file", "link"] {
            let error = look(&at(name)).expect_err(name);
            assert_eq!(error.code(), "not_a_repository", "{name}: {error}");
        }
    }
}
