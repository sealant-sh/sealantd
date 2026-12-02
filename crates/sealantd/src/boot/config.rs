//! Typed configuration for `sealantd boot`, loaded once from the `SEALANT_*` environment contract.
//!
//! Every value the legacy bash entrypoint baked inline (workspace root, working directory, repo
//! url/ref, harness banner, shell paths, lifecycle steps, foreground command) now arrives through
//! environment variables: build-static literals as image `ENV`, run-dynamic/secret values via
//! `docker run -e`. [`BootConfig::from_env`] reads them, parses, and validates *before* any side
//! effect, so a misconfigured container fails fast rather than booting half-broken.

use sealant_control::WssConfig;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use sealant_runtime_core::config::{Bind, BindableMount, People};

use crate::boot::error::BootError;

/// Default workspace root when `SEALANT_WORKSPACE_ROOT` is unset.
const DEFAULT_WORKSPACE_ROOT: &str = "/workspace";
/// Default working directory when `SEALANT_WORKING_DIRECTORY` is unset.
const DEFAULT_WORKING_DIRECTORY: &str = "/workspace/repo";
/// Default control socket path.
const DEFAULT_CONTROL_SOCKET: &str = "/run/sealant/control.sock";
/// Default directory for per-session durable PTY output journals (real disk, not tmpfs, so
/// scrollback does not compete with RAM).
const DEFAULT_SESSION_JOURNAL_DIR: &str = "/var/lib/sealantd/session-journals";
/// Default directory for the durable telemetry spool, beside the session journals.
const DEFAULT_SPOOL_DIR: &str = "/var/lib/sealantd/spool";
/// The `SEALANT_SPOOL_DIR` that turns the spool off.
const SPOOL_OFF: &str = "off";
/// Default HTTP git/dotfiles username.
const DEFAULT_HTTP_USERNAME: &str = "x-access-token";
/// Default dotfiles bootstrap command.
pub(crate) const DEFAULT_DOTFILES_BOOTSTRAP_COMMAND: &str = "./install.sh";

/// Whether a boot of `source` sets no-new-privileges (plan §18, as amended): every boot but a
/// per-person executor's, which is a root daemon whose capture source carries an owner map with
/// at least one person (Mend's ADR 0016: every person there has passwordless `sudo`, which
/// no-new-privileges would break). A map that names nobody is no per-person launch, and a daemon
/// that is not root runs nobody as a person: both keep it.
#[must_use]
pub fn privilege_posture(source: &WorkspaceSource, is_root: bool) -> bool {
    let per_person = matches!(
        source,
        WorkspaceSource::Capture(c) if c.owners.as_ref().is_some_and(|o| !o.people.is_empty())
    );
    !(per_person && is_root)
}

/// The users a request may name to run a process as ([`People`]): Mend's reserved range
/// (`sealant_runtime_core::PERSON_UID_MIN`..=`PERSON_UID_MAX`, primary group `PERSON_GID`), and
/// under a capture source's owner map also its people and its change owner, in its group. The
/// map is read here once; the range is what admits a person who joins after boot.
#[must_use]
pub fn people(source: &WorkspaceSource) -> People {
    match source {
        WorkspaceSource::Capture(c) => c.owners.as_ref().map_or(People::Reserved, |map| {
            let mut uids: Vec<u32> = map.people.values().copied().collect();
            uids.push(map.worktree);
            uids.sort_unstable();
            uids.dedup();
            People::Listed { gid: map.gid, uids }
        }),
        _ => People::Reserved,
    }
}

/// All `SEALANT_*` keys this loader consumes. Used to compute the harness passthrough environment
/// (every other env var) and to redact secrets from it.
const CONSUMED_KEYS: &[&str] = &[
    // The daemon's own telemetry (`crate::telemetry`): never the harness's.
    "SEALANT_SENTRY_DSN",
    "SEALANT_SENTRY_ENVIRONMENT",
    "SEALANT_SENTRY_RELEASE",
    "SEALANT_SENTRY_TRACES_SAMPLE_RATE",
    "SEALANT_OTEL_EXPORTER_OTLP_ENDPOINT",
    "SEALANT_OTEL_EXPORTER_OTLP_HEADERS",
    "SEALANT_TRACEPARENT",
    "SEALANT_TRACESTATE",
    "SEALANT_WORKSPACE_ROOT",
    "SEALANT_WORKING_DIRECTORY",
    "SEALANT_WORKSPACE_SOURCE",
    "SEALANT_CAPTURE_ENDPOINT",
    "SEALANT_CAPTURE_WORKTREE_ID",
    "SEALANT_CAPTURE_HARNESS_HOME",
    "SEALANT_CAPTURE_INOTIFY_RAISE",
    "SEALANT_CAPTURE_ALLOW_PLAINTEXT",
    "SEALANT_CAPTURE_CA_PEM",
    "SEALANT_CAPTURE_CA_FILE",
    "SEALANT_CAPTURE_OBJECT_CA_PEM",
    "SEALANT_CAPTURE_OBJECT_CA_FILE",
    "SEALANT_CAPTURE_LAUNCH_ID",
    "SEALANT_CAPTURE_OWNER_MAP",
    "SEALANT_CAPTURE_DIAL",
    "SEALANT_SWEEP_EXEMPT_FILE",
    "SEALANT_WORKSPACE_MOUNT_HOST_PATH",
    "SEALANT_MOUNT_ALLOWED_STORE_ROOTS",
    "SEALANT_WORKSPACE_REPO_URL",
    "SEALANT_WORKSPACE_REPO_REF",
    "SEALANT_WORKSPACE_AUTH_KEY_BASE64",
    "SEALANT_WORKSPACE_HTTP_USERNAME",
    "SEALANT_WORKSPACE_HTTP_TOKEN",
    "SEALANT_DOTFILES_RUNTIME_APPLY",
    "SEALANT_DOTFILES_REPO_URL",
    "SEALANT_DOTFILES_REPO_REF",
    "SEALANT_DOTFILES_GITHUB_INSTALLATION_REPOSITORY_ID",
    "SEALANT_DOTFILES_MANAGER",
    "SEALANT_DOTFILES_TARGET",
    "SEALANT_DOTFILES_BOOTSTRAP",
    "SEALANT_DOTFILES_BOOTSTRAP_COMMAND",
    "SEALANT_DOTFILES_HTTP_USERNAME",
    "SEALANT_DOTFILES_HTTP_TOKEN",
    "SEALANT_DOTFILES_ARCHIVE_DIR",
    "SEALANT_SECRET_ENV_FILE",
    "SEALANT_WORKSPACE_DOCKER_HOST",
    "SEALANT_LIFECYCLE_SETUP_JSON",
    "SEALANT_LIFECYCLE_STARTUP_JSON",
    "SEALANT_FOREGROUND_COMMAND",
    "SEALANT_FOREGROUND_RUN_JSON",
    "SEALANT_HARNESS_LAUNCH_COMMAND",
    "SEALANT_HARNESS_BANNER",
    "SEALANT_OCI_RUNTIME",
    "SEALANT_OS_FAMILY",
    "SEALANT_LOGIN_SHELL_PATH",
    "SEALANT_BASH_SHELL_PATH",
    "SEALANT_CONTROL_SOCKET",
    "SEALANT_CONTROL_WSS_LISTEN",
    "SEALANT_CONTROL_WSS_CERT",
    "SEALANT_CONTROL_WSS_KEY",
    "SEALANT_CONTROL_WSS_CLIENT_CA",
    "SEALANT_CONTROL_WSS_MAX_CONNECTIONS",
    "SEALANT_SHUTDOWN_GRACE_MS",
    "SEALANT_SHUTDOWN_FINAL_DEADLINE_MS",
    "SEALANT_WATCH_FILESYSTEM",
    "SEALANT_NETWORK_PROXY",
    "SEALANT_SPOOL_DIR",
    "SEALANT_SESSION_JOURNAL_DIR",
    "SEALANT_EXECUTION_ID",
    "SEALANT_WORKSPACE_ID",
    "SEALANT_HARNESS_ENV_KEYS",
    "SEALANT_RECOVERY",
];

/// The marker file that asks for a recovery boot ([`BootConfig::recovery`]) when the environment
/// cannot: a kept Docker container restarts (`docker start`) with the environment it was created
/// with, so sealant writes this file into the stopped container (`docker cp`) before it starts it.
/// At the root of the container's filesystem: outside every capture root, and present in any
/// image.
pub const RECOVERY_MARKER: &str = "/.sealantd-recovery";

/// Whether this boot is a recovery boot: `SEALANT_RECOVERY` is truthy (`1`/`true`; set by an
/// adapter that starts a new container or Pod over the kept disk), or `marker` exists.
#[must_use]
pub fn recovery_requested(env: &dyn EnvSource, marker: &Path) -> bool {
    env.get("SEALANT_RECOVERY").is_some_and(|v| is_truthy(&v)) || marker.exists()
}

/// Substring/suffix markers identifying secret env keys that must never reach the harness env.
const SECRET_MARKERS: &[&str] = &[
    "TOKEN",
    "SECRET",
    "PASSWORD",
    "PASSWD",
    "CREDENTIAL",
    "APIKEY",
];

/// Env keys the control plane injects *for the harness* — connected-account credentials delivered
/// as container env (the platform's `planCredentialInjections` contract). They match the secret
/// markers, but they exist precisely so the harness can consume them, so the passthrough keeps
/// them. Injectors can extend this set at launch via `SEALANT_HARNESS_ENV_KEYS`.
const HARNESS_CREDENTIAL_KEYS: &[&str] = &["CLAUDE_CODE_OAUTH_TOKEN", "GITHUB_TOKEN", "GH_TOKEN"];

/// Whether an env key looks like a secret and should be excluded from the harness passthrough.
fn is_secret_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    SECRET_MARKERS.iter().any(|m| upper.contains(m)) || upper.ends_with("_KEY") || upper == "KEY"
}

/// An abstract source of environment variables, so the loader is unit-testable without touching the
/// real process environment.
pub trait EnvSource {
    /// Return the value of `key`, if present.
    fn get(&self, key: &str) -> Option<String>;
    /// All `(key, value)` pairs (used to compute the harness passthrough environment).
    fn entries(&self) -> Vec<(String, String)>;
}

/// The real process environment.
#[derive(Debug, Default)]
pub struct ProcessEnv;

impl EnvSource for ProcessEnv {
    fn get(&self, key: &str) -> Option<String> {
        std::env::var(key).ok()
    }
    fn entries(&self) -> Vec<(String, String)> {
        std::env::vars().collect()
    }
}

/// A fixed map source, for tests.
#[cfg(test)]
#[derive(Debug, Default)]
pub struct MapEnv(pub std::collections::HashMap<String, String>);

#[cfg(test)]
impl MapEnv {
    /// Build from `(key, value)` string pairs.
    pub fn from_pairs(pairs: &[(&str, &str)]) -> Self {
        Self(
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        )
    }
}

#[cfg(test)]
impl EnvSource for MapEnv {
    fn get(&self, key: &str) -> Option<String> {
        self.0.get(key).cloned()
    }
    fn entries(&self) -> Vec<(String, String)> {
        self.0.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }
}

/// Workspace layout (build-static).
#[derive(Debug, Clone)]
pub struct WorkspaceConfig {
    /// Workspace root, e.g. `/workspace`.
    pub workspace_root: PathBuf,
    /// Working directory the repo is cloned into and the harness runs in.
    pub working_directory: PathBuf,
}

/// The workspace repository to clone.
#[derive(Debug, Clone)]
pub struct RepoConfig {
    /// Clone URL.
    pub url: String,
    /// Branch/ref to check out; `None` clones the remote's default branch.
    pub reference: Option<String>,
}

/// A caller-owned mounted workspace source: the working directory is a host path the orchestrator
/// bind-mounted into the container. The daemon never clones into it and never touches its
/// contents under any lifecycle event.
#[derive(Debug, Clone)]
pub struct MountConfig {
    /// The host path backing the mount (validated against the operator allowlist; recorded for
    /// provenance — the daemon itself only ever sees the container-side working directory).
    pub host_path: PathBuf,
}

/// A standby workspace (ADR-0014): the caller-owned ROOT (a project's worktrees directory) is
/// mounted at a hidden path, and the working directory is bound to one of its subdirectories on
/// demand — at boot from `SEALANT_BINDS`, later through the `bindMount` command.
#[derive(Debug, Clone)]
pub struct StandbyConfig {
    /// The host path backing the root mount (validated against the operator allowlist).
    pub root_host_path: PathBuf,
}

/// A capture-store workspace (ADR-0015): the working directory is materialized at boot from the
/// worktree's chain head through the session channel, and captured back on the cadence.
#[derive(Debug, Clone)]
pub struct CaptureSourceConfig {
    /// `SEALANT_CAPTURE_ENDPOINT`: the session channel the registrar calls go to.
    pub endpoint: String,
    /// `SEALANT_CAPTURE_WORKTREE_ID`, when sealant set it; otherwise `plan.get` says which worktree
    /// the session token is scoped to.
    pub worktree_id: Option<String>,
    /// `SEALANT_CAPTURE_HARNESS_HOME`: the harness home captured with the workspace class.
    pub harness_home: Option<PathBuf>,
    /// `SEALANT_CAPTURE_INOTIFY_RAISE`: try to raise `fs.inotify.max_user_watches` when the
    /// watch budget does not fit (never fails boot; a refusal is logged and the class polls).
    pub raise_inotify_limit: bool,
    /// `SEALANT_CAPTURE_ALLOW_PLAINTEXT`: the launcher states that the network between this
    /// executor and the channel is private, so plain HTTP beyond loopback is dialled. Unset, the
    /// channel and every object URL must be HTTPS with a verified certificate, and boot refuses
    /// anything else rather than falling back.
    pub allow_plaintext: bool,
    /// `SEALANT_CAPTURE_CA_PEM`: a PEM bundle the session channel's certificate must chain to,
    /// in place of the public roots (a channel behind a private CA).
    pub ca_pem: Option<String>,
    /// `SEALANT_CAPTURE_CA_FILE`: the same bundle as a file in the executor image. The inline
    /// bundle wins when both are set.
    pub ca_file: Option<PathBuf>,
    /// `SEALANT_CAPTURE_OBJECT_CA_PEM`: a PEM bundle presigned object URLs must chain to, in
    /// place of the public roots (an object store behind a private CA).
    pub object_ca_pem: Option<String>,
    /// `SEALANT_CAPTURE_OBJECT_CA_FILE`: the same bundle as a file; the inline bundle wins.
    pub object_ca_file: Option<PathBuf>,
    /// A recovery boot ([`BootConfig::recovery`]): the disk is resumed as it is, never
    /// materialized over.
    pub recovery: bool,
    /// `SEALANT_CAPTURE_LAUNCH_ID`: the launch this executor is (cross-repo decisions 5 and
    /// 11), as the control plane minted it for the session token. The first `plan.get` names
    /// it (`launch`), and a plan that answers another `executor` refuses the boot. Unset, the
    /// first `plan.get` names the launch this disk last served, when it recorded one.
    pub launch_id: Option<String>,
    /// `SEALANT_CAPTURE_OWNER_MAP`: who owns what the restore writes (Mend's per-person layout,
    /// [`sealant_capture::owners`]): `{"gid":…,"worktree":…,"people":{"<account id>":uid}}`.
    /// Unset, everything is restored as before, root's at the recorded modes.
    pub owners: Option<sealant_capture::owners::OwnerMap>,
    /// `SEALANT_CAPTURE_DIAL`: how the channel and object URLs are reached — `tcp` (the
    /// default), `unix:/run/sealant/capture.sock` (the `docker` runtime's capture relay) or
    /// `vsock:2:1025` (the host's relay, `host-vm`). Over a local socket every request keeps its
    /// URL's `Host` header, so presigned signatures verify.
    pub dial: sealant_capture::Dial,
}

/// How the workspace working directory is provisioned.
#[derive(Debug, Clone)]
// Built once per boot and never copied in bulk: the size difference costs nothing.
#[allow(clippy::large_enum_variant)]
pub enum WorkspaceSource {
    /// Clone a remote repository into the working directory at boot (the default).
    Clone(RepoConfig),
    /// The working directory is a caller-owned bind mount; the mount IS the repo.
    Mount(MountConfig),
    /// The working directory is bound later to a subdirectory of a mounted root.
    Standby(StandbyConfig),
    /// The working directory is materialized from the capture store and captured back.
    Capture(CaptureSourceConfig),
}

/// Where a standby workspace's root is mounted, relative to the workspace root.
pub const STANDBY_ROOT_MOUNT_SUBDIR: &str = ".roots/workspace";

/// Git clone authentication (mutually exclusive).
#[derive(Debug, Clone)]
pub enum CloneAuth {
    /// No clone authentication.
    None,
    /// SSH private key (base64) written to disk; drives `GIT_SSH_COMMAND`.
    SshKey {
        /// The base64-encoded private key.
        key_b64: String,
    },
    /// HTTP token via a git askpass shim.
    HttpToken {
        /// Username (default `x-access-token`).
        username: String,
        /// The token/password.
        token: String,
    },
}

/// Dotfiles manager selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DotfilesManager {
    /// Auto-detect (chezmoi / stow / copy).
    Auto,
    /// chezmoi.
    Chezmoi,
    /// GNU stow.
    Stow,
    /// Plain copy.
    Copy,
}

/// Where dotfiles are applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DotfilesTarget {
    /// `$HOME`.
    Home,
    /// `$HOME/.config`.
    Config,
}

/// Runtime-applied dotfiles configuration (present only when `SEALANT_DOTFILES_RUNTIME_APPLY=1`).
#[derive(Debug, Clone)]
pub struct DotfilesConfig {
    /// Clone URL.
    pub url: String,
    /// Branch/ref. Absent clones the remote's default branch — never assume `main`.
    pub reference: Option<String>,
    /// GitHub installation repository id, when the dotfiles repo is installation-backed.
    pub github_installation_repository_id: Option<String>,
    /// Manager selection.
    pub manager: DotfilesManager,
    /// Apply target.
    pub target: DotfilesTarget,
    /// Whether to run the bootstrap command.
    pub bootstrap: bool,
    /// Bootstrap command (relative to the dotfiles checkout).
    pub bootstrap_command: String,
    /// HTTP username for the dotfiles askpass shim.
    pub http_username: String,
    /// HTTP token (run-dynamic secret).
    pub http_token: Option<String>,
}

/// The shell a lifecycle/foreground step runs under.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Shell {
    /// POSIX `sh -c`.
    Sh,
    /// Login bash (`bash -lc`).
    #[serde(rename = "loginBash", alias = "bash", alias = "login-bash")]
    LoginBash,
}

/// A single lifecycle step.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LifecycleStep {
    /// The command line passed to the shell with `-c`/`-lc`.
    pub run: String,
    /// The shell to run it under.
    #[serde(default = "default_step_shell")]
    pub shell: Shell,
    /// Optional working directory override (defaults to the working directory).
    #[serde(default)]
    pub working_directory: Option<PathBuf>,
}

fn default_step_shell() -> Shell {
    Shell::LoginBash
}

/// Lifecycle steps (setup then startup), in order.
#[derive(Debug, Clone, Default)]
pub struct LifecycleConfig {
    /// Setup steps (run first).
    pub setup: Vec<LifecycleStep>,
    /// Startup steps (run after setup).
    pub startup: Vec<LifecycleStep>,
}

/// How the foreground (harness) process is launched.
#[derive(Debug, Clone)]
pub enum ForegroundConfig {
    /// Explicit override: `bash -lc <command>` (run-dynamic).
    Override {
        /// The command line.
        command: String,
    },
    /// A blueprint `command` foreground.
    Command {
        /// The command line.
        run: String,
        /// The shell.
        shell: Shell,
        /// Optional working directory.
        working_directory: Option<PathBuf>,
    },
    /// The default harness launch command.
    Harness {
        /// The harness launch command line.
        launch_command: String,
    },
}

/// JSON shape of `SEALANT_FOREGROUND_RUN_JSON`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ForegroundRunJson {
    run: String,
    #[serde(default = "default_step_shell")]
    shell: Shell,
    #[serde(default)]
    working_directory: Option<PathBuf>,
}

/// OCI runtime in use.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OciRuntime {
    /// runc (default).
    Runc,
    /// gVisor runsc.
    Runsc,
}

/// Base OS family (drives the glibc loader shim and default tool paths).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OsFamily {
    /// Fedora.
    Fedora,
    /// Arch.
    Arch,
    /// Nix.
    Nix,
    /// Ubuntu.
    Ubuntu,
    /// A caller-supplied base image (any Linux base with a shell). Tool paths fall back to
    /// `/bin/sh` because nothing else is guaranteed by the custom-base contract.
    Custom,
}

/// Resolved shell/tool paths (build-static).
#[derive(Debug, Clone)]
pub struct ShellPaths {
    /// The interactive login shell (e.g. `/usr/bin/zsh`).
    pub login: PathBuf,
    /// The bash path (e.g. `/bin/bash`).
    pub bash: PathBuf,
}

/// Control-server + telemetry knobs.
#[derive(Debug, Clone)]
pub struct ControlConfig {
    /// Control socket path.
    pub socket: PathBuf,
    /// Optional mutual-TLS WebSocket frontend (ADR-0013); `None` unless
    /// `SEALANT_CONTROL_WSS_LISTEN` is set.
    pub wss: Option<WssConfig>,
    /// Whether to observe the workspace filesystem.
    pub watch_filesystem: bool,
    /// Whether to route egress through the proxy.
    pub network_proxy: bool,
    /// The durable telemetry spool directory: `SEALANT_SPOOL_DIR`, else beside the session
    /// journals ([`default_spool_dir`]). `None` when `SEALANT_SPOOL_DIR=off`.
    pub spool_dir: Option<PathBuf>,
    /// Directory for per-session durable PTY output journals.
    pub session_journal_dir: PathBuf,
    /// Default execution id, when supplied.
    pub execution_id: Option<String>,
    /// Bound workspace id, when supplied.
    pub workspace_id: Option<String>,
    /// `SEALANT_SHUTDOWN_GRACE_MS`: how long a graceful shutdown waits for processes after
    /// `SIGTERM` before it kills them, and how long a suspend `capture.flush` without a
    /// deadline may take. Absent: the runtime's default (10 s). It bounds nothing else: a final
    /// capture flush runs until everything is shipped (a shutdown's, only within
    /// [`Self::shutdown_final_deadline_ms`]), and a `capture.flush` with a deadline gets that
    /// deadline.
    pub shutdown_grace_ms: Option<u64>,
    /// `SEALANT_SHUTDOWN_FINAL_DEADLINE_MS`: how long the final capture flush of a shutdown
    /// (`SIGTERM`, `SIGINT`, `runtime.gracefulShutdown`) may take, counted from the moment the
    /// shutdown began — process grace, snaps and shipping included — before the daemon stops
    /// trying and exits 75 with its staging directory kept (the platform keeps the disk and
    /// recovers it: nothing is lost). The platform sets it to its stop grace less a margin, so
    /// the daemon says "not saved" itself instead of being killed mid-upload. Absent: until the
    /// flush completes (a store that stays down then holds the stop until the platform's kill).
    /// A final flush after the harness exits on its own is not bounded by it, unless a shutdown
    /// begins meanwhile.
    pub shutdown_final_deadline_ms: Option<u64>,
}

/// The fully-parsed, validated boot configuration.
#[derive(Debug, Clone)]
pub struct BootConfig {
    /// Workspace layout.
    pub workspace: WorkspaceConfig,
    /// How the working directory is provisioned (clone or caller-owned mount).
    pub source: WorkspaceSource,
    /// Mounts whose declared path is bound to a root subdirectory on demand (ADR-0014). A standby
    /// source always contributes the working directory; extra bindable mounts come from
    /// `SEALANT_BINDABLE_MOUNTS`.
    pub bindable_mounts: Vec<BindableMount>,
    /// Binds the orchestrator wants applied before the harness starts (`SEALANT_BINDS`).
    pub initial_binds: Vec<Bind>,
    /// Clone authentication (unused for mounted sources).
    pub clone_auth: CloneAuth,
    /// Runtime-applied dotfiles, when configured.
    pub dotfiles: Option<DotfilesConfig>,
    /// Directory holding caller-provided dotfiles archives (manifest.json + *.tar.gz), when
    /// configured. Applied after the repo-based dotfiles, before the control socket binds.
    pub dotfiles_archives: Option<PathBuf>,
    /// File holding the launcher-provided secret environment (a JSON object, name → value), when
    /// configured. Read once at boot by [`load_secret_env`]; the values are injected into the
    /// harness child environment explicitly (bypassing the secret-name scrub, since these are
    /// addressed *to* the workspace) and every value seeds the I/O redactor. Only the PATH lives
    /// on this struct — values never ride a `Debug`-printable config.
    pub secret_env_file: Option<PathBuf>,
    /// Lifecycle steps.
    pub lifecycle: LifecycleConfig,
    /// Foreground (harness) launch.
    pub foreground: ForegroundConfig,
    /// Harness banner printed at startup.
    pub banner: String,
    /// OCI runtime.
    pub oci_runtime: OciRuntime,
    /// OS family.
    pub os_family: OsFamily,
    /// Shell/tool paths.
    pub shells: ShellPaths,
    /// Control/telemetry config.
    pub control: ControlConfig,
    /// Passthrough environment for the harness child (non-consumed, non-secret).
    pub passthrough_env: Vec<(String, String)>,
    /// The harness credentials the injector declared (`SEALANT_HARNESS_ENV_KEYS`): passed through
    /// to root's harness, never to a process run as a person (they are the launcher's logins).
    pub declared_harness_keys: Vec<String>,
    /// Whether this boot sets no-new-privileges (plan §18), decided once here and read by both
    /// places that set it (boot's preparation and the runtime): every boot but a per-person
    /// executor's ([`privilege_posture`]). A microVM boot then overrides it: off on a normal
    /// boot, on for a recovery (`crate::vm::env::vm_privilege_posture`).
    pub no_new_privileges: bool,
    /// The workspace's own Docker daemon (`SEALANT_WORKSPACE_DOCKER_HOST`, or a `DOCKER_HOST`
    /// sealant reserves for one): the final capture stops its containers.
    pub workspace_docker: Option<crate::docker::DockerEndpoint>,
    /// A recovery boot (`SEALANT_RECOVERY=1`, or [`RECOVERY_MARKER`]): sealant restarted a retained
    /// executor, one that ended without a complete final flush, to save what its disk holds.
    /// The daemon resumes its own staging on that disk — never materializing over it — and
    /// ships; runs no lifecycle step, no dotfiles and no harness; admits no exec, session or
    /// SFTP; and runs the final flush when asked (or on its stop). Capture-store workspaces
    /// only.
    pub recovery: bool,
    /// `SEALANT_SWEEP_EXEMPT_FILE`: where the host's agent lists its own helper processes
    /// (`{"version":1,"exempt":[{"pid","startTime","role","descendants"}]}`, `startTime` being
    /// field 22 of `/proc/<pid>/stat`; [`crate::sweep::read_exempt`]), rewritten atomically as
    /// helpers start and exit. Set, the final flush's sweep of writers covers every process on
    /// the machine but sealantd, its ancestors, its own helpers and the live processes listed
    /// (re-read at every scan) — on a MicroVM, where the agent is PID 1 and adopts every orphan a
    /// dead daemon left, a descendants-only sweep never saw them ([`crate::sweep`]; review
    /// 2026-09-28, fourth pass, #4). A file that cannot be read or parsed makes the final flush
    /// `sweep-unavailable`.
    pub sweep_exempt_file: Option<PathBuf>,
}

/// Whether a string is one of the truthy tokens `1` / `true`.
/// Where session journals go when `SEALANT_SESSION_JOURNAL_DIR` is unset: `/var/lib/sealantd/
/// session-journals` for root. A daemon running as any other user cannot create that (the third
/// Docker end to end's non-root boot stopped there), so it takes its own state directory:
/// `$XDG_STATE_HOME/sealantd/session-journals`, else `$HOME/.local/state/sealantd/
/// session-journals`, else the root default (and boot names the directory it could not make).
fn default_session_journal_dir(env: &dyn EnvSource, root: bool) -> PathBuf {
    state_dir(env, root, "session-journals", DEFAULT_SESSION_JOURNAL_DIR)
}

/// Where the spool goes when `SEALANT_SPOOL_DIR` is unset: `/var/lib/sealantd/spool` for root,
/// else under the daemon's own state directory, as [`default_session_journal_dir`] chooses.
fn default_spool_dir(env: &dyn EnvSource, root: bool) -> PathBuf {
    state_dir(env, root, "spool", DEFAULT_SPOOL_DIR)
}

/// `leaf` under the daemon's state directory: `root_default` for root, else
/// `$XDG_STATE_HOME/sealantd/<leaf>`, else `$HOME/.local/state/sealantd/<leaf>`, else
/// `root_default`.
fn state_dir(env: &dyn EnvSource, root: bool, leaf: &str, root_default: &str) -> PathBuf {
    if !root {
        let set = |key: &str| env.get(key).filter(|v| v.starts_with('/'));
        if let Some(state) = set("XDG_STATE_HOME") {
            return Path::new(&state).join("sealantd").join(leaf);
        }
        if let Some(home) = set("HOME") {
            return Path::new(&home).join(".local/state/sealantd").join(leaf);
        }
    }
    PathBuf::from(root_default)
}

/// `SEALANT_SPOOL_DIR`: a directory, [`SPOOL_OFF`] for none, or unset (blank) for
/// [`default_spool_dir`].
fn spool_dir(env: &dyn EnvSource, root: bool) -> Option<PathBuf> {
    match env
        .get("SEALANT_SPOOL_DIR")
        .filter(|s| !s.trim().is_empty())
    {
        Some(dir) if dir.trim() == SPOOL_OFF => None,
        Some(dir) => Some(dir.into()),
        None => Some(default_spool_dir(env, root)),
    }
}

fn is_truthy(value: &str) -> bool {
    matches!(value.trim(), "1" | "true" | "TRUE" | "True")
}

/// A whole number of milliseconds in `key`, when set (blank is unset).
fn millis(env: &dyn EnvSource, key: &str) -> Result<Option<u64>, BootError> {
    match env.get(key).filter(|s| !s.trim().is_empty()) {
        None => Ok(None),
        Some(raw) => raw.trim().parse::<u64>().map(Some).map_err(|_| {
            BootError::config(format!(
                "{key} must be a whole number of milliseconds, got {raw:?}"
            ))
        }),
    }
}

impl BootConfig {
    /// Load and validate the boot configuration from the real process environment.
    ///
    /// # Errors
    /// Returns [`BootError::Config`] if a required value is missing/invalid.
    pub fn from_env() -> Result<Self, BootError> {
        Self::load(&ProcessEnv)
    }

    /// Load and validate from an arbitrary [`EnvSource`] (the testable core of [`from_env`]).
    ///
    /// # Errors
    /// Returns [`BootError::Config`] if a required value is missing/invalid.
    pub fn load(env: &dyn EnvSource) -> Result<Self, BootError> {
        let workspace = WorkspaceConfig {
            workspace_root: env
                .get("SEALANT_WORKSPACE_ROOT")
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| DEFAULT_WORKSPACE_ROOT.to_owned())
                .into(),
            working_directory: env
                .get("SEALANT_WORKING_DIRECTORY")
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| DEFAULT_WORKING_DIRECTORY.to_owned())
                .into(),
        };

        let mut source = Self::load_source(env)?;
        let bindable_mounts = Self::load_bindable_mounts(env, &workspace, &source)?;
        let initial_binds = Self::load_initial_binds(env, &bindable_mounts)?;
        // Boot writes runtime state (.ssh-runtime) under the workspace root. For a mounted
        // source, the root must therefore live outside the mount, or boot would write into
        // caller-owned contents.
        if matches!(
            source,
            WorkspaceSource::Mount(_) | WorkspaceSource::Standby(_)
        ) && workspace
            .workspace_root
            .starts_with(&workspace.working_directory)
        {
            return Err(BootError::config(format!(
                "SEALANT_WORKSPACE_ROOT {} must not be inside the mounted working directory {}",
                workspace.workspace_root.display(),
                workspace.working_directory.display()
            )));
        }

        let clone_auth = Self::load_clone_auth(env);
        let dotfiles = Self::load_dotfiles(env)?;
        let dotfiles_archives = env
            .get("SEALANT_DOTFILES_ARCHIVE_DIR")
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let secret_env_file = env
            .get("SEALANT_SECRET_ENV_FILE")
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let lifecycle = LifecycleConfig {
            setup: parse_lifecycle(env, "SEALANT_LIFECYCLE_SETUP_JSON")?,
            startup: parse_lifecycle(env, "SEALANT_LIFECYCLE_STARTUP_JSON")?,
        };
        let foreground = Self::load_foreground(env)?;

        let banner = env
            .get("SEALANT_HARNESS_BANNER")
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "Starting workspace".to_owned());

        let oci_runtime = match env.get("SEALANT_OCI_RUNTIME").as_deref() {
            Some("runsc") => OciRuntime::Runsc,
            _ => OciRuntime::Runc,
        };

        let os_family = match env
            .get("SEALANT_OS_FAMILY")
            .map(|s| s.to_ascii_lowercase())
            .as_deref()
        {
            Some("fedora") => OsFamily::Fedora,
            Some("arch") => OsFamily::Arch,
            Some("nix") => OsFamily::Nix,
            Some("ubuntu") => OsFamily::Ubuntu,
            Some("custom") => OsFamily::Custom,
            Some(other) => {
                return Err(BootError::config(format!(
                    "SEALANT_OS_FAMILY has unknown value {other:?} (expected fedora|arch|nix|ubuntu|custom)"
                )));
            }
            None => return Err(BootError::config("SEALANT_OS_FAMILY is required")),
        };

        let shells = ShellPaths {
            login: env
                .get("SEALANT_LOGIN_SHELL_PATH")
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| default_login_shell(os_family).to_owned())
                .into(),
            bash: env
                .get("SEALANT_BASH_SHELL_PATH")
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "/bin/bash".to_owned())
                .into(),
        };

        let wss = WssConfig::from_parts(
            env.get("SEALANT_CONTROL_WSS_LISTEN").as_deref(),
            env.get("SEALANT_CONTROL_WSS_CERT").as_deref(),
            env.get("SEALANT_CONTROL_WSS_KEY").as_deref(),
            env.get("SEALANT_CONTROL_WSS_CLIENT_CA").as_deref(),
            env.get("SEALANT_CONTROL_WSS_MAX_CONNECTIONS").as_deref(),
        )
        .map_err(|message| BootError::config(format!("SEALANT_CONTROL_WSS_*: {message}")))?;

        let control = ControlConfig {
            socket: env
                .get("SEALANT_CONTROL_SOCKET")
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| DEFAULT_CONTROL_SOCKET.to_owned())
                .into(),
            wss,
            // Default ON: file evidence is the product; an operator opts *out* with 0/false.
            watch_filesystem: env
                .get("SEALANT_WATCH_FILESYSTEM")
                .is_none_or(|v| is_truthy(&v)),
            network_proxy: env
                .get("SEALANT_NETWORK_PROXY")
                .is_some_and(|v| is_truthy(&v)),
            spool_dir: spool_dir(env, nix::unistd::geteuid().is_root()),
            session_journal_dir: env
                .get("SEALANT_SESSION_JOURNAL_DIR")
                .filter(|s| !s.is_empty())
                .map_or_else(
                    || default_session_journal_dir(env, nix::unistd::geteuid().is_root()),
                    PathBuf::from,
                ),
            execution_id: env.get("SEALANT_EXECUTION_ID").filter(|s| !s.is_empty()),
            workspace_id: env.get("SEALANT_WORKSPACE_ID").filter(|s| !s.is_empty()),
            shutdown_grace_ms: millis(env, "SEALANT_SHUTDOWN_GRACE_MS")?,
            shutdown_final_deadline_ms: millis(env, "SEALANT_SHUTDOWN_FINAL_DEADLINE_MS")?,
        };

        let passthrough_env = passthrough_env(env);
        let declared_harness_keys = env
            .get("SEALANT_HARNESS_ENV_KEYS")
            .map(|declared| {
                declared
                    .split(',')
                    .map(str::trim)
                    .filter(|k| !k.is_empty())
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let recovery = recovery_requested(env, Path::new(RECOVERY_MARKER));
        match &mut source {
            WorkspaceSource::Capture(capture) => capture.recovery = recovery,
            _ if recovery => {
                return Err(BootError::config(format!(
                    "a recovery boot (SEALANT_RECOVERY, or {RECOVERY_MARKER}) applies to a \
                     capture-store workspace only (SEALANT_WORKSPACE_SOURCE=capture)"
                )));
            }
            _ => {}
        }
        let workspace_docker = crate::docker::workspace_endpoint(
            env.get(crate::docker::WORKSPACE_DOCKER_HOST_ENV).as_deref(),
            env.get("DOCKER_HOST").as_deref(),
        );

        let no_new_privileges = privilege_posture(&source, nix::unistd::geteuid().is_root());
        Ok(Self {
            workspace,
            source,
            bindable_mounts,
            initial_binds,
            clone_auth,
            dotfiles,
            dotfiles_archives,
            secret_env_file,
            lifecycle,
            foreground,
            banner,
            oci_runtime,
            os_family,
            shells,
            control,
            passthrough_env,
            declared_harness_keys,
            no_new_privileges,
            workspace_docker,
            recovery,
            sweep_exempt_file: env
                .get("SEALANT_SWEEP_EXEMPT_FILE")
                .filter(|s| !s.trim().is_empty())
                .map(PathBuf::from),
        })
    }

    /// This configuration as a recovery boot (`sealantd boot --recovery`, the same as
    /// `SEALANT_RECOVERY=1`).
    ///
    /// # Errors
    /// [`BootError::Config`] for a workspace that is not a capture store.
    pub fn into_recovery(mut self) -> Result<Self, BootError> {
        match &mut self.source {
            WorkspaceSource::Capture(capture) => capture.recovery = true,
            _ => {
                return Err(BootError::config(
                    "a recovery boot (--recovery) applies to a capture-store workspace only \
                     (SEALANT_WORKSPACE_SOURCE=capture)",
                ));
            }
        }
        self.recovery = true;
        Ok(self)
    }

    /// Resolve the workspace source: `SEALANT_WORKSPACE_SOURCE` selects `clone` (default) or
    /// `mount`. Mount mode requires a caller-owned host path inside the operator-configured
    /// allowlist of store roots, and rejects clone-only configuration; clone mode rejects mount
    /// configuration. Both directions fail fast rather than guessing.
    fn load_source(env: &dyn EnvSource) -> Result<WorkspaceSource, BootError> {
        let mode = env
            .get("SEALANT_WORKSPACE_SOURCE")
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty());
        let url = env
            .get("SEALANT_WORKSPACE_REPO_URL")
            .filter(|s| !s.is_empty());
        let mount_host_path = env
            .get("SEALANT_WORKSPACE_MOUNT_HOST_PATH")
            .filter(|s| !s.is_empty());

        match mode.as_deref() {
            None | Some("clone") => {
                if mount_host_path.is_some() {
                    return Err(BootError::config(
                        "SEALANT_WORKSPACE_MOUNT_HOST_PATH is set but SEALANT_WORKSPACE_SOURCE \
                         is not \"mount\"",
                    ));
                }
                let url =
                    url.ok_or_else(|| BootError::config("SEALANT_WORKSPACE_REPO_URL is required"))?;
                let reference = env
                    .get("SEALANT_WORKSPACE_REPO_REF")
                    .filter(|s| !s.is_empty());
                Ok(WorkspaceSource::Clone(RepoConfig { url, reference }))
            }
            Some(mode @ ("mount" | "standby")) => {
                if url.is_some() {
                    return Err(BootError::config(format!(
                        "SEALANT_WORKSPACE_REPO_URL must not be set when \
                         SEALANT_WORKSPACE_SOURCE={mode}: a mounted workspace never clones"
                    )));
                }
                let host_path = PathBuf::from(mount_host_path.ok_or_else(|| {
                    BootError::config(format!(
                        "SEALANT_WORKSPACE_MOUNT_HOST_PATH is required when \
                         SEALANT_WORKSPACE_SOURCE={mode}"
                    ))
                })?);
                Self::check_store_path(env, "SEALANT_WORKSPACE_MOUNT_HOST_PATH", &host_path)?;
                Ok(if mode == "mount" {
                    WorkspaceSource::Mount(MountConfig { host_path })
                } else {
                    WorkspaceSource::Standby(StandbyConfig {
                        root_host_path: host_path,
                    })
                })
            }
            Some("capture") => {
                if url.is_some() || mount_host_path.is_some() {
                    return Err(BootError::config(
                        "SEALANT_WORKSPACE_REPO_URL and SEALANT_WORKSPACE_MOUNT_HOST_PATH must not \
                         be set when SEALANT_WORKSPACE_SOURCE=capture: the store is the source",
                    ));
                }
                let endpoint = env
                    .get("SEALANT_CAPTURE_ENDPOINT")
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| {
                        BootError::config(
                            "SEALANT_CAPTURE_ENDPOINT is required when SEALANT_WORKSPACE_SOURCE=capture",
                        )
                    })?;
                Ok(WorkspaceSource::Capture(CaptureSourceConfig {
                    endpoint,
                    worktree_id: env
                        .get("SEALANT_CAPTURE_WORKTREE_ID")
                        .filter(|s| !s.trim().is_empty()),
                    harness_home: env
                        .get("SEALANT_CAPTURE_HARNESS_HOME")
                        .filter(|s| !s.trim().is_empty())
                        .map(PathBuf::from),
                    raise_inotify_limit: env
                        .get("SEALANT_CAPTURE_INOTIFY_RAISE")
                        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "yes")),
                    allow_plaintext: env
                        .get("SEALANT_CAPTURE_ALLOW_PLAINTEXT")
                        .is_some_and(|v| matches!(v.trim(), "1" | "true" | "yes")),
                    ca_pem: env
                        .get("SEALANT_CAPTURE_CA_PEM")
                        .filter(|s| !s.trim().is_empty()),
                    ca_file: env
                        .get("SEALANT_CAPTURE_CA_FILE")
                        .filter(|s| !s.trim().is_empty())
                        .map(PathBuf::from),
                    object_ca_pem: env
                        .get("SEALANT_CAPTURE_OBJECT_CA_PEM")
                        .filter(|s| !s.trim().is_empty()),
                    object_ca_file: env
                        .get("SEALANT_CAPTURE_OBJECT_CA_FILE")
                        .filter(|s| !s.trim().is_empty())
                        .map(PathBuf::from),
                    recovery: false,
                    launch_id: env
                        .get("SEALANT_CAPTURE_LAUNCH_ID")
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty()),
                    owners: env
                        .get("SEALANT_CAPTURE_OWNER_MAP")
                        .filter(|s| !s.trim().is_empty())
                        .map(|s| {
                            sealant_capture::owners::OwnerMap::parse(&s).map_err(|e| {
                                BootError::config(format!("SEALANT_CAPTURE_OWNER_MAP: {e}"))
                            })
                        })
                        .transpose()?,
                    dial: sealant_capture::Dial::parse(
                        &env.get("SEALANT_CAPTURE_DIAL").unwrap_or_default(),
                    )
                    .map_err(|e| BootError::config(format!("SEALANT_CAPTURE_DIAL: {e}")))?,
                }))
            }
            Some(other) => Err(BootError::config(format!(
                "SEALANT_WORKSPACE_SOURCE has unknown value {other:?} (expected \
                 clone|mount|standby|capture)"
            ))),
        }
    }

    /// A caller-owned host path must be clean, absolute, and inside the operator's store roots.
    fn check_store_path(env: &dyn EnvSource, label: &str, path: &Path) -> Result<(), BootError> {
        if !crate::boot::mount::is_clean_absolute(path) {
            return Err(BootError::config(format!(
                "{label} {} must be an absolute path without `.` or `..` components",
                path.display()
            )));
        }
        let roots = Self::load_allowed_store_roots(env)?;
        if !roots
            .iter()
            .any(|root| crate::boot::mount::is_proper_descendant(root, path))
        {
            return Err(BootError::config(format!(
                "{label} {} is outside the operator-configured store roots \
                 (SEALANT_MOUNT_ALLOWED_STORE_ROOTS); refusing to provision",
                path.display()
            )));
        }
        Ok(())
    }

    /// `SEALANT_BINDABLE_MOUNTS`: a JSON array of `{ mountPath, rootMountPath, hostRootPath? }`
    /// the orchestrator mounted as roots. A standby source adds the working directory itself,
    /// rooted at `<workspace root>/.roots/workspace`, unless the list already names it.
    fn load_bindable_mounts(
        env: &dyn EnvSource,
        workspace: &WorkspaceConfig,
        source: &WorkspaceSource,
    ) -> Result<Vec<BindableMount>, BootError> {
        let mut mounts: Vec<BindableMount> = match env
            .get("SEALANT_BINDABLE_MOUNTS")
            .filter(|s| !s.trim().is_empty())
        {
            None => Vec::new(),
            Some(raw) => serde_json::from_str(&raw).map_err(|error| {
                BootError::config(format!(
                    "SEALANT_BINDABLE_MOUNTS is not valid JSON: {error}"
                ))
            })?,
        };
        for mount in &mounts {
            for (label, path) in [
                ("mountPath", &mount.mount_path),
                ("rootMountPath", &mount.root_mount_path),
            ] {
                if !crate::boot::mount::is_clean_absolute(path) {
                    return Err(BootError::config(format!(
                        "SEALANT_BINDABLE_MOUNTS {label} {} must be an absolute path without \
                         `.` or `..` components",
                        path.display()
                    )));
                }
            }
            if mount.root_mount_path.starts_with(&mount.mount_path)
                || mount.mount_path.starts_with(&mount.root_mount_path)
            {
                return Err(BootError::config(format!(
                    "SEALANT_BINDABLE_MOUNTS {} and its root {} must not nest",
                    mount.mount_path.display(),
                    mount.root_mount_path.display()
                )));
            }
        }
        if let WorkspaceSource::Standby(standby) = source
            && !mounts
                .iter()
                .any(|m| m.mount_path == workspace.working_directory)
        {
            mounts.push(BindableMount {
                mount_path: workspace.working_directory.clone(),
                root_mount_path: workspace.workspace_root.join(STANDBY_ROOT_MOUNT_SUBDIR),
                host_root_path: Some(standby.root_host_path.to_string_lossy().into_owned()),
            });
        }
        Ok(mounts)
    }

    /// `SEALANT_BINDS`: a JSON array of `{ mountPath, subpath }` to apply before the harness starts.
    fn load_initial_binds(
        env: &dyn EnvSource,
        mounts: &[BindableMount],
    ) -> Result<Vec<Bind>, BootError> {
        let binds: Vec<Bind> = match env.get("SEALANT_BINDS").filter(|s| !s.trim().is_empty()) {
            None => Vec::new(),
            Some(raw) => serde_json::from_str(&raw).map_err(|error| {
                BootError::config(format!("SEALANT_BINDS is not valid JSON: {error}"))
            })?,
        };
        for bind in &binds {
            if !mounts.iter().any(|m| m.mount_path == bind.mount_path) {
                return Err(BootError::config(format!(
                    "SEALANT_BINDS names {} which is not a bindable mount",
                    bind.mount_path.display()
                )));
            }
        }
        Ok(binds)
    }

    /// Parse the operator allowlist of mountable store roots (colon-separated absolute paths).
    fn load_allowed_store_roots(env: &dyn EnvSource) -> Result<Vec<PathBuf>, BootError> {
        let raw = env
            .get("SEALANT_MOUNT_ALLOWED_STORE_ROOTS")
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                BootError::config(
                    "SEALANT_MOUNT_ALLOWED_STORE_ROOTS is required when \
                     SEALANT_WORKSPACE_SOURCE=mount (operator-configured, colon-separated \
                     absolute store roots)",
                )
            })?;
        let mut roots = Vec::new();
        for part in raw.split(':').filter(|p| !p.trim().is_empty()) {
            let root = PathBuf::from(part.trim());
            if !crate::boot::mount::is_clean_absolute(&root) {
                return Err(BootError::config(format!(
                    "SEALANT_MOUNT_ALLOWED_STORE_ROOTS entry {} must be an absolute path \
                     without `.` or `..` components",
                    root.display()
                )));
            }
            roots.push(root);
        }
        if roots.is_empty() {
            return Err(BootError::config(
                "SEALANT_MOUNT_ALLOWED_STORE_ROOTS contains no usable roots",
            ));
        }
        Ok(roots)
    }

    fn load_clone_auth(env: &dyn EnvSource) -> CloneAuth {
        if let Some(key) = env
            .get("SEALANT_WORKSPACE_AUTH_KEY_BASE64")
            .filter(|s| !s.is_empty())
        {
            return CloneAuth::SshKey { key_b64: key };
        }
        if let Some(token) = env
            .get("SEALANT_WORKSPACE_HTTP_TOKEN")
            .filter(|s| !s.is_empty())
        {
            let username = env
                .get("SEALANT_WORKSPACE_HTTP_USERNAME")
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| DEFAULT_HTTP_USERNAME.to_owned());
            return CloneAuth::HttpToken { username, token };
        }
        CloneAuth::None
    }

    fn load_dotfiles(env: &dyn EnvSource) -> Result<Option<DotfilesConfig>, BootError> {
        if !env
            .get("SEALANT_DOTFILES_RUNTIME_APPLY")
            .is_some_and(|v| is_truthy(&v))
        {
            return Ok(None);
        }
        let url = env
            .get("SEALANT_DOTFILES_REPO_URL")
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                BootError::config("SEALANT_DOTFILES_REPO_URL is required for runtime dotfiles")
            })?;
        let reference = env
            .get("SEALANT_DOTFILES_REPO_REF")
            .filter(|s| !s.is_empty());
        let github_installation_repository_id = env
            .get("SEALANT_DOTFILES_GITHUB_INSTALLATION_REPOSITORY_ID")
            .filter(|s| !s.is_empty());
        let manager = match env
            .get("SEALANT_DOTFILES_MANAGER")
            .map(|s| s.to_ascii_lowercase())
            .as_deref()
        {
            Some("chezmoi") => DotfilesManager::Chezmoi,
            Some("stow") => DotfilesManager::Stow,
            Some("copy") => DotfilesManager::Copy,
            _ => DotfilesManager::Auto,
        };
        let target = match env
            .get("SEALANT_DOTFILES_TARGET")
            .map(|s| s.to_ascii_lowercase())
            .as_deref()
        {
            Some("config") => DotfilesTarget::Config,
            _ => DotfilesTarget::Home,
        };
        let bootstrap = env
            .get("SEALANT_DOTFILES_BOOTSTRAP")
            .is_none_or(|v| is_truthy(&v));
        let bootstrap_command = env
            .get("SEALANT_DOTFILES_BOOTSTRAP_COMMAND")
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_DOTFILES_BOOTSTRAP_COMMAND.to_owned());
        let http_username = env
            .get("SEALANT_DOTFILES_HTTP_USERNAME")
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_HTTP_USERNAME.to_owned());
        let http_token = env
            .get("SEALANT_DOTFILES_HTTP_TOKEN")
            .filter(|s| !s.is_empty());

        // Mirror E11 line 884: an installation-backed dotfiles repo requires a token to clone.
        if github_installation_repository_id.is_some() && http_token.is_none() {
            return Err(BootError::config(
                "SEALANT_DOTFILES_HTTP_TOKEN is required when a GitHub installation repository id is set",
            ));
        }

        Ok(Some(DotfilesConfig {
            url,
            reference,
            github_installation_repository_id,
            manager,
            target,
            bootstrap,
            bootstrap_command,
            http_username,
            http_token,
        }))
    }

    fn load_foreground(env: &dyn EnvSource) -> Result<ForegroundConfig, BootError> {
        if let Some(command) = env
            .get("SEALANT_FOREGROUND_COMMAND")
            .filter(|s| !s.is_empty())
        {
            return Ok(ForegroundConfig::Override { command });
        }
        if let Some(json) = env
            .get("SEALANT_FOREGROUND_RUN_JSON")
            .filter(|s| !s.is_empty())
        {
            let parsed: ForegroundRunJson = serde_json::from_str(&json).map_err(|e| {
                BootError::config(format!(
                    "SEALANT_FOREGROUND_RUN_JSON is not valid JSON: {e}"
                ))
            })?;
            return Ok(ForegroundConfig::Command {
                run: parsed.run,
                shell: parsed.shell,
                working_directory: parsed.working_directory,
            });
        }
        let launch_command = env
            .get("SEALANT_HARNESS_LAUNCH_COMMAND")
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                BootError::config(
                    "no foreground command: set SEALANT_FOREGROUND_COMMAND, \
                     SEALANT_FOREGROUND_RUN_JSON, or SEALANT_HARNESS_LAUNCH_COMMAND",
                )
            })?;
        Ok(ForegroundConfig::Harness { launch_command })
    }
}

fn parse_lifecycle(env: &dyn EnvSource, key: &str) -> Result<Vec<LifecycleStep>, BootError> {
    let Some(json) = env.get(key).filter(|s| !s.is_empty()) else {
        return Ok(Vec::new());
    };
    serde_json::from_str(&json)
        .map_err(|e| BootError::config(format!("{key} is not a valid lifecycle JSON array: {e}")))
}

/// Compute the harness passthrough environment: every env var that is not a consumed `SEALANT_*`
/// key and does not look like a secret. Exempt from the secret scrub: the platform's harness
/// credential injections (`HARNESS_CREDENTIAL_KEYS`) plus any keys the injector declared via
/// `SEALANT_HARNESS_ENV_KEYS` (comma-separated) — those are addressed *to* the harness, not to the
/// daemon. Consumed `SEALANT_*` keys can never be exempted; that check runs first.
fn passthrough_env(env: &dyn EnvSource) -> Vec<(String, String)> {
    let consumed: BTreeSet<&str> = CONSUMED_KEYS.iter().copied().collect();
    let mut exempt: BTreeSet<String> = HARNESS_CREDENTIAL_KEYS
        .iter()
        .map(|k| (*k).to_owned())
        .collect();
    if let Some(declared) = env.get("SEALANT_HARNESS_ENV_KEYS") {
        exempt.extend(
            declared
                .split(',')
                .map(str::trim)
                .filter(|k| !k.is_empty())
                .map(str::to_owned),
        );
    }
    let mut out: Vec<(String, String)> = env
        .entries()
        .into_iter()
        .filter(|(k, _)| {
            !consumed.contains(k.as_str()) && (exempt.contains(k) || !is_secret_key(k))
        })
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

/// Maximum number of secret environment entries the daemon accepts from the launcher.
const MAX_SECRET_ENV_ENTRIES: usize = 256;

/// Whether `name` is a well-formed, non-platform environment variable name
/// ([`sealant_process::secret_env::is_env_name`], outside the daemon's own `SEALANT_` namespace)
/// — except the capture token, which the launcher seals into this very file under the daemon's
/// own name (`SEALANT_CAPTURE_TOKEN`) and which is stripped from the harness environment before
/// launch.
fn is_acceptable_secret_env_name(name: &str) -> bool {
    use sealant_process::secret_env::{is_env_name, is_platform_name};
    is_env_name(name) && (name == super::capture::TOKEN_KEY || !is_platform_name(name))
}

/// Read the launcher-provided secret environment: a JSON object mapping variable names to string
/// values, sorted by name. Every entry is validated — a malformed file, an unusable name, or a NUL
/// in a value fails boot loudly rather than starting a workspace with a silently missing secret.
/// The file is consumed once; the launcher is expected to remove it after the workspace reports
/// ready, so from then on the values live only in daemon memory and child environments.
///
/// # Errors
/// Returns [`BootError::Config`] when the file cannot be read or does not satisfy the contract.
pub fn load_secret_env(path: &Path) -> Result<Vec<(String, String)>, BootError> {
    let raw = std::fs::read(path).map_err(|e| BootError::io_path("read secret env", path, e))?;
    let parsed: serde_json::Value = serde_json::from_slice(&raw).map_err(|e| {
        BootError::config(format!("SEALANT_SECRET_ENV_FILE is not valid JSON: {e}"))
    })?;
    let Some(object) = parsed.as_object() else {
        return Err(BootError::config(
            "SEALANT_SECRET_ENV_FILE must contain a JSON object of name → value",
        ));
    };
    if object.len() > MAX_SECRET_ENV_ENTRIES {
        return Err(BootError::config(format!(
            "SEALANT_SECRET_ENV_FILE has {} entries; the maximum is {MAX_SECRET_ENV_ENTRIES}",
            object.len()
        )));
    }
    let mut out = Vec::with_capacity(object.len());
    for (name, value) in object {
        // Diagnostics name the KEY only — never the value.
        if !is_acceptable_secret_env_name(name) {
            return Err(BootError::config(format!(
                "SEALANT_SECRET_ENV_FILE entry {name:?} is not an acceptable environment variable name"
            )));
        }
        let Some(value) = value.as_str() else {
            return Err(BootError::config(format!(
                "SEALANT_SECRET_ENV_FILE entry {name} must be a string"
            )));
        };
        if value.contains('\0') {
            return Err(BootError::config(format!(
                "SEALANT_SECRET_ENV_FILE entry {name} contains NUL"
            )));
        }
        out.push((name.clone(), value.to_owned()));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(out)
}

fn default_login_shell(family: OsFamily) -> &'static str {
    match family {
        OsFamily::Fedora | OsFamily::Arch | OsFamily::Ubuntu => "/usr/bin/zsh",
        OsFamily::Nix => "/bin/bash",
        // The custom-base contract guarantees a POSIX shell and nothing more.
        OsFamily::Custom => "/bin/sh",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_pairs() -> Vec<(&'static str, &'static str)> {
        vec![
            ("SEALANT_WORKSPACE_REPO_URL", "git@github.com:o/r.git"),
            ("SEALANT_WORKSPACE_REPO_REF", "main"),
            ("SEALANT_OS_FAMILY", "fedora"),
            ("SEALANT_HARNESS_LAUNCH_COMMAND", "claude --dangerously"),
        ]
    }

    fn load_with(extra: &[(&str, &str)]) -> Result<BootConfig, BootError> {
        let mut pairs = base_pairs();
        pairs.extend_from_slice(extra);
        let env = MapEnv::from_pairs(&pairs);
        BootConfig::load(&env)
    }

    fn clone_repo(cfg: &BootConfig) -> &RepoConfig {
        match &cfg.source {
            WorkspaceSource::Clone(repo) => repo,
            WorkspaceSource::Mount(m) => panic!("expected clone source, got mount {m:?}"),
            WorkspaceSource::Standby(s) => panic!("expected clone source, got standby {s:?}"),
            WorkspaceSource::Capture(c) => panic!("expected clone source, got capture {c:?}"),
        }
    }

    fn standby_pairs() -> Vec<(&'static str, &'static str)> {
        vec![
            ("SEALANT_WORKSPACE_SOURCE", "standby"),
            (
                "SEALANT_WORKSPACE_MOUNT_HOST_PATH",
                "/srv/mend/store/acme/worktrees",
            ),
            ("SEALANT_MOUNT_ALLOWED_STORE_ROOTS", "/srv/mend/store"),
            ("SEALANT_OS_FAMILY", "fedora"),
            ("SEALANT_HARNESS_LAUNCH_COMMAND", "sleep infinity"),
        ]
    }

    /// A daemon that is not root cannot create `/var/lib/sealantd/session-journals`: without
    /// `SEALANT_SESSION_JOURNAL_DIR` it keeps its journals under its own state directory.
    /// Without `SEALANT_SPOOL_DIR` a boot spools, beside its session journals; `off` spools
    /// nothing.
    #[test]
    fn a_boot_spools_by_default_and_off_turns_it_off() {
        let env = MapEnv::from_pairs(&[("HOME", "/home/dev")]);
        assert_eq!(
            spool_dir(&env, true),
            Some(PathBuf::from("/var/lib/sealantd/spool"))
        );
        assert_eq!(
            spool_dir(&env, false),
            Some(PathBuf::from("/home/dev/.local/state/sealantd/spool"))
        );
        let env = MapEnv::from_pairs(&[("SEALANT_SPOOL_DIR", "")]);
        assert_eq!(
            spool_dir(&env, true),
            Some(PathBuf::from("/var/lib/sealantd/spool"))
        );
        let env = MapEnv::from_pairs(&[("SEALANT_SPOOL_DIR", "/data/spool")]);
        assert_eq!(spool_dir(&env, true), Some(PathBuf::from("/data/spool")));
        let env = MapEnv::from_pairs(&[("SEALANT_SPOOL_DIR", "off")]);
        assert_eq!(spool_dir(&env, true), None);
    }

    #[test]
    fn a_daemon_that_is_not_root_keeps_its_journals_under_its_state_directory() {
        let env = MapEnv::from_pairs(&[("HOME", "/home/dev")]);
        assert_eq!(
            default_session_journal_dir(&env, true),
            PathBuf::from("/var/lib/sealantd/session-journals")
        );
        assert_eq!(
            default_session_journal_dir(&env, false),
            PathBuf::from("/home/dev/.local/state/sealantd/session-journals")
        );
        let env = MapEnv::from_pairs(&[("HOME", "/home/dev"), ("XDG_STATE_HOME", "/state")]);
        assert_eq!(
            default_session_journal_dir(&env, false),
            PathBuf::from("/state/sealantd/session-journals")
        );
        let env = MapEnv::from_pairs(&[("HOME", "relative")]);
        assert_eq!(
            default_session_journal_dir(&env, false),
            PathBuf::from("/var/lib/sealantd/session-journals"),
            "only an absolute directory is taken"
        );
    }

    #[test]
    fn standby_source_makes_the_working_directory_bindable() {
        let cfg = BootConfig::load(&MapEnv::from_pairs(&standby_pairs())).expect("valid");
        match &cfg.source {
            WorkspaceSource::Standby(s) => {
                assert_eq!(
                    s.root_host_path,
                    PathBuf::from("/srv/mend/store/acme/worktrees")
                );
            }
            other => panic!("expected standby source, got {other:?}"),
        }
        assert_eq!(cfg.bindable_mounts.len(), 1);
        let mount = &cfg.bindable_mounts[0];
        assert_eq!(mount.mount_path, PathBuf::from("/workspace/repo"));
        assert_eq!(
            mount.root_mount_path,
            PathBuf::from("/workspace/.roots/workspace")
        );
        assert_eq!(
            mount.host_root_path.as_deref(),
            Some("/srv/mend/store/acme/worktrees")
        );
        assert!(cfg.initial_binds.is_empty());
    }

    #[test]
    fn standby_root_must_be_inside_the_store_roots() {
        let mut pairs = standby_pairs();
        pairs[1] = ("SEALANT_WORKSPACE_MOUNT_HOST_PATH", "/elsewhere/worktrees");
        assert!(BootConfig::load(&MapEnv::from_pairs(&pairs)).is_err());
    }

    #[test]
    fn bindable_mounts_and_initial_binds_parse_and_cross_check() {
        let mut pairs = standby_pairs();
        pairs.push((
            "SEALANT_BINDABLE_MOUNTS",
            r#"[{"mountPath":"/workspace/repos/api","rootMountPath":"/workspace/.roots/repos__api","hostRootPath":"/srv/mend/store/api/worktrees"}]"#,
        ));
        pairs.push((
            "SEALANT_BINDS",
            r#"[{"mountPath":"/workspace/repo","subpath":"wt-1"},{"mountPath":"/workspace/repos/api","subpath":"wt-main"}]"#,
        ));
        let cfg = BootConfig::load(&MapEnv::from_pairs(&pairs)).expect("valid");
        // The extra bindable mount plus the synthesized standby working directory.
        assert_eq!(cfg.bindable_mounts.len(), 2);
        assert_eq!(cfg.initial_binds.len(), 2);
        assert_eq!(cfg.initial_binds[1].subpath, "wt-main");

        // A bind for an undeclared mount is refused up front.
        let mut bad = standby_pairs();
        bad.push((
            "SEALANT_BINDS",
            r#"[{"mountPath":"/workspace/other","subpath":"x"}]"#,
        ));
        assert!(BootConfig::load(&MapEnv::from_pairs(&bad)).is_err());

        // A root nested inside its own mount path is refused.
        let mut nested = standby_pairs();
        nested.push((
            "SEALANT_BINDABLE_MOUNTS",
            r#"[{"mountPath":"/workspace/repos/api","rootMountPath":"/workspace/repos/api/.root"}]"#,
        ));
        assert!(BootConfig::load(&MapEnv::from_pairs(&nested)).is_err());
    }

    #[test]
    fn mount_source_has_no_bindable_mounts() {
        let cfg = BootConfig::load(&MapEnv::from_pairs(&mount_pairs())).expect("valid");
        assert!(cfg.bindable_mounts.is_empty());
    }

    #[test]
    fn ubuntu_os_family_parses_with_fedora_style_defaults() {
        let cfg = load_with(&[("SEALANT_OS_FAMILY", "ubuntu")]).expect("valid");
        assert_eq!(cfg.os_family, OsFamily::Ubuntu);
        assert_eq!(cfg.shells.login, PathBuf::from("/usr/bin/zsh"));
    }

    #[test]
    fn custom_os_family_parses_with_posix_shell_defaults() {
        let cfg = load_with(&[("SEALANT_OS_FAMILY", "custom")]).expect("valid");
        assert_eq!(cfg.os_family, OsFamily::Custom);
        assert_eq!(cfg.shells.login, PathBuf::from("/bin/sh"));
    }

    #[test]
    fn unknown_os_family_lists_every_supported_value() {
        let err = load_with(&[("SEALANT_OS_FAMILY", "gentoo")]).expect_err("invalid");
        let message = err.to_string();
        assert!(
            message.contains("fedora|arch|nix|ubuntu|custom"),
            "{message}"
        );
    }

    #[test]
    fn shutdown_grace_is_configurable_and_checked() {
        assert_eq!(load_with(&[]).unwrap().control.shutdown_grace_ms, None);
        let cfg = load_with(&[("SEALANT_SHUTDOWN_GRACE_MS", "45000")]).expect("valid");
        assert_eq!(cfg.control.shutdown_grace_ms, Some(45_000));
        assert_eq!(
            crate::boot::into_runtime_config(&cfg, &[]).shutdown_grace_ms,
            45_000,
            "the runtime takes it"
        );
        assert!(
            !cfg.passthrough_env
                .iter()
                .any(|(k, _)| k == "SEALANT_SHUTDOWN_GRACE_MS"),
            "consumed, not passed to the harness"
        );
        let err = load_with(&[("SEALANT_SHUTDOWN_GRACE_MS", "10s")]).unwrap_err();
        assert!(
            err.to_string().contains("SEALANT_SHUTDOWN_GRACE_MS"),
            "{err}"
        );
    }

    #[test]
    fn shutdown_final_deadline_is_configurable_and_checked() {
        assert_eq!(
            load_with(&[]).unwrap().control.shutdown_final_deadline_ms,
            None,
            "absent: the shutdown's final flush runs until it completes"
        );
        let cfg = load_with(&[("SEALANT_SHUTDOWN_FINAL_DEADLINE_MS", "55000")]).expect("valid");
        assert_eq!(cfg.control.shutdown_final_deadline_ms, Some(55_000));
        assert_eq!(
            crate::boot::into_runtime_config(&cfg, &[]).shutdown_final_deadline_ms,
            Some(55_000),
            "the runtime takes it"
        );
        assert!(
            !cfg.passthrough_env
                .iter()
                .any(|(k, _)| k == "SEALANT_SHUTDOWN_FINAL_DEADLINE_MS"),
            "consumed, not passed to the harness"
        );
        let err = load_with(&[("SEALANT_SHUTDOWN_FINAL_DEADLINE_MS", "55s")]).unwrap_err();
        assert!(
            err.to_string()
                .contains("SEALANT_SHUTDOWN_FINAL_DEADLINE_MS"),
            "{err}"
        );
    }

    #[test]
    fn minimal_config_uses_defaults() {
        let cfg = load_with(&[]).expect("valid");
        assert_eq!(cfg.workspace.workspace_root, PathBuf::from("/workspace"));
        assert_eq!(
            cfg.workspace.working_directory,
            PathBuf::from("/workspace/repo")
        );
        assert_eq!(clone_repo(&cfg).url, "git@github.com:o/r.git");
        assert_eq!(clone_repo(&cfg).reference.as_deref(), Some("main"));
        assert!(matches!(cfg.clone_auth, CloneAuth::None));
        assert!(cfg.dotfiles.is_none());
        assert_eq!(cfg.os_family, OsFamily::Fedora);
        assert_eq!(cfg.oci_runtime, OciRuntime::Runc);
        assert_eq!(cfg.shells.login, PathBuf::from("/usr/bin/zsh"));
        assert_eq!(
            cfg.control.socket,
            PathBuf::from("/run/sealant/control.sock")
        );
        assert!(cfg.control.watch_filesystem, "file watching defaults on");
        match cfg.foreground {
            ForegroundConfig::Harness { launch_command } => {
                assert_eq!(launch_command, "claude --dangerously");
            }
            other => panic!("expected harness foreground, got {other:?}"),
        }
    }

    #[test]
    fn missing_repo_ref_means_remote_default_branch() {
        let env = MapEnv::from_pairs(&[
            ("SEALANT_WORKSPACE_REPO_URL", "git@github.com:o/r.git"),
            ("SEALANT_OS_FAMILY", "fedora"),
            ("SEALANT_HARNESS_LAUNCH_COMMAND", "x"),
        ]);
        let cfg = BootConfig::load(&env).expect("valid");
        assert_eq!(clone_repo(&cfg).reference, None);
    }

    #[test]
    fn empty_repo_ref_means_remote_default_branch() {
        let env = MapEnv::from_pairs(&[
            ("SEALANT_WORKSPACE_REPO_URL", "git@github.com:o/r.git"),
            ("SEALANT_WORKSPACE_REPO_REF", ""),
            ("SEALANT_OS_FAMILY", "fedora"),
            ("SEALANT_HARNESS_LAUNCH_COMMAND", "x"),
        ]);
        let cfg = BootConfig::load(&env).expect("valid");
        assert_eq!(clone_repo(&cfg).reference, None);
    }

    fn mount_pairs() -> Vec<(&'static str, &'static str)> {
        vec![
            ("SEALANT_WORKSPACE_SOURCE", "mount"),
            ("SEALANT_WORKSPACE_MOUNT_HOST_PATH", "/srv/mend/store/wt-1"),
            ("SEALANT_MOUNT_ALLOWED_STORE_ROOTS", "/srv/mend/store"),
            ("SEALANT_OS_FAMILY", "fedora"),
            ("SEALANT_HARNESS_LAUNCH_COMMAND", "sleep infinity"),
        ]
    }

    #[test]
    fn mount_source_parses_without_repo_url() {
        let cfg = BootConfig::load(&MapEnv::from_pairs(&mount_pairs())).expect("valid");
        match &cfg.source {
            WorkspaceSource::Mount(m) => {
                assert_eq!(m.host_path, PathBuf::from("/srv/mend/store/wt-1"));
            }
            other => panic!("expected mount source, got {other:?}"),
        }
    }

    #[test]
    fn mount_source_rejects_repo_url() {
        let mut pairs = mount_pairs();
        pairs.push(("SEALANT_WORKSPACE_REPO_URL", "git@github.com:o/r.git"));
        let err = BootConfig::load(&MapEnv::from_pairs(&pairs)).expect_err("conflicting");
        assert!(format!("{err}").contains("never clones"));
    }

    #[test]
    fn mount_source_requires_host_path() {
        let pairs: Vec<_> = mount_pairs()
            .into_iter()
            .filter(|(k, _)| *k != "SEALANT_WORKSPACE_MOUNT_HOST_PATH")
            .collect();
        assert!(BootConfig::load(&MapEnv::from_pairs(&pairs)).is_err());
    }

    #[test]
    fn mount_source_requires_allowlist() {
        let pairs: Vec<_> = mount_pairs()
            .into_iter()
            .filter(|(k, _)| *k != "SEALANT_MOUNT_ALLOWED_STORE_ROOTS")
            .collect();
        let err = BootConfig::load(&MapEnv::from_pairs(&pairs)).expect_err("no allowlist");
        assert!(format!("{err}").contains("SEALANT_MOUNT_ALLOWED_STORE_ROOTS"));
    }

    #[test]
    fn mount_host_path_outside_allowlist_is_rejected() {
        let mut pairs = mount_pairs();
        pairs.retain(|(k, _)| *k != "SEALANT_WORKSPACE_MOUNT_HOST_PATH");
        pairs.push(("SEALANT_WORKSPACE_MOUNT_HOST_PATH", "/home/user/checkout"));
        let err = BootConfig::load(&MapEnv::from_pairs(&pairs)).expect_err("outside allowlist");
        assert!(format!("{err}").contains("outside the operator-configured store roots"));
    }

    #[test]
    fn mount_host_path_equal_to_root_is_rejected() {
        let mut pairs = mount_pairs();
        pairs.retain(|(k, _)| *k != "SEALANT_WORKSPACE_MOUNT_HOST_PATH");
        pairs.push(("SEALANT_WORKSPACE_MOUNT_HOST_PATH", "/srv/mend/store"));
        assert!(BootConfig::load(&MapEnv::from_pairs(&pairs)).is_err());
    }

    #[test]
    fn mount_host_path_with_dotdot_is_rejected() {
        let mut pairs = mount_pairs();
        pairs.retain(|(k, _)| *k != "SEALANT_WORKSPACE_MOUNT_HOST_PATH");
        pairs.push((
            "SEALANT_WORKSPACE_MOUNT_HOST_PATH",
            "/srv/mend/store/../secrets",
        ));
        assert!(BootConfig::load(&MapEnv::from_pairs(&pairs)).is_err());
    }

    #[test]
    fn mount_allowlist_supports_multiple_roots() {
        let mut pairs = mount_pairs();
        pairs.retain(|(k, _)| *k != "SEALANT_MOUNT_ALLOWED_STORE_ROOTS");
        pairs.push((
            "SEALANT_MOUNT_ALLOWED_STORE_ROOTS",
            "/var/lib/other:/srv/mend/store",
        ));
        assert!(BootConfig::load(&MapEnv::from_pairs(&pairs)).is_ok());
    }

    #[test]
    fn mount_host_path_in_clone_mode_is_rejected() {
        let err = load_with(&[("SEALANT_WORKSPACE_MOUNT_HOST_PATH", "/srv/mend/store/wt-1")])
            .expect_err("mount path without mount mode");
        assert!(format!("{err}").contains("SEALANT_WORKSPACE_SOURCE"));
    }

    #[test]
    fn unknown_workspace_source_is_fatal() {
        assert!(load_with(&[("SEALANT_WORKSPACE_SOURCE", "attach")]).is_err());
    }

    #[test]
    fn explicit_clone_source_is_accepted() {
        let cfg = load_with(&[("SEALANT_WORKSPACE_SOURCE", "clone")]).expect("valid");
        assert!(matches!(cfg.source, WorkspaceSource::Clone(_)));
    }

    #[test]
    fn missing_repo_url_is_fatal() {
        let env = MapEnv::from_pairs(&[
            ("SEALANT_WORKSPACE_REPO_REF", "main"),
            ("SEALANT_OS_FAMILY", "fedora"),
            ("SEALANT_HARNESS_LAUNCH_COMMAND", "x"),
        ]);
        assert!(BootConfig::load(&env).is_err());
    }

    #[test]
    fn missing_os_family_is_fatal() {
        let env = MapEnv::from_pairs(&[
            ("SEALANT_WORKSPACE_REPO_URL", "u"),
            ("SEALANT_WORKSPACE_REPO_REF", "main"),
            ("SEALANT_HARNESS_LAUNCH_COMMAND", "x"),
        ]);
        assert!(BootConfig::load(&env).is_err());
    }

    #[test]
    fn ssh_key_auth_wins_over_http_token() {
        let cfg = load_with(&[
            ("SEALANT_WORKSPACE_AUTH_KEY_BASE64", "Zm9v"),
            ("SEALANT_WORKSPACE_HTTP_TOKEN", "ghs_xxx"),
        ])
        .expect("valid");
        assert!(matches!(cfg.clone_auth, CloneAuth::SshKey { .. }));
    }

    #[test]
    fn http_token_auth_defaults_username() {
        let cfg = load_with(&[("SEALANT_WORKSPACE_HTTP_TOKEN", "ghs_xxx")]).expect("valid");
        match cfg.clone_auth {
            CloneAuth::HttpToken { username, token } => {
                assert_eq!(username, "x-access-token");
                assert_eq!(token, "ghs_xxx");
            }
            other => panic!("expected http token, got {other:?}"),
        }
    }

    #[test]
    fn dotfiles_runtime_apply_parses_block() {
        let cfg = load_with(&[
            ("SEALANT_DOTFILES_RUNTIME_APPLY", "1"),
            ("SEALANT_DOTFILES_REPO_URL", "https://github.com/o/dots.git"),
            ("SEALANT_DOTFILES_REPO_REF", "main"),
            ("SEALANT_DOTFILES_MANAGER", "chezmoi"),
            ("SEALANT_DOTFILES_TARGET", "config"),
            ("SEALANT_DOTFILES_BOOTSTRAP", "0"),
        ])
        .expect("valid");
        let d = cfg.dotfiles.expect("dotfiles present");
        assert_eq!(d.reference.as_deref(), Some("main"));
        assert_eq!(d.manager, DotfilesManager::Chezmoi);
        assert_eq!(d.target, DotfilesTarget::Config);
        assert!(!d.bootstrap);
        assert_eq!(d.http_username, "x-access-token");
    }

    #[test]
    fn dotfiles_without_ref_takes_remote_default_branch() {
        let cfg = load_with(&[
            ("SEALANT_DOTFILES_RUNTIME_APPLY", "1"),
            ("SEALANT_DOTFILES_REPO_URL", "https://github.com/o/dots.git"),
        ])
        .expect("valid");
        let d = cfg.dotfiles.expect("dotfiles present");
        assert_eq!(d.reference, None);
    }

    #[test]
    fn dotfiles_installation_without_token_is_fatal() {
        let err = load_with(&[
            ("SEALANT_DOTFILES_RUNTIME_APPLY", "1"),
            ("SEALANT_DOTFILES_REPO_URL", "u"),
            ("SEALANT_DOTFILES_REPO_REF", "main"),
            ("SEALANT_DOTFILES_GITHUB_INSTALLATION_REPOSITORY_ID", "123"),
        ])
        .expect_err("should fail without token");
        assert!(format!("{err}").contains("SEALANT_DOTFILES_HTTP_TOKEN"));
    }

    #[test]
    fn lifecycle_json_is_parsed() {
        let cfg = load_with(&[(
            "SEALANT_LIFECYCLE_SETUP_JSON",
            r#"[{"run":"npm ci","shell":"loginBash"},{"run":"echo hi","shell":"sh","workingDirectory":"/tmp"}]"#,
        )])
        .expect("valid");
        assert_eq!(cfg.lifecycle.setup.len(), 2);
        assert_eq!(cfg.lifecycle.setup[0].run, "npm ci");
        assert_eq!(cfg.lifecycle.setup[0].shell, Shell::LoginBash);
        assert_eq!(cfg.lifecycle.setup[1].shell, Shell::Sh);
        assert_eq!(
            cfg.lifecycle.setup[1].working_directory,
            Some(PathBuf::from("/tmp"))
        );
    }

    #[test]
    fn invalid_lifecycle_json_is_fatal() {
        assert!(load_with(&[("SEALANT_LIFECYCLE_SETUP_JSON", "not json")]).is_err());
    }

    #[test]
    fn foreground_override_takes_precedence() {
        let cfg = load_with(&[
            ("SEALANT_FOREGROUND_COMMAND", "sleep infinity"),
            ("SEALANT_FOREGROUND_RUN_JSON", r#"{"run":"x","shell":"sh"}"#),
        ])
        .expect("valid");
        match cfg.foreground {
            ForegroundConfig::Override { command } => assert_eq!(command, "sleep infinity"),
            other => panic!("expected override, got {other:?}"),
        }
    }

    #[test]
    fn foreground_run_json_is_parsed() {
        let cfg = load_with(&[(
            "SEALANT_FOREGROUND_RUN_JSON",
            r#"{"run":"./serve","shell":"loginBash","workingDirectory":"/srv"}"#,
        )])
        .expect("valid");
        match cfg.foreground {
            ForegroundConfig::Command {
                run,
                shell,
                working_directory,
            } => {
                assert_eq!(run, "./serve");
                assert_eq!(shell, Shell::LoginBash);
                assert_eq!(working_directory, Some(PathBuf::from("/srv")));
            }
            other => panic!("expected command foreground, got {other:?}"),
        }
    }

    #[test]
    fn the_daemons_telemetry_settings_never_reach_the_harness() {
        for key in sealant_observability::VARIABLES {
            let prefixed = format!("{}{key}", crate::telemetry::PREFIX);
            assert!(CONSUMED_KEYS.contains(&prefixed.as_str()), "{prefixed}");
        }
        let cfg = load_with(&[
            ("SEALANT_SENTRY_DSN", "https://k@sentry.example.com/10"),
            (
                "SEALANT_OTEL_EXPORTER_OTLP_HEADERS",
                "x-sentry-auth=sentry sentry_key=k",
            ),
            // The image's own is the user's, and stays theirs.
            ("SENTRY_DSN", "https://theirs@sentry.example.com/1"),
        ])
        .expect("valid");
        let passed: Vec<&(String, String)> = cfg
            .passthrough_env
            .iter()
            .filter(|(k, _)| k.contains("SENTRY") || k.contains("OTEL"))
            .collect();
        assert_eq!(
            passed,
            vec![&(
                "SENTRY_DSN".to_owned(),
                "https://theirs@sentry.example.com/1".to_owned()
            )]
        );
    }

    #[test]
    fn passthrough_drops_consumed_and_secret_keys() {
        let cfg = load_with(&[
            ("SEALANT_WORKSPACE_HTTP_TOKEN", "ghs_secret"),
            ("MY_TOKEN", "should-drop"),
            ("ANTHROPIC_API_KEY", "should-drop"),
            ("PATH", "/usr/bin"),
            ("MY_PLAIN", "keep"),
        ])
        .expect("valid");
        let keys: Vec<&str> = cfg
            .passthrough_env
            .iter()
            .map(|(k, _)| k.as_str())
            .collect();
        assert!(keys.contains(&"PATH"));
        assert!(keys.contains(&"MY_PLAIN"));
        assert!(!keys.contains(&"MY_TOKEN"));
        assert!(!keys.contains(&"ANTHROPIC_API_KEY"));
        assert!(!keys.contains(&"SEALANT_WORKSPACE_HTTP_TOKEN"));
        assert!(!keys.contains(&"SEALANT_WORKSPACE_REPO_URL"));
    }

    #[test]
    fn passthrough_keeps_harness_credential_injections() {
        let cfg = load_with(&[
            ("CLAUDE_CODE_OAUTH_TOKEN", "keep"),
            ("GITHUB_TOKEN", "keep"),
            ("GH_TOKEN", "keep"),
            ("UNLISTED_TOKEN", "should-drop"),
        ])
        .expect("valid");
        let keys: Vec<&str> = cfg
            .passthrough_env
            .iter()
            .map(|(k, _)| k.as_str())
            .collect();
        assert!(keys.contains(&"CLAUDE_CODE_OAUTH_TOKEN"));
        assert!(keys.contains(&"GITHUB_TOKEN"));
        assert!(keys.contains(&"GH_TOKEN"));
        assert!(!keys.contains(&"UNLISTED_TOKEN"));
    }

    #[test]
    fn passthrough_honors_declared_harness_env_keys() {
        let cfg = load_with(&[
            (
                "SEALANT_HARNESS_ENV_KEYS",
                "MY_PROVIDER_TOKEN, EXTRA_SECRET, SEALANT_WORKSPACE_HTTP_TOKEN",
            ),
            ("MY_PROVIDER_TOKEN", "keep"),
            ("EXTRA_SECRET", "keep"),
            ("UNLISTED_TOKEN", "should-drop"),
            // A declaration can never resurrect a consumed SEALANT_* key.
            ("SEALANT_WORKSPACE_HTTP_TOKEN", "ghs_secret"),
        ])
        .expect("valid");
        let keys: Vec<&str> = cfg
            .passthrough_env
            .iter()
            .map(|(k, _)| k.as_str())
            .collect();
        assert!(keys.contains(&"MY_PROVIDER_TOKEN"));
        assert!(keys.contains(&"EXTRA_SECRET"));
        assert!(!keys.contains(&"UNLISTED_TOKEN"));
        assert!(!keys.contains(&"SEALANT_HARNESS_ENV_KEYS"));
        assert!(!keys.contains(&"SEALANT_WORKSPACE_HTTP_TOKEN"));
        // Declared, they are the launcher's logins: never a person's.
        assert_eq!(
            cfg.declared_harness_keys,
            [
                "MY_PROVIDER_TOKEN",
                "EXTRA_SECRET",
                "SEALANT_WORKSPACE_HTTP_TOKEN"
            ]
        );
    }

    #[test]
    fn nix_family_uses_nix_defaults() {
        let cfg = load_with(&[("SEALANT_OS_FAMILY", "nix")]).expect("valid");
        assert_eq!(cfg.os_family, OsFamily::Nix);
        assert_eq!(cfg.shells.login, PathBuf::from("/bin/bash"));
    }

    #[test]
    fn runsc_oci_runtime_is_detected() {
        let cfg = load_with(&[("SEALANT_OCI_RUNTIME", "runsc")]).expect("valid");
        assert_eq!(cfg.oci_runtime, OciRuntime::Runsc);
    }

    // ── SEALANT_SECRET_ENV_FILE ────────────────────────────────────────────

    fn secret_file(contents: &str) -> tempfile::NamedTempFile {
        let file = tempfile::NamedTempFile::new().expect("tempfile");
        std::fs::write(file.path(), contents).expect("write");
        file
    }

    #[test]
    fn capture_source_reads_endpoint_and_optional_worktree_id() {
        let mut pairs: Vec<(&str, &str)> = base_pairs()
            .into_iter()
            .filter(|(k, _)| *k != "SEALANT_WORKSPACE_REPO_URL")
            .collect();
        pairs.extend_from_slice(&[
            ("SEALANT_WORKSPACE_SOURCE", "capture"),
            (
                "SEALANT_CAPTURE_ENDPOINT",
                "https://mend.example/api/session/abc",
            ),
            ("SEALANT_CAPTURE_HARNESS_HOME", "/root/.harness"),
        ]);
        let cfg = BootConfig::load(&MapEnv::from_pairs(&pairs)).expect("valid");
        match &cfg.source {
            WorkspaceSource::Capture(c) => {
                assert_eq!(c.endpoint, "https://mend.example/api/session/abc");
                assert_eq!(c.worktree_id, None);
                assert_eq!(c.harness_home.as_deref(), Some(Path::new("/root/.harness")));
            }
            other => panic!("expected capture source, got {other:?}"),
        }
        assert!(
            !cfg.passthrough_env
                .iter()
                .any(|(k, _)| k.starts_with("SEALANT_CAPTURE_"))
        );

        pairs.push(("SEALANT_CAPTURE_WORKTREE_ID", "wt-1"));
        let cfg = BootConfig::load(&MapEnv::from_pairs(&pairs)).expect("valid");
        assert!(matches!(
            &cfg.source,
            WorkspaceSource::Capture(c) if c.worktree_id.as_deref() == Some("wt-1")
        ));
    }

    /// The owner map rides the capture spec (`SEALANT_CAPTURE_OWNER_MAP`); unset, a restore is as
    /// before, and a map that does not parse or names uid 0 refuses the boot.
    #[test]
    fn capture_source_reads_the_owner_map() {
        let mut pairs: Vec<(&str, &str)> = base_pairs()
            .into_iter()
            .filter(|(k, _)| *k != "SEALANT_WORKSPACE_REPO_URL")
            .collect();
        pairs.extend_from_slice(&[
            ("SEALANT_WORKSPACE_SOURCE", "capture"),
            (
                "SEALANT_CAPTURE_ENDPOINT",
                "https://mend.example/api/session/abc",
            ),
        ]);
        let cfg = BootConfig::load(&MapEnv::from_pairs(&pairs)).expect("valid");
        assert!(matches!(&cfg.source, WorkspaceSource::Capture(c) if c.owners.is_none()));

        let mut with_map = pairs.clone();
        with_map.push((
            "SEALANT_CAPTURE_OWNER_MAP",
            r#"{"gid":40000,"worktree":40012,"people":{"acct_a":40012,"acct_b":40031}}"#,
        ));
        let cfg = BootConfig::load(&MapEnv::from_pairs(&with_map)).expect("valid");
        // Boot's own: never passed through to the harness.
        assert!(
            !cfg.passthrough_env
                .iter()
                .any(|(k, _)| k == "SEALANT_CAPTURE_OWNER_MAP")
        );
        match &cfg.source {
            WorkspaceSource::Capture(c) => {
                let owners = c.owners.as_ref().expect("a map");
                assert_eq!((owners.gid, owners.worktree), (40000, 40012));
                assert_eq!(owners.people.get("acct_b"), Some(&40031));
            }
            other => panic!("expected capture source, got {other:?}"),
        }

        for bad in [
            r#"{"gid":0,"worktree":1}"#,
            "{",
            r#"{"gid":1,"worktree":1,"people":{"a/b":2}}"#,
        ] {
            let mut pairs = pairs.clone();
            pairs.push(("SEALANT_CAPTURE_OWNER_MAP", bad));
            let error = BootConfig::load(&MapEnv::from_pairs(&pairs)).expect_err(bad);
            assert!(
                error.to_string().contains("SEALANT_CAPTURE_OWNER_MAP"),
                "{error}"
            );
        }
    }

    /// A recovery boot is asked for by `SEALANT_RECOVERY` (an adapter that starts a new
    /// container over the kept disk) or by the marker file (a `docker start` of the kept
    /// container, whose environment cannot change); it applies to a capture source only, and
    /// the executor id (`SEALANT_WORKSPACE_ID`) rides the capture source for the final seal.
    #[test]
    fn a_recovery_boot_is_asked_for_by_env_or_marker_and_only_for_a_capture_source() {
        let marker = tempfile::tempdir().unwrap();
        let absent = marker.path().join("absent");
        let present = marker.path().join("present");
        std::fs::write(&present, b"").unwrap();
        assert!(!recovery_requested(&MapEnv::from_pairs(&[]), &absent));
        assert!(recovery_requested(&MapEnv::from_pairs(&[]), &present));
        assert!(recovery_requested(
            &MapEnv::from_pairs(&[("SEALANT_RECOVERY", "1")]),
            &absent
        ));
        assert!(!recovery_requested(
            &MapEnv::from_pairs(&[("SEALANT_RECOVERY", "0")]),
            &absent
        ));

        let mut pairs: Vec<(&str, &str)> = base_pairs()
            .into_iter()
            .filter(|(k, _)| *k != "SEALANT_WORKSPACE_REPO_URL")
            .collect();
        pairs.extend_from_slice(&[
            ("SEALANT_WORKSPACE_SOURCE", "capture"),
            (
                "SEALANT_CAPTURE_ENDPOINT",
                "https://mend.example/api/session/abc",
            ),
            ("SEALANT_WORKSPACE_ID", "ws-42"),
        ]);
        let cfg = BootConfig::load(&MapEnv::from_pairs(&pairs)).expect("valid");
        assert!(!cfg.recovery || Path::new(RECOVERY_MARKER).exists());
        pairs.push(("SEALANT_RECOVERY", "true"));
        let cfg = BootConfig::load(&MapEnv::from_pairs(&pairs)).expect("valid");
        assert!(cfg.recovery);
        assert!(matches!(
            &cfg.source,
            WorkspaceSource::Capture(c) if c.recovery
        ));
        assert!(
            !cfg.passthrough_env
                .iter()
                .any(|(k, _)| k == "SEALANT_RECOVERY")
        );

        // `sealantd boot --recovery` asks for the same thing, and is refused the same way.
        pairs.retain(|(k, _)| *k != "SEALANT_RECOVERY");
        let flagged = BootConfig::load(&MapEnv::from_pairs(&pairs))
            .expect("valid")
            .into_recovery()
            .expect("a capture store");
        assert!(flagged.recovery);
        assert!(matches!(&flagged.source, WorkspaceSource::Capture(c) if c.recovery));
        let refused = BootConfig::load(&MapEnv::from_pairs(&base_pairs()))
            .expect("valid")
            .into_recovery()
            .expect_err("a clone source");
        assert!(refused.to_string().contains("--recovery"), "{refused}");

        let mut clone = base_pairs();
        clone.push(("SEALANT_RECOVERY", "1"));
        let refused = BootConfig::load(&MapEnv::from_pairs(&clone)).expect_err("refused");
        assert!(
            refused.to_string().contains("capture-store workspace only"),
            "{refused}"
        );
    }

    #[test]
    fn capture_transport_is_strict_unless_the_launcher_says_otherwise() {
        let mut pairs: Vec<(&str, &str)> = base_pairs()
            .into_iter()
            .filter(|(k, _)| *k != "SEALANT_WORKSPACE_REPO_URL")
            .collect();
        pairs.extend_from_slice(&[
            ("SEALANT_WORKSPACE_SOURCE", "capture"),
            ("SEALANT_CAPTURE_ENDPOINT", "http://mend-api:3106/channel"),
        ]);
        let cfg = BootConfig::load(&MapEnv::from_pairs(&pairs)).expect("valid");
        assert!(matches!(
            &cfg.source,
            WorkspaceSource::Capture(c)
                if !c.allow_plaintext && c.ca_pem.is_none() && c.ca_file.is_none()
        ));

        pairs.extend_from_slice(&[
            ("SEALANT_CAPTURE_ALLOW_PLAINTEXT", "true"),
            ("SEALANT_CAPTURE_CA_PEM", "-----BEGIN CERTIFICATE-----"),
            ("SEALANT_CAPTURE_CA_FILE", "/etc/sealant/channel-ca.pem"),
            (
                "SEALANT_CAPTURE_OBJECT_CA_FILE",
                "/etc/sealant/object-ca.pem",
            ),
        ]);
        let cfg = BootConfig::load(&MapEnv::from_pairs(&pairs)).expect("valid");
        assert!(matches!(
            &cfg.source,
            WorkspaceSource::Capture(c)
                if c.allow_plaintext
                    && c.ca_pem.is_some()
                    && c.ca_file.as_deref() == Some(Path::new("/etc/sealant/channel-ca.pem"))
                    && c.object_ca_file.as_deref() == Some(Path::new("/etc/sealant/object-ca.pem"))
        ));
        // None of it reaches the harness environment.
        assert!(
            !cfg.passthrough_env
                .iter()
                .any(|(k, _)| k.starts_with("SEALANT_CAPTURE_"))
        );
    }

    #[test]
    fn capture_source_requires_the_endpoint_and_refuses_a_repo_url() {
        let without_url: Vec<(&str, &str)> = base_pairs()
            .into_iter()
            .filter(|(k, _)| *k != "SEALANT_WORKSPACE_REPO_URL")
            .chain([("SEALANT_WORKSPACE_SOURCE", "capture")])
            .collect();
        let err = BootConfig::load(&MapEnv::from_pairs(&without_url)).expect_err("endpoint");
        assert!(format!("{err}").contains("SEALANT_CAPTURE_ENDPOINT"));
        let err = load_with(&[
            ("SEALANT_WORKSPACE_SOURCE", "capture"),
            ("SEALANT_CAPTURE_ENDPOINT", "https://x"),
        ])
        .expect_err("repo url");
        assert!(format!("{err}").contains("SEALANT_WORKSPACE_REPO_URL"));
    }

    #[test]
    fn secret_env_file_path_is_consumed_and_never_passed_through() {
        let cfg = load_with(&[("SEALANT_SECRET_ENV_FILE", "/run/sealant/secrets/env.json")])
            .expect("valid");
        assert_eq!(
            cfg.secret_env_file,
            Some(PathBuf::from("/run/sealant/secrets/env.json"))
        );
        assert!(
            !cfg.passthrough_env
                .iter()
                .any(|(k, _)| k == "SEALANT_SECRET_ENV_FILE")
        );
        let none = load_with(&[("SEALANT_SECRET_ENV_FILE", "")]).expect("valid");
        assert!(none.secret_env_file.is_none());
    }

    #[test]
    fn load_secret_env_reads_a_json_object_sorted_by_name() {
        let file = secret_file(
            r#"{"STRIPE_API_KEY":"sk_live_abcdefghijklmnop","DATABASE_URL":"postgres://u:p@h/db","EMPTY":"","MULTI":"a\nb"}"#,
        );
        let entries = load_secret_env(file.path()).expect("valid");
        assert_eq!(
            entries,
            vec![
                ("DATABASE_URL".to_owned(), "postgres://u:p@h/db".to_owned()),
                ("EMPTY".to_owned(), String::new()),
                ("MULTI".to_owned(), "a\nb".to_owned()),
                (
                    "STRIPE_API_KEY".to_owned(),
                    "sk_live_abcdefghijklmnop".to_owned()
                ),
            ]
        );
    }

    #[test]
    fn load_secret_env_rejects_malformed_input_without_echoing_values() {
        let missing = load_secret_env(Path::new("/nonexistent/secret-env.json"));
        assert!(missing.is_err());

        let not_json = secret_file("KEY=value\n");
        assert!(load_secret_env(not_json.path()).is_err());

        let not_object = secret_file(r#"["A","B"]"#);
        let err = load_secret_env(not_object.path()).expect_err("array is not an object");
        assert!(err.to_string().contains("JSON object"), "{err}");

        let non_string = secret_file(r#"{"PORT": 3000}"#);
        let err = load_secret_env(non_string.path()).expect_err("number value");
        assert!(err.to_string().contains("PORT"), "{err}");

        for bad_name in [
            "1LEADING",
            "WITH-DASH",
            "WITH SPACE",
            "",
            "SEALANT_ANYTHING",
            "sealant_x",
        ] {
            let file = secret_file(&format!(r#"{{"{bad_name}":"attacker-visible-value"}}"#));
            let err = load_secret_env(file.path()).expect_err(bad_name);
            let message = err.to_string();
            assert!(!message.contains("attacker-visible-value"), "{message}");
        }

        let nul = secret_file("{\"HAS_NUL\":\"a\\u0000b\"}");
        let err = load_secret_env(nul.path()).expect_err("NUL value");
        assert!(err.to_string().contains("HAS_NUL"), "{err}");
    }

    /// The capture token is the one `SEALANT_` name the secret file may carry.
    #[test]
    fn load_secret_env_accepts_the_capture_token_and_no_other_platform_name() {
        let file = secret_file(r#"{"SEALANT_CAPTURE_TOKEN":"tok","OTHER":"x"}"#);
        let entries = load_secret_env(file.path()).expect("capture token is acceptable");
        assert_eq!(
            entries,
            vec![
                ("OTHER".to_owned(), "x".to_owned()),
                ("SEALANT_CAPTURE_TOKEN".to_owned(), "tok".to_owned()),
            ]
        );
        for bad_name in [
            "SEALANT_CAPTURE_ENDPOINT",
            "sealant_capture_token",
            "SEALANT_X",
        ] {
            let file = secret_file(&format!(r#"{{"{bad_name}":"v"}}"#));
            assert!(load_secret_env(file.path()).is_err(), "{bad_name}");
        }
    }

    #[test]
    fn load_secret_env_caps_entry_count() {
        let mut object = String::from("{");
        for i in 0..=MAX_SECRET_ENV_ENTRIES {
            if i > 0 {
                object.push(',');
            }
            object.push_str(&format!(r#""VAR_{i}":"v""#));
        }
        object.push('}');
        let file = secret_file(&object);
        assert!(load_secret_env(file.path()).is_err());
    }
}
