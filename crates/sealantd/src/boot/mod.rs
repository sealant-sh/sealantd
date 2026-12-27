//! `sealantd boot`: the PID-1 workspace supervisor.
//!
//! `boot` is the container's PID 1. It reproduces every step the legacy bash entrypoint performed —
//! workspace prep, glibc loader shim, git clone with scoped credentials, runtime dotfiles, lifecycle
//! steps — then runs the control server *in-process* and supervises the harness as a managed child.
//! Because it is the subreaper, double-forked orphans reparent here and are reaped continuously;
//! because the harness runs through the daemon's `exec`, its stdout/stderr are captured on the event
//! bus. `boot` waits for the harness, propagates signals, and exits with the harness's status.
//!
//! Interactive SSH access is no longer served by an in-container `sshd`: the gateway tunnels to the
//! daemon over the control socket and drives sessions/forwards through the control protocol. Only the
//! SSH *client* survives (git-over-SSH clone, see [`git`]).

pub mod capture;
pub mod config;
pub(crate) mod dotfiles;
mod error;
mod git;
pub mod lock;
mod mount;
pub(crate) mod remotes;
pub mod repositories;
pub(crate) mod sources;

use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;

use sealant_protocol::{
    CapturePolicy, EnvVar, EventDelivery, EventPayload, ExecArgs, ExecutionId, NetworkMode,
    ProcessId, RuntimeState,
};
use sealant_runtime_core::{RuntimeConfig, new_runtime_id};
use tokio::sync::watch;

use crate::runtime::Runtime;
use crate::shutdown::ShutdownSignal;

pub use config::BootConfig;
pub use error::BootError;

use config::{ForegroundConfig, LifecycleStep, OsFamily, Shell, WorkspaceSource};

/// The directory under the workspace root holding boot-time clone credentials and dotfiles state.
const SSH_RUNTIME_SUBDIR: &str = ".ssh-runtime";

/// Child-environment keys `boot` computes itself; no launcher-provided entry may set them.
const BOOT_OWNED_KEYS: &[&str] = &["HOME", "USER", "LOGNAME", "PATH"];

/// Entry point for the `boot` subcommand. Performs synchronous prep, then enters Tokio to run the
/// control server and supervise the harness. Returns the process exit code.
pub fn run_boot(log_level: &str, recovery: bool) -> ExitCode {
    let started = std::time::SystemTime::now();
    init_tracing(log_level);
    // A container may have threads from the start; a microVM guest starts these later.
    let _telemetry = crate::telemetry::start();
    let parent = std::env::var(crate::telemetry::TRACEPARENT).ok();
    let state = std::env::var(crate::telemetry::TRACESTATE).unwrap_or_default();
    crate::telemetry::begin_boot(
        sealant_observability::CONTAINER_BOOT,
        started,
        parent.as_deref().map(|parent| (parent, state.as_str())),
    );

    let config = match BootConfig::from_env().and_then(|config| {
        if recovery {
            config.into_recovery()
        } else {
            Ok(config)
        }
    }) {
        Ok(config) => config,
        Err(error) => {
            tracing::error!(%error, "boot configuration is invalid");
            eprintln!("sealantd boot: {error}");
            // A recovery asked for and refused has not saved what the disk holds.
            if recovery {
                return ExitCode::from(crate::runtime::EXIT_CAPTURE_INCOMPLETE);
            }
            return ExitCode::FAILURE;
        }
    };

    // The launcher-provided secret environment is read exactly once, here, and handed straight to
    // the runtime config: it never rides `BootConfig` (which is `Debug`) and never touches this
    // process's own environment. A capture-store workspace also reads its session token from it
    // during preparation.
    let secret_env = match &config.secret_env_file {
        None => Vec::new(),
        Some(path) => match config::load_secret_env(path) {
            Ok(entries) => entries,
            Err(error) => {
                tracing::error!(%error, "secret environment file is invalid");
                eprintln!("sealantd boot: {error}");
                return boot_failure(&config);
            }
        },
    };
    boot_with(config, secret_env, BootExtras::default())
}

/// Services a microVM guest starts on the daemon's runtime ([`BootExtras::on_healthy`]).
pub type OnHealthy = Box<dyn FnOnce(Arc<Runtime>, watch::Receiver<bool>) + Send>;

/// What a boot adds when it is PID 1 of a microVM (`sealantd --vm`) rather than of a container.
#[derive(Default)]
pub struct BootExtras {
    /// Also serve the control protocol on this vsock port, to the host (CID 2) only.
    pub vsock_control_port: Option<u32>,
    /// Run on the async runtime once the daemon is healthy and the initial binds are in place,
    /// before the capture engine, dotfiles, lifecycle steps or the harness: the guest's own
    /// services (the session forwarder, `dockerd`, the idle reclaimer). The receiver turns true
    /// when the daemon stops.
    pub on_healthy: Option<OnHealthy>,
}

impl std::fmt::Debug for BootExtras {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BootExtras")
            .field("vsock_control_port", &self.vsock_control_port)
            .field("on_healthy", &self.on_healthy.is_some())
            .finish()
    }
}

/// A boot from a configuration and secret environment already in hand: prepare, then run the
/// daemon and supervise. [`run_boot`] reads both from the process; `sealantd --vm` from the
/// runner's boot frame.
pub fn boot_with(
    config: BootConfig,
    secret_env: Vec<(String, String)>,
    extras: BootExtras,
) -> ExitCode {
    // Held until this function returns: the process's lifetime.
    let (capture_boot, _disk_lock) = match prepare(&config, &secret_env) {
        Ok(prepared) => prepared,
        Err(error) => {
            tracing::error!(%error, "boot preparation failed");
            eprintln!("sealantd boot: {error}");
            return ExitCode::from(prepare_exit_code(&error, config.recovery));
        }
    };

    // Said once, where a person's processes would run without CAP_FOWNER (pnpm cannot relink
    // bins as a person then); `runtime.getCapabilities` says the same.
    if let Some(reason) = sealant_process::identity::fowner_withheld() {
        tracing::info!(%reason, "processes run as a person hold no CAP_FOWNER");
    }
    run_supervised_inner(config, secret_env, capture_boot, |_| {}, extras)
}

/// The exit code of a boot whose preparation failed with `error`.
fn prepare_exit_code(error: &BootError, recovery: bool) -> u8 {
    match error {
        // A recovery boot on a disk that was never materialized: verified empty, nothing to
        // save (76), which the platform may release. Never a clean 0: nothing was saved either.
        BootError::NeverMaterialized(_) => {
            tracing::warn!(
                outcome = "never-materialized",
                exit_code = crate::runtime::EXIT_NOTHING_TO_SAVE,
                "recovery: nothing to save: never materialized"
            );
            crate::runtime::EXIT_NOTHING_TO_SAVE
        }
        BootError::NeverClaimed(_) => {
            tracing::warn!(
                outcome = "never-claimed",
                exit_code = crate::runtime::EXIT_NOTHING_TO_SAVE,
                "recovery: nothing to save: a standby no session claimed"
            );
            crate::runtime::EXIT_NOTHING_TO_SAVE
        }
        // A store that cannot hold what a capture holds: refused before the materialize, no
        // user code ran, nothing is saved — its own code, so the platform can say why.
        BootError::StoreUnfit(_) => {
            tracing::error!(
                outcome = "store-unfit",
                exit_code = crate::runtime::EXIT_STORE_UNFIT,
                "capture boot refused: the store cannot hold what a capture holds"
            );
            crate::runtime::EXIT_STORE_UNFIT
        }
        // A recovery boot that could not start has not saved what the disk holds: it is still
        // unsaved work, never a clean exit. Nor has a capture boot refused beside a daemon
        // still running on its disk: that disk is the other daemon's to save.
        _ if recovery || matches!(error, BootError::DiskInUse(_)) => {
            crate::runtime::EXIT_CAPTURE_INCOMPLETE
        }
        _ => 1,
    }
}

/// Set the subscriber (stderr under `log_level`, spans and errors held for export). Starts no
/// thread: a microVM guest calls it while it must still have only one.
pub(crate) fn init_tracing(log_level: &str) {
    crate::telemetry::install(log_level);
}

/// Synchronous boot preparation (steps 2–7): all side effects that must complete, in order, before
/// the async runtime and the harness start. A capture-store workspace comes back materialized,
/// with its engine ready to install once the harness is running.
fn prepare(
    config: &BootConfig,
    secret_env: &[(String, String)],
) -> Result<(Option<capture::CaptureBoot>, Option<lock::DiskLock>), BootError> {
    // Step 1b: one daemon per capture disk, before anything is read or written, even the
    // workspace's own directories: a boot (a recovery reboot on a still-running MicroVM above
    // all) beside a daemon still running on this disk is refused, touching nothing.
    let disk_lock = match &config.source {
        WorkspaceSource::Capture(_) => Some(lock::DiskLock::acquire(
            &config.workspace.working_directory,
        )?),
        _ => None,
    };

    // Step 1c: a recovery boot on a disk the daemon before it never materialized (it died at
    // `plan.get`, say) has nothing to save — capture starts before any user code, so none ran
    // there — and says so, touching nothing more: exit 76, never the 75 that keeps it forever.
    // Checked under the lock (no daemon runs here) and before the channel is dialled (the
    // failure that killed the first daemon may kill this one's `plan.get` too). Anything but a
    // verified empty disk goes on to the recovery proper.
    if config.recovery
        && matches!(config.source, WorkspaceSource::Capture(_))
        && capture::never_materialized(&config.workspace.working_directory).is_ok()
    {
        return Err(BootError::NeverMaterialized(
            config.workspace.working_directory.display().to_string(),
        ));
    }
    // Likewise a standby no session claimed and no writer was admitted on: it holds the base
    // and its own boot's setup, nothing of any session (Docker end to end, round 8, F7).
    if config.recovery
        && matches!(config.source, WorkspaceSource::Capture(_))
        && let Some(placeholder) = crate::unclaimed::read(
            &sealant_capture::CaptureConfig::new("", 0, &config.workspace.working_directory)
                .staging_dir(),
        )
    {
        return Err(BootError::NeverClaimed(format!(
            "{}, placeholder {} at epoch {}",
            config.workspace.working_directory.display(),
            placeholder.worktree_id,
            placeholder.epoch
        )));
    }

    // Step 2: become subreaper BEFORE any fork so double-forked orphans reparent here.
    if cfg!(target_os = "linux") {
        if !sealant_process::platform::set_child_subreaper() {
            tracing::warn!("PR_SET_CHILD_SUBREAPER failed; orphan reaping may be incomplete");
        }
    } else {
        tracing::warn!("not Linux; child-subreaper is a no-op (boot is intended for containers)");
    }
    // No-new-privileges (plan §18) on every executor but a per-person one: there every person
    // has passwordless sudo (Mend's ADR 0016), which no-new-privileges would break, so it is root
    // by design, not a sandbox. A microVM's normal boot (`sealantd --vm`) leaves it off too: the
    // guest's own kernel is the boundary, and guest sudo must work.
    // Decided once (`BootConfig::no_new_privileges`); the runtime reads the same field.
    if config.no_new_privileges {
        let engaged = sealant_process::platform::set_no_new_privs();
        tracing::info!(engaged, "privilege posture: no-new-privileges set");
    } else if config::privilege_posture(&config.source, nix::unistd::geteuid().is_root()) {
        // The container posture would have set it: only a microVM's normal boot lifts it.
        match sealant_process::platform::no_new_privs() {
            Some(false) => tracing::info!(
                "privilege posture: microVM normal boot: no-new-privileges not set, so guest sudo \
                 works"
            ),
            Some(true) => tracing::warn!(
                "privilege posture: microVM normal boot, but the environment imposed \
                 no-new-privileges: guest sudo will not work"
            ),
            None => tracing::warn!(
                "privilege posture: microVM normal boot, but no-new-privileges cannot be read: \
                 whether guest sudo works is unknown"
            ),
        }
    } else {
        match sealant_process::platform::no_new_privs() {
            Some(false) => tracing::info!(
                "privilege posture: per-person executor (owner map): no-new-privileges not set, \
                 so every person's sudo works"
            ),
            Some(true) => tracing::warn!(
                "privilege posture: per-person executor (owner map), but the environment imposed \
                 no-new-privileges: no person's sudo will work, and no person gets CAP_FOWNER"
            ),
            None => tracing::warn!(
                "privilege posture: per-person executor (owner map), but no-new-privileges cannot \
                 be read: whether a person's sudo works is unknown"
            ),
        }
    }

    // Step 3: workspace prep.
    prepare_workspace(config)?;

    // Step 4: glibc loader shim (Nix base only).
    if config.os_family == OsFamily::Nix {
        glibc_loader_shim();
    }

    // Steps 5–7: provision the working directory per source mode.
    let mut capture_boot = None;
    let provisioned = std::time::SystemTime::now();
    let stage = match &config.source {
        WorkspaceSource::Clone(_) => Some("clone"),
        WorkspaceSource::Mount(_) => Some("mount"),
        WorkspaceSource::Standby(_) => None,
        WorkspaceSource::Capture(_) => Some("restore"),
    };
    match &config.source {
        // Clone with scoped credentials, then wipe them.
        WorkspaceSource::Clone(repo) => {
            let runtime_dir = ssh_runtime_dir(config);
            let clone_auth = git::materialize_clone_auth(&config.clone_auth, &runtime_dir)?;
            let clone_result =
                git::clone_repo_if_absent(repo, &config.workspace.working_directory, &clone_auth);
            clone_auth.wipe();
            clone_result?;
        }
        // Caller-owned mount: no clone, no credentials; verify the mount actually exists and is
        // writable so writes land on the host path rather than the container layer.
        WorkspaceSource::Mount(mount_config) => {
            mount::verify_mounted_source(&config.workspace.working_directory, mount_config)?;
        }
        // Standby (ADR-0014): the working directory appears at bind time; the ROOT must be here.
        WorkspaceSource::Standby(_) => {}
        // Capture store (ADR-0015): materialize the chain head from the session channel.
        WorkspaceSource::Capture(source) => {
            let token = secret_env
                .iter()
                .find(|(key, _)| key == capture::TOKEN_KEY)
                .map(|(_, value)| value.as_str())
                .ok_or_else(|| {
                    BootError::config(format!(
                        "{} is required in the secret environment when \
                         SEALANT_WORKSPACE_SOURCE=capture",
                        capture::TOKEN_KEY
                    ))
                })?;
            capture_boot = Some(capture::materialize(
                source,
                token,
                &config.workspace.working_directory,
                &config.workspace.workspace_root,
            )?);
        }
    }
    if let Some(stage) = stage {
        crate::telemetry::boot_stage(stage, provisioned, std::time::SystemTime::now());
    }
    // Every bindable root — the standby root and any extra bindable mount — must be a real,
    // writable mount, for the same reason a mounted source must: a bind onto a container-local
    // directory would strand every write in the writable layer.
    for bindable in &config.bindable_mounts {
        mount::verify_mount_root(
            &bindable.root_mount_path,
            bindable.host_root_path.as_deref().unwrap_or("<unknown>"),
        )?;
    }

    Ok((capture_boot, disk_lock))
}

/// The SSH-runtime / credential directory under the workspace root.
fn ssh_runtime_dir(config: &BootConfig) -> PathBuf {
    config.workspace.workspace_root.join(SSH_RUNTIME_SUBDIR)
}

/// The directories step 3 creates. A recovery boot makes no `/root`: it runs no harness, and
/// on a microVM's read-only base disk the directory could not be made.
#[must_use]
pub fn workspace_dirs(config: &BootConfig) -> Vec<PathBuf> {
    let mut dirs: Vec<PathBuf> = vec![
        config.workspace.workspace_root.clone(),
        ssh_runtime_dir(config),
        PathBuf::from("/tmp"),
        PathBuf::from("/run/sealant"),
        config.control.session_journal_dir.clone(),
    ];
    // Root's home (the harness's `HOME`): a daemon that is not root cannot create it.
    if nix::unistd::geteuid().is_root() && !config.recovery {
        dirs.push(PathBuf::from("/root"));
    }
    if let Some(parent) = config.control.socket.parent() {
        dirs.push(parent.to_path_buf());
    }
    // A standby working directory is a symlink the bind creates; pre-creating a real directory
    // there would only be removed again (or refused, once something wrote into it).
    if !matches!(config.source, WorkspaceSource::Standby(_)) {
        dirs.push(config.workspace.working_directory.clone());
    }
    dirs
}

/// Step 3: create the standard directories and chdir into the workspace root. The harness child's
/// identity/PATH are injected via `child_env` (see [`harness_child_env`]), not the process env.
fn prepare_workspace(config: &BootConfig) -> Result<(), BootError> {
    for dir in &workspace_dirs(config) {
        std::fs::create_dir_all(dir).map_err(|e| BootError::io_path("mkdir -p", dir, e))?;
    }

    // We deliberately do NOT mutate this process's environment (it is `unsafe` in edition 2024 and
    // this crate forbids unsafe). The harness child's identity (HOME/USER/LOGNAME) and the
    // `/usr/local/bin` PATH prepend are injected explicitly via `child_env` in `harness_child_env`,
    // which is the only consumer that needs them. The clone helper commands inherit boot's own env
    // (PATH already includes the system dirs).
    std::env::set_current_dir(&config.workspace.workspace_root)
        .map_err(|e| BootError::io_path("chdir", &config.workspace.workspace_root, e))?;
    Ok(())
}

/// The glibc dynamic loader a binary built for one architecture names as its interpreter
/// (`PT_INTERP`), and that loader's file name inside a nix glibc store path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GlibcLoader {
    canonical: &'static str,
    file_name: &'static str,
}

/// The loader for `arch` (a [`std::env::consts::ARCH`] value), or `None` for an architecture no
/// workspace image is built for.
fn glibc_loader_for(arch: &str) -> Option<GlibcLoader> {
    match arch {
        "x86_64" => Some(GlibcLoader {
            canonical: "/lib64/ld-linux-x86-64.so.2",
            file_name: "ld-linux-x86-64.so.2",
        }),
        "aarch64" => Some(GlibcLoader {
            canonical: "/lib/ld-linux-aarch64.so.1",
            file_name: "ld-linux-aarch64.so.1",
        }),
        _ => None,
    }
}

/// Step 4: on Nix bases the dynamic loader may not be at the canonical path; symlink it from the
/// nix store so binaries expecting the running architecture's loader (`/lib64/ld-linux-x86-64.so.2`
/// or `/lib/ld-linux-aarch64.so.1`) work. Best-effort.
fn glibc_loader_shim() {
    let Some(loader) = glibc_loader_for(std::env::consts::ARCH) else {
        tracing::warn!(
            arch = std::env::consts::ARCH,
            "nix base: no known glibc loader for this architecture; skipping shim"
        );
        return;
    };
    let canonical = Path::new(loader.canonical);
    if canonical.exists() {
        return;
    }
    let Some(found) = find_nix_loader(Path::new("/nix/store"), loader.file_name) else {
        tracing::warn!(
            loader = loader.file_name,
            "nix base: no glibc loader found under /nix/store; skipping shim"
        );
        return;
    };
    if let Some(parent) = canonical.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    match std::os::unix::fs::symlink(&found, canonical) {
        Ok(()) => tracing::info!(
            loader = %found.display(),
            canonical = loader.canonical,
            "linked glibc loader shim"
        ),
        Err(error) => tracing::warn!(%error, "failed to link glibc loader shim"),
    }
}

/// Glob `<store>/*-glibc-*/lib/<file_name>` and return the first hit.
fn find_nix_loader(store: &Path, file_name: &str) -> Option<PathBuf> {
    let entries = std::fs::read_dir(store).ok()?;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.contains("-glibc-") {
            continue;
        }
        let candidate = entry.path().join("lib").join(file_name);
        if candidate.exists() {
            return Some(candidate);
        }
    }
    None
}

/// Build the `RuntimeConfig` from the boot config (the `into_runtime_config` of the spec):
/// what the daemon a boot starts runs with, its secret environment's values seeding the redactor.
#[must_use]
pub fn into_runtime_config(config: &BootConfig, secret_env: &[(String, String)]) -> RuntimeConfig {
    let mut runtime_config = RuntimeConfig::new(new_runtime_id());
    runtime_config.socket_path = config.control.socket.clone();
    runtime_config.workspace_root = config.workspace.working_directory.clone();
    runtime_config.spool_dir = config.control.spool_dir.clone();
    runtime_config.session_journal_dir = Some(config.control.session_journal_dir.clone());
    runtime_config.watch_filesystem = config.control.watch_filesystem;
    runtime_config.network_mode = if config.control.network_proxy {
        NetworkMode::Proxy
    } else {
        NetworkMode::Off
    };
    runtime_config.workspace_id = config.control.workspace_id.clone();
    runtime_config.default_execution_id = config.control.execution_id.clone().map(ExecutionId::new);
    runtime_config.default_shell = config.shells.login.display().to_string();
    runtime_config.bindable_mounts = config.bindable_mounts.clone();
    runtime_config.log_level = "info".to_owned();
    if let Some(grace_ms) = config.control.shutdown_grace_ms {
        runtime_config.shutdown_grace_ms = grace_ms;
    }
    runtime_config.shutdown_final_deadline_ms = config.control.shutdown_final_deadline_ms;
    // The harness child's base environment: the passthrough env, the launcher's secret env, and
    // the prep-set identity vars. Every secret value seeds the I/O redactor whatever its name.
    runtime_config.child_env = harness_child_env(config, secret_env);
    runtime_config.redact_literals = secret_env.iter().map(|(_, value)| value.clone()).collect();
    // A process run as a person never gets the launcher's declared harness logins; the
    // project's secrets (the secret environment) reach every person.
    runtime_config.person_withheld = config.declared_harness_keys.clone();
    // Who a request may name to run as: Mend's reserved range, and the owner map's people.
    runtime_config.people = config::people(&config.source);
    runtime_config.no_new_privileges = config.no_new_privileges;
    runtime_config
}

/// Compute the harness child's base environment, in precedence order (later wins): the non-secret
/// passthrough, then the launcher-provided secret environment (explicitly addressed to the
/// workspace, so it bypasses the secret-name scrub and overrides same-named passthrough entries),
/// then the identity vars `boot` set on itself in prep (HOME/USER/LOGNAME/PATH), which nothing may
/// override.
fn harness_child_env(config: &BootConfig, secret_env: &[(String, String)]) -> Vec<EnvVar> {
    let mut map: std::collections::BTreeMap<String, String> =
        config.passthrough_env.iter().cloned().collect();
    for (key, value) in secret_env {
        // The identity/PATH keys are computed below from the passthrough alone; a launcher entry
        // under one of those names is dropped (the platform's own validation rejects them first).
        if BOOT_OWNED_KEYS.contains(&key.as_str()) {
            tracing::warn!(key, "secret env entry ignored: the key is owned by boot");
            continue;
        }
        // The capture session token is the daemon's credential, never the harness's.
        if key == capture::TOKEN_KEY {
            continue;
        }
        map.insert(key.clone(), value.clone());
    }
    map.insert("HOME".to_owned(), "/root".to_owned());
    map.insert("USER".to_owned(), "root".to_owned());
    map.insert("LOGNAME".to_owned(), "root".to_owned());
    // Prepend /usr/local/bin (where local tools live) to the child PATH.
    let base_path = map
        .get("PATH")
        .cloned()
        .or_else(|| std::env::var("PATH").ok())
        .unwrap_or_default();
    let path = if base_path.split(':').any(|p| p == "/usr/local/bin") {
        base_path
    } else if base_path.is_empty() {
        "/usr/local/bin".to_owned()
    } else {
        format!("/usr/local/bin:{base_path}")
    };
    map.insert("PATH".to_owned(), path);
    map.into_iter()
        .map(|(key, value)| EnvVar { key, value })
        .collect()
}

/// Steps 9–18: build the runtime, enter Tokio, run the control server and supervise the harness.
/// [`run_boot`] calls it after its own preparation; public for tests that prepare a capture
/// workspace in-process (a registrar double) and run the rest of the boot as it is.
#[doc(hidden)]
pub fn run_supervised(
    config: BootConfig,
    secret_env: Vec<(String, String)>,
    capture_boot: Option<capture::CaptureBoot>,
) -> ExitCode {
    run_supervised_with(config, secret_env, capture_boot, |_| {})
}

/// [`run_supervised`], `prepare` given the runtime before anything runs on it (a test sweeps
/// as PID 1 of a container does, narrowed to its own processes).
#[doc(hidden)]
pub fn run_supervised_with(
    config: BootConfig,
    secret_env: Vec<(String, String)>,
    capture_boot: Option<capture::CaptureBoot>,
    prepare: impl FnOnce(&Runtime),
) -> ExitCode {
    run_supervised_inner(
        config,
        secret_env,
        capture_boot,
        prepare,
        BootExtras::default(),
    )
}

fn run_supervised_inner(
    config: BootConfig,
    secret_env: Vec<(String, String)>,
    capture_boot: Option<capture::CaptureBoot>,
    prepare: impl FnOnce(&Runtime),
    extras: BootExtras,
) -> ExitCode {
    let runtime_config = into_runtime_config(&config, &secret_env);
    // Nothing downstream needs the values in this form; the runtime config owns them now.
    drop(secret_env);
    if let Err(error) = runtime_config.validate() {
        tracing::error!(%error, "derived runtime configuration is invalid");
        eprintln!("sealantd boot: invalid runtime configuration: {error}");
        return boot_failure(&config);
    }
    let shutdown = Arc::new(ShutdownSignal::new(runtime_config.shutdown_grace_ms));
    let runtime = Runtime::new(runtime_config, shutdown);
    prepare(&runtime);
    // A microVM guest's first chance to start threads (its environment is set); a no-op where
    // `run_boot` started them already. Held past the async runtime's shutdown.
    let _telemetry = crate::telemetry::start();

    let tokio_runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(error) => {
            tracing::error!(%error, "failed to start async runtime");
            return boot_failure(&config);
        }
    };

    let code = tokio_runtime.block_on(boot_serve(runtime, config, capture_boot, extras));
    // A final flush the shutdown's deadline gave up on may still be snapping on a blocking
    // thread: the exit is decided (75), and it must not wait for it.
    tokio_runtime.shutdown_timeout(std::time::Duration::from_secs(1));
    code
}

/// The async supervisor body (steps 11–18).
async fn boot_serve(
    runtime: Arc<Runtime>,
    config: BootConfig,
    capture_boot: Option<capture::CaptureBoot>,
    extras: BootExtras,
) -> ExitCode {
    let (serve_tx, serve_rx) = watch::channel(false);

    // Step 11: same background machinery app.rs::serve starts.
    crate::app::spawn_signal_listener(runtime.clone());
    crate::app::spawn_heartbeat(runtime.clone());
    sealant_process::platform::spawn_orphan_reaper();
    runtime.start_telemetry().await;
    runtime.start_filesystem();
    let network_mode = runtime.start_network().await;
    if network_mode != NetworkMode::Off {
        tracing::info!(?network_mode, "network observation active");
    }
    runtime.mark_healthy();
    crate::telemetry::boot_reached("healthy");

    // Step 11b: bind the working directory (and any other bindable mount) the orchestrator asked
    // for, plus whatever this container's record holds, BEFORE anything can look for the repo
    // (ADR-0014). A bind the platform promised and cannot deliver is a broken workspace.
    if let Err(error) = runtime.binds().apply_initial(&config.initial_binds) {
        tracing::error!(%error, "initial mount bind failed");
        eprintln!("sealantd boot: {error}");
        let code = boot_failure(&config);
        return shutdown_before_control(&runtime, code).await;
    }
    // A standby's working directory is there once bound: watch it now.
    runtime.attach_filesystem().await;

    // A recovery boot: nothing is admitted from the start — no exec, session or SFTP bridge
    // may write to the disk being saved — and nothing below runs but the capture engine.
    if config.recovery {
        runtime.close_admission();
    }

    // Step 11b': a microVM guest's own services, before anything a user wrote runs.
    if let Some(on_healthy) = extras.on_healthy {
        on_healthy(runtime.clone(), serve_rx.clone());
    }

    // Step 11c: the capture engine starts now, on the disk as materialized — before dotfiles,
    // lifecycle steps, the harness or anything else a user wrote runs (cross-repo decision 8):
    // setup can write for hours, and without a running engine an unannounced crash lost all of
    // it, beyond any capture cadence (review 2026-09-28 #9). It needs no control socket. From
    // here on every exit runs its final flush ([`final_capture`]). The harness is attached for
    // the fence once it is launched.
    let capture_runtime = capture_boot.map(|boot| start_capture(&runtime, &config, boot));

    // Step 12: runtime dotfiles, synchronously, BEFORE the control socket binds. The launching
    // adapter and the gateway treat the socket as the readiness signal, and everything they inject
    // after readiness (credential files into $HOME) must never race a dotfiles apply that writes
    // the same tree.
    // Boot applies dotfiles as root into `/root`. A person's (the launcher's included, in Mend's
    // per-person layout) go through `dotfiles.apply` once their user exists.
    let dotfiles_home = dotfiles::Home::root();
    if let Some(dotfiles) = config.dotfiles.as_ref().filter(|_| !config.recovery)
        && let Err(error) = dotfiles::apply_repository(
            dotfiles,
            &ssh_runtime_dir(&config),
            &dotfiles_home,
            dotfiles::BootstrapMode::Inline,
        )
    {
        tracing::error!(%error, "dotfiles apply failed");
        eprintln!("sealantd boot: {error}");
        let code = final_capture(&runtime, ExitCode::FAILURE).await;
        return shutdown_before_control(&runtime, code).await;
    }
    // Caller-provided archives apply after the repo so local selections override its files.
    if let Some(dir) = config
        .dotfiles_archives
        .as_ref()
        .filter(|_| !config.recovery)
        && let Err(error) =
            dotfiles::apply_archives_into(dir, &dotfiles_home, dotfiles::BootstrapMode::Inline)
    {
        tracing::error!(%error, "dotfiles archive apply failed");
        eprintln!("sealantd boot: {error}");
        let code = final_capture(&runtime, ExitCode::FAILURE).await;
        return shutdown_before_control(&runtime, code).await;
    }

    // Step 13: control server in-process on the same runtime/bus/registry. The optional WSS
    // frontend (ADR-0013) binds first so TLS/address problems fail boot loudly.
    let wss_listener = match &config.control.wss {
        None => None,
        Some(wss) => match sealant_control::WssListener::bind(wss).await {
            Ok(listener) => Some(listener),
            Err(error) => {
                tracing::error!(%error, "wss frontend failed to start");
                eprintln!("sealantd boot: wss frontend failed to start: {error}");
                let code = final_capture(&runtime, ExitCode::FAILURE).await;
                return shutdown_before_control(&runtime, code).await;
            }
        },
    };
    let unix = crate::control_frontends::UnixFrontend {
        path: runtime.socket_path(),
        allowed_peer_uids: runtime.allowed_peer_uids(),
    };
    // A recovery boot answers status and the final flush only, on every frontend: admission is
    // closed in the runtime as well, and the transport refuses the rest before it gets there.
    let scope = if config.recovery {
        sealant_control::ControlScope::Recovery
    } else {
        sealant_control::ControlScope::Full
    };
    let control_service = Arc::new(sealant_control::ScopedService::new(runtime.clone(), scope));
    let mut control_handle = crate::control_frontends::spawn_control_frontends(
        control_service,
        unix,
        wss_listener,
        extras.vsock_control_port,
        serve_rx,
    );

    crate::telemetry::boot_reached("control_ready");
    if config.recovery {
        // A recovery runs no harness: answering is all its boot does.
        crate::telemetry::end_boot(true);
        return recover(runtime, capture_runtime, serve_tx, control_handle).await;
    }

    // Print the harness banner (E8) now that prep is done.
    tracing::info!(banner = %config.banner, "{}", config.banner);

    // Step 14: lifecycle setup then startup, each awaited to completion (set -e parity).
    // A step is named by its phase and index, never by its script: the script is a shell argument
    // and can carry secrets.
    let steps: Vec<(String, &LifecycleStep)> = config
        .lifecycle
        .setup
        .iter()
        .enumerate()
        .map(|(index, step)| (format!("setup[{index}]"), step))
        .chain(
            config
                .lifecycle
                .startup
                .iter()
                .enumerate()
                .map(|(index, step)| (format!("startup[{index}]"), step)),
        )
        .collect();
    for (label, step) in steps {
        if let Err(code) = run_lifecycle_step(&runtime, &config, &label, step).await {
            tracing::error!(step = %label, "lifecycle step failed; aborting boot");
            let code = final_capture(&runtime, code).await;
            return shutdown_with(&runtime, &serve_tx, control_handle, code).await;
        }
    }

    // Step 15: launch the harness through exec so its telemetry is captured. Subscribe to the bus
    // BEFORE launching so a fast exit cannot be missed (the broadcast bus does not replay).
    let mut harness_events = runtime.event_subscription();
    let harness_process_id = match launch_harness(&runtime, &config) {
        Ok(id) => id,
        Err(error) => {
            tracing::error!(%error, "failed to launch harness");
            eprintln!("sealantd boot: {error}");
            let code = final_capture(&runtime, ExitCode::FAILURE).await;
            return shutdown_with(&runtime, &serve_tx, control_handle, code).await;
        }
    };

    crate::telemetry::boot_reached("harness_started");
    crate::telemetry::end_boot(true);

    // Step 15b: the fence pauses the harness from now on (the engine runs since step 11c).
    if let Some(capture) = &capture_runtime {
        capture.attach_harness(&runtime, harness_process_id.clone());
    }

    // Step 16: supervise — wait for the harness exit OR a shutdown signal.
    enum Woke {
        Harness(ExitStatus),
        Shutdown,
        ControlEnded,
    }
    let woke = tokio::select! {
        status = await_exit_on(&mut harness_events, &harness_process_id) => Woke::Harness(status),
        () = runtime.shutdown().wait() => Woke::Shutdown,
        join = &mut control_handle => {
            if let Err(error) = join {
                tracing::warn!(%error, "control server task ended unexpectedly");
            }
            Woke::ControlEnded
        }
    };
    let exit_code = match woke {
        Woke::Harness(_) if runtime.admission_is_closed() => {
            // A final capture flush terminated it. Its own stop follows when the flush came
            // from SIGTERM, SIGINT or gracefulShutdown. When it came from `capture.flush`, the
            // control plane decides when this executor ends: it polls `capture.status`, or asks
            // for the flush again, until `complete` — the daemon stays up meanwhile, admission
            // closed and the ship worker uploading, and never exits on its own.
            tracing::info!("harness terminated by a final capture flush; waiting for the stop");
            if control_handle.is_finished() {
                ExitCode::FAILURE
            } else {
                tokio::select! {
                    () = runtime.shutdown().wait() => ExitCode::SUCCESS,
                    join = &mut control_handle => {
                        if let Err(error) = join {
                            tracing::warn!(%error, "control server task ended unexpectedly");
                        }
                        ExitCode::FAILURE
                    }
                }
            }
        }
        Woke::Harness(status) => {
            tracing::info!("harness exited; shutting down");
            exit_code_from_status(status)
        }
        Woke::Shutdown => {
            tracing::info!("shutdown requested; terminating harness");
            ExitCode::SUCCESS
        }
        Woke::ControlEnded => ExitCode::FAILURE,
    };

    // Step 16b: the final capture — admission closed, every writer terminated and awaited (the
    // harness is gone; its lifecycle siblings, sessions, execs, escaped processes and the
    // workspace's containers may not be), then both classes snapped and everything registered,
    // with no deadline unless a shutdown began (then within `SEALANT_SHUTDOWN_FINAL_DEADLINE_MS`
    // of it). It waits for a final flush already running (the signal listener's, a control
    // command's); after one that stopped every writer it neither stops them again nor re-snaps
    // an unchanged disk, and ships what is left. Exit 75 applies to this path only.
    let exit_code = final_capture(&runtime, exit_code).await;

    // Steps 17–18.
    shutdown_with(&runtime, &serve_tx, control_handle, exit_code).await
}

/// A recovery boot's supervisor ([`BootConfig::recovery`]): the capture engine resumes this
/// disk's staging and ships, beside no lifecycle step and no harness, admission closed; the
/// daemon waits for its stop (or its control server's end), runs the final flush as any boot
/// does on its way out — and serves one asked for meanwhile — and exits 0 only when it is
/// complete, else 75.
async fn recover(
    runtime: Arc<Runtime>,
    capture_runtime: Option<Arc<crate::capture::CaptureRuntime>>,
    serve_tx: watch::Sender<bool>,
    mut control_handle: tokio::task::JoinHandle<std::io::Result<()>>,
) -> ExitCode {
    if capture_runtime.is_none() {
        tracing::error!("recovery boot without a capture engine");
        return shutdown_with(
            &runtime,
            &serve_tx,
            control_handle,
            ExitCode::from(crate::runtime::EXIT_CAPTURE_INCOMPLETE),
        )
        .await;
    }
    tracing::warn!(
        "recovery boot: shipping this disk's staged captures; no lifecycle step or harness runs \
         and nothing is admitted — waiting for the final flush and the stop"
    );
    tokio::select! {
        () = runtime.shutdown().wait() => {}
        join = &mut control_handle => {
            if let Err(error) = join {
                tracing::warn!(%error, "control server task ended unexpectedly");
            }
        }
    };
    // A recovery boot's exit says one thing: 0 when everything on this disk is registered and
    // sealed, 75 otherwise.
    let exit_code = final_capture(&runtime, ExitCode::SUCCESS).await;
    shutdown_with(&runtime, &serve_tx, control_handle, exit_code).await
}

/// A boot that failed before its capture engine ran: 75 for a recovery boot (what the disk holds
/// is still not saved — never a plain failure a caller could take for a clean end), else 1.
fn boot_failure(config: &BootConfig) -> ExitCode {
    if config.recovery {
        ExitCode::from(crate::runtime::EXIT_CAPTURE_INCOMPLETE)
    } else {
        ExitCode::FAILURE
    }
}

/// Step 11c: install the capture engine and start it with no harness (the fence gets the
/// harness once it is launched), and name what its final flush stops besides the processes
/// sealantd started.
fn start_capture(
    runtime: &Arc<Runtime>,
    config: &BootConfig,
    boot: capture::CaptureBoot,
) -> Arc<crate::capture::CaptureRuntime> {
    let capture_runtime = crate::capture::CaptureRuntime::new(boot);
    if runtime.install_capture(capture_runtime.clone()) {
        capture_runtime.start_without_harness(runtime.clone());
    }
    match &config.workspace_docker {
        Some(endpoint) => tracing::info!(
            %endpoint,
            "the final capture stops every container of the workspace's Docker daemon"
        ),
        None => tracing::info!("no workspace Docker daemon; no container to stop at the end"),
    }
    runtime.set_workspace_docker(config.workspace_docker.clone());
    // The helpers the host's agent names: the final flush sweeps every other process on the
    // machine ([`crate::sweep::Scope::Machine`]).
    runtime.set_sweep_exempt_file(config.sweep_exempt_file.clone());
    if runtime.sweep_unavailable() {
        tracing::error!(
            recovery = config.recovery,
            "sealantd is not PID 1 of its PID namespace, no agent named its helpers \
             (SEALANT_SWEEP_EXEMPT_FILE), and either PR_SET_CHILD_SUBREAPER did not take effect \
             or this is a recovery boot (the daemon before it left its orphans to whatever \
             adopted them): the final capture cannot see every writer, and every final flush \
             will answer complete: false (sweep-unavailable)"
        );
    }
    tracing::info!("capture engine started before any user code");
    capture_runtime
}

/// Every exit after the capture engine started runs its final flush: admission closed, every
/// writer terminated and awaited, then both classes snapped and everything registered, with no
/// deadline — unless a shutdown began, before it or while it runs: then within the shutdown's
/// deadline (`SEALANT_SHUTDOWN_FINAL_DEADLINE_MS`), past which it exits 75. It waits for a
/// final flush already running (the signal listener's, a control command's); after one that stopped every writer it neither stops them again nor re-snaps an
/// unchanged disk, and ships what is left. A daemon whose final capture is incomplete never
/// exits with `code`: it exits 75 ([`crate::runtime::EXIT_CAPTURE_INCOMPLETE`]), because what
/// is on this disk is not all in the store and whoever tears the workspace down must know. No
/// capture engine: `code` as it is.
async fn final_capture(runtime: &Arc<Runtime>, code: ExitCode) -> ExitCode {
    if runtime.exit_final_flush(None).await.is_none() {
        return code;
    }
    // A standby no session claimed: nothing on this disk is a session's
    // ([`crate::unclaimed`]), and the platform may release it.
    if runtime.capture_nothing_to_save() {
        tracing::warn!(
            code = crate::runtime::EXIT_NOTHING_TO_SAVE,
            "nothing to save: a standby no session claimed; exiting with EX_PROTOCOL"
        );
        return ExitCode::from(crate::runtime::EXIT_NOTHING_TO_SAVE);
    }
    if runtime.capture_incomplete() {
        tracing::error!(
            code = crate::runtime::EXIT_CAPTURE_INCOMPLETE,
            "final capture incomplete; exiting with EX_TEMPFAIL and keeping the staging directory"
        );
        ExitCode::from(crate::runtime::EXIT_CAPTURE_INCOMPLETE)
    } else {
        code
    }
}

/// Run one lifecycle step as a managed process and await its exit. `Err(code)` on non-zero exit.
///
/// A failure is logged with the step's `label`, its program, and its arguments' count and UTF-8
/// lengths; never the script, which is a shell argument and can carry secrets.
async fn run_lifecycle_step(
    runtime: &Arc<Runtime>,
    config: &BootConfig,
    label: &str,
    step: &LifecycleStep,
) -> Result<(), ExitCode> {
    let (executable, flag) = shell_invocation(config, step.shell);
    let cwd = step
        .working_directory
        .clone()
        .unwrap_or_else(|| config.workspace.working_directory.clone());
    let args = ExecArgs {
        user: None,
        execution_id: runtime.default_execution_id(),
        session_id: None,
        executable,
        args: vec![flag.to_owned(), step.run.clone()],
        cwd: Some(cwd.display().to_string()),
        env: vec![],
        secret_env: vec![],
        stdin: false,
        attach: false,
        separate_stderr: false,
        timeout_millis: None,
        background: false,
        capture: Some(CapturePolicy::default()),
        graceful_signal: None,
        output_window_bytes: None,
    };
    let program = args.executable.clone();
    let arg_count = args.args.len();
    let arg_lengths: Vec<usize> = args.args.iter().map(String::len).collect();
    // Subscribe before spawning so a fast-exiting step's `process.exited` is not missed.
    let mut events = runtime.event_subscription();
    let accepted = match runtime.spawn_managed(args) {
        Ok(accepted) => accepted,
        Err(error) => {
            tracing::error!(
                %error,
                step = label,
                %program,
                arg_count,
                ?arg_lengths,
                "lifecycle step failed to spawn"
            );
            return Err(ExitCode::FAILURE);
        }
    };
    let failed = |status: &str| {
        tracing::error!(
            step = label,
            %program,
            arg_count,
            ?arg_lengths,
            status,
            "lifecycle step failed"
        );
    };
    match await_exit_on(&mut events, &accepted.process_id).await {
        ExitStatus::Code(0) => Ok(()),
        ExitStatus::Code(code) => {
            failed(&format!("exited with {code}"));
            Err(exit_code_from(code))
        }
        ExitStatus::Signal(signal) => {
            failed(&format!("killed by signal {signal}"));
            Err(ExitCode::FAILURE)
        }
        ExitStatus::Lost => {
            failed("exit not observed");
            Err(ExitCode::FAILURE)
        }
    }
}

/// Launch the harness/foreground command through `exec`, returning its managed process id.
fn launch_harness(runtime: &Arc<Runtime>, config: &BootConfig) -> Result<ProcessId, BootError> {
    let (executable, args, cwd) = match &config.foreground {
        ForegroundConfig::Override { command } => (
            config.shells.bash.display().to_string(),
            vec!["-lc".to_owned(), command.clone()],
            config.workspace.working_directory.clone(),
        ),
        ForegroundConfig::Command {
            run,
            shell,
            working_directory,
        } => {
            let (exe, flag) = shell_invocation(config, *shell);
            (
                exe,
                vec![flag.to_owned(), run.clone()],
                working_directory
                    .clone()
                    .unwrap_or_else(|| config.workspace.working_directory.clone()),
            )
        }
        ForegroundConfig::Harness { launch_command } => (
            config.shells.login.display().to_string(),
            vec!["-lc".to_owned(), launch_command.clone()],
            config.workspace.working_directory.clone(),
        ),
    };

    let exec_args = ExecArgs {
        user: None,
        execution_id: runtime.default_execution_id(),
        session_id: None,
        executable,
        args,
        cwd: Some(cwd.display().to_string()),
        env: vec![],
        secret_env: vec![],
        stdin: false,
        attach: false,
        separate_stderr: false,
        timeout_millis: None,
        background: false,
        capture: Some(CapturePolicy::default()),
        graceful_signal: None,
        output_window_bytes: None,
    };
    let accepted = runtime
        .spawn_managed(exec_args)
        .map_err(|e| BootError::command("harness", e.to_string()))?;
    tracing::info!(pid = accepted.pid, "harness started");
    Ok(accepted.process_id)
}

/// Resolve `(executable, flag)` for a shell selection.
fn shell_invocation(config: &BootConfig, shell: Shell) -> (String, &'static str) {
    match shell {
        Shell::Sh => ("/bin/sh".to_owned(), "-c"),
        Shell::LoginBash => (config.shells.bash.display().to_string(), "-lc"),
    }
}

/// Exit status of a supervised process.
enum ExitStatus {
    Code(i32),
    Signal(i32),
    Lost,
}

/// Await a managed process's `process.exited` event on an already-open subscription and classify
/// it. The subscription MUST be created before the process is spawned, otherwise a fast exit can be
/// missed (the broadcast bus does not replay). Output that floods the bus past the subscription
/// does not lose the exit: the subscription re-sends the critical events it missed.
async fn await_exit_on(
    events: &mut sealant_telemetry::Subscription,
    process_id: &ProcessId,
) -> ExitStatus {
    loop {
        match events.recv().await {
            Some(EventDelivery::Event(envelope)) => {
                if envelope.process_id.as_ref() == Some(process_id)
                    && let EventPayload::ProcessExited(exited) = &envelope.payload
                {
                    if let Some(code) = exited.exit_code {
                        return ExitStatus::Code(code);
                    }
                    if let Some(signal) = exited.signal {
                        return ExitStatus::Signal(signal);
                    }
                    return ExitStatus::Lost;
                }
            }
            Some(EventDelivery::Lagged(lagged)) => {
                if !lagged.resent_all_critical {
                    tracing::warn!(
                        process_id = process_id.as_str(),
                        missed = lagged.missed,
                        "the boot supervisor fell behind the events past the critical ones the \
                         bus keeps; an exit among them is not seen"
                    );
                }
            }
            None => return ExitStatus::Lost,
        }
    }
}

/// Translate an exit status into a process exit code (step 18).
fn exit_code_from_status(status: ExitStatus) -> ExitCode {
    match status {
        ExitStatus::Code(code) => exit_code_from(code),
        // Conventional 128 + signal for signal-terminated processes.
        ExitStatus::Signal(signal) => {
            ExitCode::from(128u8.wrapping_add(u8::try_from(signal).unwrap_or(0)))
        }
        ExitStatus::Lost => ExitCode::FAILURE,
    }
}

fn exit_code_from(code: i32) -> ExitCode {
    ExitCode::from(u8::try_from(code & 0xff).unwrap_or(1))
}

/// Steps 17–18: begin graceful shutdown (terminates the harness group), stop the control task, and
/// finish shutdown, then return `code`.
async fn shutdown_with(
    runtime: &Arc<Runtime>,
    serve_tx: &watch::Sender<bool>,
    control_handle: tokio::task::JoinHandle<std::io::Result<()>>,
    code: ExitCode,
) -> ExitCode {
    if !matches!(
        runtime.state(),
        RuntimeState::ShuttingDown | RuntimeState::Stopped
    ) {
        runtime.shutdown().request_graceful(None);
    }
    runtime.begin_shutdown().await;
    let _ = serve_tx.send(true);
    if !control_handle.is_finished()
        && let Err(error) = control_handle.await
    {
        tracing::warn!(%error, "control server task join error");
    }
    runtime.finish_shutdown();
    tracing::info!("sealantd boot stopped");
    code
}

/// Shutdown path for failures that happen before the control server is spawned (there is no
/// socket to close and no task to join).
async fn shutdown_before_control(runtime: &Arc<Runtime>, code: ExitCode) -> ExitCode {
    if !matches!(
        runtime.state(),
        RuntimeState::ShuttingDown | RuntimeState::Stopped
    ) {
        runtime.shutdown().request_graceful(None);
    }
    runtime.begin_shutdown().await;
    runtime.finish_shutdown();
    tracing::info!("sealantd boot stopped");
    code
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A boot refused because its store cannot hold what a capture holds exits with its own
    /// code (78), never the 75 of unsaved work nor a bare failure: nothing ran, nothing is saved
    /// (review 2026-09-28, fifth pass, #5). The other preparation failures keep their codes.
    #[test]
    fn a_store_that_cannot_hold_a_capture_exits_78() {
        let unfit = BootError::StoreUnfit("the store does not read git_trees".to_owned());
        assert_eq!(
            prepare_exit_code(&unfit, false),
            crate::runtime::EXIT_STORE_UNFIT
        );
        assert_eq!(crate::runtime::EXIT_STORE_UNFIT, 78);
        let never = BootError::NeverMaterialized("/ws".to_owned());
        assert_eq!(
            prepare_exit_code(&never, true),
            crate::runtime::EXIT_NOTHING_TO_SAVE
        );
        let busy = BootError::DiskInUse("held".to_owned());
        assert_eq!(
            prepare_exit_code(&busy, false),
            crate::runtime::EXIT_CAPTURE_INCOMPLETE
        );
        let other = BootError::config("bad");
        assert_eq!(
            prepare_exit_code(&other, true),
            crate::runtime::EXIT_CAPTURE_INCOMPLETE
        );
        assert_eq!(prepare_exit_code(&other, false), 1);
    }
    use config::MapEnv;

    const MARKER: &str = "withheld-marker-7f3a";

    /// A writer that keeps every formatted log line, for asserting what a log never says.
    #[derive(Clone, Default)]
    struct CapturedLog(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedLog {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl CapturedLog {
        fn text(&self) -> String {
            String::from_utf8_lossy(&self.0.lock().unwrap_or_else(|e| e.into_inner())).into_owned()
        }
    }

    /// Run one lifecycle step whose script carries the marker (also registered as a secret, as a
    /// launcher's token would be) and return what was logged at every level.
    async fn lifecycle_step_log(shell: Shell, missing_shell: bool) -> (bool, String) {
        let log = CapturedLog::default();
        let writer = log.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .with_writer(move || writer.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);
        let tmp = tempfile::tempdir().expect("tmp");
        let mut config = boot_config(&[]);
        config.workspace.workspace_root = tmp.path().to_owned();
        config.workspace.working_directory = tmp.path().to_owned();
        config.control.session_journal_dir = tmp.path().join("journals");
        // A spooling bus delivers only once telemetry is started, which this test does not.
        config.control.spool_dir = None;
        config.control.socket = tmp.path().join("control.sock");
        if missing_shell {
            config.shells.bash = tmp.path().join("missing-shell");
        }
        let runtime = Runtime::new(
            into_runtime_config(&config, &[("TOKEN".to_owned(), MARKER.to_owned())]),
            Arc::new(ShutdownSignal::new(100)),
        );
        let step = LifecycleStep {
            run: format!("exit 3 # {MARKER}"),
            shell,
            working_directory: Some(tmp.path().to_owned()),
        };
        let failed = run_lifecycle_step(&runtime, &config, "setup[0]", &step)
            .await
            .is_err();
        (failed, log.text())
    }

    #[tokio::test]
    async fn a_lifecycle_step_that_cannot_spawn_is_logged_without_its_script() {
        let (failed, text) = lifecycle_step_log(Shell::LoginBash, true).await;
        assert!(failed);
        assert!(text.contains("lifecycle step failed to spawn"), "{text}");
        assert!(text.contains("setup[0]"), "{text}");
        assert!(text.contains("arg_count=2"), "{text}");
        assert!(!text.contains(MARKER), "the script was logged: {text}");
    }

    #[tokio::test]
    async fn a_lifecycle_step_that_fails_is_logged_without_its_script() {
        let (failed, text) = lifecycle_step_log(Shell::Sh, false).await;
        assert!(failed);
        assert!(text.contains("lifecycle step failed"), "{text}");
        assert!(text.contains("exited with 3"), "{text}");
        assert!(text.contains("setup[0]"), "{text}");
        assert!(!text.contains(MARKER), "the script was logged: {text}");
    }

    fn boot_config(pairs: &[(&str, &str)]) -> BootConfig {
        let mut all = vec![
            ("SEALANT_WORKSPACE_REPO_URL", "git@github.com:o/r.git"),
            ("SEALANT_OS_FAMILY", "fedora"),
            ("SEALANT_HARNESS_LAUNCH_COMMAND", "x"),
        ];
        all.extend_from_slice(pairs);
        BootConfig::load(&MapEnv::from_pairs(&all)).expect("valid boot config")
    }

    fn lookup<'a>(env: &'a [EnvVar], key: &str) -> Option<&'a str> {
        env.iter().find(|v| v.key == key).map(|v| v.value.as_str())
    }

    #[test]
    fn the_glibc_loader_is_chosen_by_architecture() {
        assert_eq!(
            glibc_loader_for("x86_64"),
            Some(GlibcLoader {
                canonical: "/lib64/ld-linux-x86-64.so.2",
                file_name: "ld-linux-x86-64.so.2",
            })
        );
        assert_eq!(
            glibc_loader_for("aarch64"),
            Some(GlibcLoader {
                canonical: "/lib/ld-linux-aarch64.so.1",
                file_name: "ld-linux-aarch64.so.1",
            })
        );
        assert_eq!(glibc_loader_for("riscv64"), None);
    }

    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    #[test]
    fn the_running_architecture_has_a_glibc_loader() {
        let loader = glibc_loader_for(std::env::consts::ARCH).expect("a loader for this arch");
        let expected = if cfg!(target_arch = "aarch64") {
            "ld-linux-aarch64.so.1"
        } else {
            "ld-linux-x86-64.so.2"
        };
        assert_eq!(loader.file_name, expected);
    }

    #[test]
    fn find_nix_loader_finds_the_requested_loader_in_a_glibc_store_path() {
        let store = tempfile::tempdir().expect("store");
        for (dir, file) in [
            ("aaa-glibc-2.40-66", "ld-linux-x86-64.so.2"),
            ("bbb-glibc-2.40-66", "ld-linux-aarch64.so.1"),
            ("ccc-musl-1.2.5", "ld-linux-aarch64.so.1"),
        ] {
            let lib = store.path().join(dir).join("lib");
            std::fs::create_dir_all(&lib).expect("mkdir");
            std::fs::write(lib.join(file), b"").expect("write");
        }
        assert_eq!(
            find_nix_loader(store.path(), "ld-linux-aarch64.so.1"),
            Some(
                store
                    .path()
                    .join("bbb-glibc-2.40-66/lib/ld-linux-aarch64.so.1")
            )
        );
        assert_eq!(
            find_nix_loader(store.path(), "ld-linux-x86-64.so.2"),
            Some(
                store
                    .path()
                    .join("aaa-glibc-2.40-66/lib/ld-linux-x86-64.so.2")
            )
        );
        assert_eq!(
            find_nix_loader(store.path(), "ld-linux-riscv64-lp64d.so.1"),
            None
        );
    }

    #[test]
    fn secret_env_overrides_passthrough_but_never_identity_vars() {
        let config = boot_config(&[
            ("PORT", "3000"),
            ("APP_MODE", "review"),
            ("PATH", "/usr/bin"),
        ]);
        let secret_env = vec![
            ("PORT".to_owned(), "4000".to_owned()),
            ("DATABASE_URL".to_owned(), "postgres://u:p@h/db".to_owned()),
            // A launcher cannot smuggle identity/PATH through the secret file: prep's values win.
            ("HOME".to_owned(), "/elsewhere".to_owned()),
            ("PATH".to_owned(), "/evil".to_owned()),
        ];
        let env = harness_child_env(&config, &secret_env);
        assert_eq!(lookup(&env, "PORT"), Some("4000"));
        assert_eq!(lookup(&env, "APP_MODE"), Some("review"));
        assert_eq!(lookup(&env, "DATABASE_URL"), Some("postgres://u:p@h/db"));
        assert_eq!(lookup(&env, "HOME"), Some("/root"));
        assert_eq!(lookup(&env, "USER"), Some("root"));
        assert!(lookup(&env, "PATH").is_some_and(|p| p.starts_with("/usr/local/bin:")));
        assert!(lookup(&env, "PATH").is_some_and(|p| !p.contains("/evil")));
    }

    #[test]
    fn secret_env_bypasses_the_secret_name_scrub_and_seeds_the_redactor() {
        // The daemon's own env scrub drops secret-looking names from the PASSTHROUGH…
        let config = boot_config(&[("MY_TOKEN", "from-container-env")]);
        assert!(!config.passthrough_env.iter().any(|(k, _)| k == "MY_TOKEN"));
        // …but the launcher-provided secret env is addressed to the workspace and lands verbatim,
        // with every value (whatever its name) registered for I/O redaction.
        let secret_env = vec![
            ("MY_TOKEN".to_owned(), "from-secret-file-value".to_owned()),
            (
                "DATABASE_URL".to_owned(),
                "postgres://plain-name".to_owned(),
            ),
        ];
        let runtime_config = into_runtime_config(&config, &secret_env);
        assert_eq!(
            lookup(&runtime_config.child_env, "MY_TOKEN"),
            Some("from-secret-file-value")
        );
        assert_eq!(
            runtime_config.redact_literals,
            vec![
                "from-secret-file-value".to_owned(),
                "postgres://plain-name".to_owned()
            ]
        );
    }

    #[test]
    fn empty_secret_env_changes_nothing() {
        let config = boot_config(&[("APP_MODE", "review")]);
        let with = harness_child_env(&config, &[]);
        assert_eq!(lookup(&with, "APP_MODE"), Some("review"));
        assert!(into_runtime_config(&config, &[]).redact_literals.is_empty());
    }

    /// No-new-privileges stays on every executor but a per-person one: a root daemon whose
    /// capture source carries an owner map naming someone. The posture is decided once, in the
    /// boot config, and the runtime config takes the same value.
    #[test]
    fn only_a_per_person_executor_leaves_no_new_privileges_off() {
        let clone = boot_config(&[]);
        assert!(config::privilege_posture(&clone.source, true));
        assert_eq!(
            into_runtime_config(&clone, &[]).no_new_privileges,
            clone.no_new_privileges
        );
        let capture = |owners| {
            WorkspaceSource::Capture(config::CaptureSourceConfig {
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
                owners,
                dial: sealant_capture::Dial::Tcp,
            })
        };
        let map = |people: &[(&str, u32)]| sealant_capture::owners::OwnerMap {
            gid: 40000,
            worktree: 40012,
            people: people.iter().map(|(k, v)| ((*k).to_owned(), *v)).collect(),
        };
        // Without a map, with a map that names nobody, or in a daemon that is not root: kept.
        assert!(config::privilege_posture(&capture(None), true));
        assert!(config::privilege_posture(&capture(Some(map(&[]))), true));
        assert!(config::privilege_posture(
            &capture(Some(map(&[("acct_a", 40012)]))),
            false
        ));
        // A root daemon with an owner map naming someone: a per-person executor.
        assert!(!config::privilege_posture(
            &capture(Some(map(&[("acct_a", 40012)]))),
            true
        ));
        // A container boot keeps the posture `privilege_posture` decides: the microVM override
        // (`vm::env::vm_privilege_posture`) runs only under `sealantd --vm`.
        assert!(clone.no_new_privileges);
        let per_person_env = BootConfig::load(&MapEnv::from_pairs(&[
            ("SEALANT_WORKSPACE_SOURCE", "capture"),
            ("SEALANT_CAPTURE_ENDPOINT", "http://mend:3106/channel"),
            ("SEALANT_OS_FAMILY", "fedora"),
            ("SEALANT_HARNESS_LAUNCH_COMMAND", "x"),
            (
                "SEALANT_CAPTURE_OWNER_MAP",
                r#"{"gid":40000,"worktree":40012,"people":{"acct_a":40012}}"#,
            ),
        ]))
        .expect("valid per-person boot config");
        assert_eq!(
            per_person_env.no_new_privileges,
            config::privilege_posture(&per_person_env.source, nix::unistd::geteuid().is_root())
        );
        let mut per_person = boot_config(&[]);
        per_person.no_new_privileges = false;
        assert!(!into_runtime_config(&per_person, &[]).no_new_privileges);

        // Who a request may run as: the map's people and its change owner, in its group, even
        // when it names nobody; without a map (or another source), Mend's reserved range.
        assert_eq!(
            into_runtime_config(&clone, &[]).people,
            sealant_runtime_core::People::Reserved
        );
        assert_eq!(
            config::people(&capture(None)),
            sealant_runtime_core::People::Reserved
        );
        assert_eq!(
            config::people(&capture(Some(map(&[])))),
            sealant_runtime_core::People::Listed {
                gid: 40000,
                uids: vec![40012]
            }
        );
        let mut mapped = boot_config(&[]);
        mapped.source = capture(Some(map(&[("acct_a", 40012), ("acct_b", 40031)])));
        assert_eq!(
            into_runtime_config(&mapped, &[]).people,
            sealant_runtime_core::People::Listed {
                gid: 40000,
                uids: vec![40012, 40031]
            }
        );
    }
}
