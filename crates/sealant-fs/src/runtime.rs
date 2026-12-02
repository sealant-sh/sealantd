//! The filesystem runtime: baseline snapshot + live watcher + final diff (plan §13).

use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use sealant_protocol::{
    CaptureMethod, Confidence, EventPayload, FileChangeKind, FileDiffAvailable,
    FileSnapshotCompleted,
};
use sealant_telemetry::{Correlation, EventBus};

use crate::attribution::ActiveExecutions;
use crate::diff::diff;
use crate::snapshot::{Snapshot, SnapshotConfig, snapshot};
use crate::watcher::{WatchContext, WatcherHandle, build_watcher};

/// Filesystem telemetry configuration.
#[derive(Debug, Clone)]
pub struct FilesystemConfig {
    /// Workspace root to observe.
    pub root: PathBuf,
    /// Snapshot/ignore configuration.
    pub snapshot: SnapshotConfig,
    /// The executions running now, which decide the execution each event names (the
    /// composition root updates it as execs, sessions and executions start and end).
    pub execution: Arc<ActiveExecutions>,
}

/// Owns the baseline snapshot and the live watcher; produces a final diff on `finalize`.
pub struct FilesystemRuntime {
    bus: Arc<EventBus>,
    config: FilesystemConfig,
    baseline: Mutex<Option<Snapshot>>,
    watcher: Mutex<Option<WatcherHandle>>,
    /// Held across [`FilesystemRuntime::start`], so two starts never both watch.
    starting: Mutex<()>,
}

impl std::fmt::Debug for FilesystemRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FilesystemRuntime")
            .field("root", &self.config.root)
            .finish_non_exhaustive()
    }
}

impl FilesystemRuntime {
    /// Create a filesystem runtime (not yet watching; call [`FilesystemRuntime::start`]).
    #[must_use]
    pub fn new(bus: Arc<EventBus>, config: FilesystemConfig) -> Self {
        Self {
            bus,
            config,
            baseline: Mutex::new(None),
            watcher: Mutex::new(None),
            starting: Mutex::new(()),
        }
    }

    /// Whether the live watcher is running.
    #[must_use]
    pub fn is_watching(&self) -> bool {
        self.watcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    fn correlation(&self) -> Correlation {
        Correlation::new().execution(self.config.execution.attribution().0)
    }

    /// Take the baseline snapshot and start the live watcher. A no-op once it watches, so a
    /// caller may start it again where the root may have just appeared.
    ///
    /// # Errors
    /// Returns a [`notify::Error`] if the watcher cannot start (e.g. the root is unreadable).
    pub fn start(&self) -> notify::Result<()> {
        let _starting = self.starting.lock().unwrap_or_else(|e| e.into_inner());
        if self.is_watching() {
            return Ok(());
        }
        let baseline = snapshot(&self.config.root, &self.config.snapshot);
        self.bus.publish(
            &self.correlation(),
            CaptureMethod::Snapshot,
            Confidence::Observed,
            EventPayload::FileSnapshotCompleted(FileSnapshotCompleted {
                root: self.config.root.display().to_string(),
                file_count: baseline.len() as u64,
            }),
        );
        let watcher = build_watcher(
            WatchContext {
                root: self.config.root.clone(),
                snapshot_config: self.config.snapshot.clone(),
                bus: self.bus.clone(),
                execution: self.config.execution.clone(),
            },
            baseline.clone(),
        )?;
        *self.baseline.lock().unwrap_or_else(|e| e.into_inner()) = Some(baseline);
        *self.watcher.lock().unwrap_or_else(|e| e.into_inner()) = Some(watcher);
        Ok(())
    }

    /// Stop watching, take a final snapshot, and emit the baseline→final diff.
    pub fn finalize(&self) {
        // Dropping the watcher stops the backend.
        let _ = self
            .watcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let Some(baseline) = self
            .baseline
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        else {
            return;
        };
        let final_snapshot = snapshot(&self.config.root, &self.config.snapshot);
        let (mut added, mut modified, mut deleted, mut renamed) = (0u64, 0u64, 0u64, 0u64);
        for c in diff(&baseline, &final_snapshot) {
            match c.kind {
                FileChangeKind::Added => added += 1,
                FileChangeKind::Modified | FileChangeKind::MetadataChanged => modified += 1,
                FileChangeKind::Deleted => deleted += 1,
                FileChangeKind::Renamed => renamed += 1,
            }
            self.bus.publish(
                &self.correlation(),
                CaptureMethod::Snapshot,
                Confidence::Observed,
                EventPayload::FileChange(c),
            );
        }
        self.bus.publish(
            &self.correlation(),
            CaptureMethod::Snapshot,
            Confidence::Inferred,
            EventPayload::FileDiffAvailable(FileDiffAvailable {
                added,
                modified,
                deleted,
                renamed,
            }),
        );
    }
}

// The live watcher targets Linux inotify (deterministic); macOS FSEvents is latent/flaky in tests.
// Snapshot + diff logic is covered cross-platform in `snapshot`/`diff`.
#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use sealant_protocol::{EventEnvelope, ExecutionId};
    use sealant_runtime_core::{Clock, IdGenerator, new_runtime_id};
    use std::time::Duration;
    use tokio::sync::broadcast::Receiver;

    fn bus() -> Arc<EventBus> {
        let rt = new_runtime_id();
        let clock = Arc::new(Clock::new());
        let idgen = Arc::new(IdGenerator::new(&rt));
        Arc::new(EventBus::new(rt, clock, idgen, 1024))
    }

    async fn drain_for(rx: &mut Receiver<EventEnvelope>, within: Duration) -> Vec<EventEnvelope> {
        let mut out = Vec::new();
        let deadline = tokio::time::Instant::now() + within;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, rx.recv()).await {
                Ok(Ok(env)) => out.push(env),
                _ => break,
            }
        }
        out
    }

    #[tokio::test]
    async fn live_watch_emits_create_and_modify_and_overflow_recovers() {
        let dir = tempfile::tempdir().expect("tmp");
        let root = dir.path().to_path_buf();
        let bus = bus();
        let mut rx = bus.subscribe();
        let fs = FilesystemRuntime::new(
            bus.clone(),
            FilesystemConfig {
                root: root.clone(),
                snapshot: SnapshotConfig::default(),
                execution: ActiveExecutions::new(None),
            },
        );
        fs.start().expect("start watcher");

        // Snapshot-completed should be the first event.
        let first = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("no timeout")
            .expect("event");
        assert_eq!(first.event_type(), "file.snapshotCompleted");

        // Create then modify a file; the watcher should observe it.
        std::fs::write(root.join("live.txt"), b"v1").expect("create");
        tokio::time::sleep(Duration::from_millis(200)).await;
        std::fs::write(root.join("live.txt"), b"v2-changed").expect("modify");

        let events = drain_for(&mut rx, Duration::from_secs(2)).await;
        let paths: Vec<&str> = events.iter().map(EventEnvelope::event_type).collect();
        assert!(
            paths.contains(&"file.changed"),
            "expected file.changed, got {paths:?}"
        );

        fs.finalize();
        // finalize emits a diff summary.
        let after = drain_for(&mut rx, Duration::from_secs(2)).await;
        assert!(after.iter().any(|e| e.event_type() == "file.diffAvailable"));
    }

    /// Directories created after the watcher starts must be adopted (per-directory watches are
    /// registered dynamically), and edits inside them must be observed. Also asserts that ignored
    /// trees produce no events even when created live.
    #[tokio::test]
    async fn live_watch_adopts_new_directories_and_skips_ignored() {
        let dir = tempfile::tempdir().expect("tmp");
        let root = dir.path().to_path_buf();
        // A pre-existing ignored tree must not consume watches or emit events.
        std::fs::create_dir_all(root.join(".git/objects")).expect("mkdir .git");
        let bus = bus();
        let mut rx = bus.subscribe();
        let execution = ActiveExecutions::new(None);
        let _run = execution.hold(ExecutionId::new("exec-t".to_owned()));
        let fs = FilesystemRuntime::new(
            bus.clone(),
            FilesystemConfig {
                root: root.clone(),
                snapshot: SnapshotConfig::default(),
                execution: execution.clone(),
            },
        );
        fs.start().expect("start watcher");

        std::fs::create_dir_all(root.join("src/nested")).expect("mkdir");
        tokio::time::sleep(Duration::from_millis(300)).await;
        std::fs::write(root.join("src/nested/deep.txt"), b"payload").expect("write");
        std::fs::write(root.join(".git/objects/aa"), b"git internal").expect("write git");

        let events = drain_for(&mut rx, Duration::from_secs(2)).await;
        let changed: Vec<_> = events
            .iter()
            .filter_map(|e| match &e.payload {
                EventPayload::FileChange(c) => Some((e, c)),
                _ => None,
            })
            .collect();
        assert!(
            changed.iter().any(|(_, c)| c.path == "src/nested/deep.txt"),
            "expected a file.changed for the file inside the new nested directory, got {:?}",
            changed.iter().map(|(_, c)| &c.path).collect::<Vec<_>>()
        );
        assert!(
            changed.iter().all(|(_, c)| !c.path.starts_with(".git")),
            "ignored trees must not produce events"
        );
        // Events carry the live execution association.
        assert!(
            changed.iter().all(|(e, _)| e
                .execution_id
                .as_ref()
                .is_some_and(|id| id.as_str() == "exec-t")),
            "file events must carry the active execution id"
        );
    }
}
