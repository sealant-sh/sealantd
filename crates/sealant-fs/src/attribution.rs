//! Which execution a filesystem event belongs to.
//!
//! inotify does not say which process wrote a file, so a file event names an execution only when
//! one execution is running. While two or more run at once the event names none, with
//! [`Confidence::Unknown`]: blaming one of them would put another's edits in its record.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use sealant_protocol::{Confidence, ExecutionId};

/// The executions running in the workspace: every exec, session and started execution that
/// names one, for as long as it runs.
#[derive(Debug, Default)]
pub struct ActiveExecutions {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// What events name while no execution runs: the daemon's own execution, when it has one.
    default: Option<ExecutionId>,
    /// Execs and sessions that are running, by execution, with how many of each.
    held: HashMap<ExecutionId, usize>,
    /// Executions started with `execution.start` and not yet stopped.
    started: HashSet<ExecutionId>,
}

impl State {
    fn running(&self) -> impl Iterator<Item = &ExecutionId> {
        self.held.keys().chain(
            self.started
                .iter()
                .filter(|id| !self.held.contains_key(*id)),
        )
    }
}

impl ActiveExecutions {
    /// No execution running yet; events name `default` until one starts.
    #[must_use]
    pub fn new(default: Option<ExecutionId>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                default,
                ..State::default()
            }),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// An exec or session under `id` is running until the returned guard drops.
    #[must_use]
    pub fn hold(self: &Arc<Self>, id: ExecutionId) -> ExecutionHold {
        *self.lock().held.entry(id.clone()).or_default() += 1;
        ExecutionHold {
            set: self.clone(),
            id,
        }
    }

    /// `execution.start`: `id` runs until [`ActiveExecutions::stop`].
    pub fn start(&self, id: ExecutionId) {
        self.lock().started.insert(id);
    }

    /// `execution.stop`.
    pub fn stop(&self, id: &ExecutionId) {
        self.lock().started.remove(id);
    }

    /// The execution a filesystem event observed now belongs to, and how sure that is.
    #[must_use]
    pub fn attribution(&self) -> (Option<ExecutionId>, Confidence) {
        let state = self.lock();
        let mut running = state.running();
        match (running.next(), running.next()) {
            (None, _) => (state.default.clone(), Confidence::Observed),
            (Some(only), None) => (Some(only.clone()), Confidence::Observed),
            (Some(_), Some(_)) => (None, Confidence::Unknown),
        }
    }
}

/// Keeps one exec or session's execution running; dropping it ends that hold.
#[derive(Debug)]
pub struct ExecutionHold {
    set: Arc<ActiveExecutions>,
    id: ExecutionId,
}

impl Drop for ExecutionHold {
    fn drop(&mut self) {
        let mut state = self.set.lock();
        if let Some(count) = state.held.get_mut(&self.id) {
            *count -= 1;
            if *count == 0 {
                state.held.remove(&self.id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(name: &str) -> ExecutionId {
        ExecutionId::new(name.to_owned())
    }

    #[test]
    fn one_running_execution_owns_the_events_and_two_share_none() {
        let active = ActiveExecutions::new(Some(id("daemon")));
        assert_eq!(
            active.attribution(),
            (Some(id("daemon")), Confidence::Observed)
        );

        let run = active.hold(id("run"));
        assert_eq!(
            active.attribution(),
            (Some(id("run")), Confidence::Observed)
        );

        // A second exec of the same run is still one execution.
        let same = active.hold(id("run"));
        assert_eq!(
            active.attribution(),
            (Some(id("run")), Confidence::Observed)
        );

        let other = active.hold(id("shell"));
        assert_eq!(active.attribution(), (None, Confidence::Unknown));

        drop(other);
        assert_eq!(
            active.attribution(),
            (Some(id("run")), Confidence::Observed)
        );
        drop(run);
        assert_eq!(
            active.attribution(),
            (Some(id("run")), Confidence::Observed),
            "the run's other exec is still running"
        );
        drop(same);
        assert_eq!(
            active.attribution(),
            (Some(id("daemon")), Confidence::Observed)
        );
    }

    #[test]
    fn a_started_execution_runs_until_it_is_stopped() {
        let active = ActiveExecutions::new(None);
        active.start(id("run"));
        let exec = active.hold(id("run"));
        drop(exec);
        assert_eq!(
            active.attribution(),
            (Some(id("run")), Confidence::Observed)
        );

        let shell = active.hold(id("shell"));
        assert_eq!(active.attribution(), (None, Confidence::Unknown));
        drop(shell);

        active.stop(&id("run"));
        assert_eq!(active.attribution(), (None, Confidence::Observed));
    }
}
