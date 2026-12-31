//! The update display observes the same live steps as run.status. It must not
//! open sessions, wait for actors or decide when it is safe to restart.

use super::{LineageRegistry, RegistryHandle};
use broca_core::provider::LiveStepProgress;
use broca_protocol::provider::RunStatusStepPhase;
use std::sync::{Arc, Mutex};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct WaitingStep {
    pub started_at_ms: u64,
    pub kind: &'static str,
    pub phase: &'static str,
}

#[derive(Default)]
pub(super) struct Active(Mutex<Vec<(&'static str, LiveStepProgress)>>);

pub(crate) struct Tracked {
    registry: RegistryHandle,
    progress: LiveStepProgress,
}

impl Drop for Tracked {
    fn drop(&mut self) {
        let mut active = self.registry.inner.drain_work.0.lock().unwrap();
        if let Some(i) = active
            .iter()
            .position(|(_, p)| Arc::ptr_eq(p, &self.progress))
        {
            active.swap_remove(i);
        }
    }
}

impl RegistryHandle {
    pub(crate) fn track_step(
        &self,
        class: Option<&str>,
        automation: bool,
        progress: &LiveStepProgress,
    ) -> Option<Tracked> {
        // Class values are caller strings. Only these literals may leave the registry.
        let kind = match (automation, class) {
            (true, _) => "automation",
            (_, Some("head")) => "chat",
            (_, Some("mason" | "sidekick")) => "worker",
            (_, Some("consult" | "spec")) => "consultation",
            (_, Some("summary")) => "summary",
            _ => return None,
        };
        self.inner
            .drain_work
            .0
            .lock()
            .unwrap()
            .push((kind, progress.clone()));
        Some(Tracked {
            registry: self.clone(),
            progress: progress.clone(),
        })
    }
}

impl LineageRegistry {
    /// One row per identifiable step, even when several tools run together.
    /// A busy progress lock is not evidence that the step finished. Retry the
    /// observation instead of publishing a list that silently omits it.
    pub fn waiting_steps(&self) -> Option<Vec<WaitingStep>> {
        let active = self.inner.drain_work.0.try_lock().ok()?;
        let mut rows = Vec::new();
        for &(kind, ref progress) in active.iter() {
            let current = progress.try_lock().ok()?;
            let Some(step) = current.as_ref() else {
                continue;
            };
            let tools = matches!(step.liveness.phase, Some(RunStatusStepPhase::RunningTools));
            rows.push(WaitingStep {
                started_at_ms: step.started_at_ms,
                kind,
                phase: if tools { "tool" } else { "answer" },
            });
        }
        Some(rows)
    }
}
