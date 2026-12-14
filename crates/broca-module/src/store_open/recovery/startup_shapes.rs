use std::cmp::Reverse;
use std::time::Duration;

use broca_session_store::fold::operations::Operations;
use tokio::{sync::Mutex, task::JoinHandle, time::Instant};
use tracing::Instrument as _;

use super::{now_ms, StoreRecoverySweep};
use crate::{store_actor::preview_warm, LineageRegistry};

// Prefer heads likely to receive another send soon. A cold media replay reads the historical
// archive, so warming every idle head would compete with boot recovery for CPU and memory.
const RECENCY_MS: u64 = 6 * 60 * 60 * 1000;
const MAX_BOOT_SHAPES: usize = 24;
const MAX_BOOT_WORK: Duration = Duration::from_secs(60);

pub(in crate::store_open) struct StartupShapes(Mutex<Budget>);

struct Budget {
    heads: usize,
    work: Duration,
}

impl Budget {
    fn deadline(&self, started: Instant) -> Instant {
        started + self.work
    }

    fn charge(&mut self, work: Duration) {
        self.work = self.work.saturating_sub(work);
    }
}

impl Default for StartupShapes {
    fn default() -> Self {
        Self(Mutex::new(Budget {
            heads: MAX_BOOT_SHAPES,
            work: MAX_BOOT_WORK,
        }))
    }
}

pub(super) fn recent_send_hint(operations: &Operations, now: u64) -> bool {
    let cutoff = now.saturating_sub(RECENCY_MS);
    operations
        .last_cache_send
        .as_ref()
        .is_some_and(|send| send.sent_at_ms >= cutoff)
        || operations
            .run
            .as_ref()
            .and_then(|run| run.start.as_ref())
            .and_then(|start| start.ts_ms)
            .is_some_and(|started| started >= cutoff)
}

impl LineageRegistry {
    /// Once the recovery sweep has started its resumed runs, warm preview shapes without
    /// opening writer actors or delaying service. Later key batches can warm only as many shapes
    /// as the earlier batches left in the startup allowance.
    pub fn start_recovery_shape_warm(
        &self,
        sweep: &mut StoreRecoverySweep,
    ) -> Option<JoinHandle<()>> {
        let runtime = self.store_runtime()?;
        let candidates = std::mem::take(&mut sweep.shape_candidates);
        let skipped_resumed = std::mem::take(&mut sweep.shape_skipped_resumed);
        let skipped_pending_routes = std::mem::take(&mut sweep.shape_skipped_pending_routes);
        if candidates.is_empty() && skipped_resumed + skipped_pending_routes == 0 {
            return None;
        }
        let stopping = self.stopping_signal();
        let pass = async move {
            let mut budget = tokio::select! {
                biased;
                _ = stopping.cancelled() => return,
                remaining = runtime.startup_shapes.0.lock() => remaining,
            };
            // Hold one allowance across the plain and encrypted recovery passes. Time waiting
            // for another pass or for the deployment key doesn't spend it.
            let _memory = crate::startup_memory::Pass::RequestShapeWarm.start();
            let started = Instant::now();
            let deadline = budget.deadline(started);
            let cutoff = now_ms().saturating_sub(RECENCY_MS);
            let total = candidates.len();
            let mut ranked = Vec::with_capacity(budget.heads + 1);
            let mut eligible = 0;
            let mut skipped_unrankable = 0;
            for candidate in candidates {
                if stopping.is_cancelled() || budget.heads == 0 || Instant::now() >= deadline {
                    break;
                }
                if let Some(candidate) =
                    preview_warm::rank(runtime.clone(), candidate, cutoff, deadline, &stopping)
                        .await
                {
                    eligible += 1;
                    ranked.push(candidate);
                    ranked.sort_by_key(|candidate| Reverse(candidate.sent_at_ms));
                    ranked.truncate(budget.heads);
                } else if Instant::now() < deadline && !stopping.is_cancelled() {
                    skipped_unrankable += 1;
                }
            }
            let mut ready = 0;
            let mut chosen = Vec::with_capacity(ranked.len());
            for candidate in ranked {
                let address = candidate.address().to_owned();
                let Some(prepared) =
                    preview_warm::prepare(runtime.clone(), candidate, deadline, &stopping).await
                else {
                    break;
                };
                budget.heads -= 1;
                chosen.push(address);
                if prepared {
                    ready += 1;
                }
            }
            let elapsed = started.elapsed();
            budget.charge(elapsed);
            let skipped = total - skipped_unrankable - chosen.len();
            tracing::info!(target: "lifecycle", eligible, ready, ?chosen,
                skipped_resumed, skipped_pending_routes, skipped_unrankable,
                skipped_budget = if stopping.is_cancelled() { 0 } else { skipped },
                skipped_stopping = if stopping.is_cancelled() { skipped } else { 0 },
                remaining = budget.heads, work_remaining_ms = budget.work.as_millis() as u64,
                elapsed_ms = elapsed.as_millis() as u64, "startup request shape warm pass finished");
        };
        Some(tokio::spawn(pass.in_current_span()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_request_shape_warm_carries_unused_work_into_the_next_key_pass() {
        let mut budget = StartupShapes::default().0.into_inner();
        let first = Instant::now();
        assert_eq!(budget.deadline(first), first + Duration::from_secs(60));
        budget.charge(Duration::from_secs(41));

        let second = first + Duration::from_secs(300);
        assert_eq!(budget.deadline(second), second + Duration::from_secs(19));
        // A replay already admitted to a blocking worker finishes, even if it runs long.
        budget.charge(Duration::from_secs(20));
        assert_eq!(budget.deadline(second), second);
    }
}
