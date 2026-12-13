use std::cmp::Reverse;
use std::time::Instant;

use broca_session_store::fold::operations::Operations;
use tokio::{sync::Mutex, task::JoinHandle};

use super::{now_ms, StoreRecoverySweep};
use crate::{store_actor::preview_warm, LineageRegistry};

// Prefer heads likely to receive another send soon. A cold media replay reads the historical
// archive, so warming every idle head would compete with boot recovery for CPU and memory.
const RECENCY_MS: u64 = 6 * 60 * 60 * 1000;
const MAX_BOOT_SHAPES: usize = 8;

pub(in crate::store_open) struct StartupShapes(Mutex<usize>);

impl Default for StartupShapes {
    fn default() -> Self {
        Self(Mutex::new(MAX_BOOT_SHAPES))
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
        if candidates.is_empty() {
            return None;
        }
        let stopping = self.stopping_signal();
        Some(tokio::spawn(async move {
            let mut remaining = tokio::select! {
                biased;
                _ = stopping.cancelled() => return,
                remaining = runtime.startup_shapes.0.lock() => remaining,
            };
            if *remaining == 0 {
                return;
            }
            let started = Instant::now();
            let cutoff = now_ms().saturating_sub(RECENCY_MS);
            let mut ranked = Vec::with_capacity(*remaining + 1);
            let mut eligible = 0;
            for candidate in candidates {
                if stopping.is_cancelled() {
                    return;
                }
                if let Some(candidate) =
                    preview_warm::rank(runtime.clone(), candidate, cutoff, &stopping).await
                {
                    eligible += 1;
                    ranked.push(candidate);
                    ranked.sort_by_key(|candidate| Reverse(candidate.sent_at_ms));
                    ranked.truncate(*remaining);
                }
            }
            let mut ready = 0;
            for candidate in ranked {
                if stopping.is_cancelled() {
                    break;
                }
                *remaining -= 1;
                if preview_warm::prepare(runtime.clone(), candidate, &stopping).await {
                    ready += 1;
                }
            }
            tracing::info!(target: "lifecycle", eligible, ready, remaining = *remaining,
                elapsed_ms = started.elapsed().as_millis() as u64, "startup request shape warm pass finished");
        }))
    }
}
