//! Read-only startup preparation of the last sent request's shape, not provider cache warming.

use std::sync::Arc;

use broca_diagnostics::{spawn_blocking, JobKind};
use broca_protocol::BindIdentity;
use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    head::SessionTriple,
    session::{Position, Session},
};
use tokio::{sync::SemaphorePermit, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::{closed_view_load, store_open::StoreRuntime};

use super::{
    plan_prefix::{HistoryPreview, LastSend},
    send_preview::HistoryPhases,
    REQUEST_SHAPES,
};

#[derive(Debug)]
pub(crate) struct Candidate {
    pub(crate) class: StorageClass,
    pub(crate) addr: SessionAddr,
    pub(crate) key: BindIdentity,
    pub(crate) triple: SessionTriple,
}

pub(crate) struct Ranked {
    candidate: Candidate,
    position: Position,
    last: LastSend,
    pub(crate) sent_at_ms: u64,
}

impl Ranked {
    pub(crate) fn address(&self) -> &str {
        &self.candidate.addr.0
    }
}

/// Bound the wait for low-priority admission, not the blocking work once it has started.
/// Dropping that work's join handle would let another pass overlap a still-running replay.
async fn slot(deadline: Instant, stopping: &CancellationToken) -> Option<SemaphorePermit<'static>> {
    let permit = tokio::time::timeout_at(deadline, super::send_preview::background_slot(stopping))
        .await
        .ok()??;
    (Instant::now() < deadline && !stopping.is_cancelled()).then_some(permit)
}

/// Bound the wait for a view slot as well as for preview admission. Take preview admission first
/// so a view slot never waits for a replay slot.
async fn view_slot(
    candidate: &Candidate,
    reason: &'static str,
    deadline: Instant,
    stopping: &CancellationToken,
) -> Option<closed_view_load::Slot> {
    let slot = tokio::select! {
        biased;
        _ = stopping.cancelled() => return None,
        slot = tokio::time::timeout_at(deadline, closed_view_load::acquire(&candidate.addr.0, reason)) => slot.ok()?,
    };
    (Instant::now() < deadline && !stopping.is_cancelled()).then_some(slot)
}

/// Verify the age against the actual attempt, not the recovery prefilter (which might name a
/// newer cache-only warm or a run started without sending). Keep no open views in the list.
pub(crate) async fn rank(
    runtime: Arc<StoreRuntime>,
    candidate: Candidate,
    oldest_ms: u64,
    deadline: Instant,
    stopping: &CancellationToken,
) -> Option<Ranked> {
    let slot = slot(deadline, stopping).await?;
    let view_slot = view_slot(&candidate, "startup.shape.rank", deadline, stopping).await?;
    let handle = tokio::runtime::Handle::current();
    spawn_blocking(JobKind::Projection, move || {
        let _slot = slot;
        handle.block_on(async {
            let view = view_slot
                .load(Box::pin(Session::view(
                    runtime.backend(candidate.class),
                    candidate.addr.clone(),
                    &candidate.triple,
                    runtime.deployment(),
                )))
                .await
                .ok()?;
            let last = reader(&runtime, &candidate, &view, async |reader| {
                reader.last_send().await.ok().flatten()
            })
            .await?;
            let sent_at_ms = last.attempt.sent_at_ms?;
            (sent_at_ms >= oldest_ms && last.replay_seq.is_some()).then(|| Ranked {
                candidate,
                position: view.position(),
                last,
                sent_at_ms,
            })
        })
    })
    .await
    .ok()
    .flatten()
}

/// Warm precisely the cut that was ranked. The position is read-only, and a moved or
/// unreadable session is left to the regular send path.
pub(crate) async fn prepare(
    runtime: Arc<StoreRuntime>,
    ranked: Ranked,
    deadline: Instant,
    stopping: &CancellationToken,
) -> Option<bool> {
    let slot = slot(deadline, stopping).await?;
    let view_slot = view_slot(
        &ranked.candidate,
        "startup.shape.prepare",
        deadline,
        stopping,
    )
    .await?;
    let handle = tokio::runtime::Handle::current();
    let prepared = spawn_blocking(JobKind::Projection, move || {
        let _slot = slot;
        handle.block_on(async {
            let Ranked {
                candidate,
                position,
                last,
                ..
            } = ranked;
            let Ok(view) = view_slot
                .load(Box::pin(Session::view_at(
                    runtime.backend(candidate.class),
                    candidate.addr.clone(),
                    &candidate.triple,
                    runtime.deployment(),
                    &position,
                )))
                .await
            else {
                return false;
            };
            reader(&runtime, &candidate, &view, async |reader| {
                let digest = last.digest();
                if reader
                    .request_shapes
                    .get_with_history(&digest, last.replay_seq)
                    .is_some_and(|held| held.history.is_some())
                {
                    return true;
                }
                Box::pin(reader.cold_previous(
                    &last.attempt,
                    last.replay_seq,
                    &digest,
                    &mut HistoryPhases::default(),
                ))
                .await
                .is_ok()
            })
            .await
        })
    })
    .await
    .unwrap_or(false);
    Some(prepared)
}

async fn reader<T>(
    runtime: &Arc<StoreRuntime>,
    candidate: &Candidate,
    view: &Session<LocalBackend>,
    use_reader: impl AsyncFnOnce(HistoryPreview<'_, LocalBackend>) -> T,
) -> T {
    let readers = {
        let runtime = runtime.clone();
        let class = candidate.class;
        let readers: Arc<dyn Fn() -> LocalBackend + Send + Sync> =
            Arc::new(move || runtime.backend(class));
        readers
    };
    let request_shapes = REQUEST_SHAPES.for_session(view.head().incarnation.0);
    // Historical media replay loads the index at its recorded cut. The text-only path uses the
    // same renderer and body-size checks but does not need an installed live media index.
    let media =
        crate::store_media::SessionIndex::new::<_, LocalBackend>(view, Some(readers())).for_run();
    use_reader(HistoryPreview {
        session: view,
        key: &candidate.key,
        parts: runtime.parts_for(candidate.class, view.head().cipher()),
        readers: Some(&readers),
        media,
        media_snapshot: None,
        request_shapes: &request_shapes,
    })
    .await
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn startup_request_shape_warm_does_not_take_a_slot_at_the_deadline() {
        let stopping = super::CancellationToken::new();
        assert!(super::slot(super::Instant::now(), &stopping)
            .await
            .is_none());
    }
}
