//! Read-only startup preparation of the last sent request's shape, not provider cache warming.

use std::sync::Arc;

use broca_core::provider::CacheEvidencePosition;
use broca_diagnostics::{spawn_blocking, JobKind};
use broca_protocol::BindIdentity;
use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::{LocalBackend, SessionAddr},
    head::SessionTriple,
    record::Record,
    session::{Position, Session, StoredLedger},
};
use tokio::{sync::SemaphorePermit, time::Instant};
use tokio_util::sync::CancellationToken;

use crate::{
    closed_view_load,
    startup_memory::{SessionMemory, ShapeStage},
    store_open::StoreRuntime,
};

use super::{
    plan_prefix::{
        is_real_send, last_send_from_view,
        previous_shape::{reserve_previous, PreviousFlight, PreviousShape},
        remember_history, remember_shape, shape_render_config, HistoryPreview, LastSend,
        PreviousError, SentCut,
    },
    restart_shapes::{snapshot, Cut, Identity},
    send_preview::HistoryPhases,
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
    cut: RankedCut,
    pub(crate) sent_at_ms: u64,
    growth_logged: bool,
}

struct RankedCut {
    position: Position,
    witness: CacheEvidencePosition,
    identity: Identity,
    last: LastSend,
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
            let _view_slot = view_slot;
            let mut memory = ShapeStage::Rank.session(&candidate.addr.0, true);
            let (cut, growth_logged) =
                match Box::pin(project_rank(&runtime, &candidate, &mut memory)).await {
                    Ok(cut) => (cut?, memory.report()),
                    // A projection is stricter about a torn tail and may be unable to resolve
                    // an indexed run start that an ordinary view can read.
                    Err(_) => Box::pin(view_rank(&runtime, &candidate, &mut memory)).await?,
                };
            let sent_at_ms = cut.last.attempt.sent_at_ms?;
            drop(memory);
            (sent_at_ms >= oldest_ms && cut.last.replay_seq.is_some()).then_some(Ranked {
                candidate,
                cut,
                sent_at_ms,
                growth_logged,
            })
        })
    })
    .await
    .ok()
    .flatten()
}

async fn project_rank(
    runtime: &StoreRuntime,
    candidate: &Candidate,
    memory: &mut SessionMemory<'_>,
) -> Result<Option<RankedCut>, String> {
    let Some(ledger) = Box::pin(StoredLedger::project_at(
        runtime.backend(candidate.class),
        candidate.addr.clone(),
        &candidate.triple,
        runtime.deployment(),
        None,
        |record| {
            (matches!(record, Record::RunStart(_))
                || broca_session_loop::writer::is_cut_attempt(&record))
            .then_some(record)
        },
        &[],
    ))
    .await
    .map_err(|error| format!("project last sent attempt: {error:?}"))?
    else {
        return Ok(None);
    };
    let position = ledger.position();
    memory.open_log_bytes(position.len);
    let witness = snapshot(ledger.attempt_position());
    let identity = Identity::from_head(ledger.head());
    let parts = runtime.parts_for(candidate.class, ledger.head().cipher());
    let mut tail = Box::pin(ledger.ledger_tail_until(is_real_send))
        .await
        .map_err(|error| format!("read last sent attempt: {error:?}"))?;
    let Some(cut) = SentCut::from_tail(tail.take_records()) else {
        return Ok(None);
    };
    let start = Box::pin(tail.find_run_start(cut.run_id())).await;
    Ok(cut.with_start(start, parts)?.map(|last| RankedCut {
        position,
        witness,
        identity,
        last,
    }))
}

async fn view_rank(
    runtime: &StoreRuntime,
    candidate: &Candidate,
    memory: &mut SessionMemory<'_>,
) -> Option<(RankedCut, bool)> {
    let view = Box::pin(Session::view(
        runtime.backend(candidate.class),
        candidate.addr.clone(),
        &candidate.triple,
        runtime.deployment(),
    ))
    .await
    .ok()?;
    memory.open_log_bytes(view.open_log().1);
    let parts = runtime.parts_for(candidate.class, view.head().cipher());
    let last = Box::pin(last_send_from_view(&view, parts)).await.ok()??;
    let growth_logged = memory.report();
    Some((
        RankedCut {
            position: view.position(),
            witness: snapshot(view.attempt_position()),
            identity: Identity::of(&view),
            last,
        },
        growth_logged,
    ))
}

/// Warm precisely the cut that was ranked. The position is read-only, and a moved or
/// unreadable session is left to the regular send path.
pub(crate) async fn prepare(
    runtime: Arc<StoreRuntime>,
    ranked: Ranked,
    deadline: Instant,
    stopping: &CancellationToken,
) -> Option<bool> {
    prepare_measured(runtime, ranked, deadline, stopping)
        .await
        .map(|(ready, _)| ready)
}

pub(super) async fn prepare_measured(
    runtime: Arc<StoreRuntime>,
    ranked: Ranked,
    deadline: Instant,
    stopping: &CancellationToken,
) -> Option<(bool, HistoryPhases)> {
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
            // Media replay and rendering can be larger than the load itself. Do not admit
            // another boot reader on this slot until this prepare is done.
            let _view_slot = view_slot;
            let mut phases = HistoryPhases::default();
            let ready = Box::pin(prepare_ranked(&runtime, ranked, &mut phases)).await;
            (ready, phases)
        })
    })
    .await
    .unwrap_or_default();
    Some(prepared)
}

async fn prepare_ranked(
    runtime: &Arc<StoreRuntime>,
    ranked: Ranked,
    phases: &mut HistoryPhases,
) -> bool {
    let Ranked {
        candidate,
        cut:
            RankedCut {
                position,
                witness,
                identity,
                last,
            },
        growth_logged,
        ..
    } = ranked;
    let candidate = &candidate;
    let mut memory = ShapeStage::Prepare.session(&candidate.addr.0, !growth_logged);
    memory.open_log_bytes(position.len);
    let incarnation = identity.incarnation;
    let cache = &runtime.restart_shapes;
    let shapes = cache.for_session(incarnation);
    let digest = last.digest();
    let held = shapes.get_with_history(&digest, last.replay_seq);
    if held.is_some_and(|held| held.history.is_some()) {
        return true;
    }
    let replay_seq = last.replay_seq;
    let attempt = &last.attempt;
    let cut = Cut::of(attempt, last.attempt_seq);
    let pending = match reserve_previous(incarnation, attempt, replay_seq).await {
        PreviousFlight::Joined(result) => return result.is_ok(),
        PreviousFlight::Build(pending) => pending,
    };
    let result = Box::pin(async move {
        // A foreground preview can publish the same cut while this job waits.
        let held = shapes.get_with_history(&digest, replay_seq);
        if let Some(held) = held.as_ref().filter(|held| held.history.is_some()) {
            let history = held.history.as_ref().expect("checked history");
            let config = serde_json::from_str(history.render_config.get())
                .map_err(|error| PreviousError::Replay(error.to_string()))?;
            return Ok(PreviousShape {
                shape: held.shape.clone(),
                config: Arc::new(config),
            });
        }
        let backend = runtime.backend(candidate.class);
        // Ranking already read the replay cut and the writable tail's last attempt. If the
        // log position hasn't changed, use those facts without decoding the log again.
        if Session::stored_position(&backend, &candidate.addr, runtime.deployment())
            .await
            .ok()
            .flatten()
            == Some(position)
        {
            if let Some(previous) = cache.take(&candidate.addr, &identity, witness, &cut, &shapes) {
                return Ok(previous);
            }
        }
        let view = Box::pin(Session::view_at(
            backend,
            candidate.addr.clone(),
            &candidate.triple,
            runtime.deployment(),
            &position,
        ))
        .await
        .map_err(|error| PreviousError::Replay(format!("reopen ranked request: {error:?}")))?;
        let skip_render = held.is_some();
        let (replay, render) = reader(runtime, candidate, &view, async |reader| {
            let replay = reader
                .replay_shape_request_measured(attempt, &digest, phases)
                .await
                .map_err(PreviousError::Replay)?;
            let render = if skip_render {
                None
            } else {
                let frozen = crate::store_actor::plan_prefix::render_config(
                    &replay.request.config.frozen_render_config,
                    replay.request.route.as_ref().map(|route| &route.model),
                )
                .map_err(PreviousError::Render)?;
                let media = replay.media.as_ref();
                let through = media.map_or(0, |media| media.before_attempt);
                let tags = media.is_some_and(|media| media.render_tags);
                let config = shape_render_config(&frozen, &replay.request.opts)
                    .map_err(PreviousError::Render)?;
                let media = reader
                    .shape_media(media.is_some(), through, phases)
                    .await
                    .map_err(PreviousError::Render)?;
                Some((frozen.family_id, config, tags, media))
            };
            Ok((replay, render))
        })
        .await?;
        // The pinned view is only needed to replay the attempt and resolve its media.
        // The renderer and digest/shape parser now hold the request, not the view.
        drop(view);
        let shape = if let Some(held) = held {
            remember_history(&shapes, &replay);
            held.shape
        } else {
            let (family, config, tags, media) = render.expect("a cache miss needs a renderer");
            let body = media
                .render(&config, &replay.request.opts, tags, None)
                .map_err(|error| PreviousError::Render(error.message))?;
            remember_shape(&shapes, &replay, replay_seq, family, body, phases)?
        };
        if replay_seq == Some(replay.attempt_seq) {
            cache.remember(&candidate.addr, &identity, witness, &cut);
        }
        Ok(PreviousShape {
            shape,
            config: Arc::new(replay.request.config.frozen_render_config),
        })
    })
    .await;
    pending.publish(result).is_ok()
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
    let request_shapes = runtime
        .restart_shapes
        .for_session(view.head().incarnation.0);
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
        restart_shapes: Some(&runtime.restart_shapes),
    })
    .await
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    pub(in crate::store_actor) async fn rank_with_full_view(
        runtime: &StoreRuntime,
        ranked: &Ranked,
        model: &broca_protocol::ModelHandle,
    ) -> Ranked {
        let candidate = &ranked.candidate;
        let mut memory = ShapeStage::Rank.session(&candidate.addr.0, true);
        let (cut, growth_logged) = Box::pin(view_rank(runtime, candidate, &mut memory))
            .await
            .unwrap();
        assert_eq!(&cut.last.model, model);
        assert_eq!(&ranked.cut.last.model, model);
        assert_eq!(ranked.cut.last.attempt_seq, cut.last.attempt_seq);
        assert_eq!(ranked.cut.last.replay_seq, cut.last.replay_seq);
        assert_eq!(ranked.cut.position, cut.position);
        assert!(ranked.cut.witness == cut.witness);
        assert!(ranked.cut.identity == cut.identity);
        Ranked {
            candidate: Candidate {
                class: candidate.class,
                addr: candidate.addr.clone(),
                key: candidate.key.clone(),
                triple: candidate.triple.clone(),
            },
            sent_at_ms: cut.last.attempt.sent_at_ms.unwrap(),
            cut,
            growth_logged,
        }
    }

    #[tokio::test]
    async fn startup_request_shape_warm_does_not_take_a_slot_at_the_deadline() {
        let stopping = super::CancellationToken::new();
        assert!(super::slot(super::Instant::now(), &stopping)
            .await
            .is_none());
    }
}
