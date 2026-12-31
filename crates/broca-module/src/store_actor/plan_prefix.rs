//! Compare the next run's rendered history with the last verified provider request.

use std::sync::Arc;

use broca_core::request_shape::RequestShape;
use broca_protocol::{CallOptions, Message, ModelHandle};
use broca_provider::{
    cache_evidence::request_shape,
    wire::{cache_lifetime, CacheLifetime, FrozenRenderConfig},
};
use broca_session_loop::{parts::Parts, run::HistoryRequestConfig, Writer};
use broca_session_store::{
    backend::SessionBackend,
    fold::operations::CacheSend,
    record::{Attempt, PartKind, Record, RunStart},
    session::{Session, SessionError},
};
use serde_json::Value;

pub(super) mod previous_shape;
pub(super) use previous_shape::{report_failure, PreviousError};

#[derive(Debug)]
pub(super) enum ComparisonError {
    Previous(PreviousError),
    Unavailable(&'static str),
}

impl ComparisonError {
    pub(super) fn same_cut_digest_mismatch(&self) -> bool {
        matches!(
            self,
            Self::Previous(PreviousError::DigestMismatch { exact_cut: true })
        )
    }

    pub(super) fn reason(&self) -> &'static str {
        match self {
            Self::Previous(error) => error.reason(),
            Self::Unavailable(reason) => reason,
        }
    }
}

#[derive(Clone)]
pub(super) struct LastSend {
    pub attempt: broca_session_store::record::Attempt,
    pub model: ModelHandle,
    pub replay_seq: Option<u64>,
    pub attempt_seq: u64,
    variant: Option<String>,
    ran_on_primary: bool,
}

impl LastSend {
    pub(super) fn effort(&self) -> Option<(&ModelHandle, Option<&str>)> {
        // RunStart's variant describes the primary, not a request rendered by the fallback.
        self.ran_on_primary
            .then_some((&self.model, self.variant.as_deref()))
    }
}

pub(super) fn is_real_send(record: &Record) -> bool {
    matches!(record, Record::Attempt(attempt) if attempt.sent_at_ms.is_some())
        && broca_session_loop::writer::is_cut_attempt(record)
}

/// The real send and the sequence replay would select, before resolving the sending route.
pub(super) struct SentCut {
    attempt: Box<Attempt>,
    seq: u64,
    replay_seq: Option<u64>,
}

impl SentCut {
    pub(super) fn from_tail(mut tail: Vec<(u64, Record)>) -> Option<Self> {
        let (seq, Record::Attempt(attempt)) =
            tail.pop().filter(|(_, record)| is_real_send(record))?
        else {
            return None;
        };
        // Replay selects the step's last attempt, which may be a later attempt that did not send.
        let replay_seq = (!tail.iter().any(|(_, record)| {
            matches!(record, Record::Attempt(later)
                if later.run_id == attempt.run_id && later.step_id == attempt.step_id)
                && broca_session_loop::writer::is_cut_attempt(record)
        }))
        .then_some(seq);
        Some(Self {
            attempt,
            seq,
            replay_seq,
        })
    }

    pub(super) fn run_id(&self) -> &str {
        &self.attempt.run_id
    }

    pub(super) fn with_start(
        self,
        start: Result<Option<RunStart>, SessionError>,
        parts: &dyn Parts,
    ) -> Result<Option<LastSend>, String> {
        let Self {
            attempt,
            seq,
            replay_seq,
        } = self;
        let start = start
            .map_err(|error| format!("read start of last sending run: {error:?}"))?
            .ok_or("the last sending run has no start")?;
        let routed = routed_model(&attempt)?;
        if routed.is_none()
            && !attempt
                .telemetry
                .as_ref()
                .is_some_and(|telemetry| telemetry.parse()["sent_on_primary"] == true)
        {
            let config = broca_session_loop::run::run_config_of_start(&start, parts)
                .map_err(|error| format!("read last sending run's render config: {error:?}"))?;
            let frozen = &config.frozen_render_config;
            let legacy_fallback = !frozen["refusal_fallback"].is_null();
            let client_fallback =
                !frozen[FrozenRenderConfig::REFUSAL_FALLBACK_PLAN_MEMBER].is_null();
            // A client-side fallback records its target, so an ordinary attempt without one
            // used the primary route. Older fallback and shutdown records can omit the target
            // even when a different model answered. Don't reuse a shape we can't identify.
            if legacy_fallback || (client_fallback && attempt.outcome == "sealed_in_flight") {
                return Ok(None);
            }
        }
        let ran_on_primary = routed.is_none();
        let model = routed.unwrap_or(start.model);
        let variant = start
            .run_choices
            .as_ref()
            .and_then(|choices| choices["config"]["variant"].as_str())
            .map(str::to_owned);
        Ok(Some(LastSend {
            attempt: *attempt,
            model,
            replay_seq,
            attempt_seq: seq,
            variant,
            ran_on_primary,
        }))
    }
}

pub(super) async fn last_send_from_view<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
) -> Result<Option<LastSend>, String> {
    // Box the scan so preview does not reserve its space on the polling thread's stack.
    let tail = Box::pin(session.ledger_tail_until(is_real_send))
        .await
        .map_err(|error| format!("read last sent attempt: {error:?}"))?;
    let Some(cut) = SentCut::from_tail(tail) else {
        return Ok(None);
    };
    let start = session.find_run_start(cut.run_id()).await;
    cut.with_start(start, parts)
}

pub(super) fn report_reconcile(key: &broca_protocol::BindIdentity, generation: Option<u64>) {
    if let Some(generation) = generation {
        tracing::info!(
            session = %key.session,
            generation,
            "the run's first request loses its cached history; the pending plan change applies with it"
        );
    }
}

impl<B: SessionBackend + Send + Sync + 'static> super::StoreActor<B> {
    pub(super) fn history_preview(&self) -> HistoryPreview<'_, B> {
        HistoryPreview {
            session: &self.session,
            key: &self.key,
            parts: &self.parts,
            readers: self.readers.as_ref(),
            media: self.media.for_run(),
            media_snapshot: self.media.pin(&self.session),
            request_shapes: &self.request_shapes,
            restart_shapes: self.restart_shapes.as_deref(),
        }
    }

    #[cfg(test)]
    pub(super) async fn late_note_apply(&self) -> broca_core::run::NoteRouteApply {
        self.history_preview().late_note_apply().await
    }

    pub(super) async fn last_send(&self) -> Result<Option<LastSend>, String> {
        self.history_preview().last_send().await
    }

    #[cfg(test)]
    pub(super) async fn replay_shape_request(
        &self,
        attempt: &broca_session_store::record::Attempt,
        digest: &str,
    ) -> Result<super::recorded_warm::RequestReplay, String> {
        self.history_preview()
            .replay_shape_request(attempt, digest)
            .await
    }
}

pub(super) struct HistoryPreview<'a, B: SessionBackend> {
    pub(super) session: &'a broca_session_store::session::Session<B>,
    pub(super) key: &'a broca_protocol::BindIdentity,
    pub(super) parts: &'a broca_session_loop::parts::SharedParts,
    pub(super) readers: Option<&'a Arc<dyn Fn() -> B + Send + Sync>>,
    pub(super) media: crate::store_media::RunMedia,
    pub(super) media_snapshot: Option<crate::store_media::MediaSnapshot>,
    pub(super) request_shapes: &'a broca_core::request_shape::RequestShapes,
    pub(super) restart_shapes: Option<&'a super::restart_shapes::RestartShapes>,
}

impl<B: SessionBackend + Send + Sync + 'static> HistoryPreview<'_, B> {
    pub(super) async fn late_note_apply(&self) -> broca_core::run::NoteRouteApply {
        let route = async {
            let last = self.last_send().await.ok()??;
            let digest: String = last
                .attempt
                .request_body_sha256
                .0
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            let replay = self
                .replay_shape_request(&last.attempt, &digest)
                .await
                .ok()?;
            let target = replay.request.route.as_ref().map(|route| &route.model);
            let frozen = render_config(&replay.request.config.frozen_render_config, target).ok()?;
            Some(broca_core::run::NoteRouteApply {
                family: serde_json::to_value(frozen.family_id)
                    .ok()?
                    .as_str()
                    .map(str::to_owned),
                wire_model_id: Some(frozen.wire_model_id),
            })
        }
        .await;
        // Even without route evidence the executor must still filter unsupported note forms.
        route.unwrap_or(broca_core::run::NoteRouteApply {
            family: None,
            wire_model_id: None,
        })
    }

    pub(super) async fn last_send(&self) -> Result<Option<LastSend>, String> {
        last_send_from_view(self.session, self.parts).await
    }

    #[cfg(test)]
    pub(super) async fn history_rides(
        &self,
        attempt: &broca_session_store::record::Attempt,
        replay_seq: Option<u64>,
        input: &[Message],
        phases: &mut super::send_preview::HistoryPhases,
    ) -> Option<bool> {
        Box::pin(self.exact_history_ride(attempt, replay_seq, input, phases))
            .await
            .ok()
    }

    pub(super) async fn exact_history_ride(
        &self,
        attempt: &broca_session_store::record::Attempt,
        replay_seq: Option<u64>,
        input: &[Message],
        phases: &mut super::send_preview::HistoryPhases,
    ) -> Result<bool, ComparisonError> {
        phases.comparisons += 1;
        let model_timeline = self
            .session
            .head()
            .names(broca_records::floor::MODEL_CHANGE_FEATURE);
        let current_freeze = !model_timeline
            && self.session.operations().run.as_ref().is_some_and(|run| {
                run.run_id == attempt.run_id
                    && run.refrozen_render.is_none()
                    && !run.structured_downgraded
                    && run
                        .start
                        .as_ref()
                        .is_some_and(|start| !start.declares_mid_run_apply())
            });
        let target = routed_model(attempt)
            .map_err(|_| ComparisonError::Unavailable("previous_route_unavailable"))?;
        let digest: String = attempt
            .request_body_sha256
            .0
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        // A run can start without sending anything, or refreeze after a send. In either case
        // the current freeze can differ from the one that built the last actual request.
        let held = self
            .request_shapes
            .get_with_history(&digest, replay_seq.filter(|_| !current_freeze));
        let (previous, previous_config) = match held.map(|held| (held.shape, held.history)) {
            Some((shape, _)) if current_freeze => {
                phases.previous_warm += 1;
                (shape, None)
            }
            Some((shape, Some(history))) => {
                phases.previous_warm += 1;
                let config = serde_json::from_str(history.render_config.get()).map_err(|_| {
                    ComparisonError::Unavailable("previous_render_config_unavailable")
                })?;
                (shape, Some(Arc::new(config)))
            }
            _ => {
                let baseline = Box::pin(self.cold_previous(attempt, replay_seq, &digest, phases))
                    .await
                    .map_err(ComparisonError::Previous)?;
                (baseline.shape, Some(baseline.config))
            }
        };
        let previous_config =
            previous_config
                .as_deref()
                .map(|render_config| HistoryRequestConfig {
                    run_id: &attempt.run_id,
                    step_id: attempt.step_id,
                    render_config,
                    settings_seq: replay_seq.filter(|_| model_timeline),
                });
        let started = std::time::Instant::now();
        let history = broca_session_loop::run::next_history_request(
            self.session,
            self.parts,
            self.key,
            target.as_ref(),
            previous_config,
        )
        .await;
        phases.replay += started.elapsed();
        let (opts, config, tags) =
            history.map_err(|_| ComparisonError::Unavailable("candidate_history_unavailable"))?;
        let frozen = render_config(&config, target.as_ref())
            .map_err(|_| ComparisonError::Unavailable("candidate_route_unavailable"))?;
        phases.family = Some(frozen.family_id);
        let started = std::time::Instant::now();
        // The comparison holds the previous and candidate shapes. Keep the media renderer
        // out of its state machine, including the re-render with the new input.
        let body = Box::pin(self.shape_body(
            &frozen,
            &opts,
            tags,
            self.session.next_seq().saturating_sub(1),
            phases,
        ))
        .await;
        phases.wire_render += started.elapsed();
        let rendered = body.and_then(|body| {
            phases.candidate.bytes += body.len();
            let started = std::time::Instant::now();
            let shape = request_shape::from_body(frozen.family_id, &body);
            phases.shape += started.elapsed();
            shape
        });
        phases.render += started.elapsed();
        let candidate =
            rendered.map_err(|_| ComparisonError::Unavailable("candidate_shape_unavailable"))?;
        phases.candidate.rows += candidate.messages.len();
        let started = std::time::Instant::now();
        let joined_phases = &mut *phases;
        let joined_frozen = &frozen;
        let rides = Box::pin(run_start_rides(
            &previous,
            &candidate,
            input,
            opts,
            |opts, change| {
                broca_provider::families::openai_chat::appended_endings_after(
                    &frozen, opts, input, &candidate, change,
                )
            },
            |mut opts| async move {
                opts.prompt.extend_from_slice(input);
                let started = std::time::Instant::now();
                let body = Box::pin(self.shape_body(
                    joined_frozen,
                    &opts,
                    tags,
                    self.session.next_seq().saturating_sub(1),
                    joined_phases,
                ))
                .await;
                joined_phases.wire_render += started.elapsed();
                let body = body?;
                joined_phases.joined.bytes += body.len();
                let started = std::time::Instant::now();
                let shape = request_shape::from_body(joined_frozen.family_id, &body);
                joined_phases.shape += started.elapsed();
                let shape = shape?;
                joined_phases.joined.rows += shape.messages.len();
                Ok(shape.endings)
            },
        ))
        .await;
        phases.render += started.elapsed();
        rides.map_err(|_| ComparisonError::Unavailable("candidate_with_input_unavailable"))
    }

    pub(super) async fn replay_shape_request_measured(
        &self,
        attempt: &broca_session_store::record::Attempt,
        digest: &str,
        _phases: &mut super::send_preview::HistoryPhases,
    ) -> Result<super::recorded_warm::RequestReplay, String> {
        #[cfg(test)]
        {
            _phases.request_replays += 1;
        }
        self.replay_shape_request(attempt, digest).await
    }

    pub(super) async fn replay_shape_request(
        &self,
        attempt: &broca_session_store::record::Attempt,
        digest: &str,
    ) -> Result<super::recorded_warm::RequestReplay, String> {
        let replay = super::recorded_warm::recorded_request(
            self.session,
            self.readers.map(|readers| readers()),
            self.parts,
            self.key,
            &attempt.run_id,
            Some(attempt.step_id),
            super::recorded_warm::Through::Request,
        )
        .await?;
        if replay.request.request_body_sha256 != digest {
            return Err("the replay did not select the previous sent attempt".into());
        }
        Ok(replay)
    }

    pub(super) async fn rebuild_shape(
        &self,
        replay: &super::recorded_warm::RequestReplay,
        replay_seq: Option<u64>,
        phases: &mut super::send_preview::HistoryPhases,
    ) -> Result<Arc<RequestShape>, PreviousError> {
        let request = &replay.request;
        let frozen = render_config(
            &request.config.frozen_render_config,
            request.route.as_ref().map(|route| &route.model),
        )
        .map_err(PreviousError::Render)?;
        let (tags, through) = replay.media.as_ref().map_or((false, 0), |media| {
            (media.render_tags, media.before_attempt)
        });
        let started = std::time::Instant::now();
        let body = Box::pin(self.shape_body(&frozen, &request.opts, tags, through, phases)).await;
        phases.wire_render += started.elapsed();
        remember_shape(
            self.request_shapes,
            replay,
            replay_seq,
            frozen.family_id,
            body.map_err(PreviousError::Render)?,
            phases,
        )
    }

    fn remember_replay_history(&self, replay: &super::recorded_warm::RequestReplay) {
        remember_history(self.request_shapes, replay);
    }

    async fn shape_body(
        &self,
        frozen: &FrozenRenderConfig,
        opts: &CallOptions,
        render_tags: bool,
        through: u64,
        phases: &mut super::send_preview::HistoryPhases,
    ) -> Result<Vec<u8>, String> {
        let config = shape_render_config(frozen, opts)?;
        let has_media = opts
            .prompt
            .iter()
            .any(|message| !broca_session_store::session::message_media(message).is_empty());
        if has_media && self.readers.is_some() {
            if let Some(snapshot) = self
                .media_snapshot
                .as_ref()
                .filter(|snapshot| snapshot.matches_position(self.session, through))
            {
                phases.media_renders += 1;
                return snapshot
                    .render(&config, opts, render_tags)
                    .map_err(|error| error.message);
            }
        }
        self.shape_media(has_media, through, phases)
            .await?
            .render(&config, opts, render_tags, None)
            .map_err(|error| error.message)
    }

    /// Resolve historical media before rendering; the returned renderer need not hold a view.
    pub(super) async fn shape_media(
        &self,
        has_media: bool,
        through: u64,
        phases: &mut super::send_preview::HistoryPhases,
    ) -> Result<crate::store_media::RunMedia, String> {
        if !has_media {
            // The installed store media renderer also handles text-only bodies, including
            // the request-byte limits a plain wire render would not check.
            return Ok(self.media.clone());
        }
        phases.media_renders += 1;
        let reader = self
            .readers
            .as_ref()
            .ok_or("the request's stored media cannot be read")?;
        #[cfg(test)]
        {
            phases.media_folds += 1;
        }
        let index = Box::pin(crate::store_media::SessionIndex::as_of(
            self.session,
            || reader(),
            through,
            self.parts,
        ))
        .await
        .map_err(|error| format!("read the request's media history: {error:?}"))?;
        Ok(index.for_run())
    }
}

pub(super) fn shape_render_config(
    frozen: &FrozenRenderConfig,
    opts: &CallOptions,
) -> Result<serde_json::Value, String> {
    serde_json::to_value(&*frozen.for_step(opts)).map_err(|error| error.to_string())
}

pub(super) fn remember_shape(
    shapes: &broca_core::request_shape::RequestShapes,
    replay: &super::recorded_warm::RequestReplay,
    replay_seq: Option<u64>,
    family: broca_provider::spec::WireFamilyId,
    body: Vec<u8>,
    phases: &mut super::send_preview::HistoryPhases,
) -> Result<Arc<RequestShape>, PreviousError> {
    let started = std::time::Instant::now();
    let digest = &replay.request.request_body_sha256;
    let shape = if broca_core::render::request_digest_hex(&body) == *digest {
        request_shape::from_body(family, &body).map_err(PreviousError::Shape)
    } else {
        Err(PreviousError::DigestMismatch {
            exact_cut: replay_seq == Some(replay.attempt_seq),
        })
    };
    phases.shape += started.elapsed();
    let shape = Arc::new(shape?);
    shapes.remember(digest.clone(), Arc::clone(&shape));
    remember_history(shapes, replay);
    Ok(shape)
}

pub(super) fn remember_history(
    shapes: &broca_core::request_shape::RequestShapes,
    replay: &super::recorded_warm::RequestReplay,
) {
    shapes.remember_history(
        &replay.request.request_body_sha256,
        replay.attempt_seq,
        &replay.request.config.frozen_render_config,
    );
}

impl<B: SessionBackend + Send + Sync + 'static> super::StoreActor<B> {
    pub(super) async fn reported_cache_lapsed(
        &self,
        send: Option<&CacheSend>,
        model: &ModelHandle,
        now_ms: u64,
    ) -> bool {
        let Some(send) = send else {
            return false;
        };
        let lifetime = async {
            let start = self.session.find_run_start(&send.run_id).await.ok()??;
            if broca_protocol::session_change::model_key(&start.model)
                != broca_protocol::session_change::model_key(model)
            {
                return None;
            }
            let frozen = self.cache_send_render(send, &start).await?;
            // A model request or a cache-warming send can refresh the timestamp. The stored
            // fact identifies its run but not the route. Expiry must hold even for the longest
            // lived cache the run could have touched; an unknown lifetime prevents that proof.
            let explicit_ttl =
                |config: &FrozenRenderConfig, model: &ModelHandle| match cache_lifetime(
                    config.cache.as_ref(),
                    config.family_id,
                    &model.provider_module_id,
                    config.on_moonshot_paid_api(),
                ) {
                    Some(CacheLifetime::Explicit(ttl)) => Some(ttl),
                    Some(CacheLifetime::Implicit) | None => None,
                };
            let primary = explicit_ttl(&frozen, &start.model)?;
            frozen
                .refusal_fallback
                .iter()
                .map(Box::as_ref)
                .chain(
                    frozen
                        .refusal_fallback_plan
                        .iter()
                        .flat_map(|plan| &plan.targets),
                )
                .try_fold(primary, |longest, fallback| {
                    Some(longest.max(explicit_ttl(&fallback.frozen, &fallback.model)?))
                })
        }
        .await;
        lifetime.is_some_and(|ttl| now_ms.saturating_sub(send.sent_at_ms) > ttl)
    }

    /// Walk back to the configuration in force when the cached prefix was sent, not when
    /// the cache was warmed or the run last refroze its configuration.
    async fn cache_send_render(
        &self,
        send: &CacheSend,
        start: &broca_session_store::record::RunStart,
    ) -> Option<FrozenRenderConfig> {
        let mut warmed_prefix = None;
        let mut reached_source = false;
        let mut refrozen = None;
        self.session
            .ledger_tail_until(|record| {
                match record {
                    Record::Attempt(attempt)
                        if !reached_source && attempt.run_id == send.run_id =>
                    {
                        reached_source = match warmed_prefix {
                            Some((step, digest)) => {
                                attempt.step_id == step
                                    && attempt.request_body_sha256 == digest
                                    && attempt.sent_at_ms.is_some()
                            }
                            None => {
                                attempt.reached_cache == Some(true)
                                    && attempt.sent_at_ms == Some(send.sent_at_ms)
                                    && attempt.requested_cache_ttl_ms == send.requested_ttl_ms
                            }
                        };
                    }
                    Record::Warmed(warm)
                        if !reached_source
                            && warmed_prefix.is_none()
                            && warm.run_id == send.run_id
                            && warm.reached_cache == Some(true)
                            && warm.sent_at_ms == send.sent_at_ms
                            && warm.requested_cache_ttl_ms == send.requested_ttl_ms =>
                    {
                        warmed_prefix = Some((warm.step_id, warm.request_body_sha256));
                    }
                    Record::ConfigRefrozen(config)
                        if reached_source && config.run_id == send.run_id =>
                    {
                        refrozen = Some(config.render_config.clone());
                        return true;
                    }
                    Record::RunStart(start) if start.run_id == send.run_id => return true,
                    _ => {}
                }
                false
            })
            .await
            .ok()?;
        if !reached_source {
            return None;
        }
        let render = if let Some(render) = refrozen {
            render
        } else {
            let part = start
                .setup
                .iter()
                .find(|part| part.kind == PartKind::RenderConfig)?;
            let blob = broca_session_loop::parts::shared(&self.parts, part).ok()?;
            Arc::unwrap_or_clone(start.render_config(blob).ok()?)
        };
        serde_json::from_value(render).ok()
    }
}

pub(super) fn routed_model(
    attempt: &broca_session_store::record::Attempt,
) -> Result<Option<ModelHandle>, String> {
    attempt
        .telemetry
        .as_ref()
        .and_then(|telemetry| telemetry.parse().get("routed_model").cloned())
        .map(serde_json::from_value::<ModelHandle>)
        .transpose()
        .map_err(|error| format!("read the last request's routed model: {error}"))
}

async fn run_start_rides<T, F: std::future::Future<Output = Result<Box<[usize]>, String>>>(
    previous: &RequestShape,
    candidate: &RequestShape,
    input: &[Message],
    opts: T,
    appended: impl FnOnce(&T, &broca_core::request_shape::Difference) -> Option<usize>,
    joined: impl FnOnce(T) -> F,
) -> Result<bool, String> {
    if input.is_empty() || previous.marker_route || candidate.marker_route {
        return Ok(previous.rides(candidate, 0));
    }
    let Some(change) = previous.difference(candidate) else {
        return Ok(false);
    };
    if change.at_or_before_history {
        return Ok(true);
    }
    if let Some(endings) = appended(&opts, &change) {
        return Ok(endings >= 20);
    }
    // The full render counts one contiguous tool-result group across the input boundary,
    // and doesn't count any input the wire renderer omits. It cannot change the comparison
    // of the two rendered histories above.
    let endings = joined(opts).await?;
    Ok(endings.len() - endings.partition_point(|ending| *ending <= change.at) >= 20)
}

pub(super) fn render_config(
    config: &Value,
    target: Option<&ModelHandle>,
) -> Result<FrozenRenderConfig, String> {
    let frozen: FrozenRenderConfig =
        serde_json::from_value(config.clone()).map_err(|error| error.to_string())?;
    if let Some(target) = target {
        frozen
            .routed(target)
            .cloned()
            .ok_or_else(|| "unknown recorded route".into())
    } else {
        Ok(frozen)
    }
}

#[cfg(test)]
mod joined_tests;
#[cfg(test)]
mod media_cost_tests;
#[cfg(test)]
mod media_tests;

#[cfg(test)]
mod tests {
    use super::*;

    use broca_protocol::{ContentBlock, Role};
    use broca_provider::spec::WireFamilyId;

    async fn legacy_joined_rides(
        previous: &RequestShape,
        candidate: &RequestShape,
        input: &[Message],
        joined: impl std::future::Future<Output = Result<Box<[usize]>, String>>,
    ) -> Result<bool, String> {
        run_start_rides(previous, candidate, input, (), |_, _| None, |_| joined).await
    }

    #[test]
    fn exact_history_ride_future_stays_small() {
        use crate::store_actor::send_preview::HistoryPhases;
        use broca_session_store::{backend::LocalBackend, record::Attempt};

        fn size<'a, F>(
            _: impl FnOnce(
                &'a HistoryPreview<'a, LocalBackend>,
                &'a Attempt,
                &'a mut HistoryPhases,
            ) -> F,
        ) -> usize {
            std::mem::size_of::<F>()
        }
        let bytes =
            size(|reader, attempt, phases| reader.exact_history_ride(attempt, None, &[], phases));
        // The outer history preview already boxes this future. Guard the body so constructing
        // and polling it cannot put the projection and media fold back on the caller's stack.
        assert!(
            bytes <= 16 * 1024,
            "exact history ride carries {bytes} bytes"
        );
    }

    #[tokio::test]
    async fn nineteen_endings_do_not_count_a_tool_run_twice_at_the_input_seam() {
        use serde_json::json;
        let render = |text| {
            let mut rows = vec![
                json!({"role":"user","content":"first"}),
                json!({"role":"assistant","content":text}),
            ];
            for _ in 0..18 {
                rows.push(json!({"role":"user","content":"user"}));
            }
            rows.push(json!({"role":"tool","content":"last history result"}));
            rows
        };
        let shape = |rows| {
            request_shape::from_body(
                WireFamilyId::OpenAiChat,
                &serde_json::to_vec(&json!({"messages":rows})).unwrap(),
            )
            .unwrap()
        };
        let previous = shape(render("old"));
        let history = shape(render("edited"));
        let mut joined = render("edited");
        joined.push(json!({"role":"tool","content":"leading input result"}));
        let input = [Message::new(Role::Tool, Vec::new())];
        assert_eq!(previous.difference(&history).unwrap().endings_after, 19);
        assert!(!legacy_joined_rides(&previous, &history, &input, async {
            Ok(shape(joined.clone()).endings)
        })
        .await
        .unwrap());
        joined.push(json!({"role":"user","content":"one more ending"}));
        let input = [
            input[0].clone(),
            Message::new(
                Role::User,
                vec![ContentBlock::Text {
                    text: "one more ending".into(),
                }],
            ),
        ];
        assert!(legacy_joined_rides(&previous, &history, &input, async {
            Ok(shape(joined).endings)
        })
        .await
        .unwrap());
    }

    #[tokio::test]
    async fn gemini_input_without_rendered_parts_does_not_add_an_ending() {
        use serde_json::json;
        let render = |text| {
            let mut rows = vec![
                json!({"role":"user","parts":[{"text":"first"}]}),
                json!({"role":"model","parts":[{"text":text}]}),
            ];
            for _ in 0..19 {
                rows.push(json!({"role":"user","parts":[{"text":"user"}]}));
            }
            request_shape::from_body(
                WireFamilyId::Gemini,
                &serde_json::to_vec(&json!({"contents":rows})).unwrap(),
            )
            .unwrap()
        };
        let previous = render("old");
        let history = render("edited");
        let input = [Message::new(Role::User, Vec::new())];
        assert!(!legacy_joined_rides(&previous, &history, &input, async {
            Ok(history.endings.clone())
        })
        .await
        .unwrap());
    }

    #[tokio::test]
    async fn a_text_only_comparison_respects_the_live_renderers_media_fit() {
        use crate::store_actor::tests::{bind, executor};
        use broca_protocol::media_limits::{Fit, MediaRefusal};
        use broca_session_store::{
            backend::{MemoryBackend, SessionAddr},
            head::SessionTriple,
            keys::DeploymentKey,
            session::Session,
        };
        let key = bind();
        let session = Session::create(
            MemoryBackend::default(),
            SessionAddr("0123456789abcdef".into()),
            SessionTriple {
                project_root: key.project_root.to_string_lossy().into_owned(),
                harness: key.harness.clone(),
                session: key.session.clone(),
            },
            &DeploymentKey::new(1, &[7; 32]),
            true,
        )
        .await
        .unwrap();
        let actor = super::super::StoreActor::new(
            key,
            session,
            Arc::new(executor(vec![], None)),
            Box::new(broca_session_loop::parts::MemoryParts::default()),
        );
        let frozen = broca_provider::families::openai_chat_frozen_config("gpt-4.1");
        let mut opts = CallOptions::new(vec![Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "text-only request".into(),
            }],
        )]);
        opts.media_fit = Fit::Retry {
            refusal: Arc::new(MediaRefusal::default()),
        };
        let config = serde_json::to_value(&frozen).unwrap();
        let live = actor
            .media
            .for_run()
            .render(&config, &opts, false, None)
            .unwrap_err();
        assert_eq!(
            actor
                .history_preview()
                .shape_body(&frozen, &opts, false, 0, &mut Default::default())
                .await
                .unwrap_err(),
            live.message
        );
    }

    #[tokio::test]
    async fn run_start_counts_nineteen_twenty_and_twenty_one_endings() {
        use serde_json::json;
        let render = |text: &str, user_endings: usize| {
            let mut rows = vec![
                json!({"role":"user","content":"first"}),
                json!({"role":"assistant","content":text}),
            ];
            for _ in 0..user_endings {
                rows.push(json!({"role":"user","content":"user"}));
                rows.push(json!({"role":"assistant","content":"assistant"}));
            }
            let body = serde_json::to_vec(&json!({"messages":rows})).unwrap();
            request_shape::from_body(WireFamilyId::OpenAiChat, &body).unwrap()
        };
        let input = [Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "next turn".into(),
            }],
        )];
        for count in [18, 19, 20, 21] {
            let old = render("old", count);
            let edited = render("edited", count);
            assert_eq!(old.difference(&edited).unwrap().endings_after, count);
            assert_eq!(old.rides(&edited, 0), count >= 20);
            assert_eq!(
                legacy_joined_rides(&old, &edited, &input, async {
                    Ok(render("edited", count + 1).endings)
                })
                .await
                .unwrap(),
                count >= 19
            );
            assert!(!legacy_joined_rides(&old, &old, &input, async {
                panic!("unchanged history needs no input render")
            })
            .await
            .unwrap());
        }
    }
}
