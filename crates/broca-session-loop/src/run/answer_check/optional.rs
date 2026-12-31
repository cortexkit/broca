use super::*;

use broca_core::provider::BeforeAttempt;
use broca_protocol::ContentBlock;
use std::sync::atomic::{AtomicBool, Ordering};

/// A reminder keeps the normal per-attempt admission check, but adds no network wait or
/// provider-directed delay longer than the ordinary short backoff.
pub(in crate::run) struct NoWait {
    pub inner: Option<Arc<dyn BeforeAttempt>>,
    pub output: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl BeforeAttempt for NoWait {
    async fn check(&self) -> Result<(), ProviderError> {
        match &self.inner {
            Some(check) => check.check().await,
            None => Ok(()),
        }
    }

    fn allows_network_wait(&self) -> bool {
        self.output.load(Ordering::Acquire)
            && self
                .inner
                .as_ref()
                .is_none_or(|gate| gate.allows_network_wait())
    }

    fn allows_long_retry_wait(&self) -> bool {
        self.output.load(Ordering::Acquire)
            && self
                .inner
                .as_ref()
                .is_none_or(|gate| gate.allows_long_retry_wait())
    }
}

pub(in crate::run) fn displayed_output(event: &broca_protocol::DisplayEvent) -> bool {
    use broca_protocol::DisplayEvent::*;
    match event {
        TextDelta { delta, .. } | ReasoningDelta { delta, .. } => !delta.is_empty(),
        ToolInputDelta {
            delta, tool_name, ..
        } => !delta.is_empty() || tool_name.is_some(),
        BlockStarted { kind, .. } => kind == "tool_call",
        _ => false,
    }
}

pub(in crate::run) fn assembled_output(message: &AssistantMessage) -> bool {
    message.content.iter().any(|block| match block {
        ContentBlock::Text { text }
        | ContentBlock::TextWithState { text, .. }
        | ContentBlock::Reasoning { text, .. } => !text.is_empty(),
        ContentBlock::RedactedReasoning { data, .. } => !data.is_empty(),
        ContentBlock::ToolCall(_) => true,
        _ => false,
    })
}

pub(in crate::run) struct Recovery {
    pub output: bool,
    pub failed: Option<u32>,
}

pub(in crate::run) fn recovery(run_id: &str, step: u64, records: &[(u64, Record)]) -> Recovery {
    let mut attempts = records.iter().filter_map(|(_, record)| match record {
        Record::Attempt(attempt)
            if attempt.run_id == run_id && attempt.step_id == step && attempt.is_cut() =>
        {
            Some(attempt)
        }
        _ => None,
    });
    let output = attempts
        .clone()
        .any(|attempt| attempt.first_content_at_ms.is_some())
        || records.iter().any(|(_, record)| {
            matches!(record,
                Record::StepRefused(refused) if refused.run_id == run_id && refused.step_id == step
            )
        });
    // A request cut by shutdown can still be sent again. On restart, the log can record a
    // billing estimate for a possible send; that is not evidence that the provider failed.
    let failed = attempts
        .rfind(|attempt| {
            let crash_estimate = attempt.outcome == "unknown"
                && attempt.stopped_after_start == Some(true)
                && attempt.sent_at_ms.is_none();
            !output
                && !crash_estimate
                && !matches!(
                    attempt.outcome.as_str(),
                    "complete" | "tool_args_trailing_garbage" | "sealed_in_flight" | "cancelled"
                )
        })
        .map(|attempt| attempt.attempt);
    Recovery { output, failed }
}

pub(in crate::run) fn is_step(run: &broca_session_store::fold::operations::Run) -> bool {
    run.answer_check_step.is_some() && run.answer_check_step == run.completed_steps.checked_add(1)
}

pub(in crate::run) enum Resume {
    Ordinary,
    Replay,
    CarrySteer,
    End(Finished),
}

/// A reminder may be repeated only under the account and render it was originally written for.
/// If either changed, an accepted steer gets the normal resume path, not another optional send.
pub(in crate::run) async fn prepare_resume<W: Writer, P: Provider, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    resolution: &Resolution,
) -> Result<Resume, LoopError> {
    if !matches!(
        resolution,
        Resolution::Resume | Resolution::Paused(PauseReason::Restart)
    ) || !is_step(run_state(writer))
    {
        return Ok(Resume::Ordinary);
    }
    let run = run_state(writer);
    let recovery = recovery(
        &admission.run_id,
        run.completed_steps + 1,
        &writer.open_log_records().await?,
    );
    if recovery.output {
        return Ok(Resume::Ordinary);
    }
    let different_account = seams.auth_selection.as_ref().is_some_and(|offered| {
        admission.auth_selection.as_ref().is_none_or(|frozen| {
            match (&frozen.account_ref, &offered.account_ref) {
                (Some(old), Some(new)) => !broca_records::account_identity::same_account(old, new),
                (None, None) => frozen.credential_id != offered.credential_id,
                _ => true,
            }
        })
    });
    let config = crate::repetition::provider_config(&admission.render_config);
    let different_render = broca_core::provider_errors::render_identity_error(
        seams.provider,
        admission.renderer_version,
        &config,
    )
    .is_some()
        || seams.account_continue.is_some_and(|routing| {
            routing.lowered_window_on_resume().is_some() || routing.lowered_output_on_resume()
        });
    if !(different_account || different_render || seams.pause_for_auth_at_start.is_some()) {
        return Ok(Resume::Replay);
    }
    let mut resumed = resumed_record(writer, resolution);
    resumed.redone.clear();
    let outcome = finish(
        writer,
        seams,
        admission,
        recovery.failed.unwrap_or(0),
        None,
        Some(Record::Resumed(resumed)),
    )
    .await?;
    Ok(outcome.map_or(Resume::CarrySteer, Resume::End))
}

/// Use the last step's requested model, not a fresh decision from the fallback schedule.
pub(in crate::run) async fn route<W: Writer, P: Provider>(
    writer: &W,
    provider: &P,
    run_id: &str,
    step_id: u64,
) -> Result<crate::refusal::Route, LoopError> {
    use broca_core::refusal_fallback::StepRoute;
    use broca_records::record::StepRouteReason;

    let configured = crate::refusal::has_configured_fallback(provider);
    let route = if configured {
        writer
            .newest_answered_step()
            .await?
            .into_iter()
            .rev()
            .find_map(|(_, record)| {
                let Record::StepEnd(end) = record else {
                    return None;
                };
                if end.run_id != run_id || end.step_id.checked_add(1) != Some(step_id) {
                    return None;
                }
                let facts = end.fallback?.parse();
                Some(
                    facts
                        .get("route")
                        .filter(|route| !route.is_null())
                        .cloned()
                        .map(serde_json::from_value)
                        .transpose(),
                )
            })
            .transpose()
            .map_err(|error| LoopError::Parts(error.to_string()))?
            .flatten()
    } else {
        None
    };
    let (selected, fallback, reason) =
        if let Some(broca_records::record::StepRoute { model, reason }) = route {
            (StepRoute::Fallback, Some(model), reason)
        } else {
            (StepRoute::Source, None, StepRouteReason::Schedule)
        };
    if configured {
        provider.set_fallback_target(fallback.as_ref().map(|model| model.model_id.as_str()));
        provider.set_step_route(selected);
    }
    Ok(crate::refusal::Route {
        fallback,
        route: selected,
        reason,
        resent: selected == StepRoute::Fallback,
        fits: false,
        client: None,
        removed: Vec::new(),
        ended_round: None,
    })
}

pub(in crate::run) fn committed(route: &crate::refusal::Route) -> crate::refusal::Committed {
    crate::refusal::Committed {
        route: route
            .fallback_target()
            .map(|model| broca_records::record::StepRoute {
                model,
                reason: route.reason,
            }),
        ..Default::default()
    }
}

type Reply<'a> = (&'a Step, &'a crate::refusal::Route);

pub(in crate::run) fn gave_up<'a>(
    outcome: &'a Result<Step, StepFailure>,
    route: &'a crate::refusal::Route,
) -> Option<(u32, Option<Reply<'a>>)> {
    match outcome {
        Ok(step) => Some((step.retries_used, Some((step, route)))),
        Err(StepFailure::Error(_, retries, _)) => Some((*retries, None)),
        _ => None,
    }
}

#[cfg(all(debug_assertions, feature = "test-answer-check"))]
pub(in crate::run) async fn cut_after_failure(outcome: &Result<Step, StepFailure>) {
    if matches!(outcome, Err(StepFailure::Error(..))) {
        super::test_cut::hold("AnswerCheckAfterFailure").await;
    }
}

/// Once a refusal has shown output it can retry normally. The request that just finished still
/// owns its route; the ordinary fallback policy decides only what may follow it.
pub(in crate::run) async fn enable_refusal<W: Writer, P: Provider, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step: u64,
    allowed: bool,
    opts: &CallOptions,
    sent: &mut crate::refusal::Route,
) -> Result<(), LoopError> {
    let provider = seams.provider;
    let blocked = fallback_send::blocked(writer, seams, admission).await;
    if provider.refusal_fallback_plan().is_none() {
        sent.refresh_legacy_resend(writer, provider, allowed, &blocked);
        return Ok(());
    }
    let mut ordinary = crate::refusal::Route::decide(
        writer,
        provider,
        step,
        allowed,
        &blocked,
        &opts.prompt,
        || client_fallback::clock(seams, admission),
    )?;
    if let Some(target) = sent.fallback_target() {
        ordinary.fallback = Some(target);
    }
    ordinary.route = sent.route;
    ordinary.reason = sent.reason;
    ordinary.resent = sent.resent;
    ordinary.removed = std::mem::take(&mut sent.removed);
    provider.set_fallback_target(
        sent.fallback_target()
            .as_ref()
            .map(|model| model.model_id.as_str()),
    );
    provider.set_step_route(sent.route);
    *sent = ordinary;
    Ok(())
}

pub(in crate::run) async fn stopping<P, T>(seams: &Seams<'_, P, T>) {
    let drain = async {
        if let Some(drain) = &seams.accepting_drain {
            drain.cancelled().await;
        } else {
            std::future::pending().await
        }
    };
    tokio::select! {
        () = seams.stop.cancelled() => {}
        () = drain => {}
    }
}

pub(in crate::run) async fn may_send<W: Writer, P: Provider, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step: u64,
    route: &crate::refusal::Route,
    opts: &CallOptions,
) -> Result<bool, LoopError> {
    tokio::select! {
        biased;
        _ = seams.cancel.cancelled() => Ok(false),
        _ = stopping(seams) => Ok(false),
        result = spend_limit::check_optional(writer, seams, admission, step, route, opts) => result,
    }
}

/// All ways a pre-output reminder fails come here. A waiting steer must get a real step of
/// its own, so close the failed step without an assistant entry before starting the steer's step.
pub(in crate::run) async fn finish_optional<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    retries: u32,
    reply: Option<Reply<'_>>,
) -> Result<Option<Finished>, LoopError> {
    finish(writer, seams, admission, retries, reply, None).await
}

async fn finish<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    retries: u32,
    reply: Option<Reply<'_>>,
    mut resumed: Option<Record>,
) -> Result<Option<Finished>, LoopError> {
    let Seams {
        cancel,
        stop,
        accepting_drain,
        now_ms,
        ..
    } = seams;
    let run_id = &admission.run_id;
    let now = now_ms();
    let step_id = run_state(writer).completed_steps + 1;
    let whole = reply.map_or_else(Usage::default, |(step, _)| step.served.total(step.usage));
    let served = reply
        .map(|(step, route)| step.served.members(committed(route)))
        .transpose()?
        .flatten();
    let mut skipped = Some(Record::StepEnd(StepEnd {
        run_id: run_id.clone(),
        step_id,
        usage: reply.map(|(step, _)| step.usage),
        finish_reason: reply.map(|(step, _)| step.finish_reason),
        retries_used: retries,
        service_tier_used: reply.and_then(|(step, _)| step.served.service_tier_used.clone()),
        speed_used: reply.and_then(|(step, _)| step.served.speed_used.clone()),
        call_count: 0,
        fallback: served.map(Into::into),
        hooks: None,
        budget_finalize: None,
        total_usage: reply.map(|_| whole),
        stop_met: None,
        limiting_stop_met: None,
        estimated: Vec::new(),
        stopped: None,
        by_model: reply.map_or_else(Vec::new, |(step, route)| {
            step.served
                .shares(admission, route.fallback_target().as_ref(), whole)
        }),
    }));
    let mut completed = run_end(writer, run_id, RunFinishReason::Completed, now);
    if let Record::RunEnd(end) = &mut completed {
        let mut usage = run_state(writer).usage;
        usage.accumulate(&whole);
        end.usage = Some(usage);
        end.retries_used = end.retries_used.saturating_add(retries);
    }
    let mut completed = Some(completed);
    let mut cancelled_end = Some(run_end(writer, run_id, RunFinishReason::Cancelled, now));
    let marks_spend_resumes = writer.marks_spend_resumes();
    let appended = writer
        .append_with(
            &mut |_, operations, first_seq| {
                let run = operations.run.as_ref().expect("a run is active");
                if cancelled(run, cancel) {
                    let mut batch = placed_copies(operations, run_id);
                    batch.extend(cancelled_end.take());
                    return batch;
                }
                if stop.is_cancelled()
                    || accepting_drain
                        .as_ref()
                        .is_some_and(CancellationToken::is_cancelled)
                {
                    return vec![restart_pause(run_id, now)];
                }
                if !run.pending_steers.is_empty() {
                    return skipped.take().into_iter().collect();
                }
                let mut batch = Vec::new();
                batch.extend(resumed.take());
                if reply.is_some() {
                    batch.extend(skipped.take());
                }
                batch.extend(completed.take());
                name_resumed_from(&mut batch, operations, first_seq, marks_spend_resumes);
                batch
            },
            true,
        )
        .await?;
    Ok(match decision(&appended) {
        Some(Record::RunEnd(end)) => Some(finished(writer, end.reason)),
        Some(Record::Pause(_)) => Some(Finished {
            paused: Some(PauseReason::Restart),
            ..finished(writer, RunFinishReason::Interrupted)
        }),
        _ => None,
    })
}
