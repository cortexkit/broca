use super::*;
use crate::account_move::{AtWall, Move, QuotaWall};
use crate::spend_limit::{estimate, request, Quote, Recheck, RunBudget};
use broca_provider::spec::CostSchedule;
use broca_session_store::record::{SpendLimitPause, SpendLimitQuestion};

pub(super) fn recorded_provider(member: Option<Value>) -> Result<Option<String>, LoopError> {
    let provider = decode::<String>(member.filter(|value| !value.is_null()))?;
    if provider.as_ref().is_some_and(|id| id.trim().is_empty()) {
        return Err(LoopError::Parts("served_provider must not be blank".into()));
    }
    Ok(provider)
}

pub(super) fn held_step(records: &[(u64, Record)], run_id: &str, step: u64) -> bool {
    let mut paused = false;
    for (_, record) in records.iter().rev() {
        match record {
            Record::Pause(pause) if pause.run_id == run_id => {
                paused |= pause.spend_limit.is_some();
            }
            Record::StepStart(start) if start.run_id == run_id && start.step_id == step => {
                // A restart can cut after the replay's StepStart, before the held call left.
                if paused {
                    return true;
                }
            }
            Record::StepEnd(end) if end.run_id == run_id => return false,
            Record::RunStart(start) if start.run_id == run_id => return false,
            _ => {}
        }
    }
    false
}

pub(super) async fn park<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    evidence: Box<SpendLimitPause>,
    error: Option<Value>,
) -> Result<Finished, LoopError> {
    learn_latest(seams, &evidence);
    pause::write_pause(
        writer,
        seams,
        spend_pause(seams, admission, evidence, error),
        None,
    )
    .await
}

/// Routing's latest spending detail is what the run's live status shows while it waits.
fn learn_latest<P, T>(seams: &Seams<'_, P, T>, evidence: &SpendLimitPause) {
    let budget = seams
        .account_continue
        .and_then(|accounts| accounts.spend_budget());
    if let Some(budget) = budget {
        budget.set_latest(evidence.detail.clone());
    }
}

/// The spending pause on `evidence`. One on routing's admission keeps the exact request routing
/// refused, when the executor kept it; no other spending question has one.
fn spend_pause<P, T>(
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    evidence: Box<SpendLimitPause>,
    error: Option<Value>,
) -> Pause {
    let routing_admission = seams
        .account_continue
        .and_then(|accounts| accounts.refused_admission())
        .filter(|_| evidence.question == SpendLimitQuestion::RoutingAdmission)
        .map(|request| Box::new(request.clone()));
    Pause {
        run_id: admission.run_id.clone(),
        reason: PauseReason::SpendLimit,
        ts_ms: Some((seams.now_ms)()),
        error: error.map(Into::into),
        account_limit: None,
        spend_limit: Some(evidence),
        routing_admission,
    }
}

/// How a fresh run that routing refused at a spending limit starts: in its pause, or ended
/// cancelled because its caller cancelled before the start was written.
pub(super) enum StartsAt {
    Paused,
    Cancelled,
}

/// The record that ends the batch holding the start of a fresh run routing refused at a spending
/// limit: its pause, or, once the run is cancelled, its end. `None` without such a refusal. The
/// start is never durable without one of them.
pub(super) fn starting_record<P, T>(
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Option<(Record, StartsAt)> {
    let evidence = seams
        .account_continue
        .and_then(|accounts| accounts.spend_at_admission())?;
    learn_latest(seams, evidence);
    if seams.cancel.is_cancelled() {
        let now = (seams.now_ms)();
        let end =
            super::close_out::unstepped_end(&admission.run_id, RunFinishReason::Cancelled, now);
        return Some((end, StartsAt::Cancelled));
    }
    let pause = spend_pause(seams, admission, Box::new(evidence.clone()), None);
    Some((Record::Pause(pause), StartsAt::Paused))
}

/// A fresh run whose start's batch held its spending pause is paused. Its compaction state is set
/// up only now, after that batch: a failure to set it up is logged and leaves the run paused, as
/// the resume sets it up again. A cancel that arrived meanwhile ends the paused run cancelled.
pub(super) async fn paused_at_start<W: Writer, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
) -> Result<Finished, LoopError> {
    if let Err(error) = compaction_ctx(&*writer, parts, admission, seams, true, None).await {
        tracing::warn!(target: "budget", run_id = %admission.run_id, ?error,
            "could not set up the compaction state of a run paused at its start");
    }
    if seams.cancel.is_cancelled() {
        return finish(writer, seams, &admission.run_id, RunFinishReason::Cancelled).await;
    }
    Ok(Finished {
        paused: Some(PauseReason::SpendLimit),
        ..finished(&*writer, RunFinishReason::Interrupted)
    })
}

fn step_usage<P: Provider>(
    provider: &P,
    previous: Option<Usage>,
    opts: &CallOptions,
) -> Result<Usage, Box<ProviderError>> {
    if let Some(usage) = previous {
        return Ok(usage);
    }
    // Routing can lower the requested maximum. Only the provider knows whether the
    // selected renderer actually sends that cap, especially on an older resumed run.
    let requested = opts
        .generation
        .max_output_tokens
        .unwrap_or(4_096)
        .min(4_096);
    let output = provider
        .output_limits()
        .map_or(requested, |limit| requested.min(u64::from(limit.max)));
    Ok(Usage {
        input_tokens: Some((provider.try_render_request(opts)?.len() as u64) / 4),
        output_tokens: Some(output),
        ..Usage::default()
    })
}

fn estimate_usage(
    budget: &RunBudget,
    admission: &Admission,
    usage: Usage,
    tier: Option<&str>,
) -> Result<u64, Box<ProviderError>> {
    let rates = if let Some(tier) = tier {
        let context = usage
            .input_tokens
            .unwrap_or(0)
            .saturating_add(usage.cached_input_tokens.unwrap_or(0))
            .saturating_add(usage.cache_write_tokens.unwrap_or(0));
        accelerated_rates(budget, admission, context).ok_or_else(|| unavailable(admission, tier))?
    } else {
        budget.rates(catalog_provider(admission), &admission.model.model_id)
    };
    Ok(estimate(&rates, usage))
}

fn catalog_provider(admission: &Admission) -> &str {
    admission
        .served_provider
        .as_deref()
        .unwrap_or(&admission.model.provider_module_id)
}

fn accelerated_tier(render: &Value) -> Option<&str> {
    if let Some(level) = broca_protocol::frozen_applied_service_tier(render) {
        return (level != "standard").then_some(level);
    }
    if render.get("wire_mode").and_then(Value::as_str) == Some("ultrafast") {
        return Some("ultrafast");
    }
    match broca_protocol::frozen_service_tier(render) {
        tier @ ("fast" | "ultrafast") => Some(tier),
        _ => None,
    }
}

fn accelerated_rates(
    budget: &RunBudget,
    admission: &Admission,
    context: u64,
) -> Option<CostSchedule> {
    budget.accelerated_rates(
        catalog_provider(admission),
        &admission.model.model_id,
        &admission.render_config,
        context,
    )
}

fn unavailable(admission: &Admission, tier: &str) -> Box<ProviderError> {
    Box::new(ProviderError {
        class: broca_protocol::ErrorClass::Permanent,
        message: format!(
            "The catalog has no usable {tier} service tier price for {}/{}.",
            catalog_provider(admission),
            admission.model.model_id
        ),
        provider_code: Some(broca_provider::service_tier::SERVICE_TIER_UNAVAILABLE.into()),
        status: None,
        retry_after_secs: None,
        cause: None,
        provider_subcode: None,
        refusal: None,
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        provider_details: None,
        account_continue: None,
        media_failure: None,
    })
}

pub(super) async fn check<W: Writer, P: Provider, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step: u64,
    opts: &CallOptions,
) -> Result<Option<Box<SpendLimitPause>>, Box<ProviderError>> {
    let (Some(budget), Some(selection)) = (
        seams
            .account_continue
            .and_then(|accounts| accounts.spend_budget()),
        run_selection(seams, admission),
    ) else {
        return Ok(None);
    };
    if !budget.needs_check(selection) {
        return Ok(None);
    }
    let tier = accelerated_tier(&admission.render_config);
    if budget.is_checked(step) {
        // Keep the existing reservation, but check whether the catalog still prices this mode.
        // Zero context checks the primary pair without rendering or estimating the step again.
        if let Some(tier) = tier {
            if accelerated_rates(budget, admission, 0).is_none() && !budget.owner_removed().await {
                return Err(unavailable(admission, tier));
            }
        }
        return Ok(None);
    }
    let usage = step_usage(seams.provider, run_state(writer).last_step_usage, opts)?;
    let estimate = match estimate_usage(budget, admission, usage, tier) {
        Ok(cost) => cost,
        Err(_) if budget.owner_removed().await => return Ok(None),
        Err(error) => return Err(error),
    };
    Ok(budget
        .check(
            admission.send.scope.as_ref(),
            &admission.run_id,
            selection,
            step,
            estimate,
            tier.map(|_| usage),
        )
        .await)
}

pub(super) enum Wake<P> {
    Waiting,
    Ready(Option<Box<Move<P>>>),
    RoutingAdmitted,
}

// Price the original request when waking. A missing price must not strand the
// pause if the service that refused it has since been uninstalled.
async fn missing_wake_price<P>(budget: &RunBudget) -> Wake<P> {
    if budget.owner_removed().await {
        Wake::Ready(None)
    } else {
        Wake::Waiting
    }
}

/// A later listing can say who pays now, not whether we checked the first attempt.
pub(super) fn continuation_wall<P, T>(
    mut wall: QuotaWall,
    seams: &Seams<'_, P, T>,
    step: u64,
) -> Result<Value, LoopError> {
    wall.step_checked = seams
        .account_continue
        .and_then(|accounts| accounts.spend_budget())
        .map(|budget| budget.is_checked(step));
    serde_json::to_value(wall).map_err(|error| LoopError::Parts(error.to_string()))
}

pub(super) async fn wake<W: Writer, P: Provider, T>(
    writer: &W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<Wake<P>, LoopError> {
    let Some(accounts) = seams
        .account_continue
        .filter(|accounts| accounts.recheck_spend_limit())
    else {
        return Ok(Wake::Waiting);
    };
    let (pause_seq, pause) =
        writer
            .newest_pause(&admission.run_id)
            .await?
            .ok_or(LoopError::Unsupported(
                "spend-limit pause with no recorded boundary",
            ))?;
    // A saved admission must not fall through to a different spending question or an older pause.
    let wire_mode_present = admission
        .render_config
        .get("wire_mode")
        .and_then(Value::as_str)
        .is_some();
    if pause
        .validated_routing_admission(wire_mode_present)
        .is_err()
        || pause.reason != PauseReason::SpendLimit
    {
        return Ok(Wake::Waiting);
    }
    let Some(evidence) = &pause.spend_limit else {
        return Ok(Wake::Waiting);
    };
    let Some(budget) = accounts.spend_budget() else {
        return Ok(Wake::Waiting);
    };
    let run = run_state(writer);
    let step = run.completed_steps + 1;
    let result = match evidence.question {
        SpendLimitQuestion::RoutingAdmission => {
            if let Some(limit) = accounts.spend_at_admission() {
                budget.set_latest(limit.detail.clone());
                Wake::Waiting
            } else if seams.auth_selection.is_some() {
                Wake::RoutingAdmitted
            } else {
                Wake::Waiting
            }
        }
        SpendLimitQuestion::BudgetOwner => {
            let Some(selection) = run_selection(seams, admission) else {
                return Ok(Wake::Waiting);
            };
            if seams.pause_for_auth_at_start.is_some() {
                return Ok(Wake::Waiting);
            }
            let tier = accelerated_tier(&admission.render_config)
                .filter(|_| budget.needs_check(selection));
            let held = budget
                .held_request(step)
                .filter(|held| tier.is_none() || held.reprice_usage.is_some());
            let quote = match held {
                Some(mut held) => {
                    if let Some((tier, usage)) = tier.zip(held.reprice_usage) {
                        let Ok(cost) = estimate_usage(budget, admission, usage, Some(tier)) else {
                            return Ok(missing_wake_price(budget).await);
                        };
                        held.request.est_cost_nanos = cost;
                    }
                    held
                }
                None => {
                    // After a restart the media renderer may not be ready yet. Even when
                    // previous usage gives us a price, don't clear the pause on a step
                    // that can't run: it would end with a media error instead of waiting.
                    if let Some(ready) = &seams.model_call_ready {
                        if ready.ready().await.is_err() {
                            return Ok(Wake::Waiting);
                        }
                    }
                    let usage = if let Some(usage) = run.last_step_usage {
                        Ok(usage)
                    } else {
                        // The first step has no usage yet. The already placed input and applied
                        // view can be rendered without starting the run or placing new steers.
                        let opts = preview::offline_media_request(writer, parts, &seams.bind, step)
                            .await?;
                        step_usage(seams.provider, None, &opts)
                    };
                    let Ok(usage) = usage else {
                        return Ok(Wake::Waiting);
                    };
                    let Ok(cost) = estimate_usage(budget, admission, usage, tier) else {
                        return Ok(missing_wake_price(budget).await);
                    };
                    Quote {
                        request: request(&evidence.request_id, selection, cost),
                        reprice_usage: tier.map(|_| usage),
                    }
                }
            };
            match budget
                .recheck(
                    admission.send.scope.as_ref(),
                    &admission.run_id,
                    step,
                    quote,
                )
                .await
            {
                Recheck::Ready => Wake::Ready(None),
                Recheck::Waiting => Wake::Waiting,
            }
        }
        SpendLimitQuestion::RoutingContinuation { wall_attempt_seq } => {
            let error = pause.error.as_ref().ok_or(LoopError::Unsupported(
                "spend-limit continuation has no wall evidence",
            ))?;
            let wall: QuotaWall = serde_json::from_value(
                error.parse()["continuation_wall"].clone(),
            )
            .map_err(|error| LoopError::Parts(format!("spend-limit continuation wall: {error}")))?;
            let mut records = writer.open_run_tail(&admission.run_id, 0).await?;
            if records.is_empty() {
                // The run's start may be behind a seal; its newest step is in the open log.
                records = writer.open_log_records().await?;
            }
            if wall.attempt_seq != wall_attempt_seq || wall_attempt_seq >= pause_seq || !records.iter().any(|(seq, record)| {
                *seq == wall_attempt_seq && matches!(record, Record::Attempt(attempt) if attempt.run_id == admission.run_id && attempt.step_id == step)
            }) {
                return Err(LoopError::Unsupported("spend-limit continuation did not name the held step's attempt"));
            }
            let mut refused =
                crate::account_move::refused_in_step(&records, &admission.run_id, step);
            match crate::account_move::prepare_quota(
                writer,
                parts,
                seams,
                admission,
                step,
                &wall,
                &mut refused,
            )
            .await?
            {
                Some(AtWall::Moved(moved)) => {
                    // A legacy pause has no evidence. Retrying under the same step id
                    // recovers an existing grant without extending it a second time.
                    if wall.step_checked == Some(true) {
                        budget.continuation_ready(step);
                    }
                    Wake::Ready(Some(moved))
                }
                Some(AtWall::Held(answer)) => {
                    if let Some(detail) = answer.spend_limit {
                        budget.set_latest(*detail);
                    }
                    Wake::Waiting
                }
                _ => Wake::Waiting,
            }
        }
    };
    Ok(result)
}
