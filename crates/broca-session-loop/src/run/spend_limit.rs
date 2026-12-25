use super::*;
use crate::account_move::{AtWall, Move, QuotaWall};
use crate::spend_limit::{asked_unpriced, estimate, request, Quote, Recheck, RunBudget, StepCost};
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
    Ok(Usage {
        input_tokens: Some((provider.try_render_request(opts)?.len() as u64) / 4),
        output_tokens: Some(output_estimate(provider, opts)),
        ..Usage::default()
    })
}

/// The output tokens to expect of a run that has answered nothing yet.
pub(super) fn output_estimate<P: Provider>(provider: &P, opts: &CallOptions) -> u64 {
    // Routing can lower the requested maximum. Only the provider knows whether the
    // selected renderer actually sends that cap, especially on an older resumed run.
    let requested = opts
        .generation
        .max_output_tokens
        .unwrap_or(4_096)
        .min(4_096);
    provider
        .output_limits()
        .map_or(requested, |limit| requested.min(u64::from(limit.max)))
}

/// The model a request goes to and the render it is priced by.
#[derive(Clone, Copy)]
pub(super) struct Priced<'a> {
    provider: &'a str,
    model: &'a str,
    render: &'a Value,
    is_fallback: bool,
}

impl<'a> Priced<'a> {
    fn own(admission: &'a Admission) -> Self {
        Self {
            provider: catalog_provider(admission),
            model: &admission.model.model_id,
            render: &admission.render_config,
            is_fallback: false,
        }
    }

    /// A fallback is served by the run's own provider, at its own model's prices.
    pub(super) fn fallback(
        admission: &'a Admission,
        model: &'a ModelHandle,
        render: &'a Value,
    ) -> Self {
        Self {
            provider: catalog_provider(admission),
            model: &model.model_id,
            render,
            is_fallback: true,
        }
    }

    /// The step's own request, or the fallback it is routed to. A fallback frozen before runs
    /// stored their service level keeps being priced as the run's own model.
    fn step(admission: &'a Admission, routed: Option<&'a ModelHandle>) -> Self {
        let fallback = routed.and_then(|model| {
            crate::refusal::frozen_fallbacks(&admission.render_config)
                .find_map(|(fallback, render)| (fallback == *model).then_some(render))
                .filter(|render| broca_protocol::frozen_applied_service_tier(render).is_some())
                .map(|render| Self::fallback(admission, model, render))
        });
        fallback.unwrap_or_else(|| Self::own(admission))
    }

    fn tier(&self) -> Option<&'a str> {
        accelerated_tier(self.render)
    }

    fn accelerated_rates(&self, budget: &RunBudget, context: u64) -> Option<CostSchedule> {
        budget.accelerated_rates(self.provider, self.model, self.render, context)
    }

    fn estimate(&self, budget: &RunBudget, usage: Usage) -> Result<u64, Box<ProviderError>> {
        let rates = if self.tier().is_some() {
            let context = usage
                .input_tokens
                .unwrap_or(0)
                .saturating_add(usage.cached_input_tokens.unwrap_or(0))
                .saturating_add(usage.cache_write_tokens.unwrap_or(0));
            self.accelerated_rates(budget, context)
                .ok_or_else(|| self.unavailable())?
        } else {
            budget.rates(self.provider, self.model)
        };
        Ok(estimate(&rates, usage))
    }

    /// Whether the catalog prices both input and output for this request, so its estimate is
    /// not too small.
    pub(super) fn has_price(&self, budget: &RunBudget) -> bool {
        if self.tier().is_some() {
            return self.accelerated_rates(budget, 0).is_some();
        }
        let rates = budget.rates(self.provider, self.model);
        rates.input.is_some() && rates.output.is_some()
    }

    /// Whether an estimate of `nanos` is 0 only because the catalog doesn't know the price. A
    /// model whose stated price is 0 costs nothing, and that is an estimate.
    fn unpriced(&self, budget: &RunBudget, nanos: u64) -> bool {
        nanos == 0 && !self.has_price(budget)
    }

    /// `usage` for a model that has not seen the prompt yet: whatever another model read from its
    /// cache is billed here as new input or as a cache write, whichever costs more.
    fn unseen(&self, budget: &RunBudget, usage: Usage) -> Usage {
        let prompt = [
            usage.input_tokens,
            usage.cached_input_tokens,
            usage.cache_write_tokens,
        ];
        let prompt = prompt.into_iter().flatten().fold(0, u64::saturating_add);
        let without = Usage {
            input_tokens: None,
            cached_input_tokens: None,
            cache_write_tokens: None,
            ..usage
        };
        let new = Usage {
            input_tokens: Some(prompt),
            ..without
        };
        let written = Usage {
            cache_write_tokens: Some(prompt),
            ..without
        };
        let cost = |usage| self.estimate(budget, usage).unwrap_or(0);
        if cost(written) > cost(new) {
            written
        } else {
            new
        }
    }

    /// The cost of sending `prompt` tokens to this model for the first time, or, when `credited`,
    /// of a prompt the provider bills as a cache read. `None` without a usable price.
    pub(super) fn first_send(
        &self,
        budget: &RunBudget,
        prompt: u64,
        output: u64,
        credited: bool,
    ) -> Option<u64> {
        if !self.has_price(budget) {
            return None;
        }
        let sent = Usage {
            input_tokens: Some(prompt),
            output_tokens: Some(output),
            ..Usage::default()
        };
        let reads_priced =
            self.tier().is_some() || budget.rates(self.provider, self.model).cache_read.is_some();
        let usage = if credited && reads_priced {
            Usage {
                input_tokens: None,
                cached_input_tokens: Some(prompt),
                ..sent
            }
        } else {
            self.unseen(budget, sent)
        };
        self.estimate(budget, usage).ok()
    }

    fn unavailable(&self) -> Box<ProviderError> {
        unavailable(self.provider, self.model, self.tier().unwrap_or("standard"))
    }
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

fn unavailable(provider: &str, model: &str, tier: &str) -> Box<ProviderError> {
    Box::new(ProviderError {
        class: broca_protocol::ErrorClass::Permanent,
        message: format!(
            "The catalog has no usable {tier} service tier price for {provider}/{model}."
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
    route: &crate::refusal::Route,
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
    if let Some(start) = &run_state(writer).start {
        budget.started_with(start);
    }
    let routed = route.fallback_target();
    let priced = Priced::step(admission, routed.as_ref());
    let tier = priced.tier();
    if budget.is_checked(step) {
        // Keep the existing reservation, but check whether the catalog still prices this mode.
        // Zero context checks the primary pair without rendering or estimating the step again.
        if tier.is_some()
            && priced.accelerated_rates(budget, 0).is_none()
            && !budget.owner_removed().await
        {
            return Err(priced.unavailable());
        }
        return Ok(None);
    }
    let mut usage = step_usage(seams.provider, run_state(writer).last_step_usage, opts)?;
    if priced.is_fallback && matches!(round_fallback(writer), Ok(Some((_, true)))) {
        usage = priced.unseen(budget, usage);
    }
    let nanos = match priced.estimate(budget, usage) {
        Ok(nanos) => nanos,
        Err(_) if budget.owner_removed().await => return Ok(None),
        Err(error) => return Err(error),
    };
    let unpriced = asked_before(writer, budget, &admission.run_id, step)
        .await
        .unwrap_or_else(|| priced.unpriced(budget, nanos));
    Ok(budget
        .check(
            admission.send.scope.as_ref(),
            &admission.run_id,
            selection,
            step,
            StepCost { nanos, unpriced },
            tier.map(|_| usage),
        )
        .await)
}

/// Whether the step's question before a restart, if there was one, had no estimate. Only the
/// recorded pause of that question tells, which a later pause for the restart itself can follow.
/// `None` when nothing says that the step was asked about. A question that paused the run in this
/// process never gets here: waking the run repeats it, and the step then counts as checked.
async fn asked_before<W: Writer>(
    writer: &W,
    budget: &RunBudget,
    run_id: &str,
    step: u64,
) -> Option<bool> {
    if budget.has_asked() {
        return None;
    }
    match recorded_question(writer, run_id, step).await {
        Ok(asked) => asked,
        Err(error) => {
            tracing::warn!(target: "budget", %run_id, ?error,
                "could not read how the step was asked about before the restart");
            None
        }
    }
}

/// How the newest recorded pause on a question about this step asked it. Storage is read only
/// when a seal moved the run's start out of the open log.
async fn recorded_question<W: Writer>(
    writer: &W,
    run_id: &str,
    step: u64,
) -> Result<Option<bool>, LoopError> {
    let asked = |pause: &Pause| {
        let evidence = pause.spend_limit.as_ref()?;
        (pause.run_id == run_id && evidence.question == SpendLimitQuestion::BudgetOwner)
            .then(|| asked_unpriced(run_id, step, &evidence.request_id))?
    };
    let mut records = writer.open_run_tail(run_id, 0).await?;
    if records.is_empty() {
        // The pause can be behind that seal too, and the restart's own pause comes after it. But
        // every pause on this step comes after the newest answered step.
        records = writer.newest_answered_step().await?;
    }
    Ok(records.iter().rev().find_map(|(_, record)| match record {
        Record::Pause(pause) => asked(pause),
        _ => None,
    }))
}

pub(super) enum Wake<P> {
    Waiting,
    Ready(Option<Box<Move<P>>>),
    RoutingAdmitted,
    /// The run ends with this error instead of waiting on.
    Ended(Box<ProviderError>),
}

// Price the original request when waking. A missing price must not strand the
// pause if the service that refused it has since been uninstalled, nor when the run's
// service level is gone for good: then waking ends the run with that reason, unsent.
async fn missing_wake_price<P: Provider, T>(
    budget: &RunBudget,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Wake<P> {
    let selection = run_selection(seams, admission);
    if let Some(check) = fallback_send::before_attempt(seams, admission, selection, None) {
        if matches!(check.check().await, Err(error) if error.class == broca_protocol::ErrorClass::Permanent)
        {
            return Wake::Ready(None);
        }
    }
    if budget.owner_removed().await {
        Wake::Ready(None)
    } else {
        Wake::Waiting
    }
}

/// The fallback the running refusal round goes to, if there is one, and whether the round has
/// yet to send it anything.
fn round_fallback<W: Writer>(writer: &W) -> Result<Option<(ModelHandle, bool)>, LoopError> {
    use broca_core::refusal_fallback::round_running;
    Ok(crate::refusal::schedule(writer)?
        .filter(|schedule| round_running(Some(schedule)))
        .map(|schedule| (schedule.fallback, schedule.deferred)))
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
    if let Some(start) = &run.start {
        budget.started_with(start);
    }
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
            // The route is decided only once the step runs again, so reserve for the dearer of
            // the two models it can still go to.
            let round = round_fallback(writer)?;
            let priced = [
                Priced::own(admission),
                Priced::step(admission, round.as_ref().map(|(model, _)| model)),
            ];
            let unseen = matches!(round, Some((_, true)));
            let tiered = budget.needs_check(selection)
                && priced.iter().any(|priced| priced.tier().is_some());
            let estimate_usage = |usage| {
                let cost = |priced: &Priced<'_>| {
                    let usage = if unseen && priced.is_fallback {
                        priced.unseen(budget, usage)
                    } else {
                        usage
                    };
                    match tiered {
                        true => priced.estimate(budget, usage).ok(),
                        false => {
                            let rates = budget.rates(priced.provider, priced.model);
                            Some(estimate(&rates, usage))
                        }
                    }
                };
                priced.iter().filter_map(cost).max()
            };
            let held = budget
                .held_request(step)
                .filter(|held| !tiered || held.reprice_usage.is_some());
            let quote = match held {
                Some(mut held) => {
                    if let Some(usage) = held.reprice_usage.filter(|_| tiered) {
                        let Some(cost) = estimate_usage(usage) else {
                            return Ok(missing_wake_price(budget, seams, admission).await);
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
                    let Some(cost) = estimate_usage(usage) else {
                        return Ok(missing_wake_price(budget, seams, admission).await);
                    };
                    let asked = asked_unpriced(&admission.run_id, step, &evidence.request_id);
                    Quote {
                        request: request(&evidence.request_id, selection, cost),
                        reprice_usage: tiered.then_some(usage),
                        unpriced: asked.unwrap_or_else(|| {
                            priced.iter().any(|priced| priced.unpriced(budget, cost))
                        }),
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
            // The wall's own refusal is added with the question.
            records.retain(|(seq, _)| *seq < wall_attempt_seq);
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
                None,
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
                Some(AtWall::Ended(error)) => Wake::Ended(error),
                _ => Wake::Waiting,
            }
        }
    };
    Ok(result)
}
