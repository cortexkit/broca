use super::*;

pub(super) mod key_search;
use crate::account_move::{AtWall, Move, QuotaWall};
use crate::spend_limit::{
    asked_unpriced, estimate_step, request, stored_spend_limit_detail, DispatchBlocked, Quote,
    Recheck, RunBudget, StepCost, StepEstimate,
};
use broca_protocol::BindPrincipal;
use broca_provider::spec::CostSchedule;
use broca_session_store::record::{SpendLimitPause, SpendLimitQuestion};

const HOUR_MS: u64 = 3_600_000;

pub(in crate::run) mod linked;
mod optional;
mod paid_extras;
#[cfg(test)]
pub(super) use optional::tests::Rig as ApprovalTestRig;
pub(super) use paid_extras::covered as covered_choice;
pub(super) use paid_extras::prior_credit_hold;
mod routed_first_step;
pub(super) use optional::check_optional;
pub(super) use routed_first_step::{record_selection, refreeze_selection};

pub(super) fn recorded_provider(member: Option<Value>) -> Result<Option<String>, LoopError> {
    let provider = decode::<String>(member.filter(|value| !value.is_null()))?;
    if provider.as_ref().is_some_and(|id| id.trim().is_empty()) {
        return Err(LoopError::Parts("served_provider must not be blank".into()));
    }
    Ok(provider)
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
    mut evidence: Box<SpendLimitPause>,
    error: Option<Value>,
) -> Pause {
    evidence.detail = stored_spend_limit_detail(evidence.detail);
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
        unsettled: None,
        routing_admission,
    }
}

/// A replacement routing pause needs the saved question's exact ID on its start. That ID records
/// what the writer read from its local fold; it does not authorize the session actor to append.
pub(super) fn queued_placement_id(
    last: Option<&Record>,
    admission: &Admission,
    operations: &Operations,
) -> Option<String> {
    let Some(Record::Pause(pause)) = last else {
        return None;
    };
    let spend = pause.spend_limit.as_deref()?;
    if admission.auth_selection.is_some()
        || pause.run_id != admission.run_id
        || pause.reason != PauseReason::SpendLimit
        || spend.question != SpendLimitQuestion::RoutingAdmission
        || spend.request_id == admission.run_id
        || pause.routing_admission.is_none()
    {
        return None;
    }
    let send = &admission.send;
    let pending = crate::entries::pending_account_send(
        operations,
        &admission.run_id,
        send.submission_id.as_deref(),
        send.send_id.as_deref(),
    )?;
    let sender = match send.sent_by.as_ref().or(send.principal.as_ref())? {
        BindPrincipal::Direct => None,
        BindPrincipal::Reserved { module_id } if !module_id.trim().is_empty() => {
            Some(module_id.as_str())
        }
        _ => return None,
    };
    if pending.sender.as_deref() != sender {
        return None;
    }
    let wire_mode = admission.render_config["wire_mode"].is_string();
    let question = pending
        .account_question
        .as_ref()?
        .validated(&pending.submission_id, wire_mode)
        .ok()?;
    let id = question.admission.params.admission_id;
    (id != admission.run_id && id == spend.request_id).then_some(id)
}

/// Keep the request as asked, including an admission renewed before this run started.
pub(super) fn abandoned_admission<'a>(
    question: &'a SpendLimitPause,
    run_id: &str,
) -> Result<&'a str, LoopError> {
    if question.question != SpendLimitQuestion::RoutingAdmission
        || run_id.is_empty()
        || !broca_records::admission_id::is_of_run(&question.request_id, run_id)
    {
        return Err(LoopError::Parts(
            "the spending question does not identify this admission".into(),
        ));
    }
    Ok(&question.request_id)
}

/// How a fresh run that may not reach the model starts: ended with the error that refused it
/// before the run (`Admission::pre_model_error`), or, when routing refused it at a spending limit,
/// in its pause, or ended cancelled because its caller cancelled before the start was written.
pub(super) enum StartsAt {
    Refused,
    Paused,
    Cancelled,
}

/// The record that ends the batch holding the start of a fresh run that may not reach the model
/// (see [`StartsAt`]), or `None` for a run that may. The start is never durable without it: no
/// other record says that the run was refused, so a process that stopped between the two would
/// leave a run that the next one sends to the model. A refusal wins over a spending limit, whose
/// pause a later recheck would lift.
pub(super) fn starting_record<P, T>(
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<Option<(Record, StartsAt)>, LoopError> {
    let run_id = &admission.run_id;
    if let Some(error) = &admission.pre_model_error {
        let now = (seams.now_ms)();
        let mut end = super::close_out::unstepped_end(run_id, RunFinishReason::Error, now);
        if let Record::RunEnd(end) = &mut end {
            end.error = Some(
                serde_json::to_value(error)
                    .map_err(|error| LoopError::Parts(error.to_string()))?
                    .into(),
            );
        }
        return Ok(Some((end, StartsAt::Refused)));
    }
    if let Some(declined) = declined_at_admission(seams) {
        let (reason, starts_at) = if seams.cancel.is_cancelled() {
            (RunFinishReason::Cancelled, StartsAt::Cancelled)
        } else {
            (RunFinishReason::Error, StartsAt::Refused)
        };
        let mut end = super::close_out::unstepped_end(run_id, reason, (seams.now_ms)());
        if let Record::RunEnd(end) = &mut end {
            if reason == RunFinishReason::Error {
                end.error = Some(declined.error().into());
                end.usage = None;
            }
        }
        return Ok(Some((end, starts_at)));
    }
    let Some(evidence) = seams
        .account_continue
        .and_then(|accounts| accounts.spend_at_admission())
    else {
        return Ok(None);
    };
    learn_latest(seams, evidence);
    if seams.cancel.is_cancelled() {
        let now = (seams.now_ms)();
        let end = super::close_out::unstepped_end(run_id, RunFinishReason::Cancelled, now);
        return Ok(Some((end, StartsAt::Cancelled)));
    }
    let pause = spend_pause(seams, admission, Box::new(evidence.clone()), None);
    Ok(Some((Record::Pause(pause), StartsAt::Paused)))
}

pub(super) fn declined_at_admission<'a, P, T>(
    seams: &'a Seams<'_, P, T>,
) -> Option<&'a broca_protocol::SpendDeclined> {
    seams.account_continue?.spend_declined_at_admission()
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
        input_tokens: Some(provider.spend_input_tokens(opts)?),
        output_tokens: Some(output_estimate(provider, opts)),
        ..Usage::default()
    })
}

pub(super) use crate::spend_limit::output_estimate;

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
    fn step(admission: &'a Admission, routed: Option<&'a ModelHandle>, credits: bool) -> Self {
        let fallback = routed.and_then(|model| {
            crate::refusal::frozen_fallbacks(&admission.render_config)
                .find_map(|(fallback, render)| (fallback == *model).then_some(render))
                .filter(|render| {
                    credits || broca_protocol::frozen_applied_service_tier(render).is_some()
                })
                .map(|render| Self::fallback(admission, model, render))
        });
        fallback.unwrap_or_else(|| Self::own(admission))
    }

    fn tier(&self) -> Option<&'a str> {
        crate::spend_limit::accelerated_tier(self.render)
    }

    fn accelerated_rates(&self, budget: &RunBudget, context: u64) -> Option<CostSchedule> {
        budget.accelerated_rates(self.provider, self.model, self.render, context)
    }

    fn quote(&self, budget: &RunBudget, usage: Usage, unseen: bool) -> Option<StepEstimate> {
        let context = usage
            .input_tokens
            .unwrap_or(0)
            .saturating_add(usage.cached_input_tokens.unwrap_or(0))
            .saturating_add(usage.cache_write_tokens.unwrap_or(0));
        let rates = if self.tier().is_some() {
            self.accelerated_rates(budget, context)?
        } else {
            budget.step_rates(self.provider, self.model, context)
        };
        Some(if unseen {
            self.unseen_quote(&rates, usage)
        } else {
            estimate_step(&rates, usage)
        })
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

    /// Whether this chat's cache writes are kept for an hour. `usage` tells when it wrote to the
    /// cache. Until a step has done so, the cache setting this model's requests are frozen with does.
    fn writes_for_an_hour(&self, usage: Usage) -> bool {
        if usage.cache_write_1h_tokens.is_some_and(|hour| hour > 0) {
            return true;
        }
        if usage.cache_write_5m_tokens.is_some_and(|five| five > 0) {
            return false;
        }
        serde_json::from_value(self.render.clone())
            .ok()
            .and_then(|frozen| broca_provider::cache_warm::marker_ttl_ms(&frozen))
            .is_some_and(|ttl_ms| ttl_ms >= HOUR_MS)
    }

    /// A model that hasn't seen the prompt can bill fresh input or a cache write.
    /// Compare both at the same rates. Losing the dearer rate must not make the
    /// cheaper estimate look complete when we repeat a refused question.
    fn unseen_quote(&self, rates: &CostSchedule, usage: Usage) -> StepEstimate {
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
            cache_write_1h_tokens: self.writes_for_an_hour(usage).then_some(prompt),
            ..without
        };
        let input = estimate_step(rates, new);
        let write = estimate_step(rates, written);
        StepEstimate {
            nanos: input.nanos.max(write.nanos),
            complete: input.complete && write.complete,
        }
    }

    /// The cost of sending `prompt` tokens to this model for the first time, or, when `credited`,
    /// of a prompt the provider bills as a cache read. `last` is the usage of the run's newest
    /// answered step, if there is one: its cache writes tell how long the chat's are kept. `None`
    /// without a usable price.
    pub(super) fn first_send(
        &self,
        budget: &RunBudget,
        prompt: u64,
        output: u64,
        credited: bool,
        last: Option<Usage>,
    ) -> Option<u64> {
        if !self.has_price(budget) {
            return None;
        }
        let sent = Usage {
            input_tokens: Some(prompt),
            output_tokens: Some(output),
            cache_write_5m_tokens: last.and_then(|usage| usage.cache_write_5m_tokens),
            cache_write_1h_tokens: last.and_then(|usage| usage.cache_write_1h_tokens),
            ..Usage::default()
        };
        let reads_priced =
            self.tier().is_some() || budget.rates(self.provider, self.model).cache_read.is_some();
        let cached = credited && reads_priced;
        let usage = if cached {
            Usage {
                input_tokens: None,
                cached_input_tokens: Some(prompt),
                ..sent
            }
        } else {
            sent
        };
        self.quote(budget, usage, !cached).map(|cost| cost.nanos)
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

fn unavailable(provider: &str, model: &str, tier: &str) -> Box<ProviderError> {
    before_send_error(
        format!("The catalog has no usable {tier} service tier price for {provider}/{model}."),
        Some(broca_provider::service_tier::SERVICE_TIER_UNAVAILABLE),
    )
}

fn dispatch_blocked(
    error: DispatchBlocked,
    run_id: &str,
    asked_at: u64,
) -> Result<Option<Box<Pause>>, CheckError> {
    let message = match error {
        DispatchBlocked::Declined(declined) => return Err(CheckError::Declined(declined)),
        DispatchBlocked::AwaitingVerdict => {
            return Ok(Some(Box::new(Pause {
                run_id: run_id.to_owned(),
                reason: PauseReason::SpendCheck,
                ts_ms: Some(asked_at),
                error: None,
                account_limit: None,
                spend_limit: None,
                unsettled: None,
                routing_admission: None,
            })));
        }
        DispatchBlocked::InvalidPlacement => "The run's saved spending placement is invalid.",
        DispatchBlocked::HoldUnconfirmed => "The run's saved spending hold could not be confirmed.",
        DispatchBlocked::ExtensionUnconfirmed => {
            "The budget owner did not confirm spending for this step."
        }
    };
    Err(CheckError::Request(before_send_error(message.into(), None)))
}

fn before_send_error(message: String, code: Option<&str>) -> Box<ProviderError> {
    Box::new(ProviderError {
        class: broca_protocol::ErrorClass::Permanent,
        message,
        provider_code: code.map(str::to_owned),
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
        pool_reset: None,
    })
}

/// A durable start can supply the hold's id even when the latest pause is about a step.
/// Reject an invalid claim before the usual no-budget or unmetered bypasses.
pub(super) fn usable_placement<W: Writer>(writer: &W, budget: Option<&RunBudget>) -> bool {
    let start = run_state(writer).start.as_ref();
    if let Some(budget) = budget {
        if let Some(start) = start {
            budget.started_with(start);
        }
        budget.has_usable_placement()
    } else {
        start.is_none_or(|start| start.queued_placement_id().is_ok())
    }
}

#[derive(Debug)]
pub(super) enum CheckError {
    Read(LoopError),
    Request(Box<ProviderError>),
    ExactEnded(Box<ProviderError>, Option<Value>),
    Declined(broca_protocol::SpendDeclined),
    PayerWaitInterrupted,
    KeySearch(
        Box<broca_session_store::record::StepSpendQuestion>,
        broca_protocol::json::Json,
    ),
}

pub(super) async fn check<W: Writer, P: Provider, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step: u64,
    route: &crate::refusal::Route,
    opts: &CallOptions,
) -> Result<Option<Box<Pause>>, CheckError> {
    use super::spend_check::{self, Gate};
    let linked = linked::linked_scope(writer, seams).map_err(CheckError::Request)?;
    let budget = seams
        .account_continue
        .and_then(|accounts| accounts.spend_budget());
    if !usable_placement(writer, budget) {
        return dispatch_blocked(
            DispatchBlocked::InvalidPlacement,
            &admission.run_id,
            (seams.now_ms)(),
        );
    }
    let (Some(budget), Some(selection)) = (budget, run_selection(seams, admission)) else {
        return if linked.is_some() {
            Err(CheckError::Request(linked::unconfirmed()))
        } else {
            Ok(None)
        };
    };
    let credential = selection
        .resolved_credential_id
        .as_deref()
        .unwrap_or(&selection.credential_id);
    budget.forget_check_on_changed_target(step, credential);
    let gate = || linked.as_ref().map(|scope| Gate::new(scope, seams, budget));
    if paid_extras::covered(budget, selection) {
        paid_extras::recover_saved_hold(writer, budget);
        budget.on_paid_move(step);
        if let Some(scope) = &linked {
            linked::wait_for_step(writer, seams, scope, budget).await?;
        }
        return Ok(None);
    }
    let credits = crate::paid_extras::marked(selection);
    let routed = route.fallback_target();
    // Keep linked billing on its existing check: the search doesn't yet confirm the payer before asking.
    let may_search = !credits && linked.is_none() && routed.is_none();
    if let Some(question) = spend_check::saved(writer, seams, admission) {
        if !budget.is_checked(step) {
            let precheck = key_search::precheck(writer, seams, admission, budget, may_search).await;
            let result = spend_check::repeat(
                writer,
                budget,
                question,
                &seams.cancel,
                seams.now_ms,
                gate(),
                precheck,
            )
            .await
            .map_err(CheckError::Read)?;
            return exact_check_result(seams, admission, result);
        }
    }
    if !budget.needs_check(selection) {
        if let Some(scope) = &linked {
            linked::wait_for_step(writer, seams, scope, budget).await?;
        }
        return Ok(None);
    }
    let priced = Priced::step(admission, routed.as_ref(), credits);
    let tier = priced.tier();
    if budget.is_checked(step) {
        // Keep the existing reservation, but check whether the catalog still prices this mode.
        // Zero context checks the primary pair without rendering or estimating the step again.
        if !credits
            && tier.is_some()
            && priced.accelerated_rates(budget, 0).is_none()
            && !budget.owner_removed().await
        {
            return Err(CheckError::Request(priced.unavailable()));
        }
        return Ok(None);
    }
    let first_for_placement = writer.records_model_request_facts()
        && run_state(writer).model_change().is_some_and(|change| {
            change.step_id == step
                && matches!(
                    change.phase,
                    broca_session_store::record::ModelChangePhase::Sending
                        | broca_session_store::record::ModelChangePhase::Failed
                )
        })
        && run_state(writer).model_placement().is_some();
    let granted = if (step == 1 || first_for_placement)
        && linked.is_none()
        && routed.is_none()
        && budget.writes_spend_checks()
    {
        routed_first_step::price(writer, seams, admission, budget, selection, opts).await?
    } else {
        routed_first_step::Price::Full
    };
    if matches!(granted, routed_first_step::Price::Covered) {
        #[cfg(all(debug_assertions, feature = "test-hooks"))]
        if let Some(placement) = budget.exact_placement(&admission.run_id) {
            crate::billing_evidence::grant(&admission.run_id, step, &placement);
        }
        return exact_check_result(seams, admission, super::spend_check::ResultOfCheck::Ready);
    }
    // Keep the original counts for a wake: the two possible models do not
    // necessarily treat a cached prompt alike.
    let usage = if let routed_first_step::Price::Extend { input_tokens, .. } = granted {
        Usage {
            input_tokens: Some(input_tokens),
            output_tokens: Some(output_estimate(seams.provider, opts)),
            ..Usage::default()
        }
    } else {
        step_usage(seams.provider, run_state(writer).last_step_usage, opts)
            .map_err(CheckError::Request)?
    };
    let unseen = priced.is_fallback
        && matches!(
            round_fallback(writer).map_err(CheckError::Read)?,
            Some((_, true))
        );
    let credit_at = credits.then(seams.now_ms);
    let cost = priced.quote_for(
        budget,
        selection,
        credit_at.unwrap_or_default(),
        usage,
        unseen,
        run_state(writer).last_step_usage,
    );
    // A restart can cover an earlier spending pause even after approval, but
    // before dispatch. It is still a repeat, not a fresh step. Restore the
    // original pause if we cannot price or confirm that question now.
    if linked.is_none() && budget.needs_pause_read(step) {
        if let Some(SavedQuestion {
            pause: saved,
            step_id,
        }) = recorded_question(writer, &admission.run_id, step)
            .await
            .map_err(|error| {
                tracing::warn!(target: "budget", run_id = %admission.run_id, ?error,
                    "could not read how the step was asked about before the restart");
                CheckError::Read(error)
            })?
        {
            let Some(limit) = &saved.spend_limit else {
                return Ok(Some(saved));
            };
            // Until the owner answers again, the saved detail is also the live
            // one. A new refusal below supplies its own detail and question id.
            learn_latest(seams, limit);
            let id = step_id.as_deref().unwrap_or(&limit.request_id);
            // A lookup alone does not establish that the step was asked
            // without an estimate before the interruption.
            let unpriced = asked_unpriced(&admission.run_id, step, id) == Some(true);
            let Some(cost) = cost.filter(|cost| cost.complete || unpriced) else {
                return Ok((!budget.owner_removed().await).then_some(saved));
            };
            let quote = Quote {
                request: request(id, selection, cost.nanos),
                reprice_usage: Some(usage),
                unpriced,
            };
            let result = budget
                .recheck(
                    admission.send.scope.as_ref(),
                    &admission.run_id,
                    step,
                    quote,
                    &seams.cancel,
                    false,
                )
                .await;
            return Ok(match result {
                Recheck::Ready => None,
                Recheck::Refused(next) => Some(replacement(seams, admission, next, saved.ts_ms)),
                Recheck::Waiting => Some(saved),
                Recheck::Declined(declined) => return Err(CheckError::Declined(declined)),
            });
        }
    }
    let Some(cost) = cost else {
        return if budget.owner_removed().await {
            Ok(None)
        } else {
            Err(CheckError::Request(priced.unavailable()))
        };
    };
    let nanos = match granted {
        routed_first_step::Price::Extend { covered_nanos, .. } if cost.complete => {
            let remaining = cost.nanos.saturating_sub(covered_nanos);
            if remaining == 0 {
                return exact_check_result(
                    seams,
                    admission,
                    super::spend_check::ResultOfCheck::Ready,
                );
            }
            remaining
        }
        _ => cost.nanos,
    };
    let unpriced = nanos == 0 && !cost.complete;
    let asked_at = credit_at.unwrap_or_else(seams.now_ms);
    if budget.writes_spend_checks() && !run_state(writer).seeded {
        // A running fallback can end before this step is dispatched. Reserve enough for either
        // frozen target now; the wake repeats this amount rather than pricing the route again.
        let estimate = if priced.is_fallback && !credits {
            Priced::own(admission)
                .quote(budget, usage, false)
                .filter(|own| cost.complete && own.complete)
                .map(|own| own.nanos.max(nanos))
        } else {
            cost.complete.then_some(nanos)
        };
        let precheck = key_search::precheck(writer, seams, admission, budget, may_search).await;
        let result = spend_check::first(
            writer,
            budget,
            spend_check::NewQuestion {
                run_id: &admission.run_id,
                step,
                credential,
                estimate,
                ordinary_model: routed.is_none(),
                credits,
                precheck,
                started: asked_at,
                scope: admission.send.scope.as_ref(),
                cancel: &seams.cancel,
            },
            gate(),
        )
        .await
        .map_err(CheckError::Read)?;
        return exact_check_result(seams, admission, result);
    }
    if linked.is_some() {
        return Err(CheckError::Request(linked::unconfirmed()));
    }
    match budget
        .check(
            admission.send.scope.as_ref(),
            &admission.run_id,
            selection,
            step,
            StepCost { nanos, unpriced },
            Some(usage),
        )
        .await
    {
        Ok(answer) => Ok(answer.map(|limit| Box::new(spend_pause(seams, admission, limit, None)))),
        Err(error) => dispatch_blocked(error, &admission.run_id, asked_at),
    }
}

fn exact_check_result<P, T>(
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    result: super::spend_check::ResultOfCheck,
) -> Result<Option<Box<Pause>>, CheckError> {
    use super::spend_check::ResultOfCheck;
    match result {
        ResultOfCheck::Ready if seams.stop.is_cancelled() || seams.is_accepting_drain() => {
            let Record::Pause(pause) = super::restart_pause(&admission.run_id, (seams.now_ms)())
            else {
                unreachable!("restart writes a pause");
            };
            Ok(Some(Box::new(pause)))
        }
        ResultOfCheck::Ready => Ok(None),
        ResultOfCheck::Waiting(since) => {
            dispatch_blocked(DispatchBlocked::AwaitingVerdict, &admission.run_id, since)
        }
        ResultOfCheck::Limit(limit, _) => {
            learn_latest(seams, &limit);
            Ok(Some(Box::new(spend_pause(seams, admission, limit, None))))
        }
        ResultOfCheck::Ended(error, causes) => Err(CheckError::ExactEnded(error, causes)),
        ResultOfCheck::PayerRefused(error) => Err(CheckError::Request(error)),
        ResultOfCheck::PayerWaitInterrupted => Err(CheckError::PayerWaitInterrupted),
        ResultOfCheck::Declined(declined) => Err(CheckError::Declined(declined)),
        ResultOfCheck::Search(question, limit) => Err(CheckError::KeySearch(question, limit)),
    }
}

/// A new question can need its own card, but it belongs to the same wait.
fn replacement<P, T>(
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    limit: Box<SpendLimitPause>,
    since: Option<u64>,
) -> Box<Pause> {
    let mut next = spend_pause(seams, admission, limit, None);
    next.ts_ms = since;
    Box::new(next)
}

/// The latest refusal can be for the reservation itself. Keep that card with
/// its own id, and recover the step's original question separately if it was
/// already refused before the reservation had to be looked up again.
struct SavedQuestion {
    pause: Box<Pause>,
    step_id: Option<String>,
}

/// A hold id can recur on later steps, so never look behind the preceding
/// answer. Read storage only when a seal has moved the start out of the log.
async fn recorded_question<W: Writer>(
    writer: &W,
    run_id: &str,
    step: u64,
) -> Result<Option<SavedQuestion>, LoopError> {
    let mut records = writer.open_run_tail(run_id, 0).await?;
    if records.is_empty() {
        // The pause can be behind that seal too, and the restart's own pause comes after it. But
        // every pause on this step comes after the newest answered step.
        records = writer.newest_answered_step().await?;
    }
    let mut latest = None;
    for (_, record) in records.into_iter().rev() {
        match record {
            Record::StepEnd(end) if end.run_id == run_id && end.stopped != Some(true) => break,
            Record::Attempt(attempt)
                if attempt.run_id == run_id
                    && attempt.step_id == step
                    && attempt.prepaid_refusal.is_some() =>
            {
                break
            }
            Record::Pause(pause)
                if pause.run_id == run_id && pause.reason == PauseReason::SpendLimit =>
            {
                let Some(e) = pause
                    .spend_limit
                    .as_ref()
                    .filter(|e| e.question == SpendLimitQuestion::BudgetOwner)
                else {
                    continue;
                };
                if asked_unpriced(run_id, step, &e.request_id).is_some() {
                    let step_id = Some(e.request_id.clone());
                    return Ok(Some(SavedQuestion {
                        pause: latest.unwrap_or_else(|| Box::new(pause)),
                        step_id,
                    }));
                }
                if latest.is_none() && broca_records::admission_id::is_of_run(&e.request_id, run_id)
                {
                    latest = Some(Box::new(pause));
                }
            }
            _ => {}
        }
    }
    Ok(latest.map(|pause| SavedQuestion {
        pause,
        step_id: None,
    }))
}

pub(super) enum Wake<P> {
    Waiting,
    PayerWaitInterrupted,
    Replaced(Box<Pause>),
    Ready(Option<Box<Move<P>>>),
    RoutingAdmitted,
    /// The run ends with this error instead of waiting on.
    Ended(Box<ProviderError>),
    ExactEnded(Box<ProviderError>, Option<Value>),
    Declined(broca_protocol::SpendDeclined),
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
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<Wake<P>, LoopError> {
    let linked = match linked::linked_scope(writer, seams) {
        Ok(linked) => linked,
        Err(error) => return Ok(Wake::Ended(error)),
    };
    let run = run_state(writer);
    if key_search::owns_wake(writer, seams) {
        // The adopted key already has a durable grant. The old spending pause can outlive
        // AuthRefrozen if the runner was cut before it wrote Resumed.
        return Ok(Wake::Ready(None));
    }
    if run.paused == Some(PauseReason::SpendCheck)
        && run.key_search().is_some()
        && (run.step_spend_question().is_none()
            || crate::key_search::searches_another_key_at_a_limit())
    {
        // A reader without key search support checks the step on the present sign-in as usual.
        return Ok(Wake::Ready(None));
    }
    if let Some(wake) = paid_extras::wake_covered(writer, seams, admission).await? {
        return Ok(wake);
    }
    if let Some(wake) = wake_exact(writer, seams, admission, linked.as_ref()).await? {
        return Ok(wake);
    }
    if linked.is_some() {
        return Ok(Wake::Ended(linked::unconfirmed()));
    }
    let Some(accounts) = seams
        .account_continue
        .filter(|accounts| accounts.recheck_spend_limit())
    else {
        return Ok(Wake::Waiting);
    };
    let run = run_state(writer);
    let Some(start) = run.start.as_ref() else {
        return Ok(Wake::Waiting);
    };
    let Ok(marker) = start.queued_placement_id() else {
        if let Some(budget) = accounts.spend_budget() {
            budget.started_with(start);
        }
        return Ok(Wake::Waiting);
    };
    let (pause_seq, pause) = match writer.newest_pause(&admission.run_id).await {
        Ok(Some(found)) => found,
        Ok(None) | Err(_) if marker.is_some() => return Ok(Wake::Waiting),
        Ok(None) => {
            return Err(LoopError::Unsupported(
                "spend-limit pause with no recorded boundary",
            ));
        }
        Err(error) => return Err(error.into()),
    };
    // A saved admission must not fall through to a different spending question or an older pause.
    let Ok(saved) = pause.validated_routing_admission_for_start(start, &admission.render_config)
    else {
        return Ok(Wake::Waiting);
    };
    // A render-only refreeze can change provider settings, but cannot approve a new decision.
    if Some(pause.reason) != run.paused
        || (marker.is_some()
            && run.refrozen_auth.is_none()
            && saved.is_some_and(|saved| saved.params.decision_id != start.route_decision_id))
    {
        return Ok(Wake::Waiting);
    }
    let evidence = pause.spend_limit.as_deref();
    let spend_check = pause.reason == PauseReason::SpendCheck;
    let wait = pause
        .ts_ms
        .filter(|_| spend_check)
        .map(|since| crate::spend_limit::CheckWait::from_run(run, since));
    let expired = || wait.is_some_and(|wait| wait.expired((seams.now_ms)()));
    let timed_out = || Wake::Ended(Box::new(crate::spend_limit::CheckWait::unavailable()));
    let question = match (pause.reason, evidence) {
        (PauseReason::SpendLimit, Some(limit)) => &limit.question,
        // A missing verdict is not a refusal. Repeat the direct spending check
        // for the original sign-in, without asking Routing to select another account.
        (PauseReason::SpendCheck, None)
            if pause.ts_ms.is_some()
                && pause.account_limit.is_none()
                && pause.routing_admission.is_none()
                && pause.error.is_none()
                && marker.is_none()
                && run_selection(seams, admission) == admission.auth_selection.as_ref() =>
        {
            &SpendLimitQuestion::BudgetOwner
        }
        _ => return Ok(Wake::Waiting),
    };
    if expired() {
        return Ok(timed_out());
    }
    let Some(budget) = accounts.spend_budget() else {
        return Ok(Wake::Waiting);
    };
    budget.started_with(start);
    if !budget.has_usable_placement() {
        return Ok(Wake::Waiting);
    }
    // A lookup only recovers a hold; any extension after it is a new question. An extension
    // or placement already on disk cannot be replaced by a reconstructed lookup, since even
    // a successful lookup would not settle that unanswered question.
    if spend_check
        && run.step_spend_question().is_some_and(|question| {
            question.phase() != broca_session_store::record::StepSpendPhase::Lookup
        })
    {
        let removed = budget.owner_absent(true).await;
        return Ok(if expired() {
            timed_out()
        } else if removed {
            Wake::Ready(None)
        } else {
            Wake::Waiting
        });
    }
    let step = run.completed_steps + 1;
    let result = match *question {
        SpendLimitQuestion::RoutingAdmission => {
            if let Some(limit) = accounts.spend_at_admission() {
                budget.set_latest(limit.detail.clone());
                Wake::Waiting
            } else if seams.auth_selection.is_some() {
                // This pause may precede the run's first grant. Don't take an approval
                // that expired while the runner prepared to resume on its account.
                if admission.route_decision_id.is_some() {
                    if let Some(ready) = &seams.model_call_ready {
                        if ready.may_start_run().await.is_err() {
                            return Ok(Wake::Waiting);
                        }
                    }
                }
                Wake::RoutingAdmitted
            } else {
                Wake::Waiting
            }
        }
        SpendLimitQuestion::BudgetOwner => {
            if seams.cancel.is_cancelled() {
                return Ok(Wake::Waiting);
            }
            let Some(selection) = run_selection(seams, admission) else {
                return Ok(Wake::Waiting);
            };
            if seams.pause_for_auth_at_start.is_some() {
                return Ok(Wake::Waiting);
            }
            // The route is decided only once the step runs again, so reserve for the dearer of
            // the two models it can still go to.
            let round = round_fallback(writer)?;
            let credits = crate::paid_extras::marked(selection);
            let priced = [
                Priced::own(admission),
                Priced::step(admission, round.as_ref().map(|(model, _)| model), credits),
            ];
            let unseen = matches!(round, Some((_, true)));
            let request_id = evidence.map_or(admission.run_id.as_str(), |e| e.request_id.as_str());
            let lookup = broca_records::admission_id::is_of_run(request_id, &admission.run_id);
            let prior_step = if lookup {
                recorded_question(writer, &admission.run_id, step)
                    .await?
                    .and_then(|saved| saved.step_id)
            } else {
                None
            };
            let held = budget.held_request(step);
            let step_request = prior_step
                .as_deref()
                .or_else(|| {
                    let id = &held.as_ref()?.request.request_id;
                    (lookup && asked_unpriced(&admission.run_id, step, id).is_some())
                        .then_some(id.as_str())
                })
                .unwrap_or(request_id);
            let asked = asked_unpriced(&admission.run_id, step, step_request);
            // Only a live first lookup knows the step was unpriced to begin
            // with. After a restart a lookup alone can't establish that.
            let needs_price = !asked.unwrap_or_else(|| held.as_ref().is_some_and(|q| q.unpriced));
            let estimate_usage = |usage| {
                let at = credits.then(seams.now_ms).unwrap_or_default();
                let cost = |priced: &Priced<'_>| {
                    priced.quote_for(
                        budget,
                        selection,
                        at,
                        usage,
                        unseen && priced.is_fallback,
                        run.last_step_usage,
                    )
                };
                let own = cost(&priced[0])?;
                let fallback = if priced[1].is_fallback {
                    cost(&priced[1])?
                } else {
                    own
                };
                let known = own.complete && fallback.complete;
                if needs_price && !known {
                    return None;
                }
                let nanos = own.nanos.max(fallback.nanos);
                Some((nanos, asked.unwrap_or(nanos == 0 && !known)))
            };
            let usage = match held.as_ref().and_then(|quote| quote.reprice_usage) {
                Some(usage) => usage,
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
                    usage
                }
            };
            let Some((cost, unpriced)) = estimate_usage(usage) else {
                // A missing price is not an approval. Only confirmed removal of
                // the Tracker lifts the need for a verdict here. The provider
                // still checks the frozen service level before any dispatch.
                let removed = budget.owner_absent(spend_check).await;
                return Ok(if expired() {
                    timed_out()
                } else if removed {
                    Wake::Ready(None)
                } else {
                    Wake::Waiting
                });
            };
            // A price alone does not confirm the frozen route. For example,
            // the same level may now require another model id. In a fallback
            // round the route is not final yet; check it at dispatch instead.
            if !priced[1].is_fallback && priced[0].tier().is_some() {
                if let Some(check) =
                    fallback_send::before_attempt(seams, admission, Some(selection), None)
                {
                    if let Err(error) = check.check().await {
                        // The catalog can change between the quote and this
                        // route check. A lost price still means wait.
                        return Ok(
                            if error.class == broca_protocol::ErrorClass::Permanent
                                && estimate_usage(usage).is_some()
                            {
                                Wake::Ended(priced[0].unavailable())
                            } else {
                                Wake::Waiting
                            },
                        );
                    }
                }
            }
            let quote = Quote {
                request: request(step_request, selection, cost),
                reprice_usage: Some(usage),
                unpriced,
            };
            if expired() {
                return Ok(timed_out());
            }
            let rechecked = budget
                .recheck(
                    admission.send.scope.as_ref(),
                    &admission.run_id,
                    step,
                    quote,
                    &seams.cancel,
                    spend_check,
                )
                .await;
            // Permission that arrived after this request expired cannot start the step.
            if expired() {
                return Ok(timed_out());
            }
            match rechecked {
                Recheck::Ready => Wake::Ready(None),
                Recheck::Declined(declined) => Wake::Declined(declined),
                Recheck::Refused(next)
                    if evidence.is_none_or(|prior| {
                        next.request_id != prior.request_id
                            || (next.detail.card_id.is_some()
                                && next.detail.card_id != prior.detail.card_id)
                    }) =>
                {
                    Wake::Replaced(replacement(seams, admission, next, pause.ts_ms))
                }
                Recheck::Refused(_) | Recheck::Waiting => Wake::Waiting,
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
                Some(AtWall::SpendDeclined(declined)) => Wake::Declined(declined),
                _ => Wake::Waiting,
            }
        }
    };
    Ok(result)
}

async fn wake_exact<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    linked: Option<&broca_protocol::SessionScope>,
) -> Result<Option<Wake<P>>, LoopError> {
    use super::spend_check::{self, ResultOfCheck};
    let Some(budget) = spend_check::budget(seams) else {
        return Ok(None);
    };
    let gate = || linked.map(|scope| spend_check::Gate::new(scope, seams, budget));
    let run = run_state(writer);
    if let Some(start) = run.start.as_ref() {
        budget.started_with(start);
    }
    let paused = run.paused;
    if crate::key_search::searches_another_key_at_a_limit()
        && linked.is_none()
        && !key_search::linked_bill(writer.operations())
        && paused == Some(PauseReason::SpendCheck)
        && run.step_spend_question().is_some_and(|question| {
            question.terms().card() == Some(broca_protocol::spend_budget::CardPolicy::Never)
                && crate::account_move::paid::has_admission_permission(run)
        })
    {
        // The dispatch path repeats the original precheck before starting a search.
        return Ok(Some(Wake::Ready(None)));
    }
    let saved = spend_check::saved(writer, seams, admission);
    if paused == Some(PauseReason::SpendLimit) {
        let is_saved = saved.is_some();
        let Some(question) = saved.or_else(|| budget.exact_limit_question()) else {
            return Ok(None);
        };
        let Some((pause_seq, pause)) = writer.newest_pause(&admission.run_id).await? else {
            return Ok(Some(Wake::Waiting));
        };
        let Some(limit) = pause.spend_limit.as_deref().filter(|limit| {
            limit.question == SpendLimitQuestion::BudgetOwner
                && (limit.request_id == question.wire_request_id()
                    || (linked.is_some() && limit.request_id == question.placement_id()))
        }) else {
            return Ok(None);
        };
        if seams.pause_for_auth_at_start.is_some()
            || seams.is_accepting_drain()
            || seams.stop.is_cancelled()
        {
            return Ok(Some(Wake::Waiting));
        }
        if linked.is_none() && !seams.cancel.is_cancelled() {
            if let Some(decline) = budget.take_tracker_decline(pause_seq, &question) {
                return Ok(Some(Wake::Declined(decline)));
            }
        }
        let search = if linked.is_none()
            && limit.detail.card_id.is_none()
            && question.terms().card().is_none()
            && key_search::eligible(writer, seams, admission, budget).await
        {
            spend_check::Precheck::RepeatWithoutCard
        } else {
            spend_check::Precheck::Ordinary
        };
        let result = spend_check::repeat_limit(
            writer,
            budget,
            question,
            is_saved,
            limit,
            &seams.cancel,
            gate(),
            search,
        )
        .await?;
        return Ok(Some(match result {
            ResultOfCheck::Ready => Wake::Ready(None),
            ResultOfCheck::Ended(error, causes) => Wake::ExactEnded(error, causes),
            ResultOfCheck::PayerRefused(error) => Wake::Ended(error),
            ResultOfCheck::PayerWaitInterrupted => Wake::PayerWaitInterrupted,
            ResultOfCheck::Declined(declined) => Wake::Declined(declined),
            ResultOfCheck::Limit(next, _)
                if next.request_id != limit.request_id
                    || (next.detail.card_id.is_some()
                        && next.detail.card_id != limit.detail.card_id) =>
            {
                learn_latest(seams, &next);
                Wake::Replaced(replacement(seams, admission, next, pause.ts_ms))
            }
            ResultOfCheck::Limit(next, _) => {
                learn_latest(seams, &next);
                Wake::Waiting
            }
            ResultOfCheck::Waiting(_) => Wake::Waiting,
            ResultOfCheck::Search(question, refusal) => {
                budget.defer_key_search(question, refusal);
                Wake::Ready(None)
            }
        }));
    }
    let Some(question) = saved else {
        if paused == Some(PauseReason::SpendCheck) {
            let refrozen = run
                .step_spend_question()
                .zip(run.refrozen_auth.as_ref())
                .and_then(|(old, auth)| {
                    serde_json::from_value::<broca_records::record::AuthSelection>(auth.clone())
                        .ok()
                        .map(|auth| (old, auth))
                })
                .is_some_and(|(old, auth)| {
                    old.credential_id()
                        != auth
                            .resolved_credential_id
                            .as_deref()
                            .unwrap_or(&auth.credential_id)
                });
            // A changed credential in the refrozen authorization starts a new question.
            return Ok(Some(if refrozen {
                Wake::Ready(None)
            } else if linked.is_some() {
                Wake::Ended(linked::unconfirmed())
            } else {
                Wake::Waiting
            }));
        }
        return Ok(None);
    };
    let was_paused = paused == Some(PauseReason::SpendCheck);
    let result = if seams.pause_for_auth_at_start.is_some()
        || seams.is_accepting_drain()
        || seams.stop.is_cancelled()
    {
        ResultOfCheck::Waiting(question.started_at_ms())
    } else {
        spend_check::repeat(
            writer,
            budget,
            question,
            &seams.cancel,
            seams.now_ms,
            gate(),
            spend_check::Precheck::Ordinary,
        )
        .await?
    };
    Ok(Some(match result {
        ResultOfCheck::Ready => Wake::Ready(None),
        ResultOfCheck::Waiting(_) if was_paused => Wake::Waiting,
        ResultOfCheck::Waiting(since) => {
            Wake::Replaced(spend_check::pause(&admission.run_id, since))
        }
        ResultOfCheck::Limit(limit, since) => {
            learn_latest(seams, &limit);
            Wake::Replaced(replacement(seams, admission, limit, Some(since)))
        }
        ResultOfCheck::Ended(error, causes) => Wake::ExactEnded(error, causes),
        ResultOfCheck::PayerRefused(error) => Wake::Ended(error),
        ResultOfCheck::PayerWaitInterrupted => Wake::PayerWaitInterrupted,
        ResultOfCheck::Declined(declined) => Wake::Declined(declined),
        ResultOfCheck::Search(_, _) => unreachable!("the dispatch path resumes a key search"),
    }))
}
