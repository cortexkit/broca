//! Whether a refusal fallback may be sent at all. A fallback is another paid request, to another
//! model: it needs its own current price for the service level it was frozen at, and its own
//! reservation. One that has neither is not sent, and the run's own model stays usable.
//!
//! Renders recorded before runs stored their service level are not checked here. They keep
//! sending as they always did.

use super::*;
mod paid_extras;
use crate::account_move::Sending;
use broca_core::provider::BeforeAttempt;

mod linked;

fn fallback_render<'a>(admission: &'a Admission, model: &ModelHandle) -> Option<&'a Value> {
    crate::refusal::frozen_fallbacks(&admission.render_config)
        .find_map(|(fallback, render)| (fallback == *model).then_some(render))
}

/// What to ask before each attempt at the step: about the run's own model, or about the fallback
/// `routed` when the step goes there.
pub(super) fn before_attempt<P, T>(
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    selection: Option<&broca_records::record::AuthSelection>,
    routed: Option<&ModelHandle>,
) -> Option<Arc<dyn BeforeAttempt>> {
    let accounts = seams.account_continue?;
    let render = match routed {
        Some(model) => fallback_render(admission, model)?,
        None => &admission.render_config,
    };
    accounts.before_attempt(&Sending {
        admission,
        selection,
        model: routed.unwrap_or(&admission.model),
        render,
    })
}

/// The spending service this run asks and the sign-in it pays with, when that sign-in is billed
/// for what it uses.
fn spending<'a, P, T>(
    seams: &'a Seams<'_, P, T>,
    admission: &'a Admission,
    budget: Option<&'a crate::spend_limit::RunBudget>,
) -> Option<(
    &'a crate::spend_limit::RunBudget,
    &'a broca_records::record::AuthSelection,
)> {
    let budget = budget?;
    let selection = run_selection(seams, admission)?;
    budget.needs_check(selection).then_some((budget, selection))
}

/// The frozen fallbacks that can't be sent now at the level they were frozen at.
pub(super) async fn blocked<W: Writer, P, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Vec<ModelHandle> {
    let budget = seams
        .account_continue
        .and_then(|accounts| accounts.spend_budget());
    if !spend_limit::usable_placement(writer, budget) {
        return crate::refusal::frozen_fallbacks(&admission.render_config)
            .map(|(model, _)| model)
            .collect();
    }
    let checks: Vec<_> = crate::refusal::frozen_fallbacks(&admission.render_config)
        .filter_map(|(model, _)| {
            let selection = run_selection(seams, admission);
            let check = before_attempt(seams, admission, selection, Some(&model))?;
            Some((model, check))
        })
        .collect();
    let mut blocked = Vec::new();
    if let Some((budget, _)) = spending(seams, admission, budget)
        .filter(|(_, selection)| !crate::paid_extras::marked(selection))
    {
        let unpriced = crate::refusal::frozen_fallbacks(&admission.render_config)
            .filter(|(_, render)| broca_protocol::frozen_applied_service_tier(render).is_some())
            .filter(|(model, render)| {
                !spend_limit::Priced::fallback(admission, model, render).has_price(budget)
            });
        blocked.extend(unpriced.map(|(model, _)| model));
        // With no spending service on this computer, nothing needs the price.
        if !blocked.is_empty() && budget.owner_removed().await {
            blocked.clear();
        }
    }
    for (model, check) in checks {
        if let Err(error) = check.check().await {
            tracing::info!(target: "broca::refusal_fallback", run_id = %admission.run_id,
                fallback = %model.model_id, error = %error.message,
                "a refusal fallback can't be sent at its service level");
            blocked.push(model);
        }
    }
    blocked
}

/// One send of a refused step to a fallback, inside that same step.
pub(super) struct FallbackSend<'a> {
    pub step: u64,
    /// Which fallback send of the step this is, from 1. It names the reservation, so the same
    /// send must count the same again after a restart.
    pub nth: u32,
    pub model: &'a ModelHandle,
    /// The prompt tokens the provider measured on the refused request.
    pub prompt_tokens: u64,
    /// The refusal came with a credit, so the provider bills this prompt as a cache read.
    pub credited: bool,
}

pub(super) enum Withheld {
    Payer(Box<ProviderError>),
    Interrupted,
}

impl Withheld {
    pub(super) fn step_failure<P, T>(
        self,
        seams: &Seams<'_, P, T>,
        retries: u32,
    ) -> super::StepFailure {
        match self {
            Self::Payer(error) => super::StepFailure::Error(error, retries, None),
            Self::Interrupted if seams.cancel.is_cancelled() => super::StepFailure::Cancelled,
            Self::Interrupted => super::StepFailure::Restarted,
        }
    }
}

impl FallbackSend<'_> {
    pub async fn check<W: Writer, P: Provider, T>(
        &self,
        writer: &mut W,
        seams: &Seams<'_, P, T>,
        admission: &Admission,
        opts: &CallOptions,
    ) -> Result<Result<bool, Withheld>, LoopError> {
        let scope = match spend_limit::linked::linked_scope(writer, seams) {
            Ok(Some(scope)) => scope,
            Ok(None) => {
                let allowed = self.allowed(writer, seams, admission, opts).await;
                return Ok(spend_limit::linked::local_error(seams)
                    .map(|error| Withheld::Payer(Box::new(error)))
                    .map_or(Ok(allowed), Err));
            }
            Err(error) => return Ok(Err(Withheld::Payer(error))),
        };
        self.linked(writer, seams, admission, opts, &scope).await
    }

    /// Whether the fallback may be sent: its price is still there, and the spending service, when
    /// it applies to this sign-in, reserved its cost. A refused spend never pauses the run, since
    /// the model's own refusal is an answer already.
    pub async fn allowed<W: Writer, P: Provider, T>(
        &self,
        writer: &W,
        seams: &Seams<'_, P, T>,
        admission: &Admission,
        opts: &CallOptions,
    ) -> bool {
        let budget = seams
            .account_continue
            .and_then(|accounts| accounts.spend_budget());
        if !spend_limit::usable_placement(writer, budget) {
            return false;
        }
        let selection = run_selection(seams, admission);
        let credits = selection.is_some_and(crate::paid_extras::marked);
        let Some(render) = fallback_render(admission, self.model).filter(|render| {
            credits || broca_protocol::frozen_applied_service_tier(render).is_some()
        }) else {
            return true;
        };
        let refuse = |why: &str| {
            tracing::info!(target: "broca::refusal_fallback", run_id = %admission.run_id,
                fallback = %self.model.model_id, why,
                "the refusal fallback was not sent; the refusal stands");
            false
        };
        if let Some(check) = before_attempt(seams, admission, selection, Some(self.model)) {
            if let Err(error) = check.check().await {
                return refuse(&error.message);
            }
        }
        let Some((budget, selection)) = spending(seams, admission, budget) else {
            return true;
        };
        let last = run_state(writer).last_step_usage;
        let output = last
            .and_then(|usage| usage.output_tokens)
            .unwrap_or_else(|| spend_limit::output_estimate(seams.provider, opts));
        let estimate = self.estimate(
            admission,
            render,
            budget,
            selection,
            (seams.now_ms)(),
            (output, last),
        );
        if estimate.is_none() && !credits {
            return budget.owner_removed().await || refuse("its model has no usable price");
        }
        budget
            .reserve_fallback(
                admission.send.scope.as_ref(),
                &admission.run_id,
                self.step,
                self.nth,
                selection,
                estimate,
            )
            .await
            || refuse("the spending limit has no room for it")
    }
}

/// The single fallback `target` a refused step may be sent again to, or `None` to keep the
/// refusal as the step's answer.
pub(super) async fn allowed_resend<W: Writer, P: Provider, T>(
    target: Option<ModelHandle>,
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    (step_id, refused): (u64, &Step),
    opts: &CallOptions,
) -> Result<Result<Option<ModelHandle>, Withheld>, LoopError> {
    let Some(target) = target else {
        return Ok(Ok(None));
    };
    // Without a measured prompt, use its size, keeping native media out of the byte estimate.
    let prompt_tokens = refused.usage.fill_tokens().unwrap_or_else(|| {
        seams
            .provider
            .media_input_tokens(opts)
            .unwrap_or_else(|| {
                seams
                    .provider
                    .request_len(opts)
                    .map(|bytes| bytes as u64 / 4)
            })
            .unwrap_or(0)
    });
    let send = FallbackSend {
        step: step_id,
        nth: 1,
        model: &target,
        prompt_tokens,
        credited: false,
    };
    Ok(send
        .check(writer, seams, admission, opts)
        .await?
        .map(|allowed| allowed.then_some(target)))
}

/// How many attempts at a fallback step `step_id` already recorded. The next fallback send of
/// the step counts on from there, before and after a restart alike.
pub(super) fn recorded_sends(records: &[(u64, Record)], run_id: &str, step_id: u64) -> u32 {
    let sends = records.iter().filter(|(_, record)| {
        matches!(record, Record::Attempt(attempt)
        if attempt.run_id == run_id
            && attempt.step_id == step_id
            && attempt.telemetry.as_ref().is_some_and(|telemetry| {
                telemetry.parse().get("routed_model").is_some_and(|model| !model.is_null())
            }))
    });
    u32::try_from(sends.count()).unwrap_or(u32::MAX)
}
