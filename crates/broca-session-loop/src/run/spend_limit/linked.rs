//! A linked chat must not fall through to an ordinary question after a payer refusal.

use super::*;
use broca_core::payer_observation::PayerFailure;
use broca_protocol::SessionScope;
use serde::Deserialize;

use crate::spend_limit::{LinkedReservationError, PayerRefusal};

pub(in crate::run) fn local_error<P, T>(seams: &Seams<'_, P, T>) -> Option<ProviderError> {
    seams
        .account_continue?
        .payer_fence()?
        .check()
        .err()
        .map(PayerFailure::provider_error)
}

pub(in crate::run) async fn finish_locked<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run: &str,
) -> Result<Option<Finished>, LoopError> {
    let Some(error) = local_error(seams) else {
        return Ok(None);
    };
    end_with_error(writer, seams, run, RunFinishReason::Error, &error)
        .await
        .map(Some)
}

pub(in crate::run) fn linked_scope<W: Writer, P, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
) -> Result<Option<SessionScope>, Box<ProviderError>> {
    if let Some(error) = local_error(seams) {
        return Err(Box::new(error));
    }
    let active = seams
        .account_continue
        .and_then(|moves| moves.payer_fence())
        .is_some();
    let owner = &writer.operations().owner;
    let binding = owner.billing_binding();
    if !active {
        return Ok(None);
    }
    if binding.is_some_and(|binding| binding.changed()) {
        return Err(Box::new(PayerFailure::Changed.provider_error()));
    }
    if !binding.is_some_and(|binding| binding.billed_to_parent()) {
        return Ok(None);
    }
    owner
        .scope
        .as_ref()
        .and_then(|scope| SessionScope::deserialize(scope).ok())
        .map(Some)
        .ok_or_else(|| Box::new(PayerFailure::Pending.provider_error()))
}

pub(in crate::run) fn unconfirmed() -> Box<ProviderError> {
    before_send_error(
        "The budget owner did not confirm spending for this step.".into(),
        None,
    )
}

pub(in crate::run) fn check_error(error: LinkedReservationError) -> CheckError {
    match error {
        LinkedReservationError::Writer(error) => CheckError::Read(error.into()),
        LinkedReservationError::Payer(refusal) => {
            let failure = match refusal {
                PayerRefusal::Changed | PayerRefusal::Ordinary => PayerFailure::Changed,
                PayerRefusal::ParentEnded | PayerRefusal::ScopeEnded => PayerFailure::Ended,
                _ => PayerFailure::Pending,
            };
            CheckError::Request(Box::new(failure.provider_error()))
        }
        _ => CheckError::Request(unconfirmed()),
    }
}

pub(in crate::run) fn is_payer_refusal(error: &ProviderError) -> bool {
    crate::payer_handoff::is_local_refusal(error)
        || [
            PayerFailure::Changed,
            PayerFailure::Pending,
            PayerFailure::Ended,
        ]
        .into_iter()
        .any(|failure| error.provider_code.as_deref() == Some(failure.code()))
}

pub(in crate::run) fn wait<'a, P, T>(
    seams: &'a Seams<'_, P, T>,
    budget: &'a RunBudget,
) -> crate::payer_wait::Wait<'a> {
    crate::payer_wait::Wait::new(
        budget.payer_clock(),
        [
            Some(&seams.cancel),
            Some(&seams.stop),
            seams.accepting_drain.as_ref(),
        ],
    )
}

pub(in crate::run) async fn before_question<W: Writer>(
    writer: &mut W,
    scope: &SessionScope,
    source: &crate::spend_limit::BudgetPayerSource,
    wait: &mut crate::payer_wait::Wait<'_>,
    past_pending: bool,
) -> Result<(), CheckError> {
    match wait
        .check(writer, scope, Some(source), (true, past_pending))
        .await
        .map_err(|error| CheckError::Read(error.into()))?
    {
        crate::payer_wait::Outcome::Matched(_) => Ok(()),
        crate::payer_wait::Outcome::Refused(failure) => {
            Err(CheckError::Request(Box::new(failure.provider_error())))
        }
        crate::payer_wait::Outcome::Interrupted => Err(CheckError::PayerWaitInterrupted),
    }
}

pub(in crate::run) fn needs_payer_retry(error: &LinkedReservationError) -> bool {
    matches!(
        error,
        LinkedReservationError::Payer(
            PayerRefusal::ParentPending
                | PayerRefusal::ParentEnded
                | PayerRefusal::ScopeEnded
                | PayerRefusal::Uncertain
                | PayerRefusal::Unverified
                | PayerRefusal::Expired
        )
    )
}

pub(in crate::run) async fn interrupted<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<Finished, LoopError> {
    if seams.cancel.is_cancelled() {
        super::super::finish(writer, seams, &admission.run_id, RunFinishReason::Cancelled).await
    } else {
        super::super::stops::pause_before_batch(writer, seams, admission).await
    }
}

pub(super) async fn wait_for_step<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    scope: &SessionScope,
    budget: &RunBudget,
) -> Result<(), CheckError> {
    before_question(
        writer,
        scope,
        &budget.payer_source(),
        &mut wait(seams, budget),
        false,
    )
    .await
}
