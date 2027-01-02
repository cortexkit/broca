use broca_protocol::PauseReason;
use broca_session_loop::spend_limit::ModelDispatch;
use broca_session_store::record::{Record, SpendLimitQuestion};

pub(super) fn recovered(run_id: &str, records: &[(u64, Record)]) -> ModelDispatch {
    let mut have_start = false;
    let mut have_step = false;
    let mut open_step = false;
    let mut prior_uncertain = false;
    let mut parked_before_send = false;
    for (_, record) in records {
        match record {
            Record::Attempt(attempt) if attempt.run_id == run_id => return ModelDispatch::Sent,
            Record::RunStart(start) if start.run_id == run_id => have_start = true,
            Record::StepStart(step) if step.run_id == run_id => {
                prior_uncertain |= open_step;
                parked_before_send = false;
                have_step = true;
                open_step = true;
            }
            Record::Resumed(resumed)
                if resumed.run_id == run_id && !resumed.terminal_batch.unwrap_or(false) =>
            {
                // A new executor can make another model request. Its pause cannot account for an earlier
                // crash with a step already in progress.
                prior_uncertain |= !parked_before_send;
                parked_before_send = false;
            }
            Record::StepEnd(step) if step.run_id == run_id => {
                prior_uncertain = true;
                parked_before_send = false;
                open_step = false;
            }
            Record::Pause(pause) if pause.run_id == run_id => {
                parked_before_send = match pause.reason {
                    PauseReason::SpendLimit => pause.spend_limit.as_ref().is_some_and(|limit| {
                        matches!(
                            limit.question,
                            SpendLimitQuestion::BudgetOwner | SpendLimitQuestion::RoutingAdmission
                        )
                    }),
                    PauseReason::SpendCheck => {
                        pause.spend_limit.is_none()
                            && pause.routing_admission.is_none()
                            && pause.account_limit.is_none()
                            && pause.error.is_none()
                    }
                    PauseReason::SpendingUnsettled => true,
                    // Sign-in can also fail after a provider call. Only a wait before the
                    // first step rules that out without needing the provider's attempt.
                    PauseReason::AuthRequired => !have_step,
                    _ => false,
                };
                if parked_before_send {
                    open_step = false;
                }
            }
            _ => {}
        }
    }
    if have_start && parked_before_send && !prior_uncertain {
        ModelDispatch::NothingSent
    } else {
        // A step start and its attempt can both be missing from the recovered tail. Only
        // a synced, pre-send pause proves the turn never handed off a model request.
        ModelDispatch::Unknown
    }
}

#[cfg(test)]
mod tests;
