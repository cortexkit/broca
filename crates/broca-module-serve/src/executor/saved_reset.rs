//! Routing's answers to a run's account-continuation request that ask to be asked again,
//! because routing is having a saved reset used (see `broca_core::saved_reset_wait`).

use broca_core::saved_reset_wait::{is_waiting, refusal_asks_again_at};
use broca_protocol::error::AccountContinueAnswer;
use broca_session_loop::account_move::Answer;
use cortexkit_role_routing::account_continue::{ContinueHold, ContinueRefusal};

/// The time a hold names for asking again, when it waits for a saved reset.
pub(super) fn hold_asks_again_at(hold: &ContinueHold) -> Option<u64> {
    hold.until_ms.filter(|_| is_waiting(&hold.detail))
}

/// A hold as the run loop acts on it.
pub(super) fn hold<P>(
    answer: AccountContinueAnswer,
    ask_again: Option<u64>,
    refuse_at_limit: bool,
) -> Answer<P> {
    if let Some(end) = answer
        .spend_limit
        .as_deref()
        .and_then(|detail| broca_protocol::SpendDeclined::for_policy(detail, refuse_at_limit))
    {
        return Answer::SpendDeclined(end);
    }
    match ask_again {
        Some(at_ms) => Answer::AskAgain {
            at_ms,
            answer,
            refusal: false,
        },
        None => Answer::Hold(answer),
    }
}

/// A refusal as the run loop acts on it.
pub(super) fn refusal<P>(
    refusal: ContinueRefusal,
    budget: Option<&broca_session_loop::spend_limit::RunBudget>,
    refuse_at_limit: bool,
) -> Answer<P> {
    if broca_protocol::error::spending_placement_changed(
        &refusal.routing_code,
        Some(&refusal.detail),
    ) {
        return Answer::End(Box::new(super::settled_run::placement_changed(budget)));
    }
    if refusal.routing_code == broca_protocol::spend_budget::SPEND_LIMIT_REACHED {
        if let Ok(detail) = serde_json::from_value(refusal.detail.clone()) {
            if let Some(declined) =
                broca_protocol::SpendDeclined::for_policy(&detail, refuse_at_limit)
            {
                return Answer::SpendDeclined(declined);
            }
        }
    }
    let ask_again = refusal_asks_again_at(&refusal.routing_code, &refusal.detail);
    let answer = super::continuation_refusal::answer(refusal);
    match ask_again {
        Some(at_ms) => Answer::AskAgain {
            at_ms,
            answer,
            refusal: true,
        },
        None => Answer::Stay(Some(answer)),
    }
}
