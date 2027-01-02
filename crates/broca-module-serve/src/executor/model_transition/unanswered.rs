use super::*;
use broca_module_serve::account_routing::AccountForOutcome;
use broca_session_store::record::ValidatedAccountQuestion;

pub(in crate::executor) async fn release_unanswered(
    executor: &LiveLoopExecutor,
    session: &BindIdentity,
    question: ValidatedAccountQuestion,
) -> bool {
    let Some(client) = &executor.routing else {
        return false;
    };
    let routing = client.for_session(&executor.plane, session, question.scope.as_ref());
    if question.scope.is_some() && matches!(routing, Cow::Borrowed(_)) {
        return false;
    }
    let id = &question.admission.params.admission_id;
    match routing.account_for_abandoned(&question.admission).await {
        AccountForOutcome::Chosen {
            budget_hold: Some(hold),
            ..
        } => {
            let Some(owner) = &executor.spend_budget else {
                return false;
            };
            if !owner
                .release_unused_at(id, &hold.hold_id, hold.owner())
                .await
            {
                return false;
            }
        }
        AccountForOutcome::Chosen {
            budget_hold: None, ..
        }
        | AccountForOutcome::Refused(_)
        | AccountForOutcome::AuthRequired { .. }
        | AccountForOutcome::SelectionDisabled { .. }
        | AccountForOutcome::CatalogWithdrawn => {}
        _ => {
            // Routing may have placed the hold without delivering its answer.
            // Leave the admission open for another replay rather than claiming
            // the hold was returned. If unreachable, it has its own expiry.
            return false;
        }
    }
    routing.release_answered_with_retry(id).await
}
