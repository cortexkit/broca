//! Spending outside a chat's turn. A side answer or refresh has its own cost and reservation,
//! even when it uses exactly the credential and prompt of the parent turn.

use std::sync::Arc;

use broca_protocol::spend_budget::{
    CardPolicy, Kind, UnpricedVerdictRequest, Verdict, VerdictRequest,
};
use broca_protocol::{BindIdentity, SessionScope};
use broca_session_loop::spend_limit::{
    check_call, BudgetOwner, BudgetReply, CallQuestion, CallSpendContext, Question, Reservation,
    SpendUnavailable,
};
use tokio::time::Instant;

impl super::LiveLoopExecutor {
    /// Reuse the turn's selection. An older recording without a selection still needs a first
    /// lookup: otherwise a real key can be served without an identity for the spending check.
    /// Neither a refresh nor a fork changes the original turn's recorded configuration.
    pub(super) async fn auth_for_extra_request(
        &self,
        config: &broca_records::record::RunConfig,
        granted_account: Option<&str>,
    ) -> Result<super::AuthResolution, broca_core::RunError> {
        let selection = config.auth_selection.as_ref();
        self.decide_auth_with_account(
            &config.model.provider_module_id,
            selection.map(|selection| selection.credential_id.as_str()),
            selection.and_then(|selection| selection.auth_method.as_deref()),
            selection.and_then(|selection| selection.resolved_credential_id.as_deref()),
            selection.is_none(),
            None,
            None,
            &super::AccountChoice::NotApplicable,
            selection.and_then(|selection| selection.account_decision.as_ref()),
            granted_account,
            false,
            false,
        )
        .await
    }
}

pub(super) enum Blocked {
    Limit,
    Unavailable,
    Check(SpendUnavailable),
}

/// A side question or cache warm can't wait for a person to approve it. Only a known zero
/// cost can skip the check; an unknown price needs an unpriced question.
pub(super) async fn reserve(
    owner: &Arc<dyn BudgetOwner>,
    session: &BindIdentity,
    scope: Option<&SessionScope>,
    request_id: String,
    credential: &str,
    (estimate, must_check): (Option<u64>, bool),
    refresh: bool,
) -> Result<Reservation, Blocked> {
    if estimate == Some(0) && !must_check {
        return Ok(Reservation::without_hold(request_id));
    }
    if owner.writes_spend_checks() {
        let question = match estimate {
            Some(nanos) => CallQuestion::Priced(
                VerdictRequest::new(&request_id, Kind::Model, nanos)
                    .with_credential_id(credential)
                    .with_card(CardPolicy::Never),
            ),
            None => CallQuestion::Unpriced(
                UnpricedVerdictRequest::new(&request_id, Kind::Model)
                    .with_credential_id(credential)
                    .with_card(CardPolicy::Never),
            ),
        };
        let context = if refresh {
            CallSpendContext::default()
        } else {
            CallSpendContext::current()
        };
        let Some((answer, issuer)) = check_call(
            owner.as_ref(),
            Some((session, scope)),
            question,
            &context,
            refresh,
        )
        .await
        .map_err(Blocked::Check)?
        else {
            return Ok(Reservation::without_hold(request_id));
        };
        return match *answer {
            Verdict::Allow { hold_id, .. } => Ok(Reservation::at(
                owner.clone(),
                session.clone(),
                request_id,
                hold_id,
                Some(&issuer),
            )),
            Verdict::Refuse { .. } | Verdict::Pending { .. } => Err(Blocked::Limit),
            _ => Err(Blocked::Check(SpendUnavailable::unconfirmed_placement())),
        };
    }
    let deadline = Instant::now() + owner.bound();
    let ask = async {
        if let Some(nanos) = estimate {
            let request = VerdictRequest::new(&request_id, Kind::Model, nanos)
                .with_credential_id(credential)
                .with_card(CardPolicy::Never);
            owner
                .verdict(session, scope, request, Question::Dispatch, deadline)
                .await
        } else {
            let request = UnpricedVerdictRequest::new(&request_id, Kind::Model)
                .with_credential_id(credential)
                .with_card(CardPolicy::Never);
            owner
                .unpriced_verdict(session, scope, request, Question::Dispatch, deadline)
                .await
                .unwrap_or(BudgetReply::Unavailable)
        }
    };
    let reply = tokio::time::timeout_at(deadline, ask)
        .await
        .unwrap_or_else(|_| {
            owner.verdict_timed_out();
            BudgetReply::Unavailable
        });
    match reply {
        BudgetReply::Removed | BudgetReply::Unavailable => Err(Blocked::Unavailable),
        BudgetReply::Answer(answer) => match *answer {
            Verdict::Allow { hold_id, .. } => Ok(Reservation::new(
                owner.clone(),
                session.clone(),
                request_id,
                hold_id,
            )),
            _ => Err(Blocked::Limit),
        },
    }
}
