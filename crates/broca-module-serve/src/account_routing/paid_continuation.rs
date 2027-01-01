use broca_protocol::error::BILLING_EXHAUSTED;
use broca_session_loop::account_move::Wall;
use cortexkit_role_routing::{
    account_continue::ContinueRequest,
    capabilities::{ACCOUNT_CONTINUE_BILLING, ACCOUNT_HEAD_TURN},
};

use super::{continue_request, credential_refused_body, RoutingClient};

pub fn paid_continue_request(wall: &Wall<'_>, hold_seq: Option<u64>) -> Option<ContinueRequest> {
    if wall.limit_window != BILLING_EXHAUSTED {
        return None;
    }
    let mut request = continue_request(wall)?;
    if let Some(seq) = hold_seq {
        request.selection_id.push_str(&format!("-after-{seq}"));
    }
    Some(request)
}

pub(super) fn is_paid(request: &ContinueRequest) -> bool {
    request.exhausted.limit_window == BILLING_EXHAUSTED
}

pub(super) fn require(
    request: &ContinueRequest,
    card_never: bool,
    declarations: &mut Vec<&'static str>,
) {
    if card_never || is_paid(request) {
        declarations.push(ACCOUNT_CONTINUE_BILLING);
    }
    if card_never {
        declarations.push(cortexkit_role_routing::capabilities::ACCOUNT_FOR_CARD);
    }
    // A paid retry must send the same bytes under the same id, even if a different route
    // no longer declares support for the head-turn hint.
    if is_paid(request) && request.head_turn {
        declarations.push(ACCOUNT_HEAD_TURN);
    }
}

impl RoutingClient {
    pub async fn report_prepaid_wall(&self, id: &str, wall: &Wall<'_>) {
        let Some(admission) = wall
            .selection
            .account_decision
            .as_ref()
            .and_then(|decision| decision.admission_id.as_deref())
        else {
            return;
        };
        let mut observation = credential_refused_body(
            id,
            admission,
            Some(wall.credential_id),
            Some(BILLING_EXHAUSTED),
        );
        observation["observed_at_ms"] = serde_json::json!(wall.observed_at_ms);
        observation["served_account_id"] = serde_json::json!(wall.account);
        self.observe(observation).await;
    }
}
