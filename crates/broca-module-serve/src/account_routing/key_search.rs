use broca_protocol::json::Json;
use broca_records::record::ConversationKeySource;
use broca_session_store::record::{InvalidRoutingAdmission, KeySearchLimit, RoutingAdmission};
use cortexkit_role_routing::capabilities::ACCOUNT_FOR_OTHER_KEY;

use super::{
    account_for_params, classify_reply, receipt_time_ms, AccountForOutcome, AccountForRequest,
    ErrorBodyView, RoutingClient, ACCOUNT_FOR_OP, ADMISSION_BUDGET, SPEND_LIMIT_REACHED,
};
use serde_json::{json, Value};

#[cfg(test)]
mod tests;
#[cfg(all(debug_assertions, feature = "test-hooks"))]
mod trial_cut;

/// A provisional routing grant or a complete answer to the search for another key.
pub enum OtherKeyAnswer {
    Chosen(Box<AccountForOutcome>),
    NoOtherKey { keys_exhausted: bool },
    WiderLimit(Json),
    Waiting,
    Refused(Box<AccountForOutcome>),
}

pub fn other_key_question(
    request: &AccountForRequest<'_>,
    current: &str,
    limited: &[KeySearchLimit],
    source: &ConversationKeySource,
) -> Result<RoutingAdmission, InvalidRoutingAdmission> {
    let mut params = account_for_params(request);
    let members = params
        .as_object_mut()
        .expect("admission parameters are an object");
    for field in [
        "caller",
        "head_turn",
        "warm_credential",
        "requested_account",
    ] {
        members.remove(field);
    }
    members.insert("card".into(), json!("never"));
    members.insert(
        "other_key".into(),
        json!({
            "admission_id": current,
            "limited_keys": limited.iter().map(|limit| &limit.credential_id).collect::<Vec<_>>(),
        }),
    );
    RoutingAdmission::for_key_search(json!({
        "auth_method": "apikey",
        "conversation_key_source": source,
        "params": params,
    }))
}

impl RoutingClient {
    pub fn serves_other_key(&self) -> bool {
        use crate::routing_capabilities::CapabilitySupport;
        use futures::FutureExt;

        match self.capability(ACCOUNT_FOR_OTHER_KEY).now_or_never() {
            Some(CapabilitySupport::Declared) => true,
            Some(_) => false,
            None => {
                // A step can use the description already received, but cannot wait for one.
                let transport = self.transport.clone();
                tokio::spawn(async move { transport.capability(ACCOUNT_FOR_OTHER_KEY).await });
                false
            }
        }
    }

    pub async fn confirm_key_search_observation(&self, params: &Value) -> bool {
        matches!(self.observe_directly(params).await, super::Direct::Answered)
    }

    pub async fn ask_for_other_key(&self, question: &RoutingAdmission) -> OtherKeyAnswer {
        let Ok(question) = question.validated_key_search() else {
            return OtherKeyAnswer::Waiting;
        };
        let params = question.params_json();
        let body = serde_json::to_vec(&json!({"method": ACCOUNT_FOR_OP, "params": params}))
            .expect("an admission parameter object encodes as JSON");
        let started = std::sync::atomic::AtomicBool::new(false);
        let reply = self
            .transport
            .request_where_declared(body, &[ACCOUNT_FOR_OTHER_KEY], &started);
        let reply = tokio::time::timeout(ADMISSION_BUDGET, reply);
        #[cfg(all(debug_assertions, feature = "test-hooks"))]
        let reply = trial_cut::after_enqueue(&started, reply);
        let Ok(Some(Ok(reply))) = reply.await else {
            return OtherKeyAnswer::Waiting;
        };
        decode_other_key(reply, &params)
    }
}

impl super::RunReporter {
    pub fn key_search_replaced(&self, selection: &broca_records::record::AuthSelection) {
        let Some(admission_id) = selection
            .account_decision
            .as_ref()
            .and_then(|d| d.admission_id.clone())
        else {
            return;
        };
        let _ = self.tx.send(super::ReportEvent::Replaced {
            admission_id,
            served: super::ServedOn {
                credential_id: selection.credential_id.clone(),
                account: super::payment_refusal::account_for_report(selection),
            },
        });
    }
}

fn decode_other_key(reply: Result<Vec<u8>, Vec<u8>>, params: &Value) -> OtherKeyAnswer {
    if let Err(bytes) = &reply {
        let Ok(error) = serde_json::from_slice::<ErrorBodyView>(bytes) else {
            return OtherKeyAnswer::Waiting;
        };
        let detail = error.detail.as_ref().unwrap_or(&Value::Null);
        match error.code.as_str() {
            "no_other_key" => {
                return OtherKeyAnswer::NoOtherKey {
                    keys_exhausted: detail.get("keys_exhausted") == Some(&Value::Bool(true)),
                };
            }
            // Routing 0.1.6–0.1.9 refuse an other-key lookup if the current admission was made
            // without a decision. A restriction belonging to a decision is still a real error.
            "invalid_request"
                if params.get("decision_id").is_none()
                    && detail["field"] == "other_key.admission_id" =>
            {
                return OtherKeyAnswer::NoOtherKey {
                    keys_exhausted: false,
                };
            }
            SPEND_LIMIT_REACHED => {
                let limit = &detail["limit"];
                return if serde_json::from_value::<broca_protocol::spend_budget::SpendLimit>(
                    limit.clone(),
                )
                .is_ok()
                    && limit["reason"] != "totals_unsynced"
                {
                    OtherKeyAnswer::WiderLimit(limit.clone().into())
                } else {
                    OtherKeyAnswer::Waiting
                };
            }
            "spend_check_unavailable" | "spending_unsettled" => return OtherKeyAnswer::Waiting,
            _ => {}
        }
    }
    if let Ok(bytes) = &reply {
        let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
            return OtherKeyAnswer::Waiting;
        };
        let result = &value["result"];
        let account = &result["account"];
        let was_offered = params["candidates"]["accounts"]
            .as_array()
            .is_some_and(|candidates| {
                candidates.iter().any(|candidate| {
                    candidate["credential_id"] == account["credential_id"]
                        && candidate["account_id"] == account["account_id"]
                })
            });
        let was_limited = params["other_key"]["limited_keys"]
            .as_array()
            .is_some_and(|keys| keys.contains(&account["credential_id"]));
        if result["admission"]["id"] != params["admission_id"]
            || account["provider"] != params["provider"]
            || account["method"] != "apikey"
            || !was_offered
            || was_limited
            || result
                .get("budget_hold")
                .filter(|hold| !hold.is_null())
                .is_some_and(|hold| {
                    serde_json::from_value::<super::BudgetHold>(hold.clone()).map_or(true, |hold| {
                        hold.hold_id.is_empty() || hold.owner.as_deref().is_none_or(str::is_empty)
                    })
                })
        {
            return OtherKeyAnswer::Waiting;
        }
    }
    match classify_reply(reply, receipt_time_ms(), false, None) {
        answer @ AccountForOutcome::Chosen { .. } => {
            let AccountForOutcome::Chosen {
                service_tier_chosen,
                ..
            } = &answer
            else {
                unreachable!()
            };
            if let Err(refusal) = super::tier::check_answer(params, service_tier_chosen.as_deref())
            {
                OtherKeyAnswer::Refused(Box::new(AccountForOutcome::TierRefused(refusal)))
            } else {
                OtherKeyAnswer::Chosen(Box::new(answer))
            }
        }
        AccountForOutcome::Unreachable(_) | AccountForOutcome::NoDecisionWithinBudget => {
            OtherKeyAnswer::Waiting
        }
        answer => OtherKeyAnswer::Refused(Box::new(answer)),
    }
}
