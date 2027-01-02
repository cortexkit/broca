//! Replays an admission routing refused at a spending limit, once the person approved the spend.
//!
//! The run's spending pause keeps the exact `route.account_for` params broca sent when routing
//! refused, after the optional members the router of the time didn't declare were removed.
//! Routing recognizes a pending request by its admission id and identical body, so the replay
//! sends those params unchanged: nothing is negotiated again, whatever the router declares now.
//! The deadline and reply parsing are an ordinary admission's. A request that names a service
//! tier gets an ordinary admission's tier check. One that names none, because the router of the
//! time took no tier, is approved at Standard unless its decision id fixed a level, since the
//! run may have frozen a faster level than routing ever approved (see [`tierless_level`]).
//! Routing's answer must name an account broca offered then and still offers now under the same
//! rule; anything else leaves the run waiting on its pause.

use super::*;
use broca_module::executor::{same_waiting_limit, AdmissionRepeat, WaitingAdmission};
use broca_protocol::SpendLimitReachedExt;
use broca_session_store::record::ValidatedRoutingAdmission;

impl RoutingClient {
    /// Repeat the admission check; only the ordinary wake chooses a sign-in or calls the model.
    pub async fn repeat_waiting_admission(
        &self,
        question: &WaitingAdmission,
        stop: &tokio_util::sync::CancellationToken,
    ) -> AdmissionRepeat {
        if !same_scope(&Ok(question.started_scope.clone()), question.scope.as_ref()) {
            return AdmissionRepeat::Unanswered;
        }
        let params = question.saved.params_json();
        let Ok(body) = account_for_body(&params) else {
            return AdmissionRepeat::Changed;
        };
        if stop.is_cancelled() {
            return AdmissionRepeat::Unanswered;
        }
        // Once sent, receive the bounded reply even after Stop. The actor can then release
        // a grant that arrived too late, rather than releasing an admission never granted.
        let reply = tokio::time::timeout(
            ADMISSION_BUDGET,
            self.request_with_card_policy(body, params.get("card").is_some()),
        )
        .await;
        match reply {
            Ok(Ok(reply)) => waiting_admission_answer(reply, question),
            Ok(Err(_)) | Err(_) => AdmissionRepeat::Unanswered,
        }
    }

    /// Recover a reservation from a saved Ask that will not be used. The
    /// original offer still binds the answer; current eligibility and tier
    /// checks only govern sending a provider request, not giving back a hold.
    pub async fn account_for_abandoned(
        &self,
        saved: &ValidatedRoutingAdmission,
    ) -> AccountForOutcome {
        let check = |result: &Value| {
            let end = approves(result, saved)?;
            let account = &result["account"];
            let offered = saved_candidates(saved);
            if offered.offers_for_method(
                account["account_id"].as_str().unwrap_or_default(),
                account["credential_id"].as_str().unwrap_or_default(),
                saved.auth_method,
            ) {
                Ok(end)
            } else {
                Err("the approval names an account the saved admission did not offer")
            }
        };
        self.send_account_for(
            &saved.params_json(),
            tokio::time::Instant::now() + ADMISSION_BUDGET,
            true,
            Some(&check),
        )
        .await
        .0
    }

    /// Sends exactly the recorded params under the supplied deadline. Returns the checked
    /// outcome and, only for a grant, the exclusive end of the right to start in epoch
    /// milliseconds. Callers must check for a deadline that has already passed before calling,
    /// and decide how to use the returned grant times.
    pub(super) async fn account_for_saved(
        &self,
        saved: &ValidatedRoutingAdmission,
        deadline: tokio::time::Instant,
    ) -> (AccountForOutcome, Option<u64>) {
        let params = saved.params_json();
        let check = |result: &Value| approves(result, saved);
        if saved.params.service_tier.is_some() {
            return self
                .send_account_for(&params, deadline, false, Some(&check))
                .await;
        }
        // Keep the answer's level unchecked here, as a pinned admission does, and apply the
        // tierless rule to it below.
        let (mut outcome, admission_end) = self
            .send_account_for(&params, deadline, true, Some(&check))
            .await;
        if let AccountForOutcome::Chosen {
            service_tier_chosen,
            ..
        } = &mut outcome
        {
            match tierless_level(
                service_tier_chosen.as_deref(),
                saved.params.decision_id.is_some(),
            ) {
                Some(level) => *service_tier_chosen = Some(level),
                None => {
                    return (
                        AccountForOutcome::TierRefused(TierRefusal::Answer {
                            asked: None,
                            chosen: service_tier_chosen.take(),
                        }),
                        None,
                    )
                }
            }
        }
        (outcome, admission_end)
    }
}

/// Whether the run's current route still names the scope it started under. An unscoped run
/// stays unscoped; a scoped one keeps its owner and identity, and may use a later epoch the
/// owner has since been authorized for.
pub fn same_scope(
    started: &Result<Option<SessionScope>, ()>,
    current: Option<&SessionScope>,
) -> bool {
    match (started, current) {
        (Ok(None), None) => true,
        (Ok(Some(started)), Some(current)) => {
            current.scope_epoch >= started.scope_epoch
                && SessionScope {
                    scope_epoch: current.scope_epoch,
                    ..started.clone()
                } == *current
        }
        _ => false,
    }
}

fn waiting_admission_answer(
    reply: Result<Vec<u8>, Vec<u8>>,
    question: &WaitingAdmission,
) -> AdmissionRepeat {
    match reply {
        Ok(body) => {
            let result = serde_json::from_slice::<Value>(&body).ok();
            if result.as_ref().is_some_and(|body| {
                body["result"]["admission"]["id"].as_str()
                    == Some(&question.saved.params.admission_id)
                    && body["result"]["account"].is_object()
            }) {
                AdmissionRepeat::Granted
            } else {
                AdmissionRepeat::Changed
            }
        }
        Err(body) => {
            let Ok(error) = serde_json::from_slice::<ErrorBodyView>(&body) else {
                return AdmissionRepeat::Changed;
            };
            if is_message_plane_code(&error.code) {
                return AdmissionRepeat::Unanswered;
            }
            if error.code == SPEND_LIMIT_REACHED {
                if let Some(limit) = error.detail.and_then(|detail| {
                    serde_json::from_value::<broca_protocol::SpendLimitReached>(detail).ok()
                }) {
                    if limit.declined() {
                        if limit.card_id.is_some() && limit.card_id == question.baseline.card_id {
                            return AdmissionRepeat::Declined(body);
                        }
                    } else if same_waiting_limit(&question.baseline, &limit) {
                        return AdmissionRepeat::SameLimit;
                    }
                }
            }
            AdmissionRepeat::Changed
        }
    }
}

/// Consume the terminal refusal from this wake, through the ordinary Routing reply decoder.
pub fn take_saved_admission_decline(
    saved: &ValidatedRoutingAdmission,
    pause_seq: u64,
    budget: &broca_session_loop::spend_limit::RunBudget,
) -> Option<ChoiceRefusal> {
    let reply = budget.take_routing_decline(pause_seq, &saved.params_json())?;
    match classify_account_for_reply(Err(reply)) {
        AccountForOutcome::Refused(refusal) => Some(ChoiceRefusal::Refused(refusal)),
        _ => None,
    }
}

/// The level approved for a saved request that named no service tier, or `None` when the answer
/// isn't allowed. Without a decision id nothing asked for more than Standard, so an omitted level
/// is Standard and any other is refused. A decision id may have fixed a level, which the answer
/// then names (omitted means Standard); the caller requires it to equal the level the run froze.
fn tierless_level(chosen: Option<&str>, decided: bool) -> Option<String> {
    let level = chosen.unwrap_or("standard");
    let known = || cortexkit_role_routing::service_tier::ServiceTier::parse(level).is_some();
    (level == "standard" || (decided && known())).then(|| level.to_owned())
}

/// Whether a successful `route.account_for` result approves exactly the saved request. It must
/// have the contract's answer shape, name the request's admission id and provider, the saved
/// sign-in method, and the request's `decision_id` when it carried one. Optional members may be
/// absent, but one that is present and invalid is never read as absent. Open-ended strings such
/// as the admission state and reason code are not checked. The reasons name fields only, never
/// their values.
fn approves(result: &Value, saved: &ValidatedRoutingAdmission) -> Result<u64, &'static str> {
    has_answer_shape(result)?;
    let answer: cortexkit_role_routing::account::AccountForAnswer =
        serde_json::from_value(result.clone())
            .map_err(|_| "the approval does not have the answer's shape")?;
    let params = &saved.params;
    if answer
        .limits
        .as_ref()
        .is_some_and(|limits| !limits.well_formed())
    {
        Err("the approval's limits are not well formed")
    } else if answer
        .budget_hold
        .as_ref()
        .is_some_and(|hold| hold.hold_id.trim().is_empty())
    {
        Err("the approval's budget hold has a blank id")
    } else if answer.admission.id != params.admission_id {
        Err("the approval names another admission")
    } else if answer.account.provider != params.provider {
        Err("the approval names another provider")
    } else if answer.account.method != saved.auth_method.as_token() {
        Err("the approval names another sign-in method")
    } else if params
        .decision_id
        .as_ref()
        .is_some_and(|decision| *decision != answer.reason.decision_id)
    {
        Err("the approval names another decision")
    } else {
        Ok(answer.pin.admission_valid_until_ms)
    }
}

/// The JSON shapes the typed decode doesn't enforce on its own: serde fills a struct from an
/// array as readily as from an object, and reads an explicit null as an omitted optional. Every
/// object member of the answer must be an object, and no optional member, nor any member
/// within the limits or budget hold, may be null in place of being left out.
fn has_answer_shape(result: &Value) -> Result<(), &'static str> {
    let object = |value: Option<&Value>| value.is_some_and(Value::is_object);
    if !result.is_object()
        || !["admission", "account", "pin", "reason"]
            .iter()
            .all(|member| object(result.get(member)))
    {
        return Err("the approval does not have the answer's shape");
    }
    if ["limits", "budget_hold", "service_tier_chosen"]
        .iter()
        .any(|member| result.get(member).is_some_and(Value::is_null))
    {
        return Err("the approval has a null optional member");
    }
    if let Some(limits) = result.get("limits") {
        let source = limits.get("source");
        if !limits.is_object()
            || !object(source)
            || ["context_tokens", "output_tokens"].iter().any(|member| {
                source
                    .and_then(|source| source.get(member))
                    .is_some_and(|entry| !entry.is_object())
            })
            || has_null(limits)
        {
            return Err("the approval's limits do not have their shape");
        }
    }
    if let Some(hold) = result.get("budget_hold") {
        if !hold.is_object() || has_null(hold) {
            return Err("the approval's budget hold does not have its shape");
        }
    }
    Ok(())
}

fn saved_candidates(saved: &ValidatedRoutingAdmission) -> Candidates {
    let candidates = &saved.params.candidates;
    Candidates {
        view_digest: candidates.view_digest.clone(),
        accounts: candidates
            .accounts
            .iter()
            .map(|account| Candidate {
                account_id: account.account_id.clone(),
                credential_id: account.credential_id.clone(),
            })
            .collect(),
    }
}

fn has_null(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::Object(members) => members.values().any(has_null),
        Value::Array(items) => items.iter().any(has_null),
        _ => false,
    }
}

/// Sends a saved admission's params again and checks routing's answer against both the saved
/// offer and the credentials broca can offer when the answer arrives. Everything
/// sent and checked comes from `saved`, which only the session store's validator constructs. A
/// choice is `AccountChoice::Routed`; every other answer is an error, so the caller never falls
/// back to a static or earlier credential.
pub async fn replay_saved_admission(
    client: &RoutingClient,
    saved: &ValidatedRoutingAdmission,
    listing: &ListingCache,
    catalog_serves: &(dyn Fn(&str) -> bool + Send + Sync),
    budget: Option<&broca_session_loop::spend_limit::RunBudget>,
) -> Result<AccountChoice, ChoiceRefusal> {
    replay_saved_admission_with_end(client, saved, listing, catalog_serves, budget)
        .await
        .map(|(choice, _)| choice)
}

/// Replay a question for a first send that still needs a writer barrier.
pub async fn replay_saved_admission_with_end(
    client: &RoutingClient,
    saved: &ValidatedRoutingAdmission,
    listing: &ListingCache,
    catalog_serves: &(dyn Fn(&str) -> bool + Send + Sync),
    budget: Option<&broca_session_loop::spend_limit::RunBudget>,
) -> Result<(AccountChoice, Option<u64>), ChoiceRefusal> {
    let method = saved.auth_method;
    let params = &saved.params;
    let provider = params.provider.as_str();
    let offered = saved_candidates(saved);
    let run_id = params.admission_id.as_str();
    let deadline = tokio::time::Instant::now() + ADMISSION_BUDGET;
    let (outcome, admission_end) = client.account_for_saved(saved, deadline).await;
    match outcome {
        AccountForOutcome::Chosen {
            account_id,
            credential_id,
            method: answered_method,
            decision_id,
            service_tier_chosen,
            budget_hold,
            paid_credits,
            limits,
        } => {
            let original_pick = offered.offers_for_method(&account_id, &credential_id, method)
                && (!matches!(method, AuthMethod::ApiKey | AuthMethod::Gateway)
                    || answered_method.as_deref() == Some(method.as_token()));
            let still_eligible = listing.get().is_some_and(|(current, stale)| {
                if stale {
                    return false;
                }
                let eligible = match saved.pinned_credential_id.as_deref() {
                    Some(pinned) => Candidates::pinned(&current, method, pinned),
                    None if method == AuthMethod::ApiKey => {
                        Candidates::api_keys(&current, provider, catalog_serves)
                    }
                    None if method == AuthMethod::Gateway => {
                        Candidates::gateway_keys(&current, provider)
                    }
                    None => Candidates::from_listing(&current, method, provider),
                };
                eligible.offers_for_method(&account_id, &credential_id, method)
            });
            if !original_pick || !still_eligible {
                // Routing can reserve spending for a login that has since disappeared. The
                // run still owns that reservation, but never one for a login it didn't offer.
                if let (true, Some(budget), Some(hold)) = (original_pick, budget, budget_hold) {
                    budget.learn_routed_hold(hold.hold_id.clone(), hold.owner());
                }
                client.counters.bump("invalid_pick");
                tracing::warn!(
                    target: "accounts",
                    run_id,
                    "routing approved an account the saved admission did not offer, or broca no \
                     longer offers; the run keeps waiting on its spending pause"
                );
                return Err(ChoiceRefusal::Unavailable(
                    RoutingUnavailable::invalid_pick(),
                ));
            }
            client.counters.bump("routed");
            let mut decision = decision(
                ACCOUNT_DECISION_ROUTED,
                Some(params.admission_id.clone()),
                decision_id,
            );
            decision.conversation_key = Some(params.conversation_key.clone());
            decision.conversation_key_source = Some(saved.conversation_key_source.clone());
            decision.paid_credits = paid_credits.then_some(PaidCredits);
            let choice = AccountChoice::Routed {
                account_id,
                credential_id,
                method,
                decision,
                admission_valid_until_ms: admission_end.filter(|_| params.decision_id.is_some()),
                view_digest: offered.view_digest,
                service_tier_chosen,
                budget_hold: budget_hold
                    .map(|hold| Box::new(RoutedBudgetHold::from_saved(hold, params))),
                limits,
            };
            Ok((choice, admission_end))
        }
        AccountForOutcome::Refused(refusal) => {
            client.counters.bump("refused");
            Err(ChoiceRefusal::Refused(refusal))
        }
        AccountForOutcome::CatalogWithdrawn => {
            client.counters.bump("refused");
            Err(ChoiceRefusal::CatalogWithdrawn)
        }
        AccountForOutcome::NoDecisionWithinBudget => Err(ChoiceRefusal::Unavailable(
            RoutingUnavailable::no_decision_within_budget(ADMISSION_BUDGET.as_millis() as u64),
        )),
        AccountForOutcome::TierRefused(refusal) => {
            client.counters.bump("tier_refused");
            tracing::warn!(
                target: "accounts",
                run_id,
                refusal = %refusal,
                "the run keeps waiting on its spending pause",
            );
            Err(ChoiceRefusal::ServiceTier(refusal))
        }
        other => {
            tracing::warn!(
                target: "accounts",
                run_id,
                answer = other.kind(),
                "routing gave the saved admission no account; the run keeps waiting on its \
                 spending pause"
            );
            Err(ChoiceRefusal::Unavailable(RoutingUnavailable::unreachable()))
        }
    }
}

#[cfg(test)]
#[path = "account_routing_saved_tests.rs"]
mod tests;
