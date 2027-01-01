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
use broca_session_store::record::ValidatedRoutingAdmission;

impl RoutingClient {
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
    let method = saved.auth_method;
    let params = &saved.params;
    let provider = params.provider.as_str();
    let offered = Candidates {
        view_digest: params.candidates.view_digest.clone(),
        accounts: params
            .candidates
            .accounts
            .iter()
            .map(|account| Candidate {
                account_id: account.account_id.clone(),
                credential_id: account.credential_id.clone(),
            })
            .collect(),
    };
    let run_id = params.admission_id.as_str();
    let deadline = tokio::time::Instant::now() + ADMISSION_BUDGET;
    let (outcome, _) = client.account_for_saved(saved, deadline).await;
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
            Ok(AccountChoice::Routed {
                account_id,
                credential_id,
                method,
                decision,
                view_digest: offered.view_digest,
                service_tier_chosen,
                budget_hold: budget_hold.map(|hold| RoutedBudgetHold::from_saved(hold, params)),
                limits,
            })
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
