use broca_protocol::request::AuthRequest;
use broca_records::record::{AccountDecision, AuthSelection, ACCOUNT_DECISION_ROUTED};
use cortexkit_role_llm_runner::step_events::account_ref;

use super::AttemptContext;
use crate::writer::Writer;
use {
    broca_protocol::error::{ErrorClass, BILLING_EXHAUSTED},
    broca_protocol::{ModelAttempt, StepId},
    broca_session_store::{fold::operations::Run, record::PrepaidRefusal},
    serde::Deserialize,
    serde_json::{json, Value},
};

/// Only a fresh request can show that the caller left both the account and credential unspecified.
/// A routed decision names the admitted key, not who selected it.
pub(in crate::run) fn initial_permission(
    request: Option<Option<&AuthRequest>>,
    selection: Option<&AuthSelection>,
    run_id: &str,
    proposed_decision: Option<&str>,
) -> bool {
    request.is_some_and(|request| {
        request.is_none_or(|auth| auth.account.is_none() && auth.credential_id.is_none())
    }) && selection.and_then(routed_key).is_some_and(|(decision, _)| {
        // When Routing already knows the run ID for a different request, the runner
        // asks under a new admission ID for this run. The caller's account choice still applies.
        !run_id.is_empty()
            && decision
                .admission_id
                .as_deref()
                .is_some_and(|id| broca_records::admission_id::is_of_run(id, run_id))
            && proposed_decision.is_none_or(|id| decision.decision_id.as_deref() == Some(id))
    })
}

pub(super) struct DispatchFacts<'a> {
    pub(super) run_id: &'a str,
    pub(super) step_id: StepId,
    pub(super) cancelled: bool,
    pub(super) has_configured_fallback: bool,
}

/// A reentered step is safe only when every earlier sent request is known to have been
/// refused before work. An absent record cannot distinguish an unsent request from a crash.
pub(in crate::run) async fn prior_work(
    writer: &impl Writer,
    run_id: &str,
    step_id: u64,
    first_attempt: u32,
) -> bool {
    if first_attempt == 0 {
        return false;
    }
    let Ok(records) = writer.newest_answered_step().await else {
        return true;
    };
    let mut next = 0;
    for (_, record) in records {
        let broca_session_store::record::Record::Attempt(attempt) = record else {
            continue;
        };
        if attempt.run_id != run_id || attempt.step_id != step_id {
            continue;
        }
        if attempt.attempt != next
            || (attempt.sent_at_ms.is_some() && attempt.prepaid_refusal.is_none())
        {
            return true;
        }
        next += 1;
    }
    next != first_attempt
}

/// Decide from the live attempt before any of its stopped usage or other evidence is taken.
pub(super) fn refusal(
    run: &Run,
    dispatch: &DispatchFacts<'_>,
    context: &AttemptContext,
    served: Option<&AuthSelection>,
    attempt: &ModelAttempt,
) -> Option<Box<PrepaidRefusal>> {
    let start = run.start.as_ref()?;
    if run.run_id != dispatch.run_id
        || start.run_id != run.run_id
        || run.seeded
        || start.seeded == Some(true)
        || run.finished.is_some()
        || run.cancel.is_some()
        || dispatch.cancelled
        || run.paused.is_some()
        || run.pending_prepaid_evidence().is_some()
        || run.natural_end.is_some()
        || !run.provider_call_started
        || run.completed_steps.checked_add(1) != Some(dispatch.step_id.0)
        || context.routed_model.is_some()
        || (dispatch.has_configured_fallback && !context.sent_on_primary)
    {
        return None;
    }
    if start
        .run_choices
        .as_ref()?
        .get("record")?
        .get("prepaid_continue")
        != Some(&Value::Bool(true))
    {
        return None;
    }

    let original = AuthSelection::deserialize(start.auth_selection.as_ref()?).ok()?;
    let refrozen = run
        .refrozen_auth
        .as_ref()
        .map(AuthSelection::deserialize)
        .transpose()
        .ok()?;
    let current = refrozen.as_ref().unwrap_or(&original);
    if !served.is_some_and(|served| crate::account_move::paid::same_key(served, current)) {
        return None;
    }

    let (original, original_pair) = routed_key(&original)?;
    let (current, current_pair) = routed_key(current)?;
    if original.admission_id != current.admission_id
        || original.conversation_key != current.conversation_key
        || (original.decision_id == current.decision_id && original_pair != current_pair)
        || attempt
            .served_account_ref
            .as_deref()
            .is_some_and(|served| served != current_pair.0)
    {
        return None;
    }

    let rejection = attempt.prepaid_rejection()?;
    let (account, key) = current_pair;
    Some(Box::new(PrepaidRefusal {
        credential_id: key.to_owned(),
        routed_account: account.to_owned(),
        observed_at_ms: rejection.observed_at_ms(),
        error: json!({
            "class": ErrorClass::Permanent,
            "status": rejection.status(),
            "provider_code": BILLING_EXHAUSTED,
            "message": "The API key has no prepaid balance.",
        })
        .into(),
    }))
}

fn routed_key(selection: &AuthSelection) -> Option<(&AccountDecision, (&str, &str))> {
    let key = nonblank(Some(&selection.credential_id))?;
    let decision = selection.account_decision.as_ref()?;
    // Routing uses the key ID as its account when the vault has no vendor account ID.
    let account = nonblank(Some(selection.account_ref.as_deref().unwrap_or(key)))?;
    if selection.auth_method.as_deref() != Some("apikey")
        || selection.resolved_credential_id.as_deref() != Some(key)
        || decision.path != ACCOUNT_DECISION_ROUTED
        || decision.routed_ref.as_deref() != Some(account_ref(account, key).as_str())
    {
        return None;
    }
    nonblank(decision.admission_id.as_deref())?;
    nonblank(decision.conversation_key.as_deref())?;
    nonblank(decision.decision_id.as_deref())?;
    Some((decision, (account, key)))
}

fn nonblank(id: Option<&str>) -> Option<&str> {
    id.filter(|id| !id.trim().is_empty())
}
