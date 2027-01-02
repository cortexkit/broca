use super::{
    run_state, Admission, CallOptions, CheckError, Provider, RunBudget, Seams, Value, Writer,
};
use crate::spend_limit::{FirstStepGrant, RecheckGuard, SpendCheckReply};
use broca_protocol::spend_budget::Verdict;
use broca_records::record::AuthSelection;
use broca_session_store::record::Record;

#[cfg(test)]
mod tests;

fn budget<'a, P, T>(seams: &'a Seams<'_, P, T>) -> Option<&'a RunBudget> {
    seams.account_continue?.spend_budget()
}

pub(in crate::run) fn refreeze_selection<P, T>(
    seams: &Seams<'_, P, T>,
    selection: &AuthSelection,
    admission: &Admission,
) -> bool {
    Some(selection) != admission.auth_selection.as_ref()
        || budget(seams).is_some_and(|budget| budget.has_first_step_grant(&selection.credential_id))
}

pub(in crate::run) fn record_selection<P, T>(
    seams: &Seams<'_, P, T>,
    selection: &AuthSelection,
    admission: &Admission,
    refreezes: &[Record],
) -> Result<Value, serde_json::Error> {
    let render = refreezes
        .iter()
        .rev()
        .find_map(|record| match record {
            Record::ConfigRefrozen(config) => Some(&config.render_config),
            _ => None,
        })
        .unwrap_or(&admission.render_config);
    FirstStepGrant::selection_value(selection, budget(seams), render)
}

pub(super) enum Price {
    Full,
    Covered,
    Extend {
        covered_nanos: u64,
        input_tokens: u64,
    },
}

pub(super) async fn price<W: Writer, P: Provider, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    budget: &RunBudget,
    selection: &AuthSelection,
    opts: &CallOptions,
) -> Result<Price, CheckError> {
    let run = run_state(writer);
    let Some(start) = run.start.as_ref() else {
        return Ok(Price::Full);
    };
    if start.model != admission.model
        || (run.model_placement().is_some() && !writer.records_model_request_facts())
    {
        return Ok(Price::Full);
    }
    let Some(recorded) = run.refrozen_auth.as_ref().or(start.auth_selection.as_ref()) else {
        return Ok(Price::Full);
    };
    let Some(grant) = FirstStepGrant::from_selection(recorded) else {
        return Ok(Price::Full);
    };
    if grant.service_tier != broca_protocol::frozen_service_tier(&admission.render_config) {
        return Ok(Price::Full);
    }
    let Ok(frozen) = serde_json::from_value::<AuthSelection>(recorded.clone()) else {
        return Ok(Price::Full);
    };
    if let Some(placement) = run.model_placement() {
        let held = frozen
            .account_decision
            .as_ref()
            .and_then(|decision| decision.admission_id.as_deref());
        if held.is_none() || held != placement.admission_id() {
            return Ok(Price::Full);
        }
    }
    if selection.credential_id != frozen.credential_id
        || selection.resolved_credential_id != frozen.resolved_credential_id
        || selection.account_ref != frozen.account_ref
        || selection.auth_method != frozen.auth_method
    {
        return Ok(Price::Full);
    }
    let credits = crate::paid_extras::marked(selection);
    if !confirm_hold(seams, budget, admission, &grant, credits).await {
        return Ok(Price::Full);
    }
    let input_tokens = seams
        .provider
        .spend_input_tokens(opts)
        .map_err(CheckError::Request)?;
    Ok(
        if credits || grant.requires_extension(input_tokens, &selection.credential_id) {
            Price::Extend {
                covered_nanos: grant.first_step_nanos,
                input_tokens,
            }
        } else {
            Price::Covered
        },
    )
}

async fn confirm_hold<P, T>(
    seams: &Seams<'_, P, T>,
    budget: &RunBudget,
    admission: &Admission,
    grant: &FirstStepGrant,
    recheck: bool,
) -> bool {
    if let Some((id, issuer)) = budget.exact_hold() {
        if id != grant.hold_id || issuer != grant.issuer {
            return false;
        }
        if !recheck && !budget.exact_hold_requires_lookup() {
            return true;
        }
    }
    let deadline = budget.exact_deadline();
    let owner = tokio::select! {
        biased;
        () = seams.cancel.cancelled() => return false,
        owner = budget.exact_owner(deadline) => owner,
    };
    let Some(owner) = owner.filter(|owner| owner.running && owner.issuer == grant.issuer) else {
        budget.unverified_first_step_hold(&grant.hold_id, &grant.issuer);
        return false;
    };
    let Some(placement) = budget.exact_placement(&admission.run_id) else {
        return false;
    };
    let stamp = budget
        .exact_stamp(admission.send.scope.as_ref(), deadline)
        .await;
    let params = super::super::spend_check::placement_lookup(
        &placement,
        stamp.agent_id.as_deref(),
        stamp.project_id.as_deref(),
    );
    let answer = budget
        .exact_ask(
            &owner,
            params,
            RecheckGuard {
                cancel: &seams.cancel,
                known_hold: Some(&grant.hold_id),
                confirm_removal: true,
                dispatch: budget.model_dispatch(),
            },
            deadline,
            None,
        )
        .await;
    if let SpendCheckReply::Answer(answer) = answer {
        if let Verdict::Allow {
            hold_id,
            hold_expires_at_ms,
        } = *answer
        {
            let same = hold_id.as_deref() == Some(grant.hold_id.as_str());
            budget.exact_hold_answer(&owner.issuer, hold_id, hold_expires_at_ms);
            return same;
        }
    }
    budget.unverified_first_step_hold(&grant.hold_id, &grant.issuer);
    false
}
