use broca_protocol::{frozen_service_tier, BindPrincipal, SessionScope};
use serde::Deserialize as _;
use serde_json::Value;

use crate::fold::operations::{scope_continues, Pending};
use crate::record::{Pause, RunStart, ValidatedAccountQuestion, ValidatedRoutingAdmission};
use crate::session::SessionError;

use SessionError::QueuedAdmissionRefused as refuse;

/// Compare a start with an opted-in send and its saved account question, using the start's
/// frozen render. The comparison does not require a pause or distinguish a first question
/// from a replacement.
/// The caller must separately establish that the pending send is current and may start.
pub fn compare_queued_start(
    start: &RunStart,
    pending: &Pending,
    render: &Value,
) -> Result<ValidatedAccountQuestion, SessionError> {
    if start.submission_id.as_deref() != Some(pending.submission_id.as_str())
        || pending.wait_for_account != Some(true)
        || pending.send_id != start.send_id
    {
        return Err(refuse("marked start does not match the opted-in send"));
    }
    if start_sender(start)?.as_deref() != pending.sender.as_deref() {
        return Err(refuse("marked start does not match the sender"));
    }

    let has_wire_mode = render.get("wire_mode").and_then(Value::as_str).is_some();
    let invalid_question = || refuse("invalid saved account question for the marked start");
    let question = pending
        .account_question
        .as_ref()
        .ok_or_else(invalid_question)?
        .validated(&pending.submission_id, has_wire_mode)
        .map_err(|_| invalid_question())?;
    if question
        .admission
        .params
        .service_tier
        .as_deref()
        .is_some_and(|tier| tier != frozen_service_tier(render))
    {
        return Err(refuse(
            "routing request does not match the frozen service tier",
        ));
    }
    if question.provider != served_provider(start)? || question.model != start.model.model_id {
        return Err(refuse(
            "marked start does not match the catalog provider and model",
        ));
    }
    let scope = start
        .scope
        .as_ref()
        .map(SessionScope::deserialize)
        .transpose()
        .map_err(|_| refuse("invalid scope for the marked start"))?;
    if !scope_continues(question.scope.clone(), scope) {
        return Err(refuse(
            "marked start does not continue the authorized scope",
        ));
    }
    if question.admission.params.decision_id != start.route_decision_id {
        return Err(refuse("marked start does not match the routing decision"));
    }
    Ok(question)
}

/// Compare a routing pause with the saved admission from [`compare_queued_start`].
/// Returns the pause's validated evidence. For existing store writers, the pause may add a
/// base model not in the saved question if the frozen render names a wire mode and distinct ID.
pub fn compare_queued_pause(
    start: &RunStart,
    pause: &Pause,
    saved: &ValidatedRoutingAdmission,
    render: &Value,
) -> Result<ValidatedRoutingAdmission, SessionError> {
    let admission = pause
        .validated_routing_admission_for_start(start, render)
        .ok()
        .flatten()
        .ok_or(refuse("invalid routing pause for the marked start"))?;
    if admission.params.decision_id != start.route_decision_id {
        return Err(refuse("marked start does not match the routing decision"));
    }
    if !same_admission(saved, &admission, render) {
        return Err(refuse(
            "routing pause does not preserve the current account question",
        ));
    }
    Ok(admission)
}

fn start_sender(start: &RunStart) -> Result<Option<String>, SessionError> {
    let sent_by = start
        .run_choices
        .as_ref()
        .and_then(|choices| choices.get("record"))
        .and_then(|record| record.get("sent_by"));
    let sender = sent_by.or(start.principal.as_ref());
    match sender.and_then(|sender| BindPrincipal::deserialize(sender).ok()) {
        Some(BindPrincipal::Direct) => Ok(None),
        Some(BindPrincipal::Reserved { module_id }) if !module_id.trim().is_empty() => {
            Ok(Some(module_id))
        }
        _ => Err(refuse("invalid sender principal for the marked start")),
    }
}

fn served_provider(start: &RunStart) -> Result<&str, SessionError> {
    let provider = start
        .run_choices
        .as_ref()
        .and_then(|choices| choices.get("config"))
        .and_then(|config| config.get("served_provider"));
    match provider {
        None => Ok(&start.model.provider_module_id),
        Some(provider) => provider
            .as_str()
            .filter(|id| !id.trim().is_empty())
            .ok_or(refuse("invalid served provider for the marked start")),
    }
}

fn same_admission(
    saved: &ValidatedRoutingAdmission,
    pause: &ValidatedRoutingAdmission,
    render: &Value,
) -> bool {
    saved.auth_method == pause.auth_method
        && saved.conversation_key_source == pause.conversation_key_source
        && saved.pinned_credential_id == pause.pinned_credential_id
        && saved.params_json() == pause.params_json()
        && match (&saved.base_wire_model_id, &pause.base_wire_model_id) {
            (None, Some(base)) => {
                // The writer derives the base id from the catalog's mapping for this exact
                // wire mode. The frozen render must name a mode and a distinct actual wire id.
                let wire_mode = render.get("wire_mode").and_then(Value::as_str);
                let wire_id = render.get("wire_model_id").and_then(Value::as_str);
                !base.trim().is_empty()
                    && wire_mode.is_some_and(|mode| !mode.trim().is_empty())
                    && wire_id.is_some_and(|id| !id.trim().is_empty() && id != base)
            }
            (saved, pause) => saved == pause,
        }
}
