//! Admission refusals share their caller-facing representation whether a send starts directly
//! or is drained from a durable queue.

use super::ServeError;
use crate::store_actor::DISK_FULL;
use broca_core::RunError;
use broca_protocol::{ErrorClass, ProviderError};
use cortexkit_role_llm_runner::errors;
use serde::Serialize;
use serde_json::{json, Value};

#[derive(Serialize)]
pub struct RefusalBody {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<Value>,
}

// Keep the typed routing bodies so the detail member order remains stable in serialized replies.
#[derive(Serialize)]
#[serde(untagged)]
pub enum AdmissionRefusal {
    AccountSelection(broca_wire::AccountSelectionRefused),
    RoutingUnavailable(broca_wire::RoutingUnavailable),
    Other(RefusalBody),
}

pub fn upload_refusal(
    error: &broca_core::media_uploads::UploadError,
    for_send: bool,
) -> RefusalBody {
    let mut detail = json!({});
    if let Some(field) = error.field {
        detail["field"] = field.into();
    }
    if let Some(received) = error.received {
        detail["received"] = received.into();
    }
    if let Some(retry) = &error.reservation_retry {
        detail["cause"] = retry.cause.into();
        detail["retry_after_ms"] = retry.retry_after_ms.into();
    }
    if for_send || error.error_class() == ErrorClass::Transient {
        detail["class"] = serde_json::to_value(error.error_class().shared_class()).unwrap();
    }
    RefusalBody {
        code: error.code.into(),
        message: upload_message(error),
        detail: Some(detail),
    }
}

pub(super) fn upload_message(error: &broca_core::media_uploads::UploadError) -> String {
    if error.reservation_retry.is_some() {
        return "There is not enough room for this upload right now. Try again later.".into();
    }
    let subject = error.subject.as_str();
    let digest = subject.len() == 64 && subject.bytes().all(|byte| byte.is_ascii_hexdigit());
    // Some codes also carry diagnostic prose. Use the ID only in the arms whose subject
    // comes from the request, or in upload_size_mismatch where begin has no upload ID.
    let upload_id = !subject.is_empty()
        && subject.len() <= 128
        && subject
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-');
    match error.code {
        "unknown_media" if digest => format!("This session does not contain the attachment {subject}. Check which attachment you requested and try again."),
        "unknown_media" => "This session does not contain the requested attachment. Check which attachment you requested and try again.".into(),
        "unknown_upload" if upload_id => format!("broca could not find the upload {subject}. Check which upload you requested and try again."),
        "unknown_upload" => "broca could not find the requested upload. Check which upload you requested and try again.".into(),
        "upload_gone" if upload_id => format!("Upload {subject} is no longer available. Start a new upload and try again."),
        "upload_gone" => "This upload is no longer available. Start a new upload and try again.".into(),
        "upload_not_committed" if upload_id => format!("Upload {subject} has not been completed. Finish it before trying again."),
        "upload_not_committed" => "This upload has not been completed. Finish it before trying again.".into(),
        "upload_size_mismatch" if upload_id => format!("The amount of data sent for upload {subject} does not match the declared size. Correct it and try again."),
        "upload_size_mismatch" => "The amount of data uploaded does not match the declared size. Correct it and try again.".into(),
        "upload_offset_mismatch" if upload_id => format!("The data sent for upload {subject} does not start at the next expected position. Continue from the position broca returned."),
        "upload_offset_mismatch" => "The uploaded data does not start at the next expected position. Continue from the position broca returned.".into(),
        "upload_sha256_mismatch" if upload_id => format!("The data for upload {subject} does not match the declared checksum. Correct it and try again."),
        "upload_chunk_too_large" if upload_id => format!("This piece of upload {subject} is too large. Send smaller pieces and try again."),
        "upload_store_failed" => "broca could not store this upload. Try again.".into(),
        "invalid_params" => match error.field {
            Some("data") if upload_id => format!("The data field for upload {subject} must be valid base64. Correct it and try again."),
            Some("data") => "The upload's data field must be valid base64. Correct it and try again.".into(),
            Some("upload_id") if upload_id => format!("The upload_id field names upload {subject}, which has already been completed. Start a new upload to add data."),
            Some(field @ ("offset" | "length")) if digest => format!("The {field} field for attachment {subject} is invalid. Correct it and try again."),
            Some(field) => format!("The upload's {field} field is invalid. Correct it and try again."),
            None => "The upload has invalid settings. Correct them and try again.".into(),
        },
        _ => "broca could not accept this upload. Retrying with the same data won't help.".into(),
    }
}

/// The pure part of the direct-send refusal serializer. Other management errors keep their
/// operation-specific rendering in the serving layer.
pub fn admission_refusal(error: &ServeError) -> Option<AdmissionRefusal> {
    let (code, detail) = match error {
        ServeError::HarnessFrozen => ("session_moving", None),
        // The vault listing not having loaded clears by itself, so this is answered with the
        // runner contract's retryable code `transient`; callers decide retries by code alone. The
        // cause stays in `detail` for diagnostics.
        ServeError::CredentialsUnavailable => (
            "transient",
            Some(json!({"class":"transient", "cause":"credentials_unavailable"})),
        ),
        ServeError::CredentialAmbiguous {
            credential,
            candidate_ids,
        } => (
            "credential_ambiguous",
            Some(
                json!({"class":"permanent", "credential":credential, "candidate_ids":candidate_ids}),
            ),
        ),
        ServeError::AccountSelectionRefused(refusal) => {
            return Some(AdmissionRefusal::AccountSelection(
                broca_wire::AccountSelectionRefused::new(
                    refusal.routing_code.clone(),
                    refusal.class,
                    refusal.retry_after_s,
                    refusal.decision_id.clone(),
                )
                .with_routing_detail(refusal.routing_detail.clone(), refusal.resets_at_ms),
            ))
        }
        ServeError::RoutingUnavailable(unavailable) => {
            return Some(AdmissionRefusal::RoutingUnavailable(
                broca_wire::RoutingUnavailable::new(
                    unavailable.reason.as_str(),
                    unavailable.budget_ms,
                ),
            ))
        }
        ServeError::Upload(error) => {
            return Some(AdmissionRefusal::Other(upload_refusal(error, false)))
        }
        // An open that may succeed when repeated (the session store's key still loading after a
        // start, a temporary read failure) is answered with the contract's retryable code, since
        // callers decide retries by code alone; the cause names what to wait for.
        ServeError::Open(reason, Some(ErrorClass::Transient)) => (
            "transient",
            Some(json!({"class": "transient", "cause": open_cause(reason)})),
        ),
        ServeError::Open(_, class) => (
            "open_failed",
            class.map(|class| json!({"class": class.shared_class()})),
        ),
        // Clears once the person has made room, so an app can say so and keep the message.
        ServeError::Transient(reason) if leading_code(reason) == Some(DISK_FULL) => (
            "transient",
            Some(json!({"class": "transient", "cause": DISK_FULL})),
        ),
        // The cause clears by itself (a catalog or credential listing not loaded yet, a
        // dependency that did not answer), so the same send may be admitted on retry.
        ServeError::Transient(_) => ("transient", Some(json!({"class": "transient"}))),
        ServeError::BillingOwner(refusal) => {
            (refusal.code(), Some(json!({"class": refusal.class()})))
        }
        // The code alone says that the caller may retry, and `detail` holds nothing but the cause.
        ServeError::CatalogWithdrawn(refusal) => {
            let mut detail = errors::CatalogWithdrawnDetail::new();
            detail.cause.clone_from(&refusal.cause);
            (
                errors::CATALOG_WITHDRAWN,
                Some(serde_json::to_value(detail).unwrap()),
            )
        }
        // broca is stopping: this request did nothing, so repeating it after the restart may
        // be answered. The cause says nothing about an earlier request with the same send id.
        ServeError::ModuleStopping(_) => (
            "transient",
            Some(json!({"class": "transient", "cause": "module_stopping"})),
        ),
        ServeError::VariantUnsupported(refusal) => (
            "variant_unsupported",
            // Resending the same variant to the same model cannot succeed until the catalog
            // changes, so the refusal states it is permanent.
            Some(json!({
                "model": refusal.model, "variant": refusal.variant, "defined": refusal.defined,
                "class": "permanent",
            })),
        ),
        // A mode the model and route rule out is permanent; one whose prerequisites couldn't be
        // read just now (ChatGPT's models endpoint) is broca's ordinary retryable refusal.
        ServeError::ReasoningModeRefused(refusal) => match &refusal.kind {
            // The contract's own refusals keep its code and detail exactly.
            broca_core::run::ReasoningModeRefusalKind::Problem(problem) => {
                (problem.code(), Some(problem.detail()))
            }
            broca_core::run::ReasoningModeRefusalKind::Transient { retry_after_secs } => {
                let mut detail =
                    json!({"class": "transient", "cause": "reasoning_mode_prerequisite"});
                if let Some(seconds) = retry_after_secs {
                    detail["retry_after_secs"] = json!(seconds);
                }
                ("transient", Some(detail))
            }
        },
        ServeError::ProviderUrlUnresolved(refusal) => (
            broca_core::run::ProviderUrlUnresolved::CODE,
            Some(json!({
                "class": "permanent", "provider": refusal.provider, "placeholder": refusal.placeholder,
            })),
        ),
        ServeError::ProviderNotSignedIn(refusal) => {
            let mut detail = json!({"class": "permanent", "provider": refusal.provider});
            if let Some(model) = &refusal.model {
                detail["model"] = json!(model);
            }
            (broca_core::run::ProviderNotSignedIn::CODE, Some(detail))
        }
        ServeError::ModelUnknown(refusal) => (
            broca_core::run::ModelUnknown::CODE,
            Some(json!({
                "class": "permanent", "provider": refusal.provider, "model": refusal.model,
            })),
        ),
        ServeError::DeliveryRefused {
            code: errors::SELECTION_CHANGED,
            ..
        } => (errors::SELECTION_CHANGED, None),
        ServeError::DeliveryRefused { code, .. } => (*code, Some(json!({"field": "delivery"}))),
        ServeError::MoveModelMismatch(detail) => ("move_model_mismatch", Some(detail.clone())),
        ServeError::NotServedOnNewStorage { feature } => (
            crate::store_entries::NOT_SERVED_ON_NEW_STORAGE,
            Some(json!({"class": "permanent", "feature": feature})),
        ),
        ServeError::InvalidParams { field, .. } => {
            (broca_wire::INVALID_PARAMS, Some(json!({"field": field})))
        }
        ServeError::MediaTooLarge(detail) => (
            errors::MEDIA_TOO_LARGE,
            Some(serde_json::to_value(detail).unwrap()),
        ),
        ServeError::SendIdReuse { differing } => (
            "send_id_reuse",
            send_field_of(differing).map(|field| json!({"field": field})),
        ),
        _ => return None,
    };
    Some(AdmissionRefusal::Other(RefusalBody {
        code: code.into(),
        message: error.to_string(),
        detail,
    }))
}

/// The cause a transient open refusal names: the code its reason starts with (`key_unavailable`
/// in "key_unavailable: the session store's deployment key 1 has not loaded yet"), or
/// `open_failed` for a reason that starts with none.
fn open_cause(reason: &str) -> &str {
    leading_code(reason).unwrap_or("open_failed")
}

/// The code before the first colon of `reason`, when it starts with one.
fn leading_code(reason: &str) -> Option<&str> {
    let (code, _) = reason.split_once(':')?;
    let is_code = !code.is_empty()
        && code
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte == b'_');
    is_code.then_some(code)
}

pub fn send_field_of(differing: &str) -> Option<&'static str> {
    Some(match differing {
        "on_spend_limit" => cortexkit_role_llm_runner::send::ON_SPEND_LIMIT_FIELD,
        "speaks_for" => "speaks_for",
        "notice" => "notice",
        "keep" => "keep",
        "input" => "prompt",
        "policy_allowed" | "tools" => "tools",
        "delivery" => "delivery",
        "replaces" => "replaces",
        "conversation_key" => "conversation_key",
        "model" => "model",
        "plan.model" => "plan.model",
        "variant" => "model.variant",
        "reasoning_mode" => "reasoning_mode",
        "tool_choice" => "tool_choice",
        "generation" => "generation",
        "cache" => "cache",
        "budget" => "budget",
        "auth" => "auth",
        "context_limit" => "context_limit",
        "service_tier" => "service_tier",
        "stop_when" => "stop_when",
        "context_management" => "context_management",
        "client_message_id" => "client_message_id",
        _ => return None,
    })
}

/// The error of a run that can't go on because no model list is available. A queued send refused
/// for the same reason ends with the same error.
pub fn no_catalog_error() -> ProviderError {
    queued_admission_error(RunError::Transient(String::new())).0
}

/// The error of a run that never started because a restarting credential vault didn't come back
/// within the time a queued send waits for it. `cause` is the transport's code for the refusal. The
/// class says that the same words can be sent again; replies name a class of its own
/// (`broca_protocol::caller::SharedProviderError`).
pub(crate) fn vault_unavailable_error(cause: &str) -> ProviderError {
    ProviderError {
        class: broca_protocol::ErrorClass::Transient,
        message: "no credential from the credential vault within 300 seconds, so the run never \
                  started"
            .into(),
        provider_code: Some(
            cortexkit_role_llm_runner::errors::provider_codes::CREDENTIAL_VAULT_UNAVAILABLE.into(),
        ),
        cause: Some(cause.into()),
        status: None,
        retry_after_secs: None,
        resets_at_ms: None,
        provider_subcode: None,
        refusal: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        media_failure: None,
        pool_reset: None,
        provider_details: None,
    }
}

/// The code and words of a refused send whose plan needs a scope that the send doesn't have.
pub const SCOPE_REQUIRED: (&str, &str) = (
    "scope_required",
    "a plan with a worker tool preset requires a daemon-attested session scope",
);

/// The error of a queued send that ends because its run could not be prepared: the code, class and
/// words that a send started directly is refused with for the same `outcome`.
pub(crate) fn queued_outcome_error(outcome: crate::actor::SendOutcome) -> ProviderError {
    let (base, _) = queued_admission_error(RunError::Config(
        "the queued send could not start its run".into(),
    ));
    let Err(served) = super::send_response(outcome) else {
        return base;
    };
    let class = match &served {
        ServeError::Open(_, Some(class)) => *class,
        ServeError::BillingOwner(refusal) => refusal.class(),
        ServeError::AccountSelectionRefused(refusal) => refusal.class,
        ServeError::PlanRefused(refusal) if refusal.retryable() => ErrorClass::Transient,
        ServeError::Transient(_)
        | ServeError::CredentialsUnavailable
        | ServeError::CatalogWithdrawn(_)
        | ServeError::RoutingUnavailable(_)
        | ServeError::ScopeFreezeBusy { .. } => ErrorClass::Transient,
        _ => ErrorClass::Permanent,
    };
    let (code, message) = match (admission_refusal(&served), &served) {
        (Some(AdmissionRefusal::AccountSelection(body)), _) => (body.code, body.message),
        (Some(AdmissionRefusal::RoutingUnavailable(body)), _) => (body.code, body.message),
        (Some(AdmissionRefusal::Other(body)), _) => (body.code, body.message),
        (None, ServeError::PlanRefused(refusal)) => (refusal.code().into(), refusal.message()),
        (None, ServeError::ServiceTierInvalid { message, .. }) => {
            (errors::INVALID_PARAMS.into(), message.clone())
        }
        (None, ServeError::ScopeRefused(broca_core::ScopeRefusal::ScopeRequired { .. })) => {
            (SCOPE_REQUIRED.0.into(), SCOPE_REQUIRED.1.into())
        }
        // A run's preparation gives no other refusal.
        (None, _) => return base,
    };
    ProviderError {
        class,
        message,
        provider_code: Some(code),
        ..base
    }
}

/// Preserve the direct refusal's error and routing detail for the queued send's terminal JSON.
pub(crate) fn queued_admission_error(error: RunError) -> (ProviderError, Option<Value>) {
    let class = match &error {
        RunError::AccountSelectionRefused(refusal) if refusal.spending_placement_changed() => {
            ErrorClass::Permanent
        }
        _ => error.admission_error_class(),
    };
    let served = match error {
        RunError::BillingOwner(refusal) => return (refusal.provider_error(), None),
        RunError::Upload(error) => ServeError::Upload(error),
        RunError::MediaTooLarge(detail) => ServeError::MediaTooLarge(detail),
        RunError::MediaUnsupported(message) => ServeError::DeliveryRefused {
            code: "media_unsupported",
            message,
        },
        RunError::Transient(_) | RunError::VaultReloadRefused(_) | RunError::WaitingCantHelp(_) => {
            ServeError::Transient(super::RUN_ADMISSION_RETRY.into())
        }
        RunError::CatalogWithdrawn(refusal) => ServeError::CatalogWithdrawn(refusal),
        RunError::CredentialsUnavailable => ServeError::CredentialsUnavailable,
        RunError::CredentialAmbiguous {
            credential,
            candidate_ids,
        } => ServeError::CredentialAmbiguous {
            credential,
            candidate_ids,
        },
        RunError::VariantUnsupported(refusal) => ServeError::VariantUnsupported(refusal),
        RunError::ReasoningModeRefused(refusal) => ServeError::ReasoningModeRefused(refusal),
        RunError::ProviderUrlUnresolved(refusal) => ServeError::ProviderUrlUnresolved(refusal),
        RunError::ProviderNotSignedIn(refusal) => ServeError::ProviderNotSignedIn(refusal),
        RunError::ModelUnknown(refusal) => ServeError::ModelUnknown(refusal),
        RunError::AccountSelectionRefused(refusal) => ServeError::AccountSelectionRefused(refusal),
        RunError::RoutingUnavailable(unavailable) => ServeError::RoutingUnavailable(unavailable),
        RunError::SendIdReuse { differing } => ServeError::SendIdReuse {
            differing: differing.into(),
        },
        RunError::CompactionContextLimitMissing => ServeError::InvalidParams {
            field: "context_limit".into(),
            message: error.to_string(),
        },
        error => ServeError::Open(error.to_string(), Some(class)),
    };
    let refusal = admission_refusal(&served).expect("run admission errors have a wire refusal");
    // Account-selection refusals keep their code and original routing detail.
    // Only the exhausted-pool refusal already maps to an account usage limit.
    let limit_window = match &refusal {
        AdmissionRefusal::AccountSelection(body)
            if body.detail.routing_code == "account_pool_exhausted" =>
        {
            body.detail
                .routing_detail
                .as_deref()
                .and_then(|detail| detail.get("limit_window"))
                .and_then(Value::as_str)
                .filter(|window| !window.is_empty())
                .map(Into::into)
        }
        _ => None,
    };
    let cause = match (&served, &refusal) {
        (ServeError::CatalogWithdrawn(refusal), _) => refusal.cause.clone(),
        (_, AdmissionRefusal::AccountSelection(body)) => body.detail.cause.clone(),
        _ => None,
    };
    let (code, message, retry_after_secs, resets_at_ms, detail) = match refusal {
        AdmissionRefusal::AccountSelection(body) => {
            let detail = body.detail;
            (
                body.code,
                body.message,
                detail.retry_after_secs,
                detail.resets_at_ms,
                detail.routing_detail.map(|routing_detail| {
                    let mut wire = json!({"routing_detail": routing_detail});
                    if let Some(cause) = detail.cause {
                        wire["cause"] = cause.into();
                    }
                    wire
                }),
            )
        }
        AdmissionRefusal::RoutingUnavailable(body) => (
            body.code,
            body.message,
            Some(body.detail.retry_after_secs),
            None,
            Some(json!({"reason": body.detail.reason})),
        ),
        AdmissionRefusal::Other(body)
            if matches!(
                served,
                ServeError::ProviderUrlUnresolved(_)
                    | ServeError::ProviderNotSignedIn(_)
                    | ServeError::ModelUnknown(_)
            ) =>
        {
            (body.code, body.message, None, None, body.detail)
        }
        AdmissionRefusal::Other(body) => (body.code, body.message, None, None, None),
    };
    (
        ProviderError {
            class,
            message,
            provider_code: Some(code),
            retry_after_secs,
            resets_at_ms,
            status: None,
            cause,
            provider_subcode: None,
            refusal: None,
            resets_at_source: None,
            limit_window,
            account_ref: None,
            credential_id: None,
            affordable_max_tokens: None,
            account_continue: None,
            media_failure: None,
            pool_reset: None,
            provider_details: None,
        },
        detail,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A caller reads the same wait and reason from a refused send and from a queued message's run.
    #[test]
    fn a_queued_message_names_routings_silence_as_a_direct_send_does() {
        for silence in [
            broca_core::RoutingUnavailable::unreachable(),
            broca_core::RoutingUnavailable::no_decision_within_budget(1500),
            broca_core::RoutingUnavailable::invalid_pick(),
        ] {
            let Some(AdmissionRefusal::RoutingUnavailable(direct)) =
                admission_refusal(&ServeError::RoutingUnavailable(silence.clone()))
            else {
                panic!("routing's silence refuses a send");
            };
            let (queued, detail) = queued_admission_error(RunError::RoutingUnavailable(silence));
            assert_eq!(direct.code, "account_selection_refused");
            assert_eq!(queued.provider_code.as_deref(), Some(&*direct.code));
            assert_eq!(queued.class, ErrorClass::Transient);
            assert_eq!(queued.retry_after_secs, Some(5.0));
            assert_eq!(direct.detail.retry_after_secs, 5.0);
            assert_eq!(queued.resets_at_ms, None);
            assert_eq!(detail, Some(json!({"reason": direct.detail.reason})));
        }
    }

    #[test]
    fn full_upload_staging_uses_the_retryable_runner_code() {
        use broca_core::media_uploads::{
            create_upload_directories, Uploads, OPEN_TTL_SECONDS, SESSION_MAX, UPLOAD_MAX,
        };
        use cortexkit_role_llm_runner::{attachments::UploadBeginRequest, errors};

        let root = broca_test_support::scratch_root().join("upload-refusal");
        std::fs::create_dir(&root).unwrap();
        create_upload_directories(&root).unwrap();
        let uploads = Uploads::at(&root);
        let session = broca_protocol::BindIdentity {
            project_root: "/project".into(),
            harness: "harness".into(),
            session: "private-session".into(),
        };
        let request = UploadBeginRequest::new("application/pdf", UPLOAD_MAX, "0".repeat(64));
        for n in 0..SESSION_MAX / UPLOAD_MAX {
            uploads.begin(&session, &request, n).unwrap();
        }

        let error = uploads
            .begin(&session, &request, OPEN_TTL_SECONDS - 2)
            .unwrap_err();
        let body = serde_json::to_value(upload_refusal(&error, false)).unwrap();
        assert_eq!(body["code"], errors::TRANSIENT);
        assert!(errors::is_retryable(body["code"].as_str().unwrap()));
        assert_eq!(
            body["detail"],
            json!({"class":"transient", "cause":"upload_session_full", "retry_after_ms":2000})
        );
        assert_eq!(
            body["message"],
            "There is not enough room for this upload right now. Try again later."
        );
    }

    /// A queued send that its session's plan refuses ends with what a direct send is told, never
    /// with the program's own text for the outcome.
    #[test]
    fn a_queued_send_ends_with_the_words_of_a_direct_refusal() {
        use crate::actor::SendOutcome;
        let mismatch = broca_fetch_plan::Refusal::PlanModelMismatch {
            provider: "prefrontal-core".into(),
            plan_model: json!({"provider": "stub", "id": "m2"}),
            send_model: json!({"provider": "stub", "id": "m"}),
        };
        for (outcome, code, class, words) in [
            (
                SendOutcome::PlanRefused(mismatch),
                "plan_model_mismatch",
                ErrorClass::Permanent,
                "provider prefrontal-core has a plan model different from the send model",
            ),
            (
                SendOutcome::Transient("broca could not read this session's plan.".into()),
                "transient",
                ErrorClass::Transient,
                "transient admission failure: broca could not read this session's plan.",
            ),
            (
                SendOutcome::ServiceTierInvalid {
                    reason: "unsupported_tier",
                    message: "this model has no such tier".into(),
                },
                "invalid_params",
                ErrorClass::Permanent,
                "this model has no such tier",
            ),
            (
                SendOutcome::ScopeRefused(broca_core::ScopeRefusal::ScopeRequired {
                    preset: "worker",
                }),
                "scope_required",
                ErrorClass::Permanent,
                "a plan with a worker tool preset requires a daemon-attested session scope",
            ),
            (
                SendOutcome::ClassifiedError {
                    reason: "the plan's cache is unknown".into(),
                    class: ErrorClass::Permanent,
                },
                "open_failed",
                ErrorClass::Permanent,
                "open failed: the plan's cache is unknown",
            ),
        ] {
            let error = queued_outcome_error(outcome);
            assert_eq!(error.provider_code.as_deref(), Some(code));
            assert_eq!(error.class, class, "{code}");
            assert_eq!(error.message, words);
        }
    }

    #[test]
    fn upload_messages_echo_request_identifiers_but_not_storage_errors() {
        use broca_core::media_uploads::UploadError;

        let id = "missing-upload";
        let missing = upload_refusal(&UploadError::new("unknown_upload", id), true);
        assert_eq!(missing.code, "unknown_upload");
        assert_eq!(missing.detail, Some(json!({"class":"permanent"})));
        assert_eq!(missing.message, "broca could not find the upload missing-upload. Check which upload you requested and try again.");

        let storage = upload_refusal(
            &UploadError::new(
                "upload_store_failed",
                "/private/refs/secret: permission denied",
            ),
            false,
        );
        assert_eq!(storage.detail, Some(json!({"class":"transient"})));
        assert_eq!(
            storage.message,
            "broca could not store this upload. Try again."
        );

        let reservation = upload_refusal(
            &UploadError::new(
                "upload_size_mismatch",
                "upload for private-session exceeds the limit",
            ),
            false,
        );
        assert_eq!(reservation.message, "The amount of data uploaded does not match the declared size. Correct it and try again.");

        let invalid = upload_refusal(&UploadError::invalid("data", "media-upload"), false);
        assert_eq!(invalid.detail, Some(json!({"field":"data"})));
        assert_eq!(invalid.message, "The data field for upload media-upload must be valid base64. Correct it and try again.");
    }

    /// A send continuing a session compacted under the first compaction protocol, which moved
    /// read-only, is refused `not_served_on_new_storage`, permanent, naming that feature, and
    /// says so.
    #[test]
    fn a_first_protocol_refusal_names_its_case() {
        let feature = "first_protocol_compaction";
        let error = ServeError::NotServedOnNewStorage { feature };
        let body = serde_json::to_value(admission_refusal(&error).unwrap()).unwrap();
        assert_eq!(body["code"], "not_served_on_new_storage", "{body}");
        assert_eq!(
            body["detail"],
            json!({"class": "permanent", "feature": feature}),
            "{body}"
        );
        assert_eq!(
            body["message"],
            "this session was compacted under the first compaction protocol, which the new \
             storage reads but can't continue; start a new session",
            "{body}"
        );
    }

    /// The contract's reasoning-mode refusals keep its code and detail exactly
    /// (`ReasoningModeProblem`): `reasoning_mode_unsupported`, permanent, naming the mode, and
    /// `invalid_params` naming `reasoning_mode` for a run left no tools, for a direct send and a
    /// queued one alike; a mode whose prerequisite couldn't be read just now is the retryable
    /// `transient`, with the wait the provider asked for.
    #[test]
    fn reasoning_mode_refusals_keep_their_codes_and_classes() {
        use broca_core::run::{ReasoningModeRefusal, ReasoningModeRefusalKind};
        use broca_protocol::reasoning_mode::{ReasoningMode, ReasoningModeProblem};
        let unsupported = ReasoningModeRefusal::unsupported(
            "anthropic/claude-test",
            &ReasoningMode::Persistent,
            "the catalog does not state capability.persistent_reasoning",
        );
        let no_tools = ReasoningModeRefusal::problem(
            "openai/gpt-6.3-astra",
            ReasoningModeProblem::ToolsDisabled,
            "the run has no tools",
        );
        let transient = ReasoningModeRefusal {
            kind: ReasoningModeRefusalKind::Transient {
                retry_after_secs: Some(30),
            },
            ..unsupported.clone()
        };
        for (refusal, code, detail, class) in [
            (
                &unsupported,
                "reasoning_mode_unsupported",
                json!({"class": "permanent", "reasoning_mode": "persistent"}),
                ErrorClass::Permanent,
            ),
            (
                &no_tools,
                "invalid_params",
                json!({"field": "reasoning_mode"}),
                ErrorClass::Permanent,
            ),
            (
                &transient,
                "transient",
                json!({"class": "transient", "cause": "reasoning_mode_prerequisite",
                       "retry_after_secs": 30}),
                ErrorClass::Transient,
            ),
        ] {
            let body = serde_json::to_value(
                admission_refusal(&ServeError::ReasoningModeRefused(refusal.clone())).unwrap(),
            )
            .unwrap();
            assert_eq!(body["code"], code, "{body}");
            assert_eq!(body["detail"], detail, "{body}");
            let (queued, _) =
                queued_admission_error(RunError::ReasoningModeRefused(refusal.clone()));
            assert_eq!(queued.provider_code.as_deref(), Some(code));
            assert_eq!(queued.class, class);
        }
    }

    /// The contract's own samples, for a send refused at once and for one refused when its run was
    /// due. The code alone tells the caller that it may retry: no body adds a class, a wait or
    /// anything else about the list.
    #[test]
    fn a_model_list_refusal_is_answered_as_the_contract_records_it() {
        use broca_core::run::CatalogWithdrawn;

        let file = cortexkit_role_llm_runner::vectors::file("catalog-withdrawn.json").unwrap();
        let vectors: Value = serde_json::from_str(file).unwrap();
        let cause = |value: &Value| value.get("cause")?.as_str().map(str::to_owned);

        for case in vectors["refused_sends"].as_array().unwrap() {
            let cause = cause(&case["detail"]);
            let error = ServeError::CatalogWithdrawn(CatalogWithdrawn {
                cause: cause.clone(),
            });
            let body = serde_json::to_value(admission_refusal(&error).unwrap()).unwrap();
            let message = body["message"].as_str().unwrap();
            assert_eq!(
                body,
                json!({"code": case["code"], "message": message, "detail": case["detail"]})
            );
            assert_eq!(message.contains("withdrawn"), cause.is_none(), "{message}");
            assert_eq!(
                case["retryable"],
                errors::is_retryable(body["code"].as_str().unwrap())
            );
        }

        let never_ran = |case: &&Value| case.get("send_status").is_some();
        let runs = vectors["runs"].as_array().unwrap();
        assert_eq!(runs.iter().filter(never_ran).count(), 2);
        for case in runs.iter().filter(never_ran) {
            let expected = &case["status"]["error"];
            let refusal = CatalogWithdrawn {
                cause: cause(expected),
            };
            let (error, detail) = queued_admission_error(RunError::CatalogWithdrawn(refusal));
            assert_eq!(detail, None);
            assert_eq!(&serde_json::to_value(error).unwrap(), expected);
        }
    }

    #[test]
    fn credential_row_refusals_keep_their_codes_classes_and_public_ids() {
        let ambiguous = ServeError::CredentialAmbiguous {
            credential: "apikey:anthropic-platform".into(),
            candidate_ids: vec![
                "apikey:anthropic:acct1".into(),
                "apikey:anthropic:acct2".into(),
            ],
        };
        let body = serde_json::to_value(admission_refusal(&ambiguous).unwrap()).unwrap();
        assert_eq!(body["code"], "credential_ambiguous");
        assert_eq!(
            body["detail"],
            json!({"class":"permanent", "credential":"apikey:anthropic-platform",
            "candidate_ids":["apikey:anthropic:acct1", "apikey:anthropic:acct2"]})
        );
        let body =
            serde_json::to_value(admission_refusal(&ServeError::CredentialsUnavailable).unwrap())
                .unwrap();
        // A listing that has not loaded yet is the contract's retryable `transient`, with the
        // cause kept in detail.
        assert_eq!(body["code"], "transient");
        assert_eq!(
            body["detail"],
            json!({"class":"transient", "cause":"credentials_unavailable"})
        );
        for (error, code, class) in [
            (
                RunError::CredentialsUnavailable,
                "transient",
                ErrorClass::Transient,
            ),
            (
                RunError::CredentialAmbiguous {
                    credential: "key".into(),
                    candidate_ids: vec!["row1".into(), "row2".into()],
                },
                "credential_ambiguous",
                ErrorClass::Permanent,
            ),
        ] {
            let (queued, detail) = queued_admission_error(error);
            assert_eq!(detail, None);
            assert_eq!(queued.provider_code.as_deref(), Some(code));
            assert_eq!(queued.class, class);
        }
    }

    #[test]
    fn queued_run_error_copies_a_routing_quota_refusals_limit_window() {
        for (code, reason, class, provider_code, expected) in [
            (
                "account_pool_exhausted",
                "quota_exhausted",
                ErrorClass::Transient,
                "account_limit_exhausted",
                Some("five_hour"),
            ),
            (
                "pin_unavailable",
                "quota_exhausted",
                ErrorClass::Permanent,
                "account_selection_final",
                None,
            ),
            (
                "no_route",
                "quota_or_cooldown",
                ErrorClass::Permanent,
                "account_selection_final",
                None,
            ),
            (
                "no_route",
                "accounts_blocked",
                ErrorClass::Permanent,
                "account_selection_final",
                None,
            ),
            (
                "account_hold",
                "quota_exhausted",
                ErrorClass::Transient,
                "account_limit_exhausted",
                None,
            ),
        ] {
            let routing_detail = json!({"reason":reason, "limit_window":"five_hour"});
            let (error, detail) = queued_admission_error(RunError::AccountSelectionRefused(
                broca_core::AccountSelectionRefusal {
                    routing_code: code.into(),
                    class,
                    routing_detail: Some(Box::new(routing_detail.clone())),
                    retry_after_s: None,
                    resets_at_ms: None,
                    decision_id: None,
                },
            ));
            let wire = serde_json::to_value(
                broca_protocol::caller::SharedProviderError::from(error)
                    .with_admission_detail(detail.map(Box::new)),
            )
            .unwrap();
            assert_eq!(wire["provider_code"], provider_code, "{code}: {reason}");
            assert_eq!(wire["detail"]["routing_detail"], routing_detail);
            assert_eq!(
                wire.get("limit_window").and_then(Value::as_str),
                expected,
                "{code}: {reason}"
            );
        }
    }

    /// A sender hears that the disk is full, and only then: any other cause that passes is named
    /// by the code alone.
    #[test]
    fn a_full_disk_is_named_as_the_cause_of_a_refused_message() {
        use crate::actor::SendOutcome;
        use broca_session_store::{backend::BackendError, session::SessionError};
        use std::io::{Error, ErrorKind};

        for (kind, detail) in [
            (
                ErrorKind::StorageFull,
                json!({"class": "transient", "cause": "disk_full"}),
            ),
            (
                ErrorKind::QuotaExceeded,
                json!({"class": "transient", "cause": "disk_full"}),
            ),
            (ErrorKind::Interrupted, json!({"class": "transient"})),
        ] {
            let error = SessionError::Backend(BackendError::Io(Error::from(kind)));
            let SendOutcome::Transient(message) = crate::store_actor::unsaved(&error) else {
                panic!("{kind:?} passes");
            };
            let refused = admission_refusal(&ServeError::Transient(message)).unwrap();
            let body = serde_json::to_value(refused).unwrap();
            assert_eq!(body["code"], "transient", "{kind:?}");
            assert_eq!(body["detail"], detail, "{kind:?}");
        }
    }

    #[test]
    fn queued_account_refusal_preserves_its_class_wire_code_message_and_retry_hints() {
        for class in [
            ErrorClass::Transient,
            ErrorClass::Permanent,
            ErrorClass::Auth,
            ErrorClass::ContextOverflow,
        ] {
            let (error, detail) = queued_admission_error(RunError::AccountSelectionRefused(
                broca_core::AccountSelectionRefusal {
                    routing_code: "account_hold".into(),
                    retry_after_s: Some(17),
                    resets_at_ms: Some(123_456),
                    routing_detail: Some(Box::new(
                        json!({"reason":"concurrency_full", "reset_at_ms":123_456}),
                    )),
                    decision_id: Some("decision".into()),
                    class,
                },
            ));
            assert_eq!(error.class, class);
            assert_eq!(
                error.provider_code.as_deref(),
                Some("account_limit_exhausted")
            );
            assert_eq!(error.message, "the routing module refused to choose a provider account for this send (account_hold); retry after 17 s");
            assert_eq!(error.retry_after_secs, Some(17.0));
            assert_eq!(error.resets_at_ms, Some(123_456));
            assert_eq!(
                detail,
                Some(
                    json!({"routing_detail":{"reason":"concurrency_full", "reset_at_ms":123_456}})
                )
            );
        }
    }

    #[test]
    fn queued_usage_refusals_do_not_serve_routing_recheck_times_as_resets() {
        for (code, routing_detail, expected_reset) in [
            ("account_hold", json!({"until_ms": 123_456}), None),
            (
                "account_pool_exhausted",
                json!({"reset_at_ms": 123_456}),
                None,
            ),
            (
                "account_pool_reserve_limited",
                json!({"reset_at_ms": 123_456}),
                None,
            ),
            (
                "account_quota_unknown",
                json!({"reset_at_ms": 123_456}),
                None,
            ),
            ("no_eligible_account", json!({"reset_at_ms": 123_456}), None),
            (
                "no_route",
                json!({"reason": "quota_or_cooldown", "reset_at_ms": 123_456}),
                None,
            ),
            (
                "no_route",
                json!({"reason": "accounts_blocked", "reset_at_ms": 123_456}),
                None,
            ),
            (
                "no_route",
                json!({"reason": "concurrency_full", "reset_at_ms": 123_456}),
                Some(123_456),
            ),
            (
                "pin_unavailable",
                json!({"reason": "no_compatible_account", "reset_at_ms": 123_456}),
                Some(123_456),
            ),
        ] {
            let (error, detail) = queued_admission_error(RunError::AccountSelectionRefused(
                broca_core::AccountSelectionRefusal {
                    routing_code: code.into(),
                    retry_after_s: Some(17),
                    resets_at_ms: Some(123_456),
                    routing_detail: Some(Box::new(routing_detail.clone())),
                    decision_id: None,
                    class: ErrorClass::Transient,
                },
            ));
            assert_eq!(
                error.retry_after_secs,
                Some(17.0),
                "{code}: {routing_detail}"
            );
            assert_eq!(
                error.resets_at_ms, expected_reset,
                "{code}: {routing_detail}"
            );
            assert_eq!(detail, Some(json!({"routing_detail": routing_detail})));
            let summary = serde_json::to_value(crate::store_head::last_run_error(&error)).unwrap();
            assert_eq!(summary["retry_after_secs"], 17.0, "{code}: {summary}");
            assert_eq!(
                summary.get("resets_at_ms"),
                expected_reset.map(|ms| json!(ms)).as_ref(),
                "{code}: {summary}"
            );
        }
    }

    /// A transient open refusal (the session store's key still loading after a start) is answered
    /// with the retryable code `transient` and its cause; a permanent one keeps `open_failed`.
    /// Callers decide retries by code alone, so `open_failed` made a worker launch in the first
    /// seconds after a restart fail for good.
    #[test]
    fn a_transient_open_refusal_is_answered_transient_with_its_cause() {
        let key = crate::store_open::key_unavailable(1);
        let crate::registry::OpenError::Classified { reason, class } = key else {
            panic!("key_unavailable is a classified open error");
        };
        let served = ServeError::Open(reason.clone(), Some(class));
        let Some(AdmissionRefusal::Other(body)) = admission_refusal(&served) else {
            panic!("an open refusal has a plain body");
        };
        assert_eq!(body.code, "transient");
        assert_eq!(
            body.detail,
            Some(json!({"class": "transient", "cause": "key_unavailable"}))
        );
        assert_eq!(body.message, format!("open failed: {reason}"));
        let worded = ServeError::Open(
            "a temporary read failed".into(),
            Some(ErrorClass::Transient),
        );
        let Some(AdmissionRefusal::Other(body)) = admission_refusal(&worded) else {
            panic!("an open refusal has a plain body");
        };
        assert_eq!(
            body.detail,
            Some(json!({"class": "transient", "cause": "open_failed"}))
        );
        let permanent = ServeError::Open(
            "invalid run configuration".into(),
            Some(ErrorClass::Permanent),
        );
        let Some(AdmissionRefusal::Other(body)) = admission_refusal(&permanent) else {
            panic!("an open refusal has a plain body");
        };
        assert_eq!(body.code, "open_failed");
        assert_eq!(body.detail, Some(json!({"class": "permanent"})));
    }

    #[test]
    fn queued_permanent_and_transient_refusals_use_the_direct_send_code_and_message() {
        let (permanent, _) =
            queued_admission_error(RunError::Config("invalid run configuration".into()));
        assert_eq!(permanent.class, ErrorClass::Permanent);
        assert_eq!(permanent.provider_code.as_deref(), Some("open_failed"));
        assert_eq!(
            permanent.message,
            "open failed: run resolution failed: invalid run configuration"
        );
        let (transient, _) = queued_admission_error(RunError::Transient("catalog offline".into()));
        assert_eq!(transient.class, ErrorClass::Transient);
        assert_eq!(transient.provider_code.as_deref(), Some("transient"));
        assert_eq!(
            transient.message,
            ServeError::Transient(super::super::RUN_ADMISSION_RETRY.into()).to_string()
        );
    }

    #[test]
    fn queued_model_resolution_refusals_keep_the_provider_and_model() {
        use broca_core::run::{ModelUnknown, ProviderNotSignedIn};
        for (refusal, code, model) in [
            (
                RunError::ProviderNotSignedIn(ProviderNotSignedIn {
                    provider: "example-provider".into(),
                    model: None,
                }),
                "provider_not_signed_in",
                None,
            ),
            (
                RunError::ModelUnknown(ModelUnknown {
                    provider: "example-provider".into(),
                    model: "example-model".into(),
                }),
                "model_unknown",
                Some("example-model"),
            ),
        ] {
            let preflight = super::super::media_preflight_error(refusal.clone());
            let Some(AdmissionRefusal::Other(preflight)) = admission_refusal(&preflight) else {
                panic!("a media preflight model refusal has a plain body");
            };
            let (error, detail) = queued_admission_error(refusal);
            assert_eq!(error.class, ErrorClass::Permanent);
            assert_eq!(error.provider_code.as_deref(), Some(code));
            assert_eq!(preflight.code, code);
            let mut expected = json!({"class":"permanent", "provider":"example-provider"});
            if let Some(model) = model {
                expected["model"] = json!(model);
            }
            assert_eq!(detail.as_ref(), Some(&expected));
            assert_eq!(preflight.detail, Some(expected));
        }
    }

    #[test]
    fn queued_unresolved_provider_url_keeps_the_provider_and_placeholder() {
        let (error, detail) = queued_admission_error(RunError::ProviderUrlUnresolved(
            broca_core::run::ProviderUrlUnresolved {
                provider: "fixture".into(),
                placeholder: "${ACCOUNT_ID}".into(),
            },
        ));
        assert_eq!(error.class, ErrorClass::Permanent);
        assert_eq!(
            error.provider_code.as_deref(),
            Some("provider_url_unresolved")
        );
        assert_eq!(
            detail,
            Some(json!({
                "class": "permanent", "provider": "fixture", "placeholder": "${ACCOUNT_ID}"
            }))
        );
    }
}
