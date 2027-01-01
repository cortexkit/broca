use broca_protocol::error::{SPENDING_PLACEMENT_CHANGED, SPEND_CHECK_UNAVAILABLE};
use broca_records::record::{QueuedAdmissionFailure, SendEndReason};
use serde::Deserialize;
use serde_json::Value;

pub(crate) struct Projection {
    pub(crate) reason: &'static str,
    pub(crate) cause: Option<&'static str>,
    pub(crate) detail: Option<Box<Value>>,
}

/// A pre-start spending refusal uses the ordinary retraction format. Only an error
/// readable as the send's own run error can refine `start_refused` on the wire.
pub(crate) fn project(
    reason: &SendEndReason,
    stored: Option<&Value>,
    run: &str,
) -> Option<Projection> {
    let stored = stored?;
    let failure = QueuedAdmissionFailure::deserialize(stored).ok()?;
    if failure.run_id.0 != run {
        return None;
    }
    if *reason == SendEndReason::SpendLimitReached {
        return from_run_error(&stored["error"]);
    }
    if *reason != SendEndReason::StartRefused {
        return None;
    }
    match (
        failure.error.provider_code.as_deref()?,
        failure.error.cause.as_deref(),
    ) {
        (SPEND_CHECK_UNAVAILABLE, cause) => Some(Projection {
            reason: SPEND_CHECK_UNAVAILABLE,
            cause: cause
                .filter(|cause| *cause == "database_damaged")
                .map(|_| "database_damaged"),
            detail: None,
        }),
        (broca_wire::ACCOUNT_SELECTION_FINAL, Some(SPENDING_PLACEMENT_CHANGED)) => {
            Some(Projection {
                reason: "start_refused",
                cause: Some(SPENDING_PLACEMENT_CHANGED),
                detail: None,
            })
        }
        _ => None,
    }
}

pub(super) fn from_run_error(error: &Value) -> Option<Projection> {
    Some(Projection {
        reason: broca_protocol::spend_budget::SPEND_LIMIT_REACHED,
        cause: None,
        detail: Some(Box::new(
            broca_protocol::SpendDeclined::limit_from_error(error)?.clone(),
        )),
    })
}

#[test]
fn spending_send_end_refines_only_its_own_readable_start_refusal() {
    use serde_json::json;

    let error = json!({"run_id":"run", "error":{
        "provider_code":"spend_check_unavailable", "class":"transient",
        "cause":"database_damaged", "message":"spending cannot be checked"
    }});
    let projection = project(&SendEndReason::StartRefused, Some(&error), "run").unwrap();
    assert_eq!(projection.reason, "spend_check_unavailable");
    assert_eq!(projection.cause, Some("database_damaged"));
    assert!(project(&SendEndReason::RoutingRefused, Some(&error), "run").is_none());
    assert!(project(&SendEndReason::StartRefused, Some(&error), "another").is_none());
    assert!(project(
        &SendEndReason::StartRefused,
        Some(&json!({"error":{"provider_code":"spend_check_unavailable"}})),
        "run"
    )
    .is_none());
}
