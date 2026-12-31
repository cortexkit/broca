//! What a refusal by the daemon says about sending the same thing again: whether a refused route open
//! is worth another try, and whether a request on an open route ever reached its module.

use super::{ConnError, RejectedMessage};

/// The protocol owns whether an individual route open may retry its refusal.
pub(crate) fn route_open_is_retryable(code: &str) -> bool {
    // Model a future root-local retryable code without changing the pinned protocol.
    // The stand-in is unreachable in shipping builds and has no effect on real codes.
    #[cfg(all(test, feature = "test-clock"))]
    if code == "test_root_busy" {
        return true;
    }
    subc_protocol::error_codes::is_retryable_route_open(code)
}

/// Whether the daemon refused a route in a way that is otherwise worth waiting out, and says that
/// waiting won't bring the module back: nothing is starting it.
pub(crate) fn not_coming_back(refusal: &RejectedMessage) -> bool {
    use subc_protocol::error_codes::{is_retryable_route_open, is_retryable_route_open_refusal};
    let mut body = subc_protocol::ErrorBody::new(refusal.code(), refusal.message());
    body.detail = refusal.provider_detail().cloned();
    is_retryable_route_open(refusal.code()) && !is_retryable_route_open_refusal(&body)
}

/// Whether opening the refused route again after a wait can succeed. A refused open carried no
/// request, so it may always be made again; this only says whether that is worth the wait.
pub(crate) fn route_open_may_clear(refusal: &RejectedMessage) -> bool {
    route_open_is_retryable(refusal.code()) && !not_coming_back(refusal)
}

/// Whether a route.open refusal describes the whole module, so one caller's refusal is
/// news for every caller sharing its gate. This list is deliberately narrower than the
/// protocol's retryable codes: a busy root or unavailable session address only makes its
/// own route wait, and must not pace other roots or sessions behind a module-wide outage.
pub(crate) fn is_module_availability_refusal(code: &str) -> bool {
    use subc_protocol::error_codes::{
        MODULE_RELOADING, MODULE_TIMEOUT, MODULE_WARMING, TARGET_UNAVAILABLE,
    };
    matches!(
        code,
        TARGET_UNAVAILABLE | MODULE_WARMING | MODULE_RELOADING | MODULE_TIMEOUT
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ToolRouteRefusal {
    Reopen,
    OutcomeUnknown,
    Other,
}

/// Retrying a provider's route_not_bound and route_reclaimed refusals is safe only because the
/// provider guarantees they happen before dispatch. The daemon guarantees the same for
/// unknown_channel and stale_route_epoch: the module never saw the request. A call that was running
/// when its root was reclaimed may have applied side effects and must never be sent again. The code
/// alone doesn't say who sent it; for a tool call, `ToolNonDelivery` asks that too.
pub(crate) fn classify_tool_route_code(code: &str) -> ToolRouteRefusal {
    match code {
        "unknown_channel" => ToolRouteRefusal::Reopen,
        "stale_route_epoch" | "route_not_bound" | "route_reclaimed" => ToolRouteRefusal::Reopen,
        "outcome_unknown_root_reclaimed" => ToolRouteRefusal::OutcomeUnknown,
        _ => ToolRouteRefusal::Other,
    }
}

/// Whether an error reply on an open route proves that the request never reached the module, so
/// that the same request may be sent again on a fresh route: the module is being restarted, or the
/// route is gone. Every kind of request asks this one question; they differ only in how long they
/// go on trying.
pub(crate) fn refused_before_delivery(code: &str) -> bool {
    code == subc_protocol::error_codes::MODULE_RELOADING
        || classify_tool_route_code(code) == ToolRouteRefusal::Reopen
}

/// Whether a failed request on an open route is proven not to have reached the module: it was
/// refused before the delivery ([`refused_before_delivery`]), or its route had closed before it
/// could be queued for sending.
pub(crate) fn never_delivered(error: &ConnError) -> bool {
    match error {
        ConnError::Rejected(refusal) => refused_before_delivery(refusal.code()),
        ConnError::StaleRouteHandle(_) => true,
        ConnError::Transport(_)
        | ConnError::ToolCallCancelled
        | ConnError::Protocol(_)
        | ConnError::StreamLagged { .. } => false,
    }
}
