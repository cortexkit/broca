use std::borrow::Cow;

use broca_core::tool_plane::{
    model_refusal_detail, refusal_detail, DispatchResult, ToolPlaneError,
};
use broca_core::UncutResult;
use cortexkit_role_tool_provider::call::VersionedSchemaPin;
use cortexkit_role_tool_provider::catalog::is_schema_digest;
use cortexkit_role_tool_provider::errors::{TOOL_MAJOR_CHANGED, TOOL_SCHEMA_CHANGED};
use serde_json::Value;

use crate::connection::RejectedMessage;

pub(super) fn model_detail_text(refusal: &RejectedMessage) -> Option<String> {
    match model_refusal_detail(refusal.provider_detail())? {
        Cow::Borrowed(_) => Some(refusal.detail()),
        Cow::Owned(detail) => Some(detail.to_string()),
    }
}

pub(super) fn model_outage_detail(refusal: &RejectedMessage) -> String {
    model_detail_text(refusal).unwrap_or_else(|| refusal.message().to_owned())
}

pub(super) fn model_not_sent_reason(mut error: ToolPlaneError) -> String {
    // At route setup, the model gets a not-sent reason in prose rather than a JSON result.
    if let ToolPlaneError::Permanent { detail, .. } = &mut error {
        *detail = model_refusal_detail(detail.as_ref()).map(Cow::into_owned);
    }
    error.to_string()
}

pub(super) fn terminal(
    msg: &RejectedMessage,
    module: &str,
    routed: bool,
    tool: &str,
    sent_pin: Option<&str>,
    result: UncutResult,
) -> DispatchResult {
    let detail = msg.provider_detail();
    match msg.code() {
        TOOL_MAJOR_CHANGED => {}
        TOOL_SCHEMA_CHANGED if routed || schema_change(detail, tool, sent_pin) => {}
        _ => return DispatchResult::Completed(result),
    }
    let mut detail = refusal_detail(module, detail);
    if routed {
        // Refreshing the default provider cannot repair a refusal from the routed target.
        detail["routed_target"] = Value::Bool(true);
    }
    DispatchResult::Refused {
        result,
        code: msg.code().to_owned(),
        detail,
    }
}

/// Verify against the pin sent with this attempt, not a catalog read after the refusal.
/// Only matching evidence enters the local schema-change event path; pins are stored as given.
fn schema_change(detail: Option<&Value>, tool: &str, sent_pin: Option<&str>) -> bool {
    let (Some(detail), Some(sent_pin)) = (detail.and_then(Value::as_object), sent_pin) else {
        return false;
    };
    let member = |key| detail.get(key).and_then(Value::as_str);
    let (Some(expected), Some(current)) = (member("expected"), member("current")) else {
        return false;
    };
    if member("tool") != Some(tool) {
        return false;
    }
    let sent = VersionedSchemaPin::parse(sent_pin);
    let digest = match &sent {
        Ok(VersionedSchemaPin::Tp1(pin)) => pin.schema_digest.as_str(),
        Ok(VersionedSchemaPin::Tp2(pin)) => pin.schema_digest.as_str(),
        _ => return false,
    };
    (expected == sent_pin || expected == digest)
        && (is_schema_digest(current)
            || VersionedSchemaPin::parse(current).is_ok_and(|pin| pin.tool() == tool))
}
