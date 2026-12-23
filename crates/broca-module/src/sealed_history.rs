//! The wire forms of the operations that leave a session and release a part.

use broca_protocol::{BindPrincipal, SendScope};
use cortexkit_role_llm_runner::ops;
use cortexkit_role_llm_runner::sealed::{
    LeaveAnswer, LeaveRequest, ReleasePartAnswer, ReleasePartRequest,
};
use serde_json::Value;

use crate::registry::leaving::SealedHistoryError;
use crate::registry::{LineageKey, LineageRegistry};

/// Whether this build answers the operations. It answers them as unknown until one is released
/// that also declares them: a chat that was left can only be read by builds that know the mark,
/// so those have to be installed everywhere first.
pub const SERVED: bool = false;

/// An operation and its decoded request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Operation {
    Leave(LeaveRequest),
    ReleasePart(ReleasePartRequest),
}

/// Decodes `method`'s request, or `None` for a method that isn't one of these, which every one
/// is while they aren't `served`.
pub fn decode(
    method: &str,
    params: &Value,
    served: bool,
) -> Option<Result<Operation, SealedHistoryError>> {
    if !served {
        return None;
    }
    match method {
        ops::SEALED_HISTORY_LEAVE => Some(strict(params).map(Operation::Leave)),
        ops::SEALED_HISTORY_RELEASE_PART => Some(strict(params).map(Operation::ReleasePart)),
        _ => None,
    }
}

fn strict<T: serde::de::DeserializeOwned>(params: &Value) -> Result<T, SealedHistoryError> {
    serde_json::from_value(params.clone()).map_err(|error| SealedHistoryError::InvalidParams {
        field: broca_wire::failing_field::<T>(params, &error),
        message: error.to_string(),
    })
}

/// Runs `operation` for the caller of a route bound to `session`. A part's release names its
/// own session, so there the route only says who asks.
pub async fn run(
    registry: &LineageRegistry,
    session: &LineageKey,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
    operation: Operation,
) -> Result<Value, SealedHistoryError> {
    let answer = match operation {
        Operation::Leave(request) => {
            registry
                .leave_session(session, principal, scope, &request)
                .await?;
            serde_json::to_value(LeaveAnswer::default())
        }
        Operation::ReleasePart(request) => serde_json::to_value(ReleasePartAnswer::new(
            registry.release_part(principal, scope, &request).await?,
        )),
    };
    answer.map_err(|error| SealedHistoryError::Transient(error.to_string()))
}

#[cfg(test)]
mod tests;
