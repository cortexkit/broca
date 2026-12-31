//! The wire forms of the operations that move a chat between harnesses while its closed messages
//! stay where they are: freezing its session, lifting the freeze, handing over the messages in
//! use, taking the chat in elsewhere, leaving the session for good and releasing a part.

use broca_protocol::{BindPrincipal, SendScope};
use cortexkit_role_llm_runner::ops;
use cortexkit_role_llm_runner::sealed::{
    FreezeRequest, ImportRequest, LeaveAnswer, LeaveRequest, ReleasePartAnswer, ReleasePartRequest,
};
use serde_json::Value;

use crate::harness_move::{AbortRequest, MoveAnswer, MoveCaller, MoveRequest};
use crate::move_in::Project;
use crate::registry::leaving::SealedHistoryError;
use crate::registry::{LineageKey, LineageRegistry};

pub mod offer;
pub mod package;

/// An operation and its decoded request.
#[derive(Debug, Clone, PartialEq)]
pub enum Operation {
    Freeze(FreezeRequest),
    Abort(AbortRequest),
    Import(Box<ImportRequest>),
    Leave(LeaveRequest),
    ReleasePart(ReleasePartRequest),
    Package(package::Operation),
}

/// Whether `method` decides itself whether its caller may ask, as all of these operations do.
/// Whoever may not gets the refusal that belongs to them, and the runner that reads a package has
/// a route of its own, which isn't bound to the package's session.
pub fn checks_its_caller(method: &str) -> bool {
    offer::operations().any(|operation| operation == method)
}

/// Answers a transfer operation, or returns `None` for an unrelated method.
pub async fn answer(
    registry: &LineageRegistry,
    session: &LineageKey,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
    project: Option<Project>,
    method: &str,
    params: &Value,
) -> Option<Result<Value, SealedHistoryError>> {
    let decoded = decode(method, params)?;
    // The restore coordinator probes even chats that never switched harnesses.
    // An ordinary abort can discard a chat, so only lift a restored freeze here.
    let move_id = match decoded.as_ref() {
        Ok(Operation::Abort(request)) if request.move_id.starts_with("restore:") => {
            let lifted = registry.lift_restored_freeze(session, principal, scope, request);
            return Some(lifted.await.map(|lifted| {
                if lifted {
                    serde_json::json!({"lifted":"frozen"})
                } else {
                    serde_json::json!({})
                }
            }));
        }
        Ok(Operation::Freeze(request)) => Some(&request.move_id),
        Ok(Operation::Import(request)) => Some(&request.move_id),
        Ok(Operation::Leave(request)) => Some(&request.move_id),
        Ok(Operation::Package(package::Operation::Export(request))) => Some(&request.move_id),
        _ => None,
    };
    if move_id.is_some_and(|id| id.starts_with("restore:")) {
        return Some(Err(SealedHistoryError::InvalidParams {
            field: Some("move_id".into()),
            message: "move ids starting with restore: are reserved for a restore".into(),
        }));
    }
    Some(match decoded {
        Ok(operation) => run(registry, session, principal, scope, project, operation).await,
        Err(error) => Err(error),
    })
}

/// Decodes `method`'s request, or `None` for a method that isn't one of these.
fn decode(method: &str, params: &Value) -> Option<Result<Operation, SealedHistoryError>> {
    match method {
        ops::HARNESS_MOVE_FREEZE => Some(strict(params).map(Operation::Freeze)),
        ops::HARNESS_MOVE_ABORT => Some(strict(params).map(Operation::Abort)),
        ops::HARNESS_MOVE_IMPORT => {
            Some(strict(params).map(|request| Operation::Import(Box::new(request))))
        }
        ops::SEALED_HISTORY_LEAVE => Some(strict(params).map(Operation::Leave)),
        ops::SEALED_HISTORY_RELEASE_PART => Some(strict(params).map(Operation::ReleasePart)),
        _ => Some(package::decode(method, params)?.map(Operation::Package)),
    }
}

fn strict<T: serde::de::DeserializeOwned>(params: &Value) -> Result<T, SealedHistoryError> {
    serde_json::from_value(params.clone()).map_err(|error| SealedHistoryError::InvalidParams {
        field: broca_wire::failing_field::<T>(params, &error),
        message: error.to_string(),
    })
}

/// Runs `operation`. A part's release names its own session, so there the route only says who
/// asks.
async fn run(
    registry: &LineageRegistry,
    session: &LineageKey,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
    project: Option<Project>,
    operation: Operation,
) -> Result<Value, SealedHistoryError> {
    let harness_move = |request| async {
        let caller = MoveCaller {
            principal: principal.cloned(),
            scope: scope.clone(),
        };
        let answer = registry.route_harness_move(session, caller, request);
        match answer.await.map_err(SealedHistoryError::Move)? {
            MoveAnswer::Freeze(answer) => Ok(serde_json::to_value(answer)),
            MoveAnswer::Aborted | MoveAnswer::Dropped => {
                Ok::<_, SealedHistoryError>(Ok(serde_json::json!({})))
            }
        }
    };
    let answer = match operation {
        Operation::Freeze(request) => harness_move(MoveRequest::Freeze(request)).await?,
        Operation::Abort(request) => harness_move(MoveRequest::Abort(request)).await?,
        Operation::Import(request) => {
            let taken = registry.move_in(session, principal, scope, project, *request);
            serde_json::to_value(taken.await?)
        }
        Operation::Leave(request) => {
            registry
                .leave_session(session, principal, scope, &request)
                .await?;
            serde_json::to_value(LeaveAnswer::default())
        }
        Operation::ReleasePart(request) => serde_json::to_value(ReleasePartAnswer::new(
            registry.release_part(principal, scope, &request).await?,
        )),
        Operation::Package(operation) => {
            return Ok(package::run(registry, session, principal, scope, operation).await?)
        }
    };
    answer.map_err(|error| SealedHistoryError::Transient(error.to_string()))
}

#[cfg(test)]
mod tests;
