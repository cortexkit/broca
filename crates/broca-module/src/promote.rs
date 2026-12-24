//! `session.promote` (llm-runner `send_promote`): a queued send is moved into the running turn.
//!
//! The session's actor decides, because it alone orders the queue against the running run's step
//! boundaries. This module holds what a request and its answer look like on the way there.

use broca_protocol::{BindPrincipal, SendScope};
use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::promote::{PromoteReply, PromoteRequest};
use tokio::sync::oneshot;

use crate::registry::{LineageKey, LineageRegistry, OpenError};
use crate::serve::ServeError;

/// A request, with the caller that its route attests.
#[derive(Debug, Clone)]
pub struct Ask {
    pub principal: Option<BindPrincipal>,
    pub scope: SendScope,
    pub request: PromoteRequest,
}

pub type Answer = Result<PromoteReply, PromoteError>;

/// Why a request got no answer. Nothing was recorded for it.
#[derive(Debug)]
pub enum PromoteError {
    /// This build doesn't serve the operation (`broca_protocol::SEND_PROMOTE_SERVED`).
    Unsupported,
    /// The session's plan doesn't let the caller steer.
    NotPermitted,
    /// The caller used the request id for another send before.
    RequestIdReuse,
    Serve(ServeError),
}

impl From<ServeError> for PromoteError {
    fn from(error: ServeError) -> Self {
        Self::Serve(error)
    }
}

impl PromoteError {
    /// The llm-runner error code, the message and the detail of a refusal that only this operation
    /// makes, or else the error that any session operation can answer with.
    pub fn refusal(
        &self,
    ) -> Result<(&'static str, &'static str, Option<serde_json::Value>), &ServeError> {
        Ok(match self {
            Self::Unsupported => (
                errors::UNSUPPORTED,
                "this runner does not serve session.promote (send_promote undeclared)",
                None,
            ),
            Self::NotPermitted => (
                errors::SCOPE_OWNER_MISMATCH,
                "the session's plan does not let this caller send into its running turn",
                None,
            ),
            Self::RequestIdReuse => (
                errors::REQUEST_ID_REUSE,
                "this request_id was already used to promote another send",
                Some(serde_json::json!({"field": "send_id"})),
            ),
            Self::Serve(error) => return Err(error),
        })
    }
}

/// Answers `ask` about the session `key`, if this build serves the operation.
pub(crate) async fn route(registry: &LineageRegistry, key: &LineageKey, ask: Ask) -> Answer {
    if !broca_protocol::send_promote_served() {
        return Err(PromoteError::Unsupported);
    }
    ask_actor(registry, key, ask).await
}

/// Hands `ask` to the actor of the session `key`, again if that actor was just closing.
pub(crate) async fn ask_actor(registry: &LineageRegistry, key: &LineageKey, ask: Ask) -> Answer {
    let open = |error: OpenError| PromoteError::from(ServeError::from(error));
    loop {
        registry.check_move(key, true).map_err(open)?;
        registry.check_expired(key, None).await.map_err(open)?;
        let actor = registry.actor_for(key).await.map_err(open)?;
        let (reply, answer) = oneshot::channel();
        let command = crate::actor::LineageCmd::Promote {
            ask: Box::new(ask.clone()),
            reply,
        };
        if actor.send(command).await.is_ok() {
            if let Ok(answer) = answer.await {
                return answer;
            }
        }
    }
}
