//! `harness_move.freeze` and `harness_move.abort` as a session's actor takes and answers them
//! (llm-runner `harness_move`): a coordinator stops a chat here before it moves the chat to
//! another harness, or lets it go on.

use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::sealed::{FreezeAnswer, FreezeRequest};

/// Who sent the request: the module and the scope the daemon stamped on its route, never what the
/// request itself says.
#[derive(Debug, Clone)]
pub struct MoveCaller {
    pub principal: Option<broca_protocol::BindPrincipal>,
    pub scope: broca_protocol::SendScope,
}

/// `harness_move.abort {move_id, request_key}`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AbortRequest {
    pub move_id: String,
    pub request_key: String,
}

#[derive(Debug, Clone)]
pub enum MoveRequest {
    Freeze(FreezeRequest),
    Abort(AbortRequest),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MoveAnswer {
    Freeze(FreezeAnswer),
    Aborted,
    /// The move that brought the chat into this session was aborted before the chat went on here.
    /// The session is released, and may still have to be deleted.
    Dropped,
}

/// Why a request was refused. Nothing was written for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MoveRefusal {
    /// The caller isn't the module that owns the session. Says nothing about the session.
    NotPermitted,
    /// The request's key belongs to another request of a move.
    KeyReused,
    /// Another move holds the session: a move to another computer, or a freeze for
    /// another move to a harness.
    Conflict,
    /// The chat's older messages are in earlier parts, and the request doesn't ask for them.
    SealedHistoryRequired,
    /// The chat's older messages are in earlier parts, and its own closed messages can't be named.
    SealedHistoryUnavailable {
        reason: &'static str,
    },
    /// The chat went on in another session, so this one can't be frozen again or go on.
    Left,
    /// The chat already goes on in this session, so the move that brought it can't be undone.
    Started,
    UnknownSession,
    InvalidParams {
        field: &'static str,
    },
    /// The session couldn't be read or written just now. The same request may succeed later.
    Unavailable(String),
}

impl MoveRefusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotPermitted => errors::HARNESS_MOVE_NOT_PERMITTED,
            Self::KeyReused => errors::HARNESS_MOVE_KEY_REUSED,
            Self::Conflict => errors::HARNESS_MOVE_CONFLICT,
            Self::SealedHistoryRequired => errors::SEALED_HISTORY_REQUIRED,
            Self::SealedHistoryUnavailable { .. } => errors::SEALED_HISTORY_UNAVAILABLE,
            Self::Left => errors::SESSION_LEFT,
            Self::Started => errors::HARNESS_MOVE_STARTED,
            Self::UnknownSession => errors::UNKNOWN_SESSION,
            Self::InvalidParams { .. } => errors::INVALID_PARAMS,
            Self::Unavailable(_) => errors::TRANSIENT,
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::NotPermitted => "only the session's owner may do this".into(),
            Self::KeyReused => "this request key belongs to another request".into(),
            Self::Conflict => "another move holds the session".into(),
            Self::SealedHistoryRequired => {
                "the chat's older messages are in closed parts, so the move has to ask for them"
                    .into()
            }
            Self::SealedHistoryUnavailable { .. } => {
                "the session's closed messages can't be named for a move".into()
            }
            Self::Left => "this session's chat went on in another session".into(),
            Self::Started => "the chat already goes on in this session".into(),
            Self::UnknownSession => "session does not exist".into(),
            Self::InvalidParams { field } => format!("{field} is empty or too long"),
            Self::Unavailable(message) => message.clone(),
        }
    }

    /// The refusal's `detail`, when its code has one.
    pub fn detail(&self) -> Option<serde_json::Value> {
        match self {
            Self::InvalidParams { field } => Some(serde_json::json!({ "field": field })),
            Self::SealedHistoryUnavailable { reason } => {
                Some(serde_json::json!({ "reason": reason }))
            }
            _ => None,
        }
    }
}

/// An actor's answer. `None` in place of a result means the actor is closing: the caller asks the
/// session's next actor.
pub type MoveOutcome = Option<Result<MoveAnswer, MoveRefusal>>;

/// The bounds the contract sets for the two names a request carries, which the records keep.
pub(crate) fn check_names(move_id: &str, request_key: &str) -> Result<(), MoveRefusal> {
    for (field, text, max) in [("move_id", move_id, 128), ("request_key", request_key, 256)] {
        if text.is_empty() || text.chars().nth(max).is_some() {
            return Err(MoveRefusal::InvalidParams { field });
        }
    }
    Ok(())
}

pub(crate) fn check_caller(
    ownership: &broca_core::SessionOwnershipV1,
    caller: &MoveCaller,
) -> Result<(), MoveRefusal> {
    let principal = caller.principal.as_ref();
    if crate::registry::leaving::may_move(ownership, principal, &caller.scope) {
        Ok(())
    } else {
        Err(MoveRefusal::NotPermitted)
    }
}
