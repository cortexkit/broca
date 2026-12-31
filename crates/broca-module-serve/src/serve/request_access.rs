//! What an operation does with its session, for the checks before it runs.

use super::*;

/// Whether `method` changes nothing, so a CANCEL may stop it at any point. The status of a sent
/// message is such a read too, although it is no [`is_session_read`].
pub(super) fn only_reads(method: &str) -> bool {
    is_session_read(method) || matches!(method, OP_SEND_STATUS | OP_SESSION_SEND_STATUS)
}

/// Whether `method` reads its session and is refused as a read while the session is moving or
/// after it moved away. The status of a sent message isn't: it is answered as it is stored, even
/// for a session that was left.
pub(super) fn is_session_read(method: &str) -> bool {
    (method == broca_module::model_change::COSTS_METHOD
        && broca_module::model_change::changes_model_in_a_run())
        || matches!(
            method,
            OP_READ
                | OP_HEAD
                | OP_RUN_RESULT
                | OP_RUN_TOOL_CALLS
                | OP_RUN_EVENT_GET
                | OP_STATUS
                | OP_RUN_ADMISSION
                | OP_SUBSCRIBE
                | OP_BASELINE
                | OP_TAG_MAP
                | OP_REQUEST_DUMP
                | broca_wire::plan_view::OP_SESSION_PLAN_VIEW
                | "session.upload_status"
                | cortexkit_role_llm_runner::ops::SESSION_HISTORY
                | cortexkit_role_llm_runner::ops::SESSION_OUTPUT_REFS
                | cortexkit_role_llm_runner::ops::SESSION_OUTPUT_REF_READ
        )
        || method == cortexkit_role_llm_runner::ops::SESSION_MEDIA_READ
}

/// Whether `method` moves a queued send into the running turn.
pub(super) fn promotes(method: &str) -> bool {
    method == cortexkit_role_llm_runner::ops::SESSION_PROMOTE
}

/// Whether `method` stops everything its session runs. It keeps the session's turn only until the
/// session's writer has taken it: the tool modules may need seconds to answer, and what is sent
/// meanwhile is queued by the writer.
pub(super) fn stops_everything(method: &str) -> bool {
    method == cortexkit_role_llm_runner::ops::SESSION_STOP_ALL
}

/// Refuses `method` on a session that is moving, moved away or was left.
pub(super) async fn check_access<H: ServeHandler>(
    handler: &H,
    session: &BrocaBindIdentity,
    method: &str,
    write: bool,
) -> Result<(), ServeError> {
    // `run.status`, `session.send_status` and `session.call_input_receipt` aren't checked here:
    // each answers for the session as it is stored.
    if method == OP_RUN_RESULT {
        handler.check_fate_migration(session).await
    } else {
        handler.check_migration(session, write).await
    }
}

/// Refuses a caller that may not ask for `method` on the session its route is bound to.
pub(super) async fn authorize_route_request<H: ServeHandler>(
    handler: &H,
    session: &BrocaBindIdentity,
    bind: &BindObservation,
    method: &str,
    params: &serde_json::Value,
) -> Result<(), ServeError> {
    if method == broca_module::model_change::COSTS_METHOD {
        // The preview checks the head reader policy against the same snapshot as its facts.
        // When disabled it answers unknown without looking at the bound session at all.
        Ok(())
    } else if method == OP_SEND || promotes(method) {
        // The session's writer checks a send's grants, and a promotion's as those of a steer.
        handler
            .authorize_session_send(session, bind.principal.as_ref())
            .await
    } else if broca_module::reader_admission::governs(method) {
        let admission = handler
            .authorize_session_read(session, &read_access(bind, method, params))
            .await;
        if matches!(admission, Err(ServeError::ReadAccessRefused))
            && matches!(
                method,
                cortexkit_role_llm_runner::ops::SESSION_OUTPUT_REFS
                    | cortexkit_role_llm_runner::ops::SESSION_OUTPUT_REF_READ
            )
            && carries_session_scope(handler, session, bind).await
        {
            return Ok(());
        }
        admission
    } else if method == OP_ADOPT {
        // Adoption checks both the principal and the scope, not the general session grant.
        // Its writer repeats that check against the session it actually found.
        Ok(())
    } else if broca_module::sealed_history::checks_its_caller(method) {
        Ok(())
    } else if method == OP_RETRACT {
        handler
            .authorize_session_retract(
                session,
                bind.principal.as_ref(),
                &bind.scope,
                retract_submission_id(params),
            )
            .await
    } else if method == OP_CANCEL {
        let at = match params.get("at") {
            None => Some(broca_records::record::RunCancelAt::Now),
            Some(at) => match at.as_str() {
                Some("now") => Some(broca_records::record::RunCancelAt::Now),
                Some("step_boundary") => Some(broca_records::record::RunCancelAt::StepBoundary),
                _ => None,
            },
        };
        handler
            .authorize_session_cancel(session, bind.principal.as_ref(), &bind.scope, at)
            .await
    } else if stops_everything(method) {
        broca_module::stop_all::check_params(params)?;
        // Whoever may stop the run at once may stop what it started.
        let now = Some(broca_records::record::RunCancelAt::Now);
        handler
            .authorize_session_cancel(session, bind.principal.as_ref(), &bind.scope, now)
            .await
    } else if method == OP_WARM {
        // A refresh sends a paid request on the session's account.
        handler
            .authorize_session_owner(session, bind.principal.as_ref(), &bind.scope)
            .await
    } else {
        let admission = handler
            .authorize_session(session, bind.principal.as_ref())
            .await;
        match admission {
            // Who owns a session that moved away can't be told here. Its release reads that from
            // the copy it deletes, and refuses anybody else.
            Err(ServeError::SessionMoved { .. } | ServeError::SessionArchived { .. })
                if method == OP_RELEASE =>
            {
                Ok(())
            }
            admission => admission,
        }
    }
}

/// Whether the route was opened under the scope the session belongs to. The daemon opens such a
/// route only for the scope's owner and the modules the owner lets work under it: a tool that
/// was given a reference to another tool's output opens it this way, without being a reader of
/// the chat.
async fn carries_session_scope<H: ServeHandler>(
    handler: &H,
    session: &BrocaBindIdentity,
    bind: &BindObservation,
) -> bool {
    let broca_protocol::SendScope::Stamped(stamp) = &bind.scope else {
        return false;
    };
    handler.frozen_scope(session).await.is_some_and(|frozen| {
        frozen.owner == stamp.scope.owner && frozen.scope_ref == stamp.scope.scope_ref
    })
}
