//! The model list check of a send that creates its session, asked before the session's actor.
//! Every other send is checked by the actor, which knows whether the send joins a run or repeats
//! an earlier one (`store_actor::send_list`).

use broca_core::RunError;
use broca_protocol::{BindPrincipal, SendScope};

use crate::registry::{LineageKey, LineageRegistry};
use crate::serve::{ServeError, ServeHandler as _, RUN_ADMISSION_RETRY};

/// Asks for a send to `session` before its attachments are checked against the list, and before an
/// actor is opened, because opening one creates the session. A session that is already there
/// leaves the question to its actor.
pub(crate) async fn check_before_creating(
    registry: &LineageRegistry,
    session: &LineageKey,
) -> Result<(), ServeError> {
    let Some(check) = registry.send_list_check() else {
        return Ok(());
    };
    if registry.session_written(session)? {
        return Ok(());
    }
    check.may_admit().await.map_err(refused)
}

/// Asks for a send to a session without a run before the send's plan, whose model comes from the
/// list, is checked. The caller's right to send is settled first, and so is a key that the
/// session already holds, as for a send that waits for a restart to start its first run.
pub(crate) async fn check_before_plan(
    registry: &LineageRegistry,
    session: &LineageKey,
    send_id: Option<&str>,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
) -> Result<(), ServeError> {
    let Some(check) = registry.send_list_check() else {
        return Ok(());
    };
    registry
        .check_first_send_scope(session, principal, scope)
        .await?;
    if let Some(send_id) = send_id {
        match registry.send_status(session, send_id, principal).await {
            Err(ServeError::UnknownSend) => {}
            Err(error) => return Err(error),
            Ok(_) => return Ok(()),
        }
    }
    check.may_admit().await.map_err(refused)
}

fn refused(error: RunError) -> ServeError {
    match error {
        RunError::CatalogWithdrawn(refusal) => ServeError::CatalogWithdrawn(refusal),
        error => {
            tracing::warn!(?error, "no model list for a new session's first send");
            ServeError::Transient(RUN_ADMISSION_RETRY.into())
        }
    }
}
