//! What an operation does with its session, for the checks before it runs.

use super::*;

/// Whether `method` only reads its session: its migration check is a read check, and a CANCEL may
/// stop it at any point.
pub(super) fn is_session_read(method: &str) -> bool {
    matches!(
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
    ) || method == cortexkit_role_llm_runner::ops::SESSION_MEDIA_READ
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
