//! `Debug` for a `session.read` page.
//!
//! Written by hand so that a page of the runner's own rows prints as it did before pages of
//! closed rows existed: recorded answers in tests hold that text.

use std::fmt;

use crate::SessionReadResponse;

impl fmt::Debug for SessionReadResponse {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            messages,
            next_from_ordinal,
            head,
            lineage_id,
            history_version,
            incarnation,
            lineage_state,
            tools,
            tools_run_id,
            deferred_calls,
            late_approvals,
            open_batch,
            next_late_after,
            row_shape,
        } = self;
        let mut page = f.debug_struct("SessionReadResponse");
        page.field("messages", messages)
            .field("next_from_ordinal", next_from_ordinal)
            .field("head", head)
            .field("lineage_id", lineage_id)
            .field("history_version", history_version)
            .field("incarnation", incarnation)
            .field("lineage_state", lineage_state)
            .field("tools", tools)
            .field("tools_run_id", tools_run_id)
            .field("deferred_calls", deferred_calls)
            .field("late_approvals", late_approvals)
            .field("open_batch", open_batch)
            .field("next_late_after", next_late_after);
        if let Some(row_shape) = row_shape {
            page.field("row_shape", row_shape);
        }
        page.finish()
    }
}
