//! What one dispatched call resolved to, before its batch takes it.

use super::*;
use broca_session_store::record::MediaObject;

/// What a call resolved to, before the batch takes it: the result and outcome, the code the
/// outcome records, and what its post-tool hooks did.
pub(super) struct Resolved {
    pub(super) result: ToolResult,
    /// Objects already stored for this occurrence's saved answer, not live captures.
    pub(super) saved_media: Vec<MediaObject>,
    pub(super) outcome: CallOutcome,
    pub(super) reason: Option<String>,
    /// The tool plane proved the run's own scope or its parent ended.
    pub(super) scope_end: Option<String>,
    /// The refusal detail a received call's outcome records with its `reason` (see
    /// [`DispatchResult::Refused`]).
    pub(super) detail: Option<Value>,
    pub(super) hooks: Option<Value>,
    /// A hook replaced or withheld what the provider wrote
    /// ([`SettledResult::taken_out`](broca_core::SettledResult::taken_out)).
    pub(super) taken_out: bool,
    /// The provider of a call handed back for the person's steer, whose later terminal for it
    /// becomes a notice (see [`DispatchResult::Yielded`]).
    pub(super) yielded_by: Option<String>,
}

impl From<(ToolResult, CallOutcome)> for Resolved {
    fn from((result, outcome): (ToolResult, CallOutcome)) -> Self {
        Self {
            result,
            saved_media: Vec::new(),
            outcome,
            reason: None,
            scope_end: None,
            detail: None,
            hooks: None,
            taken_out: false,
            yielded_by: None,
        }
    }
}

/// A call that got no answer from its provider, which the runner answers itself.
pub(super) enum Unanswered {
    NotSent { reason: String },
    OutcomeUnknown { reason: String },
    ScopeDrained { reason: String, sent: bool },
}

/// The runner's own result and outcome for a call without an answer. No tool wrote it, so no hook
/// is asked about it:
/// - never sent is safe: the model gets an error result and may try again;
/// - sent with no result may have had its effect: the result warns the model before it acts on
///   the call again.
pub(super) fn resolve(call: &ToolCall, unanswered: Unanswered) -> (ToolResult, CallOutcome) {
    let error = |message: String| ToolResult {
        tool_call_id: call.tool_call_id.clone(),
        output: ToolOutput::error(message),
        cut: None,
        provider_error_code: None,
        refused: false,
        is_error: true,
    };
    match unanswered {
        Unanswered::NotSent { reason } => (
            error(format!("tool not dispatched: {reason}")),
            CallOutcome::Completed,
        ),
        Unanswered::OutcomeUnknown { reason } => (
            broca_core::tool_results::live_outcome_unknown_result(&call.tool_call_id, &reason),
            CallOutcome::Unknown,
        ),
        // Never sent, so the refusal is definite even if the scope's state cannot be proved.
        Unanswered::ScopeDrained {
            reason,
            sent: false,
        } => (
            broca_core::tool_results::route_drained_result(&call.tool_call_id, &reason),
            CallOutcome::Completed,
        ),
        // Sent with no result: the side effect may have applied, as with any lost reply.
        Unanswered::ScopeDrained { reason, sent: true } => (
            broca_core::tool_results::live_outcome_unknown_result(
                &call.tool_call_id,
                &format!("its route closed ({reason})"),
            ),
            CallOutcome::Unknown,
        ),
    }
}
