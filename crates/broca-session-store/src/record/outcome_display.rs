use broca_protocol::{ToolOutput, ToolResult};

use super::{CallOutcome, OutcomeDisplayFact, ToolOutcome, ToolReply, Unanswered};

impl OutcomeDisplayFact {
    /// Project a newly recorded terminal from its matching stored reply, if any. The reply
    /// can carry the actual finish even when recovery has to create a new outcome record.
    /// Set `cancel_requested_before_outcome` only if this run's cancel request precedes the
    /// outcome in record order, even when both were recorded in the same millisecond.
    pub fn for_terminal(
        outcome: &ToolOutcome,
        reply: Option<&ToolReply>,
        closed_at_ms: u64,
        cancel_requested_before_outcome: bool,
    ) -> Self {
        let result = reply.map(|reply| &reply.result);
        let (name, unanswered) = match outcome.outcome {
            CallOutcome::Completed => completed(outcome, result),
            // A person who stops a turn reads that the call was cancelled, also when it had been
            // sent and nobody knows what it did. The result stored for the model says that its
            // effect is unknown.
            CallOutcome::Interrupted | CallOutcome::Unknown if cancel_requested_before_outcome => {
                ("cancelled", Some(Unanswered::Interrupted))
            }
            CallOutcome::Interrupted | CallOutcome::Unknown => {
                ("interrupted", Some(Unanswered::Interrupted))
            }
            CallOutcome::MaxSteps => ("error", Some(Unanswered::Cancelled)),
            CallOutcome::NotDispatched => match outcome
                .detail
                .as_ref()
                .map(broca_protocol::json::Json::parse)
                .as_ref()
                .and_then(|detail| detail.get("kind"))
                .and_then(serde_json::Value::as_str)
            {
                Some("denied" | "policy_blocked") => ("denied", Some(Unanswered::Denied)),
                Some("validation_failed" | "unavailable") => {
                    ("error", Some(Unanswered::NotExecuted))
                }
                // A routed call proven unsent can have an intent key but no structured detail.
                // The key identifies the call; it does not say why dispatch failed.
                _ => ("error", None),
            },
        };
        Self {
            finished_at_ms: Some(
                reply
                    .and_then(|reply| reply.finished_at_ms)
                    .or(outcome.finished_at_ms)
                    .unwrap_or(closed_at_ms),
            ),
            outcome: Some(name.into()),
            output_bytes: Some(result.map_or(0, |result| result.output.display_bytes())),
            unanswered,
        }
    }
}

fn completed(
    outcome: &ToolOutcome,
    result: Option<&ToolResult>,
) -> (&'static str, Option<Unanswered>) {
    // Both hook refusals are stored as error results; the outcome's reason identifies which one.
    match (
        outcome.reason.as_deref(),
        result.map(|result| &result.output),
    ) {
        (Some("pre_tool_denied"), _) => ("denied", Some(Unanswered::Denied)),
        (Some("pre_tool_unavailable"), _) => ("error", Some(Unanswered::NotExecuted)),
        (_, Some(ToolOutput::Denied { .. })) => ("denied", Some(Unanswered::Denied)),
        (
            _,
            Some(ToolOutput::Error {
                nothing_sent: Some(true),
                ..
            }),
        ) => ("error", Some(Unanswered::NotExecuted)),
        (_, Some(ToolOutput::Error { .. })) => ("error", None),
        _ if result.map_or(outcome.is_error, |result| result.is_error) => ("error", None),
        _ => ("ok", None),
    }
}

#[cfg(test)]
#[path = "outcome_display_tests.rs"]
mod tests;
