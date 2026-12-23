//! One WARN per failed attempt, shared by the HTTPS/SSE and websocket pipes.
//!
//! The provider's message text is never logged here: it can echo request content, so only
//! the typed outcome, class, code and local timing are recorded.

use std::sync::atomic::Ordering;

use super::{AttemptFailure, AttemptOutcome, AttemptTrace, ProviderError};

/// One WARN for an in-stream provider error, shared by the websocket and SSE pipes so both
/// carry the same fields. The provider's message text is never logged: it can echo request
/// content, so only the typed outcome, class, code and local timing are recorded.
pub(super) fn warn_stream_failure(
    failure: &AttemptFailure,
    trace: &AttemptTrace,
    decision: &str,
    reason: &str,
    transport: &str,
) {
    if trace.ephemeral_session {
        let operation = if transport == "sse" {
            "model sse attempt failed"
        } else {
            "model websocket attempt failed"
        };
        warn_private_failure(&failure.error, trace, operation);
        return;
    }
    let cut = failure.output_ceiling.as_ref();
    let gaps = trace.content_gaps.snapshot();
    if transport == "sse" {
        tracing::warn!(
            target: "provider",
            outcome = ?failure.outcome,
            class = ?failure.error.class,
            provider_code = failure.error.provider_code.as_deref().unwrap_or("none"),
            refusal_category = failure.error.refusal.as_ref().and_then(|refusal| refusal.reason.as_deref()),
            elapsed_ms = %trace.elapsed_since_send().map(|elapsed| elapsed.as_millis().to_string()).unwrap_or_else(|| "unknown".into()),
            response_bytes = trace.response_len,
            max_content_gap_ms = gaps.max_content_gap_ms,
            first_content_ms = gaps.first_content_ms,
            tail_gap_ms = gaps.tail_gap_ms,
            max_gap_after_event = gaps.max_gap_after_event,
            transport = transport,
            close_code = %trace.websocket_close_code.as_ref().map(|code| code.load(Ordering::Acquire)).filter(|code| *code != 0).map(|code| code.to_string()).unwrap_or_else(|| "none".into()),
            provider_stop_reason = cut.map(|cut| cut.provider_stop_reason.as_str()),
            max_output_tokens = %cut.and_then(|cut| cut.max_output_tokens).map(|cap| cap.to_string()).unwrap_or_else(|| "unknown".into()),
            output_tokens = cut.and_then(|cut| cut.output_tokens),
            tool_name = cut.map(|cut| cut.tool_name.as_str()),
            argument_bytes = cut.map(|cut| cut.argument_bytes),
            socket_generation = trace.socket_generation,
            socket_reused = trace.socket_reused,
            socket_age_ms = trace.socket_age_ms(),
            socket_since_last_completed_ms = trace.socket_since_last_completed_ms(),
            output_seen = trace.output_seen,
            retry_decision = decision,
            retry_reason = reason,
            error_frame = trace.wrapped_error_frame.as_deref().map(|frame| frame.log_body.as_str()),
            "model sse attempt failed"
        )
    } else {
        tracing::warn!(
            target: "provider",
            outcome = ?failure.outcome,
            class = ?failure.error.class,
            provider_code = failure.error.provider_code.as_deref().unwrap_or("none"),
            refusal_category = failure.error.refusal.as_ref().and_then(|refusal| refusal.reason.as_deref()),
            elapsed_ms = %trace.elapsed_since_send().map(|elapsed| elapsed.as_millis().to_string()).unwrap_or_else(|| "unknown".into()),
            response_bytes = trace.response_len,
            max_content_gap_ms = gaps.max_content_gap_ms,
            first_content_ms = gaps.first_content_ms,
            tail_gap_ms = gaps.tail_gap_ms,
            max_gap_after_event = gaps.max_gap_after_event,
            transport = transport,
            close_code = %trace.websocket_close_code.as_ref().map(|code| code.load(Ordering::Acquire)).filter(|code| *code != 0).map(|code| code.to_string()).unwrap_or_else(|| "none".into()),
            provider_stop_reason = cut.map(|cut| cut.provider_stop_reason.as_str()),
            max_output_tokens = %cut.and_then(|cut| cut.max_output_tokens).map(|cap| cap.to_string()).unwrap_or_else(|| "unknown".into()),
            output_tokens = cut.and_then(|cut| cut.output_tokens),
            tool_name = cut.map(|cut| cut.tool_name.as_str()),
            argument_bytes = cut.map(|cut| cut.argument_bytes),
            socket_generation = trace.socket_generation,
            socket_reused = trace.socket_reused,
            socket_age_ms = trace.socket_age_ms(),
            socket_since_last_completed_ms = trace.socket_since_last_completed_ms(),
            output_seen = trace.output_seen,
            retry_decision = decision,
            retry_reason = reason,
            error_frame = trace.wrapped_error_frame.as_deref().map(|frame| frame.log_body.as_str()),
            "model websocket attempt failed"
        )
    }
}

pub(super) fn warn_attempt_retry(
    failure: &AttemptFailure,
    trace: &AttemptTrace,
    decision: &str,
    reason: &str,
) {
    let gaps = trace.content_gaps.snapshot();
    #[cfg(test)]
    super::attempt_test_hooks::record(super::attempt_test_hooks::Event::Decision {
        action: decision.to_owned(),
        reason: reason.to_owned(),
    });
    if trace.ephemeral_session && trace.defer_failure_warning {
        // Ephemeral sessions prohibit retained content: log only typed error tags and local
        // timing, not provider-controlled stream diagnostics.
        if trace.chunk_warning.is_some() || trace.transport.as_deref() == Some("websocket") {
            warn_retry_metadata(failure, trace, decision, reason);
        }
        return;
    }
    if let Some(chunk) = &trace.chunk_warning {
        if trace.ephemeral_session {
            warn_private_failure(&failure.error, trace, "model attempt ended chunk_error");
        } else {
            tracing::warn!(
                target: "provider",
                outcome = ?failure.outcome,
                class = ?failure.error.class,
                provider_code = failure.error.provider_code.as_deref().unwrap_or("none"),
                elapsed_ms = %trace.elapsed_since_send().map(|elapsed| elapsed.as_millis().to_string()).unwrap_or_else(|| "unknown".into()),
                response_bytes = trace.response_len,
                last_event_type = chunk.last_event_type,
                last_content_ms = %trace.last_content_elapsed.map(|elapsed| elapsed.as_millis().to_string()).unwrap_or_else(|| "none".into()),
                max_content_gap_ms = gaps.max_content_gap_ms,
                first_content_ms = gaps.first_content_ms,
                tail_gap_ms = gaps.tail_gap_ms,
                max_gap_after_event = gaps.max_gap_after_event,
                keepalives_after_content = trace.keepalives_after_content,
                event_count = trace.content_event_count,
                event_type_counts = chunk.event_type_counts,
                transport = trace.transport.as_deref().unwrap_or("https"),
                close_code = trace.websocket_close_code.as_ref().map(|code| code.load(Ordering::Acquire)).filter(|code| *code != 0),
                error_chain = chunk.error_chain,
                socket_generation = trace.socket_generation,
                socket_reused = trace.socket_reused,
                socket_age_ms = trace.socket_age_ms(),
                socket_since_last_completed_ms = trace.socket_since_last_completed_ms(),
                output_seen = trace.output_seen,
                retry_decision = decision,
                retry_reason = reason,
                "model attempt ended chunk_error"
            );
        }
    } else if trace.transport.as_deref() == Some("websocket") {
        super::responses_websocket::warn_failure_decision(failure, trace, decision, reason);
    } else if failure.outcome == AttemptOutcome::ProviderError {
        warn_stream_failure(failure, trace, decision, reason, "sse");
    } else {
        warn_retry_metadata(failure, trace, decision, reason);
    }
}

fn warn_retry_metadata(
    failure: &AttemptFailure,
    trace: &AttemptTrace,
    decision: &str,
    reason: &str,
) {
    let gaps = trace.content_gaps.snapshot();
    tracing::warn!(target: "provider",
        outcome = ?failure.outcome,
        class = ?failure.error.class,
        transport = trace.transport.as_deref().unwrap_or("https"),
        max_content_gap_ms = gaps.max_content_gap_ms,
        first_content_ms = gaps.first_content_ms,
        tail_gap_ms = gaps.tail_gap_ms,
        max_gap_after_event = if trace.ephemeral_session { "private" } else { gaps.max_gap_after_event },
        socket_generation = trace.socket_generation,
        socket_reused = trace.socket_reused,
        socket_age_ms = trace.socket_age_ms(),
        socket_since_last_completed_ms = trace.socket_since_last_completed_ms(),
        output_seen = trace.output_seen,
        retry_decision = decision,
        retry_reason = reason,
        "model attempt ended"
    );
}

pub(super) fn warn_private_failure(
    error: &ProviderError,
    trace: &AttemptTrace,
    operation: &'static str,
) {
    let gaps = trace.content_gaps.snapshot();
    tracing::warn!(
        target: "provider",
        class = ?error.class,
        status = error.status,
        provider_code = error.provider_code.as_deref().filter(|code| crate::safe_provider_code(code)).unwrap_or("none"),
        max_content_gap_ms = gaps.max_content_gap_ms,
        first_content_ms = gaps.first_content_ms,
        tail_gap_ms = gaps.tail_gap_ms,
        max_gap_after_event = "private",
        operation = operation,
        "model attempt failed"
    )
}
