//! Whether a stream's events hold a whole step: the assembled message and its `Finished`
//! control, and whether the step's last record already arrived.

use super::*;

/// Send a finished step's last events to the caller, all of them or, when it is cancelled, none.
pub(super) async fn publish_completion(
    completion: Vec<NormalizedEvent>,
    retries_used: u32,
    tx: &mpsc::Sender<NormalizedEvent>,
    cancel: &CancellationToken,
) {
    if completion.is_empty() {
        return;
    }

    let completion = completion
        .into_iter()
        .map(|event| match event {
            NormalizedEvent::Control(ProviderControl::Finished {
                usage,
                finish_reason,
                ..
            }) => NormalizedEvent::Control(ProviderControl::Finished {
                usage,
                finish_reason,
                retries_used,
            }),
            event => event,
        })
        .collect::<Vec<_>>();

    // Reserve the assembled message and final Finished control as one batch. Cancellation while
    // waiting publishes nothing; after reservation, callers always receive both controls.
    let permits = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        permits = tx.reserve_many(completion.len()) => match permits {
            Ok(permits) => permits,
            Err(_) => return,
        },
    };
    for (permit, event) in permits.zip(completion) {
        permit.send(event);
    }
}

/// Whether the stream has closed its step, so a body that then fails or stalls lost nothing:
/// either its last record is the one the grammar ends a step with, after which no record can
/// change it (Anthropic's `message_stop`, a Responses `response.completed` or
/// `response.incomplete`), and the step's message and `Finished` have arrived; or the grammar
/// reports its own end-of-step record arrived ([`StreamNormalizer::step_ended`]: OpenAI Chat's
/// `[DONE]`, Bedrock's `messageStop` and `metadata`), and `finish` closes the step from what it
/// holds. Gemini names no such record, so its steps close only at the body's clean end.
pub(super) fn step_closed(
    normalizer: &dyn StreamNormalizer,
    completion: &[NormalizedEvent],
) -> bool {
    normalizer.step_ended()
        || (matches!(
            normalizer.last_event_type(),
            Some("message_stop" | "response.completed" | "response.incomplete")
        ) && completion_holds_step(completion))
}

/// Whether `completion` holds an assembled assistant message and a `Finished` control.
pub(super) fn completion_holds_step(completion: &[NormalizedEvent]) -> bool {
    completion_parts(completion) == (true, true)
}

/// Whether `completion` holds an assembled assistant message, and whether it holds a
/// `Finished` control.
pub(super) fn completion_parts(completion: &[NormalizedEvent]) -> (bool, bool) {
    let has_message = completion.iter().any(|event| {
        matches!(
            event,
            NormalizedEvent::Control(ProviderControl::AssistantMessage { .. })
        )
    });
    let has_finished = completion.iter().any(|event| {
        matches!(
            event,
            NormalizedEvent::Control(ProviderControl::Finished { .. })
        )
    });
    (has_message, has_finished)
}

pub(super) fn validate_attempt_completion(
    completion: Vec<NormalizedEvent>,
) -> Result<Vec<NormalizedEvent>, AttemptFailure> {
    let (has_message, has_finished) = completion_parts(&completion);
    if has_message && has_finished {
        return Ok(completion);
    }

    // A provider can report that it could not produce the reply, with usage for what did
    // stream. Retry like any other missing completion, retaining the provider's diagnosis.
    if let Some(code) = completion.iter().find_map(|event| match event {
        NormalizedEvent::Control(ProviderControl::StepFinished {
            finish_reason: broca_protocol::FinishReason::Error,
            raw_finish_reason,
            ..
        }) => raw_finish_reason.as_deref(),
        _ => None,
    }) {
        let mut error =
            transport_error(&format!("provider could not complete its answer ({code})"));
        error.class = ErrorClass::Transient;
        error.provider_code = Some(code.to_owned());
        return Err(AttemptFailure::transport(
            error,
            AttemptOutcome::EofBeforeCompletion,
        ));
    }

    let missing = match (has_message, has_finished) {
        (false, false) => "an assembled assistant message and Finished control",
        (false, true) => "an assembled assistant message",
        (true, false) => "a Finished control",
        (true, true) => unreachable!(),
    };
    Err(AttemptFailure::transport(
        transport_error(&format!("provider stream ended without {missing}")),
        AttemptOutcome::EofBeforeCompletion,
    ))
}

pub(super) fn is_step_completion_event(event: &NormalizedEvent) -> bool {
    matches!(
        event,
        NormalizedEvent::Control(
            ProviderControl::AssistantMessage { .. }
                | ProviderControl::ToolArgsTrailingGarbage { .. }
                | ProviderControl::StepFinished { .. }
                | ProviderControl::Finished { .. }
        )
    )
}

pub(super) fn tool_args_cut(events: &[NormalizedEvent]) -> bool {
    events.iter().any(|event| {
        matches!(
            event,
            NormalizedEvent::Control(ProviderControl::ToolArgsTrailingGarbage { .. })
        )
    })
}
