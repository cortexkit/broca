//! How a run ends when it stops before its tool batch: a stop condition its step met, or a stop
//! or cancel that arrived between the model's answer and the batch. No call is sent.

use super::*;
use broca_session_store::session::{is_dispatch_or_refusal, is_resume_step};

#[cfg(test)]
mod order_tests;
#[cfg(test)]
mod resume_trial;

/// Keep the unanswered tool turn intact for the restart, which sends its calls: a stop or an
/// accepting drain that comes between the model's answer and the batch pauses the run
/// (`Pause{restart}`), whatever restart policy its send named. None of the calls was sent, so
/// sending them after the restart sends each at most once. A caller's cancel that wins the race
/// with the pause ends the run instead (see [`pause`]).
pub(super) async fn pause_before_batch<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<Finished, LoopError> {
    pause(
        writer,
        seams,
        &admission.run_id,
        PauseReason::Restart,
        None,
        None,
        None,
    )
    .await
}

/// The in-memory run remembers both the final answer and the stop, but not which came first.
/// If the last answered step's records show no earlier stop, preserve the answer as a live run would.
pub(super) async fn stop_preceded_last_answer<W: Writer>(writer: &W, run_id: &str) -> bool {
    let Ok(records) = writer.newest_answered_step().await else {
        return false;
    };
    let Some(answer) = records.iter().rposition(|(_, record)| {
        matches!(record,
            Record::StepEnd(step) if step.run_id == run_id && step.stopped != Some(true)
        )
    }) else {
        return false;
    };
    records[..answer].iter().any(|(_, record)| {
        matches!(record,
            Record::CancelRequest(stop) if stop.run_id == run_id && stop.at == CancelPoint::Now
        )
    })
}

/// The stop condition that the run's last step met, when that step asked for calls: the run ends
/// there, and none of the calls is sent. The live loop ends it right after the answer
/// ([`hard_stop`]), so a run that a crash stopped in between ends the same way rather than asking
/// the model for a step it had no room for.
///
/// The step's batch can have started by then: when the provider cut the arguments of some calls
/// short, it is written with the answer, with a result for each of those calls. When that was so for
/// every call, their results also closed the turn, so the answer is no longer the conversation's
/// open one.
pub(super) fn recorded_stop<W: Writer>(
    writer: &W,
    stop_when: &[StopCondition],
) -> Option<StopCondition> {
    let run = run_state(writer);
    let conversation = writer.conversation();
    if run
        .open_batch
        .as_ref()
        .is_some_and(|batch| batch.calls.iter().any(|call| call.intent))
    {
        return None;
    }
    let content = match conversation.open_tool_turn() {
        Some(open) => Some(open.content.clone()),
        None if run.stop_met => conversation
            .messages
            .iter()
            .rev()
            .find(|message| message.role() == Role::Assistant)
            .and_then(|message| message.held())
            .map(|message| message.content.clone()),
        None => return None,
    };
    let answer = AssistantMessage {
        message_id: broca_protocol::MessageId(String::new()),
        content: content.unwrap_or_default(),
    };
    stop_satisfied(stop_when, run.completed_steps, &answer)
        // Without the answer the condition can't be told, but the step's end says that one was met.
        .or_else(|| stop_when.first().filter(|_| run.stop_met))
        .cloned()
}

/// Ends a resumed run whose last step met a stop condition ([`recorded_stop`]), with a result for
/// each of its calls that has none. `None` when it met none.
pub(super) async fn stop_resumed<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    stop_when: &[StopCondition],
) -> Result<Option<Finished>, LoopError> {
    let Some(stop) = recorded_stop(writer, stop_when) else {
        return Ok(None);
    };
    let step_id = run_state(writer).completed_steps;
    let started = run_state(writer).open_batch.is_some();
    let calls = unsent_calls(writer).unwrap_or_default();
    let ended = if started || !calls.is_empty() {
        hard_stop(writer, seams, run_id, step_id, &calls, started, &stop).await?
    } else {
        // An earlier version closed the batch in a write of its own before it went on.
        finish(writer, seams, run_id, stopped_as(&stop)).await?
    };
    Ok(Some(ended))
}

/// How a run that met `stop` ends.
fn stopped_as(stop: &StopCondition) -> RunFinishReason {
    match stop {
        StopCondition::StepCount { .. } => RunFinishReason::MaxSteps,
        _ => RunFinishReason::Completed,
    }
}

/// Ends the run at a step that met `stop` before its batch: each of `calls` closes as not run
/// (max steps for a step limit), and the batch, the budget firings the calls made due and the
/// run's end are one barrier. With `started`, the step's batch is already durable, holding the
/// results of the calls the provider cut, and `calls` are the others.
pub(super) async fn hard_stop<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    step_id: u64,
    calls: &[ToolCall],
    started: bool,
    stop: &StopCondition,
) -> Result<Finished, LoopError> {
    let (outcome, message) = match stop {
        StopCondition::StepCount { .. } => (
            CallOutcome::MaxSteps,
            "tool not run: max steps reached before dispatch",
        ),
        _ => (
            CallOutcome::Interrupted,
            "tool not run: interrupted before dispatch",
        ),
    };
    let reason = stopped_as(stop);
    let batch_id = format!("{run_id}-b{step_id}");
    let mut records = Vec::new();
    if !started {
        records.push(Record::BatchStart(BatchStart {
            run_id: run_id.into(),
            batch_id: batch_id.clone(),
            step_id,
            planned: calls.iter().map(|call| call.tool_call_id.clone()).collect(),
            mid: None,
            shown_tags: Vec::new(),
        }));
    }
    let now = (seams.now_ms)();
    for call in calls {
        let result = ToolResult {
            tool_call_id: call.tool_call_id.clone(),
            output: ToolOutput::error(message.to_string()),
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: true,
        };
        terminal(&mut records, run_id, &batch_id, result, outcome, now);
    }
    records.push(Record::BatchEnd(BatchEnd {
        run_id: run_id.into(),
        batch_id,
    }));
    // The budget firings the step's calls made due go in the same barrier, after the closed
    // batch and before the run's end.
    let end = run_end(writer, run_id, reason, now);
    let run_id = run_id.to_string();
    let mut records = Some(records);
    let mut end = Some(end);
    writer
        .append_with(
            &mut |conversation, operations, first_seq| {
                let mut batch = records.take().expect("one batch");
                let placing = closing_places(conversation);
                let firings =
                    crate::budget::due(conversation, operations, first_seq, batch.len(), placing);
                batch.extend(firings);
                batch.extend(placed_copies(operations, &run_id));
                batch.extend(end.take());
                batch
            },
            true,
        )
        .await?;
    Ok(finished(writer, reason))
}

/// The runner asked the run to stop, or the caller cancelled it, before its batch was
/// dispatched. No call is sent: each gets a result saying so, the tool plane is never told the
/// batch started, and the run ends cancelled (`cancelled`) or interrupted whatever its restart
/// policy. The closed batch and the run's end are one barrier.
pub(super) async fn stopped_batch<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    step_id: u64,
    calls: &[ToolCall],
    cancelled: bool,
) -> Result<Finished, LoopError> {
    stopped_batch_in(writer, seams, run_id, step_id, calls, cancelled, true).await
}

/// [`stopped_batch`], also for a batch that already started (`start_batch` false), whose
/// start is already durable: then only `calls`, the ones never sent, are closed.
pub(super) async fn stopped_batch_in<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    step_id: u64,
    calls: &[ToolCall],
    cancelled: bool,
    start_batch: bool,
) -> Result<Finished, LoopError> {
    let batch_id = match run_state(writer).open_batch.as_ref() {
        Some(open) if !start_batch => open.batch_id.clone(),
        _ => format!("{run_id}-b{step_id}"),
    };
    let now = (seams.now_ms)();
    let mut records = Vec::new();
    if start_batch {
        records.push(Record::BatchStart(BatchStart {
            run_id: run_id.into(),
            batch_id: batch_id.clone(),
            step_id,
            planned: calls.iter().map(|call| call.tool_call_id.clone()).collect(),
            mid: None,
            shown_tags: Vec::new(),
        }));
    }
    let mut seen = std::collections::HashSet::new();
    for call in calls {
        // A repeated call id gets the duplicate error, not "not run".
        if !seen.insert(call.tool_call_id.clone()) {
            terminal_with_reason(
                &mut records,
                run_id,
                &batch_id,
                call_plan::repeated_id_result(&call.tool_call_id),
                CallOutcome::Completed,
                None,
                Some(now),
            );
            continue;
        }
        let result = ToolResult {
            tool_call_id: call.tool_call_id.clone(),
            output: ToolOutput::error(NOT_DISPATCHED.to_string()),
            cut: None,
            provider_error_code: None,
            refused: false,
            is_error: true,
        };
        terminal(
            &mut records,
            run_id,
            &batch_id,
            result,
            CallOutcome::Interrupted,
            now,
        );
    }
    records.push(Record::BatchEnd(BatchEnd {
        run_id: run_id.into(),
        batch_id,
    }));
    // A caller's cancel ends the run cancelled; a stop ends it interrupted by the shutdown. The
    // closed batch and the run's end are durable together: a crash between them would leave a
    // run whose calls all have results, which a resume ends as completed.
    let reason = if cancelled {
        RunFinishReason::Cancelled
    } else {
        RunFinishReason::Interrupted
    };
    let mut end = run_end(writer, run_id, reason, now);
    if let Record::RunEnd(end) = &mut end {
        if !cancelled {
            end.interrupt_reason = Some("runner_shutdown".into());
        }
    }
    records.push(end);
    append_end(writer, run_id, records).await?;
    Ok(finished(writer, reason))
}

/// Appends the run's end, durable before the run reports it. A tool turn the run left open closes
/// first, in the same write: a run paused between the model's answer and its tool batch still has
/// one when a cancel ends it.
pub(super) async fn finish<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    reason: RunFinishReason,
) -> Result<Finished, LoopError> {
    Box::pin(super::spend_limit::key_search::abandon_open(writer, seams)).await;
    let now = (seams.now_ms)();
    let record = run_end(writer, run_id, reason, now);
    close_out::end_closing_turn(writer, run_id, reason, now, record, seams.held).await?;
    Ok(finished(writer, reason))
}

/// A steer during the last step can keep the run going, unless it met a limiting stop.
pub(super) async fn finish_natural<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    message: &AssistantMessage,
    structured: Option<&broca_protocol::structured_output::FrozenStructuredOutput>,
    finalizing: bool,
) -> Result<Option<Finished>, LoopError> {
    let run_id = &admission.run_id;
    let mut end = Some(run_end(
        writer,
        run_id,
        RunFinishReason::Completed,
        (seams.now_ms)(),
    ));
    // A final-text run stores its answer with its end; a submit-tool run that never called
    // the submit tool has no structured answer.
    let mut produced = structured.map(|frozen| {
        let text = (frozen.mode == broca_protocol::structured_output::Mode::FinalText)
            .then(|| broca_core::structured_output::joined_text(message));
        structured_result(
            run_id,
            broca_protocol::structured_output::result(
                frozen,
                true,
                None,
                text.as_deref(),
                Vec::new(),
            ),
        )
    });
    let appended = writer
        .append_with(
            &mut |_, operations, _| {
                let run = operations.run.as_ref().expect("a run is active");
                let extends = !finalizing
                    && run.natural_end.is_some_and(|end| end.extendable)
                    && run.pending_messages() > 0;
                if extends {
                    return Vec::new();
                }
                let mut batch = placed_copies(operations, run_id);
                batch.extend(produced.take());
                batch.extend(end.take());
                batch
            },
            true,
        )
        .await?;
    Ok((!appended.is_empty()).then(|| finished(writer, RunFinishReason::Completed)))
}

/// Ends a run a crash left idle: its last step answered without calls, and the run's end was
/// never written. A completed run admitted with structured output records what it produced with
/// that end, as the step would have: the step writes both in one barrier, so neither is durable.
pub(super) async fn finish_idle<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    reason: RunFinishReason,
) -> Result<Finished, LoopError> {
    let mut records = Vec::new();
    if reason == RunFinishReason::Completed {
        if let Some(frozen) = structured_of(admission) {
            let text = (frozen.mode == broca_protocol::structured_output::Mode::FinalText)
                .then(|| writer.conversation().newest().cloned())
                .flatten()
                .filter(|message| message.role == Role::Assistant)
                .map(|message| broca_core::structured_output::joined_text_of(&message.content));
            records.push(structured_result(
                &admission.run_id,
                broca_protocol::structured_output::result(
                    &frozen,
                    true,
                    None,
                    text.as_deref(),
                    Vec::new(),
                ),
            ));
        }
    }
    records.push(run_end(writer, &admission.run_id, reason, (seams.now_ms)()));
    append_end(writer, &admission.run_id, records).await?;
    Ok(finished(writer, reason))
}

/// Appends `records`, which end with the run's end, as one durable batch. Messages steered or
/// delivered since the previous step boundary enter the conversation just before the end, so
/// the run ends with them in its conversation.
pub(crate) async fn append_end<W: Writer>(
    writer: &mut W,
    run_id: &str,
    mut records: Vec<Record>,
) -> Result<(), LoopError> {
    if matches!(records.last(), Some(Record::RunEnd(end))
        if matches!(end.reason, RunFinishReason::Cancelled | RunFinishReason::Error | RunFinishReason::ContextCeiling))
    {
        if let Some(step) = stopped_usage::terminal_step(writer, run_id).await? {
            records.insert(records.len() - 1, step);
        }
    }
    let run_id = run_id.to_string();
    let mut records = Some(records);
    let marks_spend_resumes = writer.marks_spend_resumes();
    writer
        .append_with(
            &mut |_, operations, first_seq| {
                let mut batch = records.take().expect("one batch");
                let mut end = batch.pop().expect("the batch ends with the run's end");
                // A Stop can reach the journal before the writer sees its cancellation token.
                if let Record::RunEnd(end) = &mut end {
                    if operations
                        .run
                        .as_ref()
                        .is_some_and(|run| run.run_id == end.run_id && run.cancel.is_some())
                        && end.error.as_ref().is_some_and(|error| {
                            broca_protocol::SpendDeclined::detail_from_error(&error.parse())
                                .is_some()
                        })
                    {
                        end.reason = RunFinishReason::Cancelled;
                        end.error = None;
                    }
                }
                batch.extend(placed_copies(operations, &run_id));
                batch.push(end);
                name_resumed_from(&mut batch, operations, first_seq, marks_spend_resumes);
                batch
            },
            true,
        )
        .await?;
    Ok(())
}

/// Names, in each `Resumed` record of a batch, the record just before the batch: the seq before
/// the batch's first. Only the append knows that seq, since a writer the session actor shares
/// (`ActorWriter`) can lag the records the actor appended since the run last saw the folds.
pub(super) fn name_resumed_from(
    batch: &mut [Record],
    operations: &Operations,
    first_seq: u64,
    marks_spend_resumes: bool,
) {
    let terminal_batch = if marks_spend_resumes {
        terminal_batch(batch, operations)
    } else {
        None
    };
    for record in batch {
        if let Record::Resumed(resumed) = record {
            resumed.resumed_from_seq = first_seq.saturating_sub(1);
            resumed.terminal_batch = terminal_batch;
        }
    }
}

/// Decide from the store's pre-append state, not the run's potentially stale view. The append
/// that supplies a terminal always syncs, and placement adds its turn and entry facts later.
fn terminal_batch(batch: &[Record], operations: &Operations) -> Option<bool> {
    let index = batch.iter().position(|r| matches!(r, Record::Resumed(_)))?;
    let (before, [Record::Resumed(resumed), after @ ..]) = batch.split_at(index) else {
        unreachable!("index of the resume record");
    };
    let run = operations.run.as_ref()?;
    if operations.run_going
        || run.finished.is_some()
        || run.seeded
        || run.run_id != resumed.run_id
        || run.paused != Some(PauseReason::SpendLimit)
        || before.iter().any(|r| matches!(r, Record::RunStart(_)))
        || after
            .iter()
            .any(|r| matches!(r, Record::RunStart(_) | Record::Resumed(_)))
        || before
            .iter()
            .any(|r| is_resume_step(r) || matches!(r, Record::Pause(_) | Record::RunEnd(_)))
    {
        return None;
    }

    let Some(end_index) = after.iter().position(|r| matches!(r, Record::RunEnd(_))) else {
        return Some(false);
    };
    let (closing, [Record::RunEnd(end), trailing @ ..]) = after.split_at(end_index) else {
        unreachable!("index of the run end record");
    };
    if end.run_id != run.run_id
        || before.iter().any(is_dispatch_or_refusal)
        || closing
            .iter()
            .any(|r| is_resume_step(r) || is_dispatch_or_refusal(r))
    {
        return None;
    }
    let trailing = match trailing {
        [Record::TurnFacts(_), rest @ ..] if end.reason == RunFinishReason::Cancelled => rest,
        _ => trailing,
    };
    trailing
        .iter()
        .all(|r| matches!(r, Record::EntryFacts(facts) if facts.run_id.as_deref() == Some(run.run_id.as_str())))
        .then_some(true)
}

/// How many messages a batch that closes the open tool turn places before anything after it:
/// the assistant message and its results.
pub(super) fn closing_places(
    conversation: &broca_session_store::fold::conversation::Conversation,
) -> u64 {
    if conversation.open_tool_turn().is_some() {
        2
    } else {
        0
    }
}
