//! `submit_result` is a runner-owned terminal action, not a dispatch on the tool plane.

use super::*;
use broca_protocol::structured_output::{
    FrozenStructuredOutput, Mode, SkippedSibling, SKIPPED_AFTER_SUBMIT,
    SKIPPED_AFTER_SUBMIT_MESSAGE, SUBMIT_RESULT_RECORDED, SUBMIT_RESULT_TOOL,
};

pub(super) struct PendingSubmit {
    pub(super) step_id: u64,
    pub(super) calls: Vec<ToolCall>,
    pub(super) submit: ToolCall,
    pub(super) started: bool,
    pub(super) answered: Vec<ToolCallId>,
}

/// A durable tool turn whose submit has not been committed. Provider-cut calls already have
/// error outcomes and must not be counted as submissions.
pub(super) fn pending_submit<W: Writer>(
    writer: &W,
    frozen: &FrozenStructuredOutput,
) -> Option<PendingSubmit> {
    submit_turn(writer, frozen, false)
}

fn submit_turn<W: Writer>(
    writer: &W,
    frozen: &FrozenStructuredOutput,
    recorded: bool,
) -> Option<PendingSubmit> {
    let run = run_state(writer);
    let open = writer.conversation().open_tool_turn()?;
    let message = broca_protocol::content::AssistantMessage {
        message_id: broca_protocol::MessageId(String::new()),
        content: open.content.clone(),
    };
    let calls: Vec<ToolCall> = message.tool_calls().cloned().collect();
    let batch = run.open_batch.as_ref();
    let answered: Vec<ToolCallId> = calls
        .iter()
        .filter(|call| {
            batch.and_then(|batch| batch.state_of(&call.tool_call_id))
                == Some(CallState::Terminated)
        })
        .map(|call| call.tool_call_id.clone())
        .collect();
    let acknowledged = batch.filter(|_| recorded).and_then(|batch| {
        calls.iter().find(|call| {
            call.tool_name == SUBMIT_RESULT_TOOL
                && batch.calls.iter().any(|slot| {
                    slot.id == call.tool_call_id
                        && !slot.intent
                        && slot.terminal == Some(CallOutcome::Completed)
                })
        })
    });
    let submit = acknowledged.cloned().or_else(|| {
        let existing: Vec<ToolResult> = answered.iter().map(|id| error_result(id, "")).collect();
        broca_core::structured_output::counted_submit(frozen, &message, &existing)
    })?;
    Some(PendingSubmit {
        step_id: run.completed_steps,
        calls,
        submit,
        started: batch.is_some(),
        answered,
    })
}

/// A stored structured result has already ended the model's work. Keep it and any call
/// outcomes that made it to the ledger; only finish the missing close-out.
pub(super) async fn finish_recorded<W: Writer>(
    writer: &mut W,
    admission: &Admission,
    now: u64,
    resume: Option<&Resolution>,
) -> Result<Option<Finished>, LoopError> {
    let Some(frozen) = structured_of(admission).filter(|frozen| frozen.mode == Mode::SubmitTool)
    else {
        return Ok(None);
    };
    let run_id = &admission.run_id;
    if run_state(writer).completed_steps == 0 {
        return Ok(None);
    }
    let mut tail = writer.open_run_tail(run_id, 0).await?;
    if tail.is_empty() {
        // A seal can move the run's start out of the open log before its final step.
        tail = writer.open_log_records().await?;
    }
    if !tail.iter().any(|(_, record)| matches!(record, Record::StructuredResult(result) if result.run_id == *run_id))
    {
        return Ok(None);
    }
    drop(tail);
    let mut records = Vec::new();
    if let Some(resolution) = resume {
        let mut resumed = resumed_record(writer, resolution);
        resumed.redone.clear();
        records.push(Record::Resumed(resumed));
    }
    if writer.conversation().open_tool_turn().is_some() {
        let submit = submit_turn(writer, &frozen, true).ok_or(LoopError::Unsupported(
            "a recorded submit with no matching call",
        ))?;
        close_submit_batch(&mut records, run_id, &submit, now);
    } else if let Some(batch) = run_state(writer).open_batch.as_ref() {
        records.push(Record::BatchEnd(BatchEnd {
            run_id: run_id.clone(),
            batch_id: batch.batch_id.clone(),
        }));
    }
    finish_submit(writer, run_id, records, now).await.map(Some)
}

/// Finish the model's submitting step in one barrier, skipping every sibling instead of
/// dispatching it. Calls answered earlier keep their results.
pub(super) async fn submitted<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    frozen: &FrozenStructuredOutput,
    pending: &PendingSubmit,
) -> Result<Finished, LoopError> {
    let skipped = pending
        .calls
        .iter()
        .filter(|call| call.tool_call_id != pending.submit.tool_call_id)
        .map(|call| SkippedSibling::new(call.tool_call_id.0.clone(), call.tool_name.clone()))
        .collect();
    let now = (seams.now_ms)();
    let mut records = vec![structured_result(
        run_id,
        broca_protocol::structured_output::result(
            frozen,
            true,
            Some(&pending.submit.input.parse()),
            None,
            skipped,
        ),
    )];
    close_submit_batch(&mut records, run_id, pending, now);
    finish_submit(writer, run_id, records, now).await
}

fn close_submit_batch(records: &mut Vec<Record>, run_id: &str, pending: &PendingSubmit, now: u64) {
    let step_id = pending.step_id;
    let batch_id = format!("{run_id}-b{step_id}");
    if !pending.started {
        records.push(Record::BatchStart(BatchStart {
            run_id: run_id.into(),
            batch_id: batch_id.clone(),
            step_id,
            planned: pending
                .calls
                .iter()
                .map(|call| call.tool_call_id.clone())
                .collect(),
            mid: None,
            shown_tags: Vec::new(),
        }));
    }
    for call in &pending.calls {
        if pending.answered.contains(&call.tool_call_id) {
            continue;
        }
        if call.tool_call_id == pending.submit.tool_call_id {
            let result = ToolResult {
                tool_call_id: call.tool_call_id.clone(),
                output: ToolOutput::Text {
                    text: SUBMIT_RESULT_RECORDED.into(),
                },
                cut: None,
                provider_error_code: None,
                refused: false,
                is_error: false,
            };
            terminal(
                records,
                run_id,
                &batch_id,
                result,
                CallOutcome::Completed,
                now,
            );
        } else {
            terminal_with_reason(
                records,
                run_id,
                &batch_id,
                error_result(&call.tool_call_id, SKIPPED_AFTER_SUBMIT_MESSAGE),
                CallOutcome::MaxSteps,
                Some(SKIPPED_AFTER_SUBMIT.into()),
                Some(now),
            );
        }
    }
    records.push(Record::BatchEnd(BatchEnd {
        run_id: run_id.into(),
        batch_id,
    }));
}

async fn finish_submit<W: Writer>(
    writer: &mut W,
    run_id: &str,
    mut records: Vec<Record>,
    now: u64,
) -> Result<Finished, LoopError> {
    records.push(run_end(writer, run_id, RunFinishReason::Completed, now));
    append_end(writer, run_id, records).await?;
    Ok(finished(writer, RunFinishReason::Completed))
}
