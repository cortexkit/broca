//! Run stops derived from settled steps and tool turns, not from attempt-local state.

use super::*;
use broca_protocol::tool_repetition::STOP_REPEATS;
use broca_protocol::ErrorClass;

/// The calls of a step whose arguments the provider cut, and what is left of the step.
pub(super) struct CutCalls {
    /// The step's batch, started with a result for every call whose id the provider cut.
    pub records: Vec<Record>,
    /// The calls of every other id.
    pub uncut: Vec<ToolCall>,
    pub stop: bool,
}

impl CutCalls {
    pub(super) async fn prepare<W: Writer>(
        writer: &W,
        run_id: &str,
        step_id: u64,
        step: &Step,
        calls: &[ToolCall],
        shown_tags: &[broca_session_store::record::TagRange],
        now: u64,
    ) -> Result<Self, LoopError> {
        let stop = !calls.is_empty()
            && step.finish_reason == FinishReason::Length
            && consecutive_length(writer, 2).await?;
        let mut records = Vec::new();
        if !stop && !step.cuts.is_empty() {
            let batch_id = format!("{run_id}-b{step_id}");
            records.push(Record::BatchStart(BatchStart {
                run_id: run_id.into(),
                batch_id: batch_id.clone(),
                step_id,
                planned: calls.iter().map(|call| call.tool_call_id.clone()).collect(),
                mid: None,
                shown_tags: shown_tags.to_vec(),
            }));
            for cut in &step.cuts {
                if step.finish_reason == FinishReason::Length {
                    no_dispatch(
                        &mut records,
                        run_id,
                        &batch_id,
                        &cut.tool_call_id,
                        &NoDispatchReason::ArgumentsIncomplete {
                            tool_name: cut.tool_name.clone(),
                        },
                        None,
                        now,
                    );
                    if let Some(Record::ToolOutcome(outcome)) = records.last_mut() {
                        outcome.reason = Some("arguments_incomplete".into());
                    }
                } else {
                    // A scripted or older provider can still supply the earlier cut control
                    // on a tool-call finish. Only a length finish changes its meaning.
                    terminal_with_reason(
                        &mut records,
                        run_id,
                        &batch_id,
                        error_result(&cut.tool_call_id, &cut.error_text()),
                        CallOutcome::Completed,
                        Some("tool_args_trailing_garbage".into()),
                        Some(now),
                    );
                }
            }
            // A cut names a call only by its id, which a reply can repeat. Neither the cut nor the
            // outcome above says which copy was incomplete, so none of them may be sent. Each copy
            // still needs a result of its own, or the tool turn never closes.
            for (index, call) in calls.iter().enumerate() {
                let id = &call.tool_call_id;
                let named = step.cuts.iter().filter(|cut| &cut.tool_call_id == id);
                let earlier = calls[..index]
                    .iter()
                    .filter(|call| &call.tool_call_id == id)
                    .count();
                if (1..=earlier).contains(&named.count()) {
                    terminal(
                        &mut records,
                        run_id,
                        &batch_id,
                        call_plan::repeated_id_result(id),
                        CallOutcome::Completed,
                        now,
                    );
                }
            }
        }
        let uncut = calls
            .iter()
            .filter(|call| {
                !step
                    .cuts
                    .iter()
                    .any(|cut| cut.tool_call_id == call.tool_call_id)
            })
            .cloned()
            .collect();
        Ok(Self {
            records,
            uncut,
            stop,
        })
    }
}

/// Retry and pause records do not break a streak; only a finished step can do that. A seal may
/// hide the earlier finishes, in which case we stop only once enough new finishes are recorded.
async fn consecutive_length<W: Writer>(writer: &W, count: usize) -> Result<bool, LoopError> {
    let run = run_state(writer);
    if run.last_finish_reason != Some(FinishReason::Length) || run.completed_steps < count as u64 {
        return Ok(false);
    }
    let mut records = writer.open_run_tail(&run.run_id, 0).await?;
    if records.is_empty() {
        // The run's start may be behind a seal even when its latest finishes are open.
        records = writer.open_log_records().await?;
    }
    let mut finishes = records.iter().rev().filter_map(|(_, record)| match record {
        Record::StepEnd(end) if end.run_id == run.run_id => Some(end),
        _ => None,
    });
    for offset in 0..count as u64 {
        if !finishes.next().is_some_and(|end| {
            end.step_id == run.completed_steps - offset
                && end.finish_reason == Some(FinishReason::Length)
        }) {
            return Ok(false);
        }
    }
    Ok(true)
}

pub(super) async fn resumed_output_limit<W: Writer>(writer: &W) -> Result<bool, LoopError> {
    Ok(writer.conversation().open_tool_turn().is_some()
        && run_state(writer).open_batch.is_none()
        && consecutive_length(writer, 3).await?)
}

/// Parallel siblings do not wait for one another. Check the first call at a batch boundary
/// against settled results; a streak that crosses the limit inside a parallel batch is caught
/// at the next boundary instead of speculating about results still in flight.
pub(super) fn tool_loop<W: Writer>(
    writer: &W,
    call: Option<&ToolCall>,
) -> Result<Option<usize>, LoopError> {
    let Some(candidate) = call else {
        return Ok(None);
    };
    let conversation = writer.conversation();
    let run = run_state(writer);
    if !conversation
        .episodes
        .last()
        .is_some_and(|episode| episode.run_id == run.run_id)
    {
        return Ok(None);
    }
    conversation
        .tool_loop_period(candidate, run.tool_call_count >= (STOP_REPEATS + 1) as u64)
        .map_err(|error| LoopError::Parts(format!("stored repetition counters: {error}")))
}

pub(super) enum RunLimit {
    Output,
    ToolLoop(usize),
    /// A persistent-reasoning run's deadline passed before the model finished.
    ReasoningDeadline,
}

pub(super) async fn stop<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    limit: RunLimit,
) -> Result<Finished, LoopError> {
    let (code, message) = match limit {
        RunLimit::Output => (
            "output_limit",
            "Three consecutive model steps reached the output limit.".into(),
        ),
        RunLimit::ToolLoop(1) => (
            "tool_loop",
            "The same tool call returned the same result 19 times in a row; the next call was not run.".into(),
        ),
        RunLimit::ToolLoop(k) => (
            "tool_loop",
            format!("The same {k} tool calls returned the same results 19 times in a row, in the same order; the next call was not run."),
        ),
        RunLimit::ReasoningDeadline => (
            broca_provider::persistent_reasoning::REASONING_DEADLINE_PROVIDER_CODE,
            "The model's reasoning deadline passed before it finished.".into(),
        ),
    };
    let mut error = incomplete_stream();
    error.class = ErrorClass::Permanent;
    error.provider_code = Some(code.into());
    error.message = message;
    end_with_error(writer, seams, run_id, RunFinishReason::Error, &error).await
}

/// Whether a persistent-reasoning run's step was cut off because its deadline passed: the
/// Responses reply ended `incomplete` with `reasoning_deadline_exceeded`. Only a run frozen
/// with the mode can see it, so every other run's steps never match.
pub(super) fn reasoning_deadline_exceeded(
    render_config: &serde_json::Value,
    raw_finish_reason: Option<&str>,
) -> bool {
    render_config
        .get(broca_provider::wire::FrozenRenderConfig::PERSISTENT_REASONING_MEMBER)
        .is_some()
        && broca_provider::persistent_reasoning::deadline_exceeded(raw_finish_reason)
}

/// Whether the run's last recorded step was cut off by its reasoning deadline and its end was
/// never written: a crash came between the step's end and the run's. The step's end keeps the
/// provider's terminal token (`StepEnd::fallback`), so a resume ends the run as the live path
/// would have.
pub(super) async fn resumed_reasoning_deadline<W: Writer>(
    writer: &W,
    render_config: &serde_json::Value,
) -> Result<bool, LoopError> {
    let run = run_state(writer);
    if run.last_finish_reason != Some(FinishReason::Other)
        || render_config
            .get(broca_provider::wire::FrozenRenderConfig::PERSISTENT_REASONING_MEMBER)
            .is_none()
    {
        return Ok(false);
    }
    let raw = last_raw_finish_reason(writer).await?;
    Ok(reasoning_deadline_exceeded(render_config, raw.as_deref()))
}

/// Recover the provider's final token for the last completed step, if it supplied one.
pub(super) async fn last_raw_finish_reason<W: Writer>(
    writer: &W,
) -> Result<Option<String>, LoopError> {
    let run = run_state(writer);
    let mut records = writer.open_run_tail(&run.run_id, 0).await?;
    if records.is_empty() {
        records = writer.open_log_records().await?;
    }
    Ok(records
        .iter()
        .rev()
        .find_map(|(_, record)| match record {
            Record::StepEnd(end) if end.run_id == run.run_id => Some(end),
            _ => None,
        })
        .filter(|end| end.step_id == run.completed_steps)
        .and_then(|end| end.fallback.as_ref())
        .and_then(|fallback| {
            fallback.parse()["raw_finish_reason"]
                .as_str()
                .map(str::to_owned)
        }))
}
