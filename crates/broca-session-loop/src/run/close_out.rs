//! The records that close a run's open tool batch or unanswered tool turn when the run stops
//! without sending anything more: after a crash, a shutdown, or a cancel.

use super::*;

mod restored;
pub(crate) use restored::restored_end;

/// End a reopened sign-in pause only after a usable offer and a routing hold were ruled out.
pub(super) async fn missing_sign_in_end<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    resolution: &Resolution,
    error: Option<&ProviderError>,
) -> Result<Option<Finished>, LoopError> {
    let (Some(continuer), Some(selection), Some(error)) = (
        seams.account_continue.filter(|continuer| {
            matches!(resolution, Resolution::Paused(PauseReason::AuthRequired))
                && continuer.probe_only()
        }),
        admission.auth_selection.as_ref(),
        error,
    ) else {
        return Ok(None);
    };
    let run_id = &admission.run_id;
    let missing = tokio::select! {
        biased;
        _ = seams.cancel.cancelled() => {
            return finish(writer, seams, run_id, RunFinishReason::Cancelled).await.map(Some);
        }
        missing = continuer.missing_login(selection) => missing,
    };
    let Some(credential_id) = missing else {
        return Ok(None);
    };
    let mut error = error.clone();
    error.message =
        format!("the sign-in this run was paused for ({credential_id}) is no longer in the vault");
    error.provider_code = None;
    let finished =
        end_with_error(writer, seams, run_id, RunFinishReason::Interrupted, &error).await?;
    tracing::info!(
        target: "accounts",
        %run_id,
        session = %seams.bind.session,
        %credential_id,
        "ended the sign-in pause because its login is no longer in the vault"
    );
    Ok(Some(finished))
}

/// Ends the run as `reason` with an error on its terminal record.
/// The run's end record. Its usage is the run's total, present once a step completed.
pub(super) fn run_end<W: Writer>(
    writer: &W,
    run_id: &str,
    reason: RunFinishReason,
    now: u64,
) -> Record {
    let run = run_state(writer);
    // The end record always carries the run's usage, empty when it took no step.
    end_record(run_id, reason, now, run.usage, run.retries_used)
}

/// The end of a run that took no step and retried nothing, written in the same batch as its
/// start, before the session holds any state of the run to read.
pub(super) fn unstepped_end(run_id: &str, reason: RunFinishReason, now: u64) -> Record {
    end_record(run_id, reason, now, Usage::default(), 0)
}

fn end_record(
    run_id: &str,
    reason: RunFinishReason,
    now: u64,
    usage: Usage,
    retries_used: u32,
) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run_id.into(),
        reason,
        usage: Some(usage),
        ts_ms: Some(now),
        retries_used,
        interrupt_reason: None,
        error: None,
    })
}

pub(super) async fn overflow_ride_unanswered<W: Writer, P, T>(
    writer: &mut W,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
    entering: Option<crate::account_move::Reentry>,
) -> Result<Finished, LoopError> {
    let entry = entering.expect("an overflow ride reenters the refused step");
    let mut error = entry.overflow.expect("the model's original length refusal");
    error.provider_code =
        Some(cortexkit_role_llm_runner::errors::provider_codes::CONTEXT_OVERFLOW.into());
    finish_step_error(
        writer,
        &admission.run_id,
        (seams.now_ms)(),
        &error,
        None,
        &admission.model.provider_module_id,
        entry.retries,
    )
    .await
}

pub(super) async fn finish_step_error<W: Writer>(
    writer: &mut W,
    run_id: &str,
    now: u64,
    error: &ProviderError,
    media: Option<&broca_protocol::media_limits::MediaRefusal>,
    provider: &str,
    retries: u32,
) -> Result<Finished, LoopError> {
    let mut record = run_end(writer, run_id, RunFinishReason::Error, now);
    if let Record::RunEnd(end) = &mut record {
        let error = crate::compaction::media::terminal_error_json(error, media, provider)
            .map_err(|error| LoopError::Parts(error.to_string()))?;
        end.error = Some(error.into());
        // The failed step wrote no end of its own, so its retries count here.
        end.retries_used = end.retries_used.saturating_add(retries);
    }
    append_end(writer, run_id, vec![record]).await?;
    Ok(finished(writer, RunFinishReason::Error))
}

/// How the run ended, as its end record states it.
pub(super) fn finished<W: Writer>(writer: &W, reason: RunFinishReason) -> Finished {
    let run = run_state(writer);
    Finished {
        reason,
        usage: (run.completed_steps > 0 || run.usage != Usage::default()).then_some(run.usage),
        retries_used: run.retries_used,
        paused: None,
        sign_in: None,
    }
}

/// How long a run may wait for a sign-in. A run paused longer ends, interrupted, the next time
/// its session opens: whoever started it stopped waiting long ago, and continuing work that old
/// would only spend money. broca's start opens every such session (see the recovery sweep).
pub const SIGN_IN_WAIT_LIMIT_MS: u64 = 14 * 24 * 60 * 60 * 1000;

/// The error that ends `run`, which paused for a sign-in at `paused_at_ms`, once that is longer
/// ago than [`SIGN_IN_WAIT_LIMIT_MS`], and how many days it waited: the error that paused it, or
/// `paused_by` when the run holds none, with a message that says how long it waited. `None` while
/// the run may still wait, and when neither error is there.
pub fn stale_sign_in_error(
    run: &broca_session_store::fold::operations::Run,
    paused_by: Option<&ProviderError>,
    paused_at_ms: u64,
    now_ms: u64,
) -> Option<(ProviderError, u64)> {
    let waited_ms = now_ms.saturating_sub(paused_at_ms);
    if waited_ms <= SIGN_IN_WAIT_LIMIT_MS {
        return None;
    }
    let mut error = run
        .end_error
        .clone()
        .and_then(|error| serde_json::from_value::<ProviderError>(error).ok())
        .or_else(|| paused_by.cloned())?;
    let days = waited_ms / (24 * 60 * 60 * 1000);
    error.message = format!(
        "this run waited {days} days for a sign-in, longer than the 14-day limit, and was ended"
    );
    error.provider_code = None;
    Some((error, days))
}

/// End a sign-in pause older than [`SIGN_IN_WAIT_LIMIT_MS`], measured from the run's latest
/// pause record in the open log, with the error that paused it. A pause whose record, time or
/// error can't be read keeps waiting.
pub(super) async fn stale_sign_in_end<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<Option<Finished>, LoopError> {
    let run_id = &admission.run_id;
    let paused_at = writer
        .open_log_records()
        .await?
        .iter()
        .rev()
        .find_map(|(_, record)| match record {
            Record::Pause(pause) if pause.run_id == *run_id => Some(pause),
            _ => None,
        })
        .filter(|pause| pause.reason == PauseReason::AuthRequired)
        .and_then(|pause| pause.ts_ms);
    let Some(paused_at) = paused_at else {
        return Ok(None);
    };
    let stale = stale_sign_in_error(
        run_state(writer),
        seams.pause_for_auth_at_start.as_ref(),
        paused_at,
        (seams.now_ms)(),
    );
    let Some((error, days)) = stale else {
        return Ok(None);
    };
    let finished =
        end_with_error(writer, seams, run_id, RunFinishReason::Interrupted, &error).await?;
    tracing::info!(
        target: "accounts",
        %run_id,
        session = %seams.bind.session,
        days,
        "ended a sign-in pause older than 14 days"
    );
    Ok(Some(finished))
}

pub(super) async fn end_with_error<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    reason: RunFinishReason,
    error: &ProviderError,
) -> Result<Finished, LoopError> {
    Box::pin(super::spend_limit::key_search::abandon_open(writer, seams)).await;
    // The loop's writer already adds entry facts.
    end_with(
        writer,
        run_id,
        reason,
        error,
        (seams.now_ms)(),
        None,
        seams.held,
    )
    .await
}

pub(super) async fn end_declined_spend<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    declined: &broca_protocol::SpendDeclined,
) -> Result<Finished, LoopError> {
    if seams.cancel.is_cancelled() {
        return finish(writer, seams, run_id, RunFinishReason::Cancelled).await;
    }
    let now = (seams.now_ms)();
    let reason = RunFinishReason::Error;
    let mut record = run_end(writer, run_id, reason, now);
    if let Record::RunEnd(end) = &mut record {
        end.error = Some(declined.error().into());
        if run_state(writer).completed_steps == 0 {
            end.usage = None;
        }
    }
    end_closing_turn(writer, run_id, reason, now, record, seams.held).await?;
    Ok(finished(
        writer,
        run_state(writer).finished.unwrap_or(reason),
    ))
}

pub(super) async fn end_spend_check<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    error: &ProviderError,
    causes: Option<Value>,
) -> Result<Finished, LoopError> {
    if seams.cancel.is_cancelled() {
        return finish(writer, seams, run_id, RunFinishReason::Cancelled).await;
    }
    let now = (seams.now_ms)();
    let reason = RunFinishReason::Error;
    let mut record = run_end(writer, run_id, reason, now);
    if let Record::RunEnd(end) = &mut record {
        let mut detail =
            serde_json::to_value(error).map_err(|error| LoopError::Parts(error.to_string()))?;
        if let Some(causes) = causes {
            detail["detail"] = serde_json::json!({"causes": causes});
        }
        end.error = Some(detail.into());
    }
    end_closing_turn(writer, run_id, reason, now, record, seams.held).await?;
    Ok(finished(writer, reason))
}

/// Tells the held calls' lifecycle that each of `closed` has its close result durably, so a
/// late result already deposited for one is released rather than kept waiting for a run that
/// will never take it.
pub(super) async fn synced_closed<P, T>(
    seams: &Seams<'_, P, T>,
    ctx: Option<&BatchCtx>,
    closed: &[ProviderHeldReply],
) {
    if let (Some(lifecycle), Some(ctx)) = (seams.held, ctx) {
        for reply in closed {
            lifecycle.terminal_synced(ctx, &reply.tool_call_id).await;
        }
    }
}

/// The records that close the run's open batch after an interruption or cancellation, sending nothing: an
/// `outcome_unknown` result for each call that was sent with no result recorded, a not-run
/// result for each planned call that never left, a provider-held call's close result, and the
/// batch's end. Also the held calls whose providers must be asked to withdraw once the run's end
/// is durable. Nothing without an open batch.
fn open_batch_close_out<W: Writer>(
    writer: &W,
    run_id: &str,
    now: u64,
    reason: RunFinishReason,
    mut restored: std::collections::BTreeMap<usize, Resolved>,
) -> (Vec<Record>, Vec<ProviderHeldReply>) {
    let mut records = Vec::new();
    let mut withdrawn = Vec::new();
    if let Some(batch) = run_state(writer).open_batch.as_ref() {
        // The calls still waiting for a result, in the order the model asked for them. With
        // every call answered the turn is no longer open, and only the batch needs closing.
        let open = writer.conversation().open_tool_turn();
        for (call, position) in open
            .map(|open| turn_positions(open, Some(batch)))
            .unwrap_or_default()
        {
            let id = &call.tool_call_id;
            let unsent_intent_key = position
                .filter(|&at| batch.state(at) == CallState::HeldSuccessor && batch.calls[at].routed)
                .and_then(|at| batch.key(at))
                .map(str::to_owned);
            let mut hooks = None;
            let (result, outcome, reason) = match position.map(|position| batch.state(position)) {
                Some(CallState::Dispatched) => (
                    error_result(id, OUTCOME_UNKNOWN),
                    CallOutcome::Unknown,
                    None,
                ),
                Some(CallState::NotSent | CallState::HeldSuccessor) => (
                    error_result(id, NOT_RUN_INTERRUPTED),
                    CallOutcome::Interrupted,
                    None,
                ),
                // A runner-owned sleep has no side effect: it ends as interrupted by the run's stop,
                // with the time it slept.
                Some(CallState::Sleeping) => {
                    let started = position
                        .and_then(|at| batch.sleep(at))
                        .map_or(now, |(started, _)| started);
                    (
                        persistent::stopped_sleep(id, now.saturating_sub(started)),
                        CallOutcome::Interrupted,
                        None,
                    )
                }
                Some(CallState::ProviderHeld) => {
                    let position = position.expect("a held call is planned");
                    if let Some(answer) = restored.remove(&position) {
                        hooks = answer.hooks.map(Into::into);
                        (answer.result, answer.outcome, answer.reason)
                    } else {
                        let (result, _, code) =
                            broca_core::tool_results::provider_held_close_result(id, reason);
                        if let Some(held) = batch.held_reply(position) {
                            withdrawn.push(ProviderHeldReply {
                                tool_call_id: held.tool_call_id.clone(),
                                call_key: held.call_key.clone(),
                                module: held.module.clone(),
                                reason: held.reason.clone(),
                                detail_digest: held.detail_digest.clone(),
                            });
                        }
                        (result, CallOutcome::Interrupted, Some(code.to_string()))
                    }
                }
                Some(CallState::Terminated) | None => continue,
            };
            terminal_with_reason(
                &mut records,
                run_id,
                &batch.batch_id,
                result,
                outcome,
                reason,
                Some(now),
            );
            if let Some(Record::ToolOutcome(record)) = records.last_mut() {
                record.unsent_intent_key = unsent_intent_key;
                record.hooks = hooks;
            }
        }
        records.push(Record::BatchEnd(BatchEnd {
            run_id: run_id.into(),
            batch_id: batch.batch_id.clone(),
        }));
    }
    (records, withdrawn)
}

/// Capture saved call keys before close-out sync clears them from the open batch.
pub(super) fn saved_held_call_keys<W: Writer>(writer: &W) -> Vec<String> {
    writer
        .operations()
        .run
        .iter()
        .flat_map(|run| run.open_batch.iter())
        .flat_map(|batch| (0..batch.calls.len()).filter_map(|at| batch.saved_held_result(at)))
        .map(|saved| saved.call_key.clone())
        .collect()
}

/// Each tool call of `turn`, in the model's order, with its position among `batch`'s planned
/// calls when the batch plans it. A model can repeat a call id, and each copy has its own state:
/// the n-th copy of an id in the turn is the batch's n-th planned copy of it, so a repeated copy
/// is never read as the first copy, which may already be answered.
pub(super) fn turn_positions<'a>(
    turn: &'a Message,
    batch: Option<&broca_session_store::fold::operations::OpenBatch>,
) -> Vec<(&'a ToolCall, Option<usize>)> {
    let mut seen: Vec<&ToolCallId> = Vec::new();
    turn.content
        .iter()
        .filter_map(|block| match block {
            broca_protocol::content::ContentBlock::ToolCall(call) => Some(call),
            _ => None,
        })
        .map(|call| {
            let id = &call.tool_call_id;
            let copy = seen.iter().filter(|seen| **seen == id).count();
            seen.push(id);
            let position = batch.and_then(|batch| {
                (0..batch.calls.len())
                    .filter(|position| batch.id(*position) == id)
                    .nth(copy)
            });
            (call, position)
        })
        .collect()
}

/// The records that keep a tool turn whose calls were never dispatched: the step's batch started
/// if it wasn't, a never-run result for each call without one, and the batch's end. Nothing when
/// the run's last step asked for no tools.
fn never_dispatched_close_out<W: Writer>(writer: &W, run_id: &str, now: u64) -> Vec<Record> {
    let Some(open) = writer.conversation().open_tool_turn() else {
        return Vec::new();
    };
    let run = run_state(writer);
    let calls = turn_positions(open, run.open_batch.as_ref());
    let planned: Vec<ToolCallId> = calls
        .iter()
        .map(|(call, _)| call.tool_call_id.clone())
        .collect();
    if planned.is_empty() {
        return Vec::new();
    }
    let mut records = Vec::new();
    let batch_id = match run.open_batch.as_ref() {
        Some(batch) => batch.batch_id.clone(),
        None => {
            let batch_id = format!("{run_id}-b{}", run.completed_steps);
            records.push(Record::BatchStart(BatchStart {
                run_id: run_id.into(),
                batch_id: batch_id.clone(),
                step_id: run.completed_steps,
                planned: planned.clone(),
                mid: None,
                shown_tags: Vec::new(),
            }));
            batch_id
        }
    };
    let answered = |position: Option<usize>| {
        run.open_batch
            .as_ref()
            .zip(position)
            .is_some_and(|(batch, position)| batch.state(position) == CallState::Terminated)
    };
    for (call, _) in calls.iter().filter(|(_, position)| !answered(*position)) {
        terminal(
            &mut records,
            run_id,
            &batch_id,
            broca_core::tool_results::not_dispatched_result(&call.tool_call_id),
            CallOutcome::Interrupted,
            now,
        );
    }
    records.push(Record::BatchEnd(BatchEnd {
        run_id: run_id.into(),
        batch_id,
    }));
    records
}

/// The result, outcome and code a held call gets when a cancel closes it.
pub(super) fn held_close_result(
    id: &ToolCallId,
    reason: RunFinishReason,
) -> (ToolResult, CallOutcome, &'static str) {
    let (result, _, code) = broca_core::tool_results::provider_held_close_result(id, reason);
    (result, CallOutcome::Interrupted, code)
}

/// What a writer that ends the session's unfinished latest run outside its loop gives the
/// messages the end places (a tool turn it closes, a steer it places): the facts of that run's
/// frozen admission, read from the run's start and setup parts in `parts`. Every owner's end
/// below takes them, so a session never holds a message without its entry facts, which
/// `session.read` and `session.head` refuse.
pub async fn open_run_facts<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
) -> Result<crate::entries::RunFacts, LoopError> {
    let run = writer
        .operations()
        .run
        .as_ref()
        .ok_or(LoopError::Unsupported("a session with no run to end"))?;
    let admission = frozen_admission(run, parts)?;
    let runner = runner_of_start(writer, parts, &run.run_id).await?;
    let contract = admission.compaction_plan_version.is_some();
    Ok(crate::entries::RunFacts::of(&admission, contract, runner))
}

/// Ends the session's unfinished latest run `run_id` as `reason`, with `error` on its end and
/// `now_ms` as its time: the end the loop writes for a run that can't go on, durable before it
/// returns, with the messages steered or delivered since the run's last step boundary. For the
/// session's owner, when a run's loop stopped without writing an end. The messages the end
/// places get `facts` ([`open_run_facts`]). With `None`, when those couldn't be read, the end
/// is still written, without them, and a warning says so.
///
/// A tool turn the run left open closes first, as a seal closes it ([`end_closing_turn`]); each
/// call a provider still holds is withdrawn through `held` once the end is durable.
pub async fn end_run_with_error<W: Writer>(
    writer: &mut W,
    facts: Option<crate::entries::RunFacts>,
    run_id: &str,
    reason: RunFinishReason,
    error: &ProviderError,
    now_ms: u64,
    held: Option<&dyn ProviderHeldLifecycle>,
) -> Result<Finished, LoopError> {
    end_run_with_error_and_interrupt_reason(
        writer, facts, run_id, reason, error, now_ms, None, held,
    )
    .await
}

/// [`end_run_with_error`] with the recorded interruption reason the actor's seal selected, so
/// callers read the same cause whether the loop or its actor wrote the interrupted end.
#[allow(clippy::too_many_arguments)]
pub async fn end_run_with_error_and_interrupt_reason<W: Writer>(
    writer: &mut W,
    facts: Option<crate::entries::RunFacts>,
    run_id: &str,
    reason: RunFinishReason,
    error: &ProviderError,
    now_ms: u64,
    interrupt_reason: Option<String>,
    held: Option<&dyn ProviderHeldLifecycle>,
) -> Result<Finished, LoopError> {
    match facts {
        Some(facts) => {
            let mut placed = facts.placed(writer);
            Box::pin(end_with(
                &mut placed,
                run_id,
                reason,
                error,
                now_ms,
                interrupt_reason,
                held,
            ))
            .await
        }
        None => {
            without_facts(run_id);
            Box::pin(end_with(
                writer,
                run_id,
                reason,
                error,
                now_ms,
                interrupt_reason,
                held,
            ))
            .await
        }
    }
}

/// An owner's end given no facts: the run's facts couldn't be read (its setup parts may be
/// unreadable when the end is needed most, for one), so the end is written through the plain
/// writer rather than not at all. A run that can never end is worse than a closed turn without
/// its facts, which reads of the session then refuse.
fn without_facts(run_id: &str) {
    tracing::warn!(
        %run_id,
        "the run's facts could not be read; its end is written without them, so the tool turn \
         it closes may be written without facts"
    );
}

/// The run end of [`end_run_with_error_and_interrupt_reason`], through `writer` as it is: a
/// writer that already adds entry facts.
async fn end_with<W: Writer>(
    writer: &mut W,
    run_id: &str,
    reason: RunFinishReason,
    error: &ProviderError,
    now_ms: u64,
    interrupt_reason: Option<String>,
    held: Option<&dyn ProviderHeldLifecycle>,
) -> Result<Finished, LoopError> {
    let mut record = run_end(writer, run_id, reason, now_ms);
    if let Record::RunEnd(end) = &mut record {
        end.error = Some(
            serde_json::to_value(error)
                .map_err(|e| LoopError::Parts(e.to_string()))?
                .into(),
        );
        end.interrupt_reason = interrupt_reason;
    }
    end_closing_turn(writer, run_id, reason, now_ms, record, held).await?;
    Ok(finished(writer, reason))
}

/// The records that close the tool turn the run left open, sending nothing: the open batch's
/// close-out ([`open_batch_close_out`]), or with no open batch a never-run result for each call of
/// a turn whose batch never started. Also the held calls to withdraw once the run's end is
/// durable. Every end of a run that can have an open turn writes these records ahead of itself.
/// Without them the turn would stay open past the end, the next run would leave it out of its
/// input, and a message steered in before the end could not be placed inside it, which would fail
/// the end itself.
pub(super) fn turn_close_out<W: Writer>(
    writer: &W,
    run_id: &str,
    now: u64,
    reason: RunFinishReason,
) -> (Vec<Record>, Vec<ProviderHeldReply>) {
    let (mut records, held) = open_batch_close_out(writer, run_id, now, reason, Default::default());
    if records.is_empty() {
        records = never_dispatched_close_out(writer, run_id, now);
    }
    (records, held)
}

/// Appends the run's `end` after the records that close the tool turn the run left open
/// ([`turn_close_out`]). Each call a provider still holds is withdrawn through `held` once the
/// end is durable.
pub(super) async fn end_closing_turn<W: Writer>(
    writer: &mut W,
    run_id: &str,
    reason: RunFinishReason,
    now_ms: u64,
    end: Record,
    held: Option<&dyn ProviderHeldLifecycle>,
) -> Result<(), LoopError> {
    end_closing_turn_with_prefix(writer, run_id, reason, now_ms, None, [end], held).await
}

async fn end_closing_turn_with_prefix<W: Writer>(
    writer: &mut W,
    run_id: &str,
    reason: RunFinishReason,
    now_ms: u64,
    prefix: Option<Record>,
    tail: impl IntoIterator<Item = Record>,
    held: Option<&dyn ProviderHeldLifecycle>,
) -> Result<(), LoopError> {
    let (mut records, closed) = turn_close_out(writer, run_id, now_ms, reason);
    let saved = saved_held_call_keys(writer);
    if let Some(prefix) = prefix {
        records.insert(0, prefix);
    }
    records.extend(tail);
    append_end(writer, run_id, records).await?;
    if let Some(lifecycle) = held {
        for reply in closed
            .iter()
            .filter(|reply| !saved.contains(&reply.call_key))
        {
            let _ = lifecycle.withdraw_held(reply).await;
        }
    }
    Ok(())
}

/// What the first close-out already decided. An intervening Stop or interrupt
/// cannot change these values when the actor retries the write.
pub struct RefusedTerminal {
    pub reason: RunFinishReason,
    pub interrupt_reason: Option<String>,
    pub error: Option<broca_protocol::json::Json>,
    pub retained_pause: Option<broca_session_store::record::Pause>,
    pub record_resume: bool,
}

/// Rebuilds a refused terminal with fresh placement and usage, without resuming the run.
/// A pause that was never published goes in the same synced batch as the end. A stored pause
/// is not copied. A restart close-out can prepend its synthetic resume. Loop terminals must
/// supply placement facts; a direct owner close-out may proceed without them. Held calls are
/// withdrawn only after the batch is durable.
pub async fn end_refused_terminal<W: Writer>(
    writer: &mut W,
    facts: Option<crate::entries::RunFacts>,
    run_id: &str,
    terminal: RefusedTerminal,
    now_ms: u64,
    held: Option<&dyn ProviderHeldLifecycle>,
) -> Result<Finished, LoopError> {
    let reason = terminal.reason;
    let prefix = terminal.record_resume.then(|| {
        let resolution = run_state(writer).resolution();
        Record::Resumed(resumed_record(writer, &resolution))
    });
    let mut record = run_end(writer, run_id, reason, now_ms);
    if let Record::RunEnd(end) = &mut record {
        end.interrupt_reason = terminal.interrupt_reason;
        end.error = terminal.error;
    }
    let tail = terminal
        .retained_pause
        .map(Record::Pause)
        .into_iter()
        .chain([record]);
    if let Some(facts) = facts {
        let mut placed = facts.placed(writer);
        Box::pin(end_closing_turn_with_prefix(
            &mut placed,
            run_id,
            reason,
            now_ms,
            prefix,
            tail,
            held,
        ))
        .await?;
    } else {
        Box::pin(end_closing_turn_with_prefix(
            writer, run_id, reason, now_ms, prefix, tail, held,
        ))
        .await?;
    }
    Ok(finished(writer, reason))
}

/// Records a refused restart continuation and its interrupted terminal without dispatching
/// anything. Set `record_resume` when the attempt failed before recording a resume entry;
/// owners that already recorded it keep the existing entry instead of appending a duplicate.
/// A synthetic resume is synced in the same batch as the end, so neither can survive alone.
/// A tool turn the run left open closes first, as [`end_run_with_error`] closes it, its messages
/// placed with `facts` ([`open_run_facts`]), or without them, with a warning, given `None`.
pub async fn end_restart_resume_refused<W: Writer>(
    writer: &mut W,
    facts: Option<crate::entries::RunFacts>,
    run_id: &str,
    error: &ProviderError,
    now_ms: u64,
    record_resume: bool,
    held: Option<&dyn ProviderHeldLifecycle>,
) -> Result<Finished, LoopError> {
    if facts.is_none() {
        without_facts(run_id);
    }
    let error = serde_json::to_value(error).map_err(|e| LoopError::Parts(e.to_string()))?;
    end_refused_terminal(
        writer,
        facts,
        run_id,
        RefusedTerminal {
            reason: RunFinishReason::Interrupted,
            interrupt_reason: Some("runner_crash".into()),
            error: Some(error.into()),
            retained_pause: None,
            record_resume,
        },
        now_ms,
        held,
    )
    .await
}
