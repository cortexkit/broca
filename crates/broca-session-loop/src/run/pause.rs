//! How a run pauses at a boundary: for a sign-in its account needs, at the run's start or
//! later, and for any other reason. Each writes the pause durably before the run reports it.

use super::*;

pub(super) async fn sign_in_refused<W: Writer, P: Provider, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    error: &ProviderError,
    step_id: u64,
) -> Result<Vec<crate::account_move::Refusal>, LoopError> {
    if crate::account_move::signed_out_selection(seams, admission, error, step_id).is_none() {
        return Ok(Vec::new());
    }
    Ok(crate::account_move::refused_in_step(
        &writer.open_log_records().await?,
        &admission.run_id,
        step_id,
    ))
}

pub(super) async fn sign_in_at_start<W: Writer, P: Provider, T: ToolPlane>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    compaction: Option<&crate::compaction::Ctx>,
    mut error: ProviderError,
) -> Result<Finished, LoopError> {
    let step_id = run_state(writer).completed_steps.saturating_add(1);
    let mut refused = sign_in_refused(writer, seams, admission, &error, step_id).await?;
    let sign_in = match crate::account_move::signed_out(
        writer,
        parts,
        seams,
        admission,
        step_id,
        &error,
        &mut refused,
    )
    .await?
    {
        Some(crate::account_move::AtWall::Moved(moved)) => {
            crate::account_move::record_move(writer, seams, admission, &moved).await?;
            seams.provider.close_run_transport();
            let admission = resumed_admission(run_state(writer), parts, &admission.mid_run.replay)?;
            let moved_seams = seams.moved_to(&moved.provider, moved.selection.clone());
            let mut transport = crate::transport::Guard::bind(&moved.provider, &seams.bind);
            let moved_compaction = if compaction.is_none() {
                compaction_ctx(writer, parts, &admission, &moved_seams, false, None).await?
            } else {
                None
            };
            let finished = drive(
                writer,
                parts,
                &admission,
                &moved_seams,
                compaction.or(moved_compaction.as_ref()),
                None,
                None,
            )
            .await?;
            transport.finished(&finished);
            return Ok(finished);
        }
        Some(crate::account_move::AtWall::Held(answer)) => {
            let outcome = Some(crate::account_move::SignInOutcome::hold(
                answer.until_ms,
                (seams.now_ms)(),
            ));
            error.account_continue = Some(Box::new(answer));
            outcome
        }
        Some(crate::account_move::AtWall::Stayed(answer)) => {
            let outcome = Some(if answer.is_some() {
                crate::account_move::SignInOutcome::Refuse
            } else {
                crate::account_move::SignInOutcome::Unreachable
            });
            error.account_continue = answer.map(Box::new);
            outcome
        }
        Some(crate::account_move::AtWall::Stopped) if seams.cancel.is_cancelled() => {
            return finish(writer, seams, &admission.run_id, RunFinishReason::Cancelled).await
        }
        _ => None,
    };
    let mut finished = pause_for_sign_in(writer, seams, admission, error).await?;
    finished.sign_in = sign_in;
    Ok(finished)
}

/// Retains only answers already deposited by held-call providers before parking for sign-in.
/// No unsent tool or held successor is dispatched while the model account is unavailable.
pub(super) async fn pause_for_sign_in<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    error: ProviderError,
) -> Result<Finished, LoopError> {
    if take_deposited(writer, seams, admission).await? {
        let batch_id = run_state(writer)
            .open_batch
            .as_ref()
            .filter(|batch| {
                (0..batch.calls.len())
                    .all(|position| batch.state(position) == CallState::Terminated)
            })
            .map(|batch| batch.batch_id.clone());
        if let Some(batch_id) = batch_id {
            writer
                .append(
                    &[Record::BatchEnd(BatchEnd {
                        run_id: admission.run_id.clone(),
                        batch_id,
                    })],
                    true,
                )
                .await?;
        }
    }
    pause(
        writer,
        seams,
        &admission.run_id,
        PauseReason::AuthRequired,
        Some(error),
        None,
        None,
    )
    .await
}

/// Writes, durably, the result each held call's provider has already deposited, without sending
/// anything: the result is taken as a held wait takes it, its media checked against what the
/// batch captured, then through the post-tool hooks subscribed for its tool. Each result is
/// acknowledged to its provider once durable. False when the run has no open batch or no held
/// calls' lifecycle.
///
/// A call queued behind a sequential held call has an intent but was never sent. Once that held
/// call has its result, the records alone would read the queued call as one that may have run,
/// so it is closed as never run in the same write: nothing here sends it, and nothing after this
/// may.
pub(super) async fn take_deposited<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<bool, LoopError> {
    let (Some(lifecycle), Some(batch)) = (seams.held, run_state(writer).open_batch.clone()) else {
        return Ok(false);
    };
    let ctx = BatchCtx {
        batch_id: BatchId(batch.batch_id.clone()),
        bind: seams.bind.clone(),
        run_id: RunId(admission.run_id.clone()),
        scope: admission.send.scope.clone(),
        media_capture: writer.media(),
    };
    let hook_plan = hook_plan(admission, seams)?;
    let hooks = hook_plan
        .as_ref()
        .map(|plan| broca_core::hooks::HookRuntime {
            plan,
            plane: seams.hook_plane.as_ref().expect("checked with the plan"),
            bind: &seams.bind,
            scope: admission.send.scope.as_ref(),
            cancel: Some(&seams.cancel),
            stop: Some(&seams.stop),
        });
    let planned = planned_calls(writer);
    let routed_plan = admission
        .manifest
        .as_ref()
        .is_some_and(|manifest| manifest.has_tool_routes());
    // The batch as it reads once the deposited results are written.
    let mut after = batch.clone();
    let mut records = Vec::new();
    let mut delivered = Vec::new();
    for held in known_calls(writer).into_iter().filter_map(|call| call.held) {
        let Some(result) = lifecycle.deposited_result(&ctx, &held) else {
            continue;
        };
        let Some(call) = planned
            .iter()
            .find(|call| call.tool_call_id == held.tool_call_id)
        else {
            continue;
        };
        let intent = if routed_plan {
            writer.tool_intent(&held.call_key).await?
        } else {
            None
        };
        let call = deposited_input(
            call,
            intent.as_ref().and_then(|intent| intent.args.as_ref()),
        );
        let call = call.as_ref();
        let resolved = match checked(&ctx, DispatchResult::Completed(result)) {
            DispatchResult::Completed(result) => {
                let fact = intent
                    .as_ref()
                    .and_then(|intent| intent.tool_route.as_ref())
                    .and_then(|route| serde_json::from_value(route.parse()).ok());
                let answered = dispatch::target_answered(&result);
                let mut resolved =
                    post_tool(hooks.as_ref(), batch.step_id, call, &held.call_key, result).await;
                if let Some(fact) = fact.filter(|_| answered) {
                    dispatch::append_route_part(&mut resolved.result, &fact);
                }
                resolved
            }
            other => resolve(call, other).into(),
        };
        if let Some(answered) = after
            .calls
            .iter_mut()
            .find(|call| call.id == held.tool_call_id && call.terminal.is_none())
        {
            answered.terminal = Some(resolved.outcome);
        }
        terminal_with_reason(
            &mut records,
            &admission.run_id,
            &ctx.batch_id.0,
            resolved.result,
            resolved.outcome,
            resolved.reason,
            Some((seams.now_ms)()),
        );
        if let Some(Record::ToolOutcome(record)) = records.last_mut() {
            record.hooks = resolved.hooks.map(Into::into);
        }
        delivered.push(held.tool_call_id);
    }
    // The store refuses an empty write, and with nothing deposited there is nothing to write.
    if delivered.is_empty() {
        return Ok(true);
    }
    for position in 0..batch.calls.len() {
        if batch.state(position) == CallState::HeldSuccessor
            && after.state(position) == CallState::Dispatched
        {
            let unsent_intent_key = batch.calls[position]
                .routed
                .then(|| batch.key(position).map(str::to_owned))
                .flatten();
            terminal_with_reason(
                &mut records,
                &admission.run_id,
                &ctx.batch_id.0,
                error_result(batch.id(position), NOT_RUN_INTERRUPTED),
                CallOutcome::Interrupted,
                None,
                Some((seams.now_ms)()),
            );
            if let Some(Record::ToolOutcome(record)) = records.last_mut() {
                record.unsent_intent_key = unsent_intent_key;
            }
        }
    }
    writer.append(&records, true).await?;
    for id in delivered {
        lifecycle.terminal_synced(&ctx, &id).await;
    }
    Ok(true)
}

fn deposited_input<'a>(
    call: &'a ToolCall,
    args: Option<&broca_protocol::json::Json>,
) -> std::borrow::Cow<'a, ToolCall> {
    match args {
        None => std::borrow::Cow::Borrowed(call),
        Some(args) => std::borrow::Cow::Owned(ToolCall {
            input: args.clone(),
            ..call.clone()
        }),
    }
}

#[test]
fn tool_routes_deposited_input_borrows_original_when_no_args_were_rewritten() {
    let call = ToolCall {
        tool_call_id: ToolCallId("one".into()),
        tool_name: "read".into(),
        input: serde_json::json!({"path":"notes.txt"}).into(),
        thought_signature: None,
        provider_state: None,
    };
    assert!(
        matches!(deposited_input(&call, None), std::borrow::Cow::Borrowed(original) if std::ptr::eq(original, &call))
    );
}

pub(super) fn restart_pause(run_id: &str, now: u64) -> Record {
    Record::Pause(Pause {
        run_id: run_id.into(),
        reason: PauseReason::Restart,
        ts_ms: Some(now),
        error: None,
        account_limit: None,
        spend_limit: None,
        routing_admission: None,
    })
}

/// Pauses the run at a boundary, durably, before the run reports it. A caller's cancel wins
/// until the pause is durable: the run then ends cancelled instead, so nobody is left with a
/// paused run they already abandoned. Messages steered in stay unplaced, for the resume.
///
/// A run that pauses on calls a provider holds (`held`, the batch they belong to) has its batch
/// open. When the cancel wins, that batch closes in the same durable write as the run's end, as
/// cancelling a parked run closes it: each held call gets its close result and each call still
/// in flight the unknown-outcome result. A run that ended with its batch open would leave its
/// tool turn without results, and the session's next run could not number its messages.
pub(super) async fn pause<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    run_id: &str,
    reason: PauseReason,
    error: Option<ProviderError>,
    account_limit: Option<Box<broca_records::record::AccountLimitPause>>,
    held: Option<&BatchCtx>,
) -> Result<Finished, LoopError> {
    let error = error
        .map(|error| serde_json::to_value(error).map_err(|e| LoopError::Parts(e.to_string())))
        .transpose()?;
    let ts_ms = account_limit
        .as_ref()
        .map_or_else(|| (seams.now_ms)(), |pause| pause.paused_at_ms);
    let account_limit = account_limit
        .map(|pause| serde_json::to_value(pause).map_err(|e| LoopError::Parts(e.to_string())))
        .transpose()?
        .map(Into::into);
    write_pause(
        writer,
        seams,
        Pause {
            run_id: run_id.into(),
            reason,
            ts_ms: Some(ts_ms),
            error: error.map(Into::into),
            account_limit,
            spend_limit: None,
            routing_admission: None,
        },
        held,
    )
    .await
}

pub(super) async fn write_pause<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    pause: Pause,
    held: Option<&BatchCtx>,
) -> Result<Finished, LoopError> {
    let run_id = pause.run_id.as_str();
    let reason = pause.reason;
    let cancelled_now = seams.cancel.is_cancelled();
    let now = (seams.now_ms)();
    // Only the run writes its batch's records, so the close-out read here still holds when the
    // write below decides.
    let (close_out, withdrawn) =
        open_batch_close_out(writer, run_id, now, RunFinishReason::Cancelled);
    let mut close_out = Some(close_out);
    let mut cancelled_end = Some(run_end(writer, run_id, RunFinishReason::Cancelled, now));
    let owned_run_id = run_id.to_string();
    let mut pause = Some(Record::Pause(pause));
    let batch = writer
        .append_with(
            &mut |_, operations, _| {
                let run = operations.run.as_ref().expect("a run is active");
                if cancelled_now || run.cancel.is_some() {
                    let mut batch = close_out.take().unwrap_or_default();
                    batch.extend(placed_copies(operations, &owned_run_id));
                    batch.extend(cancelled_end.take());
                    batch
                } else {
                    pause.take().into_iter().collect()
                }
            },
            true,
        )
        .await?;
    if matches!(decision(&batch), Some(Record::RunEnd(_))) {
        if let (Some(lifecycle), Some(ctx)) = (seams.held, held) {
            for reply in &withdrawn {
                lifecycle.terminal_synced(ctx, &reply.tool_call_id).await;
            }
        }
        withdraw(seams, &withdrawn).await;
        return Ok(finished(writer, RunFinishReason::Cancelled));
    }
    let mut paused = finished(writer, RunFinishReason::Interrupted);
    paused.paused = Some(reason);
    Ok(paused)
}
