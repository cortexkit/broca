//! A replacement computer has no live call to resume or withdraw. Preserve answers that
//! arrived before the backup, without reopening a chat frozen for transfer to another
//! runner or contacting a hook provider.

use super::*;

pub(crate) async fn restored_end<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    at_ms: u64,
    error: ProviderError,
) -> Result<Vec<Record>, LoopError> {
    let run = run_state(writer);
    let id = &run.run_id;
    let reason = RunFinishReason::Interrupted;
    let mut answers = std::collections::BTreeMap::new();
    if let Some(batch) = &run.open_batch {
        for at in 0..batch.calls.len() {
            let Some(saved) = batch.saved_held_result(at) else {
                continue;
            };
            let intent = writer
                .tool_intent(&saved.call_key)
                .await?
                .filter(|intent| {
                    intent.run_id == *id
                        && intent.batch_id == batch.batch_id
                        && intent.tool_call_id == saved.tool_call_id
                })
                .ok_or(LoopError::Unsupported(
                    "a saved result without its original intent",
                ))?;
            let mut answer = saved_answer(saved, &intent, writer, parts)?;
            if let Some(route) = &intent.tool_route {
                let fact = serde_json::from_value(route.parse())
                    .map_err(|error| LoopError::Parts(format!("saved call target: {error}")))?;
                let answered = saved.hooked.as_ref().map_or_else(
                    || UncutResult::from(saved.result.clone()).answered_by_provider(),
                    |hooks| hooks.unanswered != Some(true),
                );
                if answered {
                    dispatch::append_route_part(&mut answer.result, &fact);
                }
            }
            answers.insert(at, answer);
        }
    }
    // Work out all successors from the original held batch. Writing a saved answer on
    // its own could make the next unsent call look dispatched after a crash.
    let mut records = if answers.is_empty() {
        turn_close_out(writer, id, at_ms, reason).0
    } else {
        open_batch_close_out(writer, id, at_ms, reason, answers).0
    };
    let mut end = run_end(writer, id, reason, at_ms);
    if let Record::RunEnd(end) = &mut end {
        end.interrupt_reason.clone_from(&error.provider_code);
        end.error = Some(
            serde_json::to_value(error)
                .map_err(|error| LoopError::Parts(error.to_string()))?
                .into(),
        );
    }
    records.push(end);
    Ok(records)
}

fn saved_answer<W: Writer>(
    saved: &HarnessHeldResult,
    intent: &ToolIntent,
    writer: &W,
    parts: &dyn Parts,
) -> Result<Resolved, LoopError> {
    if let Some(hooked) = &saved.hooked {
        return Ok(Resolved {
            reason: hooked.reason.clone(),
            hooks: hooked.hooks.as_ref().map(|hooks| hooks.parse()),
            ..(saved.result.clone(), CallOutcome::Completed).into()
        });
    }
    let result = UncutResult::from(saved.result.clone());
    if result.is_outcome_unknown() {
        return Ok(Resolved {
            reason: Some("outcome_unknown".into()),
            ..(saved.result.clone(), CallOutcome::Unknown).into()
        });
    }
    // Older versions could save an answer before the required hook saw it. Never
    // turn the absence of a hook receipt into permission to display that answer.
    if result.is_for_hooks() {
        let manifest = crate::plan::latest_hooks_manifest(writer.operations(), parts)
            .map_err(LoopError::Parts)?;
        if let Some(manifest) = manifest {
            let hooks =
                broca_core::hooks::HookPlan::from_manifest(&manifest).map_err(LoopError::Parts)?;
            if intent
                .tool_name
                .as_ref()
                .is_none_or(|tool| hooks.asks_post_tool(tool, None))
            {
                return Err(LoopError::Unsupported(
                    "a saved answer awaiting a post-tool hook",
                ));
            }
        }
    }
    Ok((saved.result.clone(), CallOutcome::Completed).into())
}
