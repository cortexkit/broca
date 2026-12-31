use super::*;
use crate::account_move::Reentry;
use crate::answer_check::{self, Cause, Decision, EndFacts};
use crate::answer_evidence::ReadError;

pub(super) mod optional;
#[cfg(all(debug_assertions, feature = "test-answer-check"))]
mod test_cut;
use broca_protocol::ContentBlock;

pub(super) enum Transition {
    End,
    OrdinaryStep,
    Reminder(Box<Reentry>),
    Cancelled,
}

fn cancelled(run: &broca_session_store::fold::operations::Run, token: &CancellationToken) -> bool {
    run.cancel.is_some() || token.is_cancelled()
}

/// Extends an idle model end without creating a second run. Only a due reminder is allowed to
/// look at ordered deliveries; a turn that would end anyway keeps its ordinary delivery path.
pub(super) async fn transition<W: Writer, P: Provider, T>(
    writer: &mut W,
    parts: &dyn Parts,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
    offered: Option<&ToolManifest>,
    sends_read: &mut OrderedSendsRead,
    finalizing: bool,
) -> Result<Transition, LoopError> {
    let run_id = &admission.run_id;
    loop {
        let plan =
            crate::plan::applied_manifest(writer.operations(), parts).map_err(LoopError::Parts)?;
        let Some((plan_manifest, rule)) = answer_check::rule_of(plan.as_deref()) else {
            return Ok(Transition::End);
        };
        #[cfg(all(debug_assertions, feature = "test-answer-check"))]
        let live_end = offered.is_some();
        let current_tools;
        let offered = match offered {
            Some(offered) => offered,
            None => {
                current_tools = plan_notes::dispatch_manifest(writer, admission)?;
                &current_tools
            }
        };
        let snapshot = writer.next_seq();
        writer.caught_up().await?;
        if writer.next_seq() != snapshot {
            continue;
        }
        let run = run_state(writer);
        if &run.run_id != run_id {
            return Err(LoopError::Unsupported("the run changed at its natural end"));
        }
        if cancelled(run, &seams.cancel) {
            return Ok(Transition::Cancelled);
        }
        if writer
            .operations()
            .session_hold()
            .is_some_and(|hold| hold.on)
            || run.account_limit_pause.is_some()
            || run.paused.is_some()
        {
            return Ok(Transition::End);
        }
        let extendable = !finalizing && run.natural_end.is_some_and(|end| end.extendable);
        if extendable && !run.pending_steers.is_empty() {
            return Ok(Transition::OrdinaryStep);
        }
        let raw_finish = if extendable && run.last_finish_reason == Some(FinishReason::Other) {
            let raw = limits::last_raw_finish_reason(writer).await?;
            if writer.next_seq() != snapshot {
                continue;
            }
            raw
        } else {
            None
        };
        let model_ended = run
            .last_finish_reason
            .is_some_and(|reason| reason.is_natural_end(raw_finish.as_deref()));
        #[cfg(all(debug_assertions, feature = "test-answer-check"))]
        if live_end && extendable && run.answer_check_step.is_none() && model_ended {
            test_cut::hold("AnswerCheckAfterEnd").await;
        }
        let step_id = run.completed_steps + 1;
        let end = EndFacts {
            cause: if model_ended {
                Cause::ModelEnded
            } else {
                Cause::NotModelEnd
            },
            structured_output: structured_of(admission).is_some(),
            fork_ask: false,
            can_take_step: extendable,
            owns_requests: true,
        };
        let result = tokio::select! {
            biased;
            _ = seams.cancel.cancelled() => return Ok(Transition::Cancelled),
            result = answer_check::decide_rule(writer, run, plan_manifest, rule, offered, &admission.mid_run.removed_tools, end) => result,
        };
        let decision = result.map_err(|error| match error {
            ReadError::Store(error) => LoopError::Session(error),
            ReadError::WrongRun => LoopError::Unsupported("answer evidence from another run"),
            ReadError::MissingRunStart => {
                LoopError::Unsupported("answer evidence without a run start")
            }
        })?;
        let ordered = if matches!(decision, Decision::Remind { .. }) {
            ordered_sends::inspect_ordered_sends(writer, sends_read).await?
        } else {
            Default::default()
        };
        let Seams {
            cancel,
            now_ms,
            provider,
            ..
        } = seams;
        let guard = tool_open_guard(seams);
        let mut transition = None;
        writer
            .append_with(
                &mut |conversation, operations, first_seq| {
                    let run = operations.run.as_ref().expect("a run is active");
                    if cancelled(run, cancel) {
                        transition = Some(Transition::Cancelled);
                        return Vec::new();
                    }
                    // The sequence fence covers pending input, promotions, and applied plan changes,
                    // including writes not yet reflected in the run's local state.
                    if first_seq != snapshot || &run.run_id != run_id {
                        return Vec::new();
                    }
                    let Decision::Remind { text } = &decision else {
                        transition = Some(Transition::End);
                        return Vec::new();
                    };
                    if !run.natural_end.is_some_and(|end| end.extendable)
                        || !run.pending_steers.is_empty()
                    {
                        return Vec::new();
                    }
                    let now = now_ms();
                    let (_, actions) = step_deliveries(
                        operations,
                        conversation,
                        &ordered,
                        run_id,
                        now,
                        |before, followed| provider.turn_system_possible(before, followed),
                    );
                    if actions
                        .into_iter()
                        .any(|action| matches!(action, StepSend::Deliver(_)))
                    {
                        transition = Some(Transition::OrdinaryStep);
                        return Vec::new();
                    }
                    transition = Some(Transition::Reminder(Box::new(Reentry {
                        step_id,
                        refused: Vec::new(),
                        retries: 0,
                        first_attempt: 0,
                        accepted_under: Box::new(admission.clone()),
                        overflow: None,
                        media: Default::default(),
                        release_baseline: guard.clone().at_step_start().release_baseline(),
                    })));
                    vec![
                        Record::Input(Input {
                            run_id: run_id.clone(),
                            placement: Placement::AnswerCheck,
                            message: Message::new(
                                Role::User,
                                vec![ContentBlock::Text {
                                    text: text.clone().into(),
                                }],
                            )
                            .into(),
                            written_at_ms: Some(now),
                            submission_id: None,
                            notice: None,
                            tags_v1: None,
                            receipt_seq: None,
                            pruned: Vec::new(),
                            media: Vec::new(),
                        }),
                        Record::StepStart(StepStart {
                            run_id: run_id.clone(),
                            step_id,
                            answer_check: Some(true),
                            mid: None,
                            started_at_ms: None,
                            account_ref: None,
                            steers: Vec::new(),
                        }),
                    ]
                },
                true,
            )
            .await?;
        if let Some(transition) = transition {
            #[cfg(all(debug_assertions, feature = "test-answer-check"))]
            if matches!(transition, Transition::Reminder(_)) {
                test_cut::hold("AnswerCheckAfterReminder").await;
            }
            return Ok(transition);
        }
    }
}

pub(super) async fn resume_idle<W: Writer, P: Provider, T: ToolPlane>(
    writer: &mut W,
    parts: &dyn Parts,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
    compaction: Option<&crate::compaction::Ctx>,
    reason: RunFinishReason,
) -> Result<Finished, LoopError> {
    if reason != RunFinishReason::Completed {
        return finish_idle(writer, seams, admission, reason).await;
    }
    let mut sends_read = OrderedSendsRead::for_run(admission);
    let reentry = match transition(
        writer,
        parts,
        admission,
        seams,
        None,
        &mut sends_read,
        false,
    )
    .await?
    {
        Transition::End => return finish_idle(writer, seams, admission, reason).await,
        Transition::Cancelled => {
            return finish(writer, seams, &admission.run_id, RunFinishReason::Cancelled).await;
        }
        Transition::OrdinaryStep => None,
        Transition::Reminder(reentry) => Some(*reentry),
    };
    Box::pin(drive(
        writer,
        parts,
        admission,
        seams,
        compaction,
        None,
        (None, reentry),
    ))
    .await
}
