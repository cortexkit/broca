use super::*;
use crate::account_move::{paid, AtWall, Move};
use broca_protocol::error::AccountContinueAnswer;
use broca_session_store::record::{SpendLimitDisposition, SpendLimitQuestion};

pub(super) fn enabled<P, T>(
    run: &broca_session_store::fold::operations::Run,
    seams: &Seams<'_, P, T>,
) -> bool {
    paid::can_recover(run)
        && seams
            .account_continue
            .is_some_and(|accounts| accounts.paid_key_enabled())
}

pub(super) enum Outcome<P> {
    Moved(Box<Move<P>>),
    Finished(Finished),
    Stayed,
}

pub(super) struct LiveStep {
    pub outcome: Result<Step, StepFailure>,
    pub step_id: u64,
    pub entering: Option<crate::account_move::Reentry>,
    pub media: crate::compaction::media::Step,
    pub release_baseline: Option<u64>,
}

pub(super) async fn finish_live_step<W: Writer, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    moving: &mut Option<crate::account_move::Moving<P>>,
    step: LiveStep,
) -> Result<Finished, LoopError> {
    let (live_error, retries) = match &step.outcome {
        Err(StepFailure::Error(error, retries, _)) => (Some(error.as_ref()), *retries),
        Err(StepFailure::Restarted | StepFailure::Cancelled) => (None, 0),
        _ => return Err(LoopError::Held),
    };
    match continue_step(writer, parts, seams, admission, live_error).await? {
        Outcome::Moved(moved) => {
            crate::account_move::record_move(writer, seams, admission, &moved).await?;
            let records = writer.open_log_records().await?;
            *moving = Some(crate::account_move::Moving {
                moved,
                reentry: crate::account_move::Reentry {
                    step_id: step.step_id,
                    refused: Vec::new(),
                    retries,
                    first_attempt: attempt::next_attempt(&records, &admission.run_id, step.step_id),
                    accepted_under: step
                        .entering
                        .map(|entry| entry.accepted_under)
                        .unwrap_or_else(|| Box::new(admission.clone())),
                    overflow: None,
                    media: step.media,
                    release_baseline: step.release_baseline,
                },
            });
            Ok(finished(writer, RunFinishReason::Interrupted))
        }
        Outcome::Finished(done) => Ok(done),
        Outcome::Stayed => Err(LoopError::Held),
    }
}

pub(super) async fn continue_step<W: Writer, P, T>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    live_error: Option<&ProviderError>,
) -> Result<Outcome<P>, LoopError> {
    let run_id = &admission.run_id;
    if seams.cancel.is_cancelled() || run_state(writer).cancel.is_some() {
        return finish(writer, seams, run_id, RunFinishReason::Cancelled)
            .await
            .map(Outcome::Finished);
    }
    let Some(found) = paid::ask(writer, parts, seams, admission).await? else {
        return Ok(Outcome::Stayed);
    };
    if seams.cancel.is_cancelled() || run_state(writer).cancel.is_some() {
        return finish(writer, seams, run_id, RunFinishReason::Cancelled)
            .await
            .map(Outcome::Finished);
    }
    let answer = match found {
        paid::Exchange::Waiting => return Ok(Outcome::Finished(waiting(writer))),
        paid::Exchange::Answer(answer) => answer,
    };
    let mut error = match live_error.filter(|error| error.is_billing_exhausted()) {
        Some(error) => error.clone(),
        None => serde_json::from_value(
            run_state(writer)
                .pending_prepaid_evidence()
                .expect("continuation has a refused attempt")
                .refusal
                .error
                .parse(),
        )
        .map_err(|error| LoopError::Parts(error.to_string()))?,
    };
    let done = match answer {
        AtWall::Moved(moved) => {
            if let Some(budget) = super::spend_check::budget(seams) {
                budget.on_paid_move(run_state(writer).completed_steps.saturating_add(1));
            }
            return Ok(Outcome::Moved(moved));
        }
        AtWall::Stopped | AtWall::Stayed(None) => {
            // Until an answer is confirmed, the last durable hold still names the question to repeat.
            if run_state(writer).paused.is_some() {
                return Ok(Outcome::Finished(waiting(writer)));
            }
            pause(
                writer,
                seams,
                run_id,
                PauseReason::Restart,
                None,
                None,
                None,
            )
            .await?
        }
        AtWall::SpendDeclined(declined) => {
            close_out::end_declined_spend(writer, seams, run_id, &declined).await?
        }
        AtWall::Ended(error) => {
            end_with_error(writer, seams, run_id, RunFinishReason::Error, &error).await?
        }
        AtWall::Held(answer) => hold(writer, seams, admission, error, answer).await?,
        AtWall::Stayed(Some(answer)) => {
            error.account_continue = Some(Box::new(answer));
            end_with_error(writer, seams, run_id, RunFinishReason::Error, &error).await?
        }
        AtWall::Ignored => {
            end_with_error(writer, seams, run_id, RunFinishReason::Error, &error).await?
        }
    };
    Ok(Outcome::Finished(done))
}

fn waiting(writer: &impl Writer) -> Finished {
    Finished {
        paused: run_state(writer).paused,
        ..finished(writer, RunFinishReason::Interrupted)
    }
}

async fn hold<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    mut error: ProviderError,
    mut answer: AccountContinueAnswer,
) -> Result<Finished, LoopError> {
    let run = run_state(writer);
    let pending = run
        .pending_prepaid_evidence()
        .expect("paid hold follows a refusal");
    let no_card = crate::spend_limit::CheckWait::run_refuses_at_limit(run);
    let run_id = &admission.run_id;
    error.account_continue = Some(Box::new(answer.clone()));
    if answer.routing_code == "spend_limit_reached" {
        if let Some(detail) = answer
            .spend_limit
            .take()
            .filter(|detail| !no_card || detail.card_id.is_none())
        {
            let disposition = SpendLimitDisposition::for_policy(*detail, no_card, || {
                (
                    pending.admission_id.to_owned(),
                    SpendLimitQuestion::RoutingContinuation {
                        wall_attempt_seq: pending.attempt_seq,
                    },
                )
            });
            match disposition {
                SpendLimitDisposition::End(declined) => {
                    return close_out::end_declined_spend(writer, seams, run_id, &declined).await
                }
                SpendLimitDisposition::Pause(limit) if answer.until_ms.is_some() => {
                    error.account_continue = Some(Box::new(answer));
                    let error = serde_json::to_value(error)
                        .map_err(|error| LoopError::Parts(error.to_string()))?;
                    return spend_limit::park(writer, seams, admission, limit, Some(error)).await;
                }
                SpendLimitDisposition::Pause(_) => {}
            }
        }
    } else if answer.until_ms.is_some() {
        return pause(
            writer,
            seams,
            run_id,
            PauseReason::AccountLimit,
            Some(error),
            None,
            None,
        )
        .await;
    }
    if no_card {
        error.account_continue = None;
    }
    end_with_error(writer, seams, run_id, RunFinishReason::Error, &error).await
}
