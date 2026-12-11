use super::*;
use crate::account_move::{AtWall, Move, QuotaWall};
use crate::spend_limit::{estimate, request, Recheck, RunBudget};
use broca_session_store::record::{SpendLimitPause, SpendLimitQuestion};

pub(super) fn held_step(records: &[(u64, Record)], run_id: &str, step: u64) -> bool {
    let mut paused = false;
    for (_, record) in records.iter().rev() {
        match record {
            Record::Pause(pause) if pause.run_id == run_id => {
                paused |= pause.spend_limit.is_some();
            }
            Record::StepStart(start) if start.run_id == run_id && start.step_id == step => {
                // A restart can cut after the replay's StepStart, before the held call left.
                if paused {
                    return true;
                }
            }
            Record::StepEnd(end) if end.run_id == run_id => return false,
            Record::RunStart(start) if start.run_id == run_id => return false,
            _ => {}
        }
    }
    false
}

pub(super) async fn park<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    evidence: Box<SpendLimitPause>,
    error: Option<Value>,
) -> Result<Finished, LoopError> {
    let budget = seams
        .account_continue
        .and_then(|accounts| accounts.spend_budget());
    if let Some(budget) = budget {
        budget.set_latest(evidence.detail.clone());
    }
    pause::write_pause(
        writer,
        seams,
        Pause {
            run_id: admission.run_id.clone(),
            reason: PauseReason::SpendLimit,
            ts_ms: Some((seams.now_ms)()),
            error: error.map(Into::into),
            account_limit: None,
            spend_limit: Some(evidence),
        },
        None,
    )
    .await
}

fn step_estimate<P: Provider>(
    budget: &RunBudget,
    admission: &Admission,
    provider: &P,
    previous: Option<Usage>,
    opts: &CallOptions,
) -> Result<u64, Box<ProviderError>> {
    let rates = budget.rates(&admission.model, admission.served_provider.as_deref());
    let usage = match previous {
        Some(usage) => usage,
        None => Usage {
            input_tokens: Some((provider.try_render_request(opts)?.len() as u64) / 4),
            output_tokens: Some(opts.generation.max_output_tokens.unwrap_or(4096).min(4096)),
            ..Usage::default()
        },
    };
    Ok(estimate(&rates, usage))
}

pub(super) async fn check<W: Writer, P: Provider, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step: u64,
    opts: &CallOptions,
) -> Option<Box<SpendLimitPause>> {
    let budget = seams.account_continue?.spend_budget()?;
    let selection = run_selection(seams, admission)?;
    let provider = admission
        .served_provider
        .as_deref()
        .unwrap_or(admission.model.provider_module_id.as_str());
    if !budget.needs_check(selection, provider, step) {
        return None;
    }
    // An unrenderable request won't be sent. Let the usual provider path report its error.
    let estimate = step_estimate(
        budget,
        admission,
        seams.provider,
        run_state(writer).last_step_usage,
        opts,
    )
    .ok()?;
    budget
        .check(
            admission.send.scope.as_ref(),
            &admission.run_id,
            selection,
            step,
            estimate,
        )
        .await
}

pub(super) enum Wake<P> {
    Waiting,
    Ready(Option<Box<Move<P>>>),
    RoutingAdmitted,
}

pub(super) async fn wake<W: Writer, P: Provider, T>(
    writer: &W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<Wake<P>, LoopError> {
    let Some(accounts) = seams
        .account_continue
        .filter(|accounts| accounts.recheck_spend_limit())
    else {
        return Ok(Wake::Waiting);
    };
    let Some(budget) = accounts.spend_budget() else {
        return Ok(Wake::Waiting);
    };
    let records = writer.open_log_records().await?;
    let (pause_seq, pause) = records
        .iter()
        .rev()
        .find_map(|(seq, record)| match record {
            Record::Pause(pause)
                if pause.run_id == admission.run_id && pause.reason == PauseReason::SpendLimit =>
            {
                Some((*seq, pause))
            }
            _ => None,
        })
        .ok_or(LoopError::Unsupported(
            "spend-limit pause with no recorded boundary",
        ))?;
    let Some(evidence) = &pause.spend_limit else {
        return Ok(Wake::Waiting);
    };
    let run = run_state(writer);
    let step = run.completed_steps + 1;
    let result = match evidence.question {
        SpendLimitQuestion::RoutingAdmission => {
            if let Some(limit) = accounts.spend_at_admission() {
                budget.set_latest(limit.detail.clone());
                Wake::Waiting
            } else if seams.auth_selection.is_some() {
                Wake::RoutingAdmitted
            } else {
                Wake::Waiting
            }
        }
        SpendLimitQuestion::BudgetOwner => {
            let Some(selection) = run_selection(seams, admission) else {
                return Ok(Wake::Waiting);
            };
            if seams.pause_for_auth_at_start.is_some() {
                return Ok(Wake::Waiting);
            }
            let request = match budget.held_request(step) {
                Some(held) => held,
                None => {
                    let cost = if let Some(usage) = run.last_step_usage {
                        estimate(
                            &budget.rates(&admission.model, admission.served_provider.as_deref()),
                            usage,
                        )
                    } else {
                        // The first step has no usage yet. The already placed input and applied
                        // view can be rendered without starting the run or placing new steers.
                        if let Some(ready) = &seams.model_call_ready {
                            if ready.ready().await.is_err() {
                                return Ok(Wake::Waiting);
                            }
                        }
                        let opts = preview::offline_media_request(writer, parts, &seams.bind, step)
                            .await?;
                        match step_estimate(budget, admission, seams.provider, None, &opts) {
                            Ok(cost) => cost,
                            Err(_) => return Ok(Wake::Waiting),
                        }
                    };
                    request(&evidence.request_id, selection, cost)
                }
            };
            match budget
                .recheck(
                    admission.send.scope.as_ref(),
                    &admission.run_id,
                    step,
                    request,
                )
                .await
            {
                Recheck::Ready => Wake::Ready(None),
                Recheck::Waiting => Wake::Waiting,
            }
        }
        SpendLimitQuestion::RoutingContinuation { wall_attempt_seq } => {
            let error = pause.error.as_ref().ok_or(LoopError::Unsupported(
                "spend-limit continuation has no wall evidence",
            ))?;
            let wall: QuotaWall = serde_json::from_value(
                error.parse()["continuation_wall"].clone(),
            )
            .map_err(|error| LoopError::Parts(format!("spend-limit continuation wall: {error}")))?;
            if wall.attempt_seq != wall_attempt_seq || wall_attempt_seq >= pause_seq || !records.iter().any(|(seq, record)| {
                *seq == wall_attempt_seq && matches!(record, Record::Attempt(attempt) if attempt.run_id == admission.run_id && attempt.step_id == step)
            }) {
                return Err(LoopError::Unsupported("spend-limit continuation did not name the held step's attempt"));
            }
            let mut refused =
                crate::account_move::refused_in_step(&records, &admission.run_id, step);
            match crate::account_move::prepare_quota(
                writer,
                parts,
                seams,
                admission,
                step,
                &wall,
                &mut refused,
            )
            .await?
            {
                Some(AtWall::Moved(moved)) => {
                    budget.continuation_ready(step);
                    Wake::Ready(Some(moved))
                }
                Some(AtWall::Held(answer)) => {
                    if let Some(detail) = answer.spend_limit {
                        budget.set_latest(*detail);
                    }
                    Wake::Waiting
                }
                _ => Wake::Waiting,
            }
        }
    };
    Ok(result)
}
