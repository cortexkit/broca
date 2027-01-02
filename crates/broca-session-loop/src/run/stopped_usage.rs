//! Cost evidence only: an interrupted stream does not place an assistant entry.

use super::*;
use broca_protocol::provider::StoppedAttemptUsage;
use broca_records::{record::AuthSelection, PaidCreditDetails};
use broca_session_store::codec::Digest;
use broca_session_store::fold::operations::OutputMeasure;
use broca_session_store::record::{Attempt, StepEnd};

fn input_estimate(
    previous: Option<&OutputMeasure>,
    model: &ModelHandle,
    request_bytes: u64,
) -> u64 {
    // Anchor spend to the last same-model measured fill. Changes to the rendered body, or the
    // whole body without an anchor, use four bytes per token, not the old reservation's
    // deliberately conservative two bytes per token for staying within a context window.
    match previous.filter(|measure| &measure.model == model) {
        Some(measure) if request_bytes >= measure.request_bytes => measure
            .input_tokens
            .saturating_add((request_bytes - measure.request_bytes).div_ceil(4)),
        Some(measure) => measure
            .input_tokens
            .saturating_sub((measure.request_bytes - request_bytes).div_ceil(4)),
        None => request_bytes.div_ceil(4),
    }
}

/// With no proof of the cache split, the estimated part of input is plain input. Reported
/// counters always win and are subtracted before estimating any missing component.
fn complete_input(evidence: &mut StoppedAttemptUsage, total: u64, previous_read: Option<u64>) {
    let usage = &mut evidence.usage;
    let mut remaining = total
        .saturating_sub(usage.input_tokens.unwrap_or(0))
        .saturating_sub(usage.cached_input_tokens.unwrap_or(0))
        .saturating_sub(usage.cache_write_tokens.unwrap_or(0));
    // A previous cache read only witnesses the shared prefix, not any writes made this time.
    if usage.cached_input_tokens.is_none() {
        if let Some(read) = previous_read
            .map(|read| read.min(remaining))
            .filter(|read| *read > 0)
        {
            usage.cached_input_tokens = Some(read);
            evidence.estimated.push("cached_input_tokens".into());
            remaining -= read;
        }
    }
    if usage.input_tokens.is_none() && remaining > 0 {
        usage.input_tokens = Some(remaining);
        evidence.estimated.push("input_tokens".into());
    }
}

pub(super) async fn attach<W: Writer>(
    writer: &W,
    record: &mut Record,
    evidence: Option<Box<StoppedAttemptUsage>>,
    cache: Option<&Value>,
) -> Result<(), LoopError> {
    let (Record::Attempt(attempt), Some(mut evidence)) = (record, evidence) else {
        return Ok(());
    };
    if evidence.began {
        let routed = attempt
            .telemetry
            .as_ref()
            .and_then(crate::billing::routed_model);
        let model = routed.as_ref().or_else(|| {
            writer
                .operations()
                .estimate
                .as_ref()
                .and_then(|estimate| estimate.run_model.as_ref())
        });
        if let Some(model) = model.filter(|_| attempt.request_body_len > 0) {
            let total = input_estimate(
                writer.operations().output_measure.as_ref(),
                model,
                attempt.request_body_len,
            );
            let read = previous_cache_read(writer, cache).await?;
            complete_input(&mut evidence, total, read);
        }
    }
    attempt.stopped_after_start = evidence.began.then_some(true);
    attempt.stopped_usage = (evidence.usage != Usage::default()).then_some(evidence.usage);
    attempt.estimated = evidence.estimated;
    Ok(())
}

async fn previous_cache_read<W: Writer>(
    writer: &W,
    cache: Option<&Value>,
) -> Result<Option<u64>, LoopError> {
    let Some(predecessor) = cache
        .filter(|cache| {
            cache["extends_previous"] == true
                && cache["account_changed"] == false
                && cache["model_changed"] == false
                && match cache["idle_gap_ms"]
                    .as_u64()
                    .zip(cache["cache_ttl_ms"].as_u64())
                {
                    Some((gap, ttl)) => gap < ttl,
                    None => true,
                }
        })
        .and_then(|cache| cache["compared_to"].as_str())
    else {
        return Ok(None);
    };
    let records = writer.newest_answered_step().await?;
    let Some((at, end)) =
        records
            .iter()
            .enumerate()
            .rev()
            .find_map(|(at, (_, record))| match record {
                Record::StepEnd(end) if end.stopped != Some(true) => Some((at, end)),
                _ => None,
            })
    else {
        return Ok(None);
    };
    let same_attempt = records[..at]
        .iter()
        .rev()
        .find_map(|(seq, record)| match record {
            Record::Attempt(attempt)
                if attempt.run_id == end.run_id && attempt.step_id == end.step_id =>
            {
                Some((*seq, attempt))
            }
            _ => None,
        })
        .is_some_and(|(seq, attempt)| {
            attempt.outcome == "complete" && event_id(writer, seq) == predecessor
        });
    Ok(end
        .usage
        .filter(|_| same_attempt)
        .and_then(|usage| usage.cached_input_tokens))
}

/// The final stop's StepEnd is a ledger boundary only. Attempt owns pricing and run usage.
pub(super) fn step_end(attempt: &Attempt) -> Option<Record> {
    (attempt.stopped_after_start == Some(true) || attempt.stopped_usage.is_some()).then(|| {
        Record::StepEnd(StepEnd {
            run_id: attempt.run_id.clone(),
            step_id: attempt.step_id,
            usage: attempt.stopped_usage,
            finish_reason: None,
            retries_used: 0,
            service_tier_used: None,
            speed_used: None,
            call_count: 0,
            fallback: None,
            hooks: None,
            budget_finalize: None,
            total_usage: None,
            stop_met: None,
            limiting_stop_met: None,
            by_model: Vec::new(),
            estimated: attempt.estimated.clone(),
            stopped: Some(true),
        })
    })
}

pub(super) async fn terminal_step<W: Writer>(
    writer: &W,
    run_id: &str,
) -> Result<Option<Record>, LoopError> {
    let step_id = run_state(writer).completed_steps + 1;
    for (_, record) in writer.open_log_records().await?.iter().rev() {
        match record {
            Record::Attempt(attempt) if attempt.run_id == run_id && attempt.step_id == step_id => {
                return Ok(step_end(attempt));
            }
            Record::StepStart(start) if start.run_id == run_id && start.step_id == step_id => break,
            Record::Pause(pause) if pause.run_id == run_id => break,
            _ => {}
        }
    }
    Ok(None)
}

pub(super) async fn crash_attempt<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    bind: &BindIdentity,
    admission: &Admission,
    step_id: u64,
    now: u64,
) -> Result<Option<Record>, LoopError> {
    let run_id = &admission.run_id;
    if super::spend_limit::key_search::dispatch_boundary(writer, run_id, step_id)
        .await?
        .owns(step_id)
    {
        // The earlier boundary chose the prompt; it did not yet authorize a model request.
        return Ok(None);
    }
    let records = writer.open_log_records().await?;
    let Some(start) = records.iter().rposition(|(_, record)| {
        matches!(record, Record::StepStart(start) if &start.run_id == run_id && start.step_id == step_id)
    }) else { return Ok(None); };
    if records[start + 1..].iter().any(|(_, record)| {
        matches!(record, Record::Attempt(attempt) if &attempt.run_id == run_id && attempt.step_id == step_id)
    }) {
        // The last try already has durable evidence. Do not price it a second time.
        return Ok(None);
    }
    // On hard-crash recovery, the durable StepStart marks a likely physical send (design 52).
    // No clock witnessed the send, so sent_at_ms stays absent and no live event is sent.
    let Ok(opts) = Box::pin(offline_request(writer, parts, bind, step_id)).await else {
        return Ok(None);
    };
    let config = broca_core::provider_errors::recorded_render_route(
        &admission.render_config,
        opts.target_model.as_ref(),
    );
    let Ok(mut frozen) =
        serde_json::from_value::<broca_provider::wire::FrozenRenderConfig>(config.clone())
    else {
        return Ok(None);
    };
    if !broca_provider::families::reproduces_renderer_version(
        frozen.family_id,
        frozen.renderer_version,
    ) {
        return Ok(None);
    }
    if run_state(writer).structured_downgraded {
        if let Some(output) = frozen.structured_output.as_mut() {
            output.downgrade_grammar();
        }
    }
    let opts = crate::output::reserve(writer.operations(), step_id, opts);
    let Ok(config) = serde_json::to_value(frozen.for_step(&opts)) else {
        return Ok(None);
    };
    let Ok(body) = broca_provider::media_request::render_without_index(
        &config,
        &opts,
        None,
        "crash_request_unavailable",
        "the cut request's media is unavailable for offline replay",
    ) else {
        return Ok(None);
    };
    let model = opts.target_model.as_ref().unwrap_or(&admission.model);
    let request_body_len = body.len() as u64;
    let input_tokens = input_estimate(
        writer.operations().output_measure.as_ref(),
        model,
        request_body_len,
    );
    if input_tokens == 0 {
        return Ok(None);
    }
    let routed =
        (model != &admission.model).then(|| serde_json::json!({"routed_model": model}).into());
    // A resume can refreeze a choice before the next request starts. Only the choice
    // already frozen at this step's start can describe the interrupted request.
    let open_selection = records[..start]
        .iter()
        .rev()
        .find_map(|(_, record)| match record {
            Record::AuthRefrozen(auth) if &auth.run_id == run_id => {
                Some(Some(&auth.auth_selection))
            }
            Record::RunStart(run) if &run.run_id == run_id => Some(run.auth_selection.as_ref()),
            _ => None,
        });
    let selection = match open_selection {
        Some(selection) => selection.cloned(),
        None => {
            // Rotating the log saves the active run in the new log's checkpoint. Read the one
            // for StepStart: the run's current state may hold a newer selection.
            let log = writer.log_before(records[start].0).await?;
            let run = log
                .checkpoint
                .operational
                .run
                .as_ref()
                .filter(|run| &run.run_id == run_id)
                .ok_or(LoopError::Unsupported(
                    "recovering a crash attempt without its frozen run",
                ))?;
            if let Some(refrozen) = &run.refrozen_auth {
                Some(refrozen.clone())
            } else {
                run.start
                    .as_ref()
                    .ok_or(LoopError::Unsupported(
                        "recovering a crash attempt without its frozen run start",
                    ))?
                    .auth_selection
                    .clone()
            }
        }
    };
    let selection = decode::<AuthSelection>(selection)?;
    let billing = attempt::billing_json(attempt::credit_billing(PaidCreditDetails {
        paid_credits: attempt::selection_paid_credits(selection.as_ref()),
        provider_paid_credits: None,
    }));
    Ok(Some(Record::Attempt(Box::new(Attempt {
        run_id: run_id.clone(),
        step_id,
        attempt: attempt::next_attempt(&records, run_id, step_id),
        attempt_id: Some(
            broca_core::attempt_id::mint_attempt_id()
                .map_err(|error| LoopError::Parts(format!("crash attempt identity: {error}")))?
                .as_str()
                .to_owned(),
        ),
        outcome: "unknown".into(),
        http_status: None,
        request_body_len,
        request_body_sha256: Digest(Sha256::digest(body).into()),
        response_body_len: 0,
        response_body_sha256: Digest(Sha256::digest([]).into()),
        ts_ms: now,
        sent_at_ms: None,
        first_content_at_ms: None,
        last_content_at_ms: None,
        transport: None,
        served_account_ref: None,
        billing,
        telemetry: routed,
        reached_cache: None,
        requested_cache_ttl_ms: None,
        tools_digest: None,
        system_digest: None,
        signed_floor: None,
        removed_reasoning: Vec::new(),
        stopped_usage: Some(Usage {
            input_tokens: Some(input_tokens),
            ..Usage::default()
        }),
        estimated: vec!["input_tokens".into()],
        stopped_after_start: Some(true),
        prepaid_refusal: None,
    }))))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stopped_input_calibrates_only_on_a_same_model_measurement() {
        let model = ModelHandle::new("synthetic", "metered");
        let other = ModelHandle::new("synthetic", "other");
        let measured = OutputMeasure {
            input_tokens: 80,
            request_bytes: 500,
            model: model.clone(),
        };
        assert_eq!(input_estimate(Some(&measured), &model, 505), 82);
        assert_eq!(input_estimate(Some(&measured), &model, 491), 77);
        assert_eq!(input_estimate(Some(&measured), &other, 505), 127);
    }

    #[test]
    fn stopped_input_only_splits_a_witnessed_cache_read_and_keeps_reports() {
        let mut usage = StoppedAttemptUsage {
            began: true,
            usage: Usage {
                cache_write_tokens: Some(11),
                ..Default::default()
            },
            estimated: Vec::new(),
        };
        let mut unverified = usage.clone();
        complete_input(&mut unverified, 70, None);
        assert_eq!(unverified.usage.input_tokens, Some(59));
        assert_eq!(unverified.usage.cached_input_tokens, None);
        assert_eq!(unverified.estimated, ["input_tokens"]);

        complete_input(&mut usage, 70, Some(35));
        assert_eq!(usage.usage.input_tokens, Some(24));
        assert_eq!(usage.usage.cached_input_tokens, Some(35));
        assert_eq!(usage.usage.cache_write_tokens, Some(11));
        assert_eq!(usage.estimated, ["cached_input_tokens", "input_tokens"]);
    }
}
