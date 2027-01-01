//! What a run is billed for that the repair of a damaged log ended or took records from.
//!
//! The end a repair writes names no total: nobody measured what the damage took. What the kept
//! records measured is billed as for any other run, and a request that nothing kept accounts for
//! gets an attempt fact without usage, which says that its usage is unknown.

use std::borrow::Cow;
use std::collections::HashSet;

use super::*;
use broca_session_store::record::{RunEnd, StepEnd};

/// The end of the run `run_id`, with its seq, if a repair wrote it or took records of the run from
/// before it. A repair that finds a run's own end writes no second one, so only the repair's own
/// record tells that the run lost any.
pub(super) fn end<'r>(records: &'r [(u64, Record)], run_id: &str) -> Option<(u64, &'r RunEnd)> {
    let ends = || {
        records
            .iter()
            .rev()
            .filter_map(|(seq, record)| match record {
                Record::RunEnd(end) if end.run_id == run_id => Some((*seq, end)),
                _ => None,
            })
    };
    if let Some(end) = ends().find(|(_, end)| end.by_repair()) {
        return Some(end);
    }
    let (ended_at, end) = ends().next()?;
    let started_at = records.iter().find_map(|(seq, record)| match record {
        Record::RunStart(start) if start.run_id == run_id => Some(*seq),
        _ => None,
    })?;
    repair_took(records, started_at, ended_at).then_some((ended_at, end))
}

/// Whether a repair took a record from between the seqs `after` and `before` of `records`.
fn repair_took(records: &[(u64, Record)], after: u64, before: u64) -> bool {
    records.iter().any(|(_, record)| {
        let Record::RecoveryCut(cut) = record else {
            return false;
        };
        // A cut names where the first loss can lie. Records it kept from there on, a whole run's
        // among them, still have their seqs.
        let first = cut.removed_from.max(after + 1);
        let end = before.min(cut.removed_through.saturating_add(1));
        let kept = records.iter().filter(|(seq, _)| (first..end).contains(seq));
        cut.loss_aware && (kept.count() as u64) < end.saturating_sub(first)
    })
}

/// `records`, with the end of each step of a repaired run whose answer is kept and whose own end
/// is lost: the answer carries the usage the step was measured at. Any other run's records are
/// given back as they are.
pub(super) fn with_step_ends<'r>(
    records: &'r [(u64, Record)],
    run_id: &str,
) -> Cow<'r, [(u64, Record)]> {
    if end(records, run_id).is_none() {
        return Cow::Borrowed(records);
    }
    let ended: HashSet<u64> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::StepEnd(end) if end.run_id == run_id => Some(end.step_id),
            _ => None,
        })
        .collect();
    let mut whole = Vec::with_capacity(records.len());
    for (seq, record) in records {
        whole.push((*seq, record.clone()));
        if let Record::Assistant(answer) = record {
            if answer.run_id == run_id && !ended.contains(&answer.step_id) {
                whole.push((*seq, Record::StepEnd(lost_step_end(answer))));
            }
        }
    }
    Cow::Owned(whole)
}

fn lost_step_end(answer: &Assistant) -> StepEnd {
    StepEnd {
        run_id: answer.run_id.clone(),
        step_id: answer.step_id,
        usage: answer.usage,
        finish_reason: None,
        retries_used: 0,
        service_tier_used: None,
        speed_used: None,
        call_count: 0,
        fallback: None,
        hooks: None,
        budget_finalize: answer.budget_finalize,
        total_usage: None,
        stop_met: None,
        limiting_stop_met: None,
        by_model: Vec::new(),
        estimated: Vec::new(),
        stopped: None,
    }
}

/// Adds to `attempts`, the attempts recorded for the run `run_id`, one for each step that a
/// repaired run started and has no attempt of. A step's start is durable before its request goes
/// out, so the request was probably sent, as after a crash. A pause ends such a wait without a
/// request. A step of a run that ended by itself can have failed before it sent one, so there only
/// a record missing after its start tells that its attempt may be lost.
pub(super) fn add_lost_attempts(
    records: &[(u64, Record)],
    run_id: &str,
    attempts: &mut Vec<AttemptEvidence>,
) {
    let Some((ended_at, end)) = end(records, run_id) else {
        return;
    };
    let mut started: Option<(u64, u64)> = None;
    let mut lost = Vec::new();
    for (seq, record) in with_step_ends(records, run_id).iter() {
        match record {
            Record::StepStart(start) if start.run_id == run_id => {
                let before = started.replace((*seq, start.step_id));
                lost.extend(before.map(|step| (step, "unknown", *seq)));
            }
            Record::Attempt(attempt) if attempt.run_id == run_id => started = None,
            Record::Pause(pause) if pause.run_id == run_id => started = None,
            Record::StepRefused(refused) if refused.run_id == run_id => {
                lost.extend(started.take().map(|step| (step, "unknown", *seq)));
            }
            Record::StepEnd(end) if end.run_id == run_id => {
                // A step that ended had its answer, whoever recorded the request.
                let outcome = if end.stopped == Some(true) {
                    "unknown"
                } else {
                    "complete"
                };
                lost.extend(started.take().map(|step| (step, outcome, *seq)));
            }
            _ => {}
        }
    }
    lost.extend(started.map(|step| (step, "unknown", ended_at)));
    lost.retain(|((start, _), _, next)| end.by_repair() || repair_took(records, *start, *next));
    for ((seq, step_id), outcome, _) in lost {
        let tries = attempts.iter().filter(|attempt| attempt.step_id == step_id);
        let attempt = tries.map(|attempt| attempt.attempt).max().unwrap_or(0) + 1;
        attempts.push(AttemptEvidence {
            seq,
            step_id,
            attempt,
            attempt_id: None,
            outcome: outcome.into(),
            http_status: None,
            response_bytes: 0,
            content_received: false,
            sent_at_ms: None,
            recorded_at_ms: end.ts_ms.unwrap_or_default(),
            served_account_ref: None,
            input_transformations: None,
            routed_model: None,
            estimated: Vec::new(),
            stopped_usage: None,
            service_tiers: None,
            credit_details: PaidCreditDetails::default(),
        });
    }
    attempts.sort_by_key(|attempt| attempt.seq);
}
