//! Durable questions for model steps. A lookup with a zero estimate can recover a hold,
//! but does not authorize the step.

use super::{run_selection, run_state, Admission, LoopError, Seams, Writer};
use crate::spend_limit::step_question_params;
use crate::spend_limit::{
    CheckWait, RecheckGuard, RunBudget, SpendCheckOwner, SpendCheckReply, SpendCheckStamp,
    TrackerDamage,
};
use broca_protocol::spend_budget::{Kind, Verdict};
use broca_protocol::{PauseReason, SessionScope, SpendDeclined};
use broca_session_store::record::{
    Pause, Record, SpendLimitDisposition, SpendLimitPause, SpendLimitQuestion,
    StepSpendQuestionInput,
};
use broca_session_store::record::{StepSpendPhase as Phase, StepSpendQuestion as Question};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

mod gate;
mod key_search;
#[cfg(test)]
mod linked_names_tests;
mod named;
pub(super) use gate::Gate;
pub(super) use key_search::{last_question, Precheck};

pub(super) enum ResultOfCheck {
    Ready,
    Waiting(u64),
    Limit(Box<SpendLimitPause>, u64),
    Declined(SpendDeclined),
    Ended(Box<broca_protocol::ProviderError>, Option<Value>),
    PayerRefused(Box<broca_protocol::ProviderError>),
    PayerWaitInterrupted,
    Search(Box<Question>, broca_protocol::json::Json),
}

pub(super) fn budget<'a, P, T>(seams: &'a Seams<'_, P, T>) -> Option<&'a RunBudget> {
    seams
        .account_continue?
        .spend_budget()
        .filter(|budget| budget.writes_spend_checks())
}

pub(super) fn saved<W: Writer, P, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Option<Question> {
    let budget = budget(seams)?;
    let run = run_state(writer);
    let question = run.step_spend_question()?;
    let selection = run_selection(seams, admission)?;
    if super::spend_limit::covered_choice(budget, selection) {
        return None;
    }
    let sign_in = selection
        .resolved_credential_id
        .as_deref()
        .unwrap_or(&selection.credential_id);
    (question.run_id() == admission.run_id
        && question.step_id() == run.completed_steps.saturating_add(1)
        && question.credential_id() == sign_in)
        .then(|| question.clone())
}

pub(super) fn pause(run_id: &str, since: u64) -> Box<Pause> {
    Box::new(Pause {
        run_id: run_id.to_owned(),
        reason: PauseReason::SpendCheck,
        ts_ms: Some(since),
        error: None,
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    })
}

/// A linked chat must be able to repeat its last answered question after a restart. The
/// writer requires a question to be synced on its own, before the pause that refers to it.
pub(super) async fn save_limit<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    pause: &Pause,
) -> Result<(), LoopError> {
    let Some(limit) = pause.spend_limit.as_deref() else {
        return Ok(());
    };
    if limit.question != SpendLimitQuestion::BudgetOwner
        || seams.cancel.is_cancelled()
        || super::spend_limit::linked::linked_scope(writer, seams)
            .ok()
            .flatten()
            .is_none()
    {
        return Ok(());
    }
    let Some(question) = budget(seams).and_then(RunBudget::exact_limit_question) else {
        return Ok(());
    };
    if question.run_id() == pause.run_id
        && (question.wire_request_id() == limit.request_id
            || question.placement_id() == limit.request_id)
        && run_state(writer).step_spend_question() != Some(&question)
    {
        persist(writer, question).await?;
    }
    Ok(())
}

pub(super) struct NewQuestion<'a> {
    pub run_id: &'a str,
    pub step: u64,
    pub credential: &'a str,
    pub estimate: Option<u64>,
    pub ordinary_model: bool,
    pub credits: bool,
    pub precheck: Precheck,
    pub started: u64,
    pub scope: Option<&'a SessionScope>,
    pub cancel: &'a CancellationToken,
}

pub(super) async fn first<W: Writer>(
    writer: &mut W,
    budget: &RunBudget,
    first: NewQuestion<'_>,
    mut gate: Option<Gate<'_>>,
) -> Result<ResultOfCheck, LoopError> {
    if let Some(gate) = &mut gate {
        if let Some(refusal) = gate.admit(writer).await? {
            return Ok(refusal);
        }
    }
    let started = gate.as_ref().map_or(first.started, Gate::now);
    let first_credit_check = first.credits && !budget.has_exact_step();
    budget.mark_exact_step();
    let deadline = budget.exact_deadline();
    let owner = tokio::select! {
        biased;
        () = first.cancel.cancelled() => return Ok(ResultOfCheck::Waiting(started)),
        owner = budget.exact_owner(deadline) => owner,
    };
    let mut stamp = if let Some(gate) = &gate {
        let payer = gate.payer().payer();
        SpendCheckStamp {
            agent_id: payer.agent_id.clone(),
            project_id: payer.project_id.clone(),
            card: Some(broca_protocol::spend_budget::CardPolicy::Never),
        }
    } else {
        budget.exact_stamp(first.scope, deadline).await
    };
    let refuses_at_limit = CheckWait::run_refuses_at_limit(run_state(writer));
    if refuses_at_limit || first.precheck.enabled() {
        stamp.card = Some(broca_protocol::spend_budget::CardPolicy::Never);
    }
    // A linked chat names its own run, so it cannot use the parent's run approval.
    // Its card policy is always never, so naming the run cannot open an approval card.
    let run_member = RunMember::for_step(
        gate.is_some(),
        first.ordinary_model,
        owner.as_ref(),
        first.estimate,
        first.run_id,
    );
    let named_target = if matches!(run_member, RunMember::Ordinary(_)) {
        Some(named::Target::for_step(writer, budget, first.run_id, first.step).await)
    } else {
        None
    };
    let placement = budget
        .exact_placement(first.run_id)
        .ok_or(LoopError::Unsupported(
            "the step has no valid spending placement",
        ))?;
    let held = budget.exact_hold();
    let (phase, issuer, hold) = if let Some((hold, issuer)) = &held {
        (Phase::Extension, issuer.as_str(), Some(hold.as_str()))
    } else {
        let completed = run_state(writer).completed_steps;
        let lookup = if first_credit_check && completed != 0 && !budget.has_hold() {
            super::spend_limit::prior_credit_hold(writer, first.run_id).await?
        } else {
            budget.exact_lookup_needed(completed)
                || matches!(named_target, Some(named::Target::Recovered(_)))
        };
        let phase = if lookup {
            Phase::Lookup
        } else {
            Phase::Placement
        };
        (
            phase,
            owner.as_ref().map_or("", |owner| owner.issuer.as_str()),
            None,
        )
    };
    let input = StepSpendQuestionInput {
        run_id: first.run_id.to_owned(),
        step_id: first.step,
        placement_id: placement.into_owned(),
        issuer: issuer.to_owned(),
        started_at_ms: started,
        credential_id: first.credential.to_owned(),
        phase,
    };
    let plain = hold
        .zip(named_target.as_ref())
        .is_some_and(|(hold, target)| target.plain(budget, &input, hold));
    let question = encode(input, stamp, first.estimate, hold, run_member, plain)?;
    ask(
        writer,
        budget,
        Attempt {
            question,
            owner,
            saved: false,
            persist_first: first.credits,
            named_target,
            limit: None,
            deadline,
            cancel: first.cancel,
            gate,
            precheck: first.precheck,
        },
    )
    .await
}

pub(super) async fn repeat<W: Writer>(
    writer: &mut W,
    budget: &RunBudget,
    question: Question,
    cancel: &CancellationToken,
    now: &(dyn Fn() -> u64 + Sync),
    mut gate: Option<Gate<'_>>,
    precheck: Precheck,
) -> Result<ResultOfCheck, LoopError> {
    if let Some(gate) = &mut gate {
        if let Some(refusal) = gate.admit(writer).await? {
            return Ok(refusal);
        }
    }
    let wait = CheckWait::from_run(run_state(writer), question.started_at_ms());
    if wait.expired(now()) {
        return Ok(ended(None));
    }
    budget.mark_exact_step();
    let deadline = wait.bound(budget.exact_deadline(), now());
    let owner = tokio::select! {
        biased;
        () = cancel.cancelled() => return Ok(ResultOfCheck::Waiting(question.started_at_ms())),
        owner = budget.exact_owner(deadline) => owner,
    };
    let checked = ask(
        writer,
        budget,
        Attempt {
            question,
            owner,
            saved: true,
            persist_first: false,
            named_target: None,
            limit: None,
            deadline,
            cancel,
            gate,
            precheck,
        },
    )
    .await?;
    Ok(
        if wait.expired(now())
            && !matches!(
                checked,
                ResultOfCheck::PayerRefused(_) | ResultOfCheck::PayerWaitInterrupted
            )
        {
            ended(None)
        } else {
            checked
        },
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn repeat_limit<W: Writer>(
    writer: &mut W,
    budget: &RunBudget,
    question: Question,
    saved: bool,
    limit: &SpendLimitPause,
    cancel: &CancellationToken,
    mut gate: Option<Gate<'_>>,
    precheck: Precheck,
) -> Result<ResultOfCheck, LoopError> {
    if let Some(gate) = &mut gate {
        if let Some(refusal) = gate.admit(writer).await? {
            return Ok(refusal);
        }
    }
    let deadline = budget.exact_deadline();
    let owner = tokio::select! {
        biased;
        () = cancel.cancelled() => return Ok(ResultOfCheck::Waiting(question.started_at_ms())),
        owner = budget.exact_owner(deadline) => owner,
    };
    ask(
        writer,
        budget,
        Attempt {
            question,
            owner,
            saved,
            persist_first: false,
            named_target: None,
            limit: Some(limit),
            deadline,
            cancel,
            gate,
            precheck,
        },
    )
    .await
}

struct Attempt<'a> {
    question: Question,
    owner: Option<SpendCheckOwner>,
    saved: bool,
    persist_first: bool,
    named_target: Option<named::Target>,
    limit: Option<&'a SpendLimitPause>,
    deadline: Instant,
    cancel: &'a CancellationToken,
    gate: Option<Gate<'a>>,
    precheck: Precheck,
}

async fn ask<W: Writer>(
    writer: &mut W,
    budget: &RunBudget,
    mut attempt: Attempt<'_>,
) -> Result<ResultOfCheck, LoopError> {
    let since = attempt.question.started_at_ms();
    let step = attempt.question.step_id();
    let reopen_hold = budget.exact_hold_requires_lookup();
    restore_hold(budget, &attempt.question);
    let mut damage = None;
    if let Some(owner) = attempt.owner.take().filter(|owner| owner.running) {
        if attempt.question.terms().run_id().is_some()
            && !owner.accepts_named_step(attempt.question.terms().est_cost_nanos())
        {
            // An owner that no longer accepts named steps cannot repeat this question unchanged.
            return Ok(ResultOfCheck::Waiting(since));
        }
        if owner.issuer != attempt.question.issuer() {
            if attempt.question.phase() == Phase::Extension
                || attempt
                    .limit
                    .is_some_and(|limit| limit.detail.card_id.is_some())
            {
                let mut error = CheckWait::unavailable();
                error.message = "A different Spending Tracker now serves this run.".into();
                return Ok(ResultOfCheck::Ended(Box::new(error), None));
            }
            if !attempt
                .change(
                    writer,
                    budget,
                    attempt.question.phase(),
                    &owner.issuer,
                    None,
                )
                .await?
            {
                return Ok(ResultOfCheck::Waiting(since));
            }
        }
        if attempt.question.terms().est_cost_nanos().is_none()
            && (!owner.accepts_unpriced
                || (attempt.question.phase() != Phase::Placement && !owner.extends_unpriced))
        {
            // A discovery lookup can open or recover a reservation. Don't ask it unless this
            // owner can also answer the unpriced debit this question would need next.
            return missing(writer, budget, attempt, None).await;
        }
        let repeats_live_card = attempt
            .limit
            .is_some_and(|limit| limit.detail.card_id.is_some())
            && budget.exact_limit_question().as_ref() == Some(&attempt.question);
        if attempt.question.phase() == Phase::Lookup
            || ((reopen_hold || (attempt.saved && !repeats_live_card))
                && attempt.question.phase() == Phase::Extension)
        {
            let params = lookup(
                &attempt.question,
                attempt.gate.is_some() && owner.accepts_named_step(Some(0)),
            );
            let answer = match attempt.verdict(writer, budget, &owner, params).await? {
                Ok(answer) => answer,
                Err(refusal) => return Ok(refusal),
            };
            match answer {
                SpendCheckReply::Answer(answer) => match *answer {
                    Verdict::Allow {
                        hold_id,
                        hold_expires_at_ms,
                    } => {
                        if attempt
                            .limit
                            .is_some_and(|limit| limit.detail.card_id.is_some())
                            && hold_id.as_deref() != attempt.question.terms().hold_id()
                        {
                            // An open card stays on its original target. The owner should return
                            // that hold until the card no longer applies.
                            return Ok(ResultOfCheck::Waiting(since));
                        }
                        budget.exact_hold_answer(
                            &owner.issuer,
                            hold_id.clone(),
                            hold_expires_at_ms,
                        );
                        let next = if hold_id.is_some() {
                            Phase::Extension
                        } else {
                            Phase::Placement
                        };
                        if (next != attempt.question.phase()
                            || hold_id.as_deref() != attempt.question.terms().hold_id())
                            && !attempt
                                .change(writer, budget, next, &owner.issuer, hold_id.as_deref())
                                .await?
                        {
                            return Ok(ResultOfCheck::Waiting(since));
                        }
                    }
                    answer => {
                        return Ok(limit(
                            budget,
                            &attempt.question,
                            attempt.question.placement_id(),
                            answer,
                            attempt.limit.is_some(),
                            CheckWait::run_refuses_at_limit(run_state(writer)),
                        ))
                    }
                },
                SpendCheckReply::RefusedLimit { limit: refusal, .. } => {
                    return Ok(limit(
                        budget,
                        &attempt.question,
                        attempt.question.placement_id(),
                        Verdict::Refuse { limit: *refusal },
                        attempt.limit.is_some(),
                        CheckWait::run_refuses_at_limit(run_state(writer)),
                    ));
                }
                SpendCheckReply::Unanswered => return missing(writer, budget, attempt, None).await,
                SpendCheckReply::Damaged(error) => {
                    return missing(writer, budget, attempt, Some(error)).await
                }
                SpendCheckReply::PayerRefused(failure) => return Ok(gate::refused(failure)),
            }
        }
        let terms = attempt.question.terms();
        if terms.est_cost_nanos().is_some()
            || (owner.accepts_unpriced && (terms.hold_id().is_none() || owner.extends_unpriced))
        {
            let params = step_question_params(&attempt.question);
            let answer = match attempt.verdict(writer, budget, &owner, params).await? {
                Ok(answer) => answer,
                Err(refusal) => return Ok(refusal),
            };
            match answer {
                SpendCheckReply::Answer(answer) => match *answer {
                    Verdict::Allow {
                        hold_id,
                        hold_expires_at_ms,
                    } => {
                        if hold_id.is_some() || attempt.question.phase() != Phase::Extension {
                            budget.exact_hold_answer(&owner.issuer, hold_id, hold_expires_at_ms);
                        } else {
                            budget.exact_extension_without_hold();
                        }
                        if attempt.gate.is_none() && attempt.question.terms().run_id().is_some() {
                            budget.named_step_allowed(step, attempt.question.credential_id());
                        } else {
                            budget.exact_allowed(step);
                        }
                        #[cfg(all(debug_assertions, feature = "test-hooks"))]
                        crate::billing_evidence::allowed(&attempt.question);
                        return Ok(ResultOfCheck::Ready);
                    }
                    answer => {
                        if let Verdict::Refuse { limit } = &answer {
                            if let Some(raw) = attempt.search_refusal(limit, None) {
                                if raw.parse()["reason"] == "totals_unsynced" {
                                    return missing(writer, budget, attempt, None).await;
                                }
                                return Ok(ResultOfCheck::Search(Box::new(attempt.question), raw));
                            }
                        }
                        let result = limit(
                            budget,
                            &attempt.question,
                            attempt.question.wire_request_id(),
                            answer,
                            false,
                            CheckWait::run_refuses_at_limit(run_state(writer)),
                        );
                        // When the refusal has a card ID, keep its price and target so a new
                        // writer asks the same question instead of using the legacy check.
                        if !attempt.saved
                            && matches!(&result, ResultOfCheck::Limit(pause, _) if pause.detail.card_id.is_some() || attempt.precheck.saves_refusal())
                            && !persist(writer, attempt.question).await?
                        {
                            return Ok(ResultOfCheck::Waiting(since));
                        }
                        return Ok(result);
                    }
                },
                SpendCheckReply::RefusedLimit {
                    limit: refusal,
                    raw,
                } => {
                    if let Some(raw) = attempt.search_refusal(&refusal, Some(raw)) {
                        if raw.parse()["reason"] == "totals_unsynced" {
                            return missing(writer, budget, attempt, None).await;
                        }
                        return Ok(ResultOfCheck::Search(Box::new(attempt.question), raw));
                    }
                    let result = limit(
                        budget,
                        &attempt.question,
                        attempt.question.wire_request_id(),
                        Verdict::Refuse { limit: *refusal },
                        false,
                        CheckWait::run_refuses_at_limit(run_state(writer)),
                    );
                    if !attempt.saved
                        && matches!(&result, ResultOfCheck::Limit(pause, _) if pause.detail.card_id.is_some() || attempt.precheck.saves_refusal())
                        && !persist(writer, attempt.question).await?
                    {
                        return Ok(ResultOfCheck::Waiting(since));
                    }
                    return Ok(result);
                }
                SpendCheckReply::Unanswered => {}
                SpendCheckReply::Damaged(error) => damage = Some(error),
                SpendCheckReply::PayerRefused(failure) => return Ok(gate::refused(failure)),
            }
        }
    }
    if attempt.cancel.is_cancelled() {
        return Ok(ResultOfCheck::Waiting(since));
    }
    missing(writer, budget, attempt, damage).await
}

fn restore_hold(budget: &RunBudget, question: &Question) {
    if let Some(hold) = question.terms().hold_id() {
        budget.exact_hold_answer(question.issuer(), Some(hold.to_owned()), None);
    }
}

async fn missing<W: Writer>(
    writer: &mut W,
    budget: &RunBudget,
    attempt: Attempt<'_>,
    damage: Option<TrackerDamage>,
) -> Result<ResultOfCheck, LoopError> {
    let since = attempt.question.started_at_ms();
    if attempt.cancel.is_cancelled() {
        return Ok(ResultOfCheck::Waiting(since));
    }
    if attempt.limit.is_none()
        && !attempt.precheck.required()
        && !budget.exact_must_wait()
        && !CheckWait::run_refuses_at_limit(run_state(writer))
    {
        budget.exact_allowed(attempt.question.step_id());
        return Ok(ResultOfCheck::Ready);
    }
    if attempt.limit.is_none() && damage.is_some() && run_state(writer).completed_steps == 0 {
        return Ok(ended(damage));
    }
    if !attempt.saved {
        persist(writer, attempt.question).await?;
    }
    Ok(ResultOfCheck::Waiting(since))
}

fn ended(damage: Option<TrackerDamage>) -> ResultOfCheck {
    let mut error = CheckWait::unavailable();
    let causes = damage.and_then(|damage| {
        error.message = damage.message;
        error.cause = Some("database_damaged".to_owned());
        damage.causes
    });
    ResultOfCheck::Ended(Box::new(error), causes)
}

fn limit(
    budget: &RunBudget,
    question: &Question,
    request_id: &str,
    answer: Verdict,
    recovery_lookup_with_open_card: bool,
    refuses_at_limit: bool,
) -> ResultOfCheck {
    let Some(detail) = crate::spend_limit::step_limit_detail(answer) else {
        return if recovery_lookup_with_open_card {
            ResultOfCheck::Waiting(question.started_at_ms())
        } else {
            placement_unconfirmed()
        };
    };
    match SpendLimitDisposition::for_policy(detail, refuses_at_limit, || {
        (request_id.to_owned(), SpendLimitQuestion::BudgetOwner)
    }) {
        SpendLimitDisposition::Pause(_) if recovery_lookup_with_open_card => {
            ResultOfCheck::Waiting(question.started_at_ms())
        }
        SpendLimitDisposition::Pause(pause) => {
            budget.remember_exact_limit(question);
            ResultOfCheck::Limit(pause, question.started_at_ms())
        }
        SpendLimitDisposition::End(declined) => ResultOfCheck::Declined(declined),
    }
}

fn placement_unconfirmed() -> ResultOfCheck {
    let mut error = CheckWait::unavailable();
    error.message = "The Spending Tracker did not confirm the step's spending placement.".into();
    ResultOfCheck::Ended(Box::new(error), None)
}

async fn persist<W: Writer>(writer: &mut W, question: Question) -> Result<bool, LoopError> {
    let mut record = Some(Record::StepSpendQuestion(Box::new(question)));
    let saved = writer
        .append_with(
            &mut |_, operations, _| {
                if operations
                    .run
                    .as_ref()
                    .is_some_and(|run| run.cancel.is_none())
                {
                    record.take().into_iter().collect()
                } else {
                    Vec::new()
                }
            },
            true,
        )
        .await?;
    Ok(!saved.is_empty())
}

#[derive(Clone, Copy)]
enum RunMember<'a> {
    Omitted,
    Ordinary(&'a str),
    Linked(&'a str),
}

impl<'a> RunMember<'a> {
    fn for_step(
        linked: bool,
        ordinary: bool,
        owner: Option<&SpendCheckOwner>,
        estimate: Option<u64>,
        run_id: &'a str,
    ) -> Self {
        let run = owner
            .filter(|owner| owner.accepts_named_step(estimate))
            .map(|_| run_id);
        if linked || ordinary {
            Self::stored(linked, run)
        } else {
            Self::Omitted
        }
    }

    fn stored(linked: bool, run: Option<&'a str>) -> Self {
        match (linked, run) {
            (false, Some(run)) => Self::Ordinary(run),
            (true, Some(run)) => Self::Linked(run),
            (_, None) => Self::Omitted,
        }
    }

    fn wire(self) -> Option<&'a str> {
        match self {
            Self::Omitted => None,
            Self::Ordinary(run) | Self::Linked(run) => Some(run),
        }
    }
}

fn encode(
    input: StepSpendQuestionInput,
    stamp: SpendCheckStamp,
    estimate: Option<u64>,
    hold: Option<&str>,
    run_member: RunMember<'_>,
    plain_step_id: bool,
) -> Result<Question, LoopError> {
    let id = hold.map(|hold| {
        let plain = format!("{}:step-{}", input.run_id, input.step_id);
        if plain_step_id
            && plain.len() <= 128
            && plain.bytes().all(|byte| byte.is_ascii_graphic())
            && plain != input.placement_id
        {
            plain
        } else if matches!(run_member, RunMember::Ordinary(_)) {
            target_id_with_issuer(&input, hold, Some(&input.issuer))
        } else {
            target_id(&input, hold)
        }
    });
    let terms = BTreeMap::from([
        ("agent_id", stamp.agent_id.map(Value::from)),
        ("card", stamp.card.map(|card| json!(card))),
        ("est_cost_nanos", estimate.map(Value::from)),
        ("hold_id", hold.map(Value::from)),
        ("kind", Some(json!(Kind::Model))),
        ("project_id", stamp.project_id.map(Value::from)),
        ("request_id", id.map(Value::from)),
        ("run_id", run_member.wire().map(Value::from)),
    ]);
    let terms: BTreeMap<_, _> = terms
        .into_iter()
        .filter_map(|(key, value)| value.map(|value| (key, value)))
        .collect();
    let encoded =
        serde_json::to_string(&terms).map_err(|error| LoopError::Parts(error.to_string()))?;
    Question::new(input, &encoded).map_err(|error| LoopError::Parts(error.to_string()))
}

fn target_id(input: &StepSpendQuestionInput, hold: &str) -> String {
    target_id_with_issuer(input, hold, None)
}

fn target_id_with_issuer(
    input: &StepSpendQuestionInput,
    hold: &str,
    issuer: Option<&str>,
) -> String {
    let mut digest = Sha256::new();
    for field in [
        input.run_id.as_bytes(),
        &input.step_id.to_be_bytes(),
        input.credential_id.as_bytes(),
        input.placement_id.as_bytes(),
        hold.as_bytes(),
    ]
    .into_iter()
    .chain(issuer.map(str::as_bytes))
    {
        digest.update((field.len() as u64).to_be_bytes());
        digest.update(field);
    }
    format!("model-step-{:x}", digest.finalize())
}

fn lookup(question: &Question, names_linked_lookup: bool) -> Value {
    let mut params = placement_lookup(
        question.placement_id(),
        question.terms().agent_id(),
        question.terms().project_id(),
    );
    if let Some(run) = question.terms().run_id().filter(|_| names_linked_lookup) {
        params["run_id"] = json!(run);
        params["credential_id"] = json!(question.credential_id());
    }
    params
}

pub(super) fn placement_lookup(
    placement: &str,
    agent_id: Option<&str>,
    project_id: Option<&str>,
) -> Value {
    let mut wire = json!({
        "request_id": placement,
        "kind": "model",
        "est_cost_nanos": 0,
        "card": "never",
    });
    let map = wire
        .as_object_mut()
        .expect("lookup parameters are an object");
    for (field, value) in [("agent_id", agent_id), ("project_id", project_id)] {
        if let Some(value) = value {
            map.insert(field.to_owned(), value.into());
        }
    }
    wire
}

#[test]
fn exact_spend_check_extension_ids_name_the_target_not_the_placement_or_legacy_step() {
    let input = |credential: &str| StepSpendQuestionInput {
        run_id: "run".into(),
        step_id: 2,
        placement_id: "run:1234567890abcdef".into(),
        issuer: "tracker".into(),
        started_at_ms: 100,
        credential_id: credential.into(),
        phase: Phase::Extension,
    };
    let first = target_id(&input("payer"), "first");
    assert_eq!(first, target_id(&input("payer"), "first"));
    for next in [
        target_id(&input("payer"), "next"),
        target_id(&input("next"), "first"),
    ] {
        assert_ne!(first, next);
        assert!(next.len() <= 128);
        assert!(!broca_records::admission_id::is_of_run(&next, "run"));
        assert_eq!(crate::spend_limit::asked_unpriced("run", 2, &next), None);
    }
}

impl Attempt<'_> {
    async fn change<W: Writer>(
        &mut self,
        writer: &mut W,
        budget: &RunBudget,
        phase: Phase,
        issuer: &str,
        hold: Option<&str>,
    ) -> Result<bool, LoopError> {
        let old = &self.question;
        let input = StepSpendQuestionInput {
            run_id: old.run_id().to_owned(),
            step_id: old.step_id(),
            placement_id: old.placement_id().to_owned(),
            issuer: issuer.to_owned(),
            started_at_ms: old.started_at_ms(),
            credential_id: old.credential_id().to_owned(),
            phase,
        };
        let plain = old.phase() == Phase::Lookup
            && hold
                .zip(self.named_target.as_ref())
                .is_some_and(|(hold, target)| target.plain(budget, &input, hold));
        self.question = encode(
            input,
            SpendCheckStamp {
                agent_id: old.terms().agent_id().map(str::to_owned),
                project_id: old.terms().project_id().map(str::to_owned),
                card: old.terms().card(),
            },
            old.terms().est_cost_nanos(),
            hold,
            RunMember::stored(self.gate.is_some(), old.terms().run_id()),
            plain,
        )?;
        if self.cancel.is_cancelled() {
            return Ok(false);
        }
        if self.saved {
            return persist(writer, self.question.clone()).await;
        }
        Ok(true)
    }

    async fn verdict<W: Writer>(
        &mut self,
        writer: &mut W,
        budget: &RunBudget,
        owner: &SpendCheckOwner,
        params: Value,
    ) -> Result<Result<SpendCheckReply, ResultOfCheck>, LoopError> {
        // A scheduled credit price can change without a new list. Save the exact terms before
        // the first handoff so an interruption after the owner answers cannot reprice the question.
        if self.persist_first && !self.saved {
            if !persist(writer, self.question.clone()).await? {
                return Ok(Err(ResultOfCheck::Waiting(self.question.started_at_ms())));
            }
            self.saved = true;
        }
        let payer = if let Some(gate) = &mut self.gate {
            if !gate.has_permit() {
                let before = Instant::now();
                if let Some(refusal) = gate.admit(writer).await? {
                    return Ok(Err(refusal));
                }
                // Time awaiting the payer does not consume the Tracker's transport budget.
                self.deadline += before.elapsed();
            }
            let Some(payer) = gate.take(writer) else {
                return Ok(Err(gate::refused(
                    broca_core::payer_observation::PayerFailure::Pending,
                )));
            };
            Some(payer)
        } else {
            None
        };
        if self.cancel.is_cancelled() || Instant::now() >= self.deadline {
            return Ok(Ok(SpendCheckReply::Unanswered));
        }
        let known = budget.exact_hold();
        Ok(Ok(budget
            .exact_ask(
                owner,
                params,
                RecheckGuard {
                    cancel: self.cancel,
                    known_hold: known.as_ref().map(|(hold, _)| hold.as_str()),
                    confirm_removal: true,
                    dispatch: budget.model_dispatch(),
                },
                self.deadline,
                payer,
            )
            .await))
    }
}
