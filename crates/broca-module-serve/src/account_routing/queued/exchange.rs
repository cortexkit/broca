use std::borrow::Cow;

use broca_session_loop::Writer;
use broca_session_store::{
    fold::operations::Operations,
    record::{AccountQuestion, AccountQuestionInput, QueuedAdmission, Record},
};
use tokio::time::{timeout_at, Instant};

use super::answer::{confirm_current, deadline_refusal, remaining_budget_ms, PendingAnswer};
use super::spending::QueuedSpendLimitProof;
use super::{
    PreparedQuestion, QuestionAction, QuestionRefusal, QueuedExchangeContext,
    QueuedExchangeOutcome, RefreshFailure,
};
use crate::account_routing::{
    admission_ids::new_id, AccountForOutcome, AsksFor, ChoiceRefusal, RoutingClient, TierRefusal,
    ADMISSION_BUDGET,
};

/// A checked question, if selected, and the final outcome. The question is evidence of what
/// this attempt selected, not by itself evidence that it is installed or still current.
#[derive(Debug)]
pub struct QueuedExchangeResult {
    pub question: Option<AccountQuestion>,
    pub outcome: QueuedExchangeOutcome,
}

/// Select and durably retain one queued account question, then ask routing at most once.
///
/// The caller must meet the preconditions on [`QueuedExchangeContext`], including rechecking
/// send eligibility, question ownership and grant validity at the run-start barrier. No
/// routing result starts a run or installs a budget hold here. Keep this future alive across
/// the append barrier: the routing deadline limits transport work, not the durable append.
pub async fn exchange_queued_account<W: Writer + ?Sized>(
    context: QueuedExchangeContext<'_, W>,
) -> QueuedExchangeResult {
    use QueuedExchangeOutcome as Outcome;

    let QueuedExchangeContext {
        client,
        plane,
        writer,
        question,
        listing,
        catalog_serves,
        deadline,
    } = context;
    let entry = Instant::now();
    if deadline <= entry {
        return result(None, Outcome::Refused(deadline_refusal(0)));
    }
    let budget_ms = remaining_budget_ms(entry, deadline);
    let (bind, submission, run, scope, wire_mode, now_ms) = (
        question.bind,
        question.submission_id,
        question.run_id,
        question.authorized_scope,
        question.wire_mode_present,
        question.now_ms,
    );
    let mut prepared = match refresh(writer).await {
        Ok(operations) => match question.prepare(operations) {
            Ok(prepared) => prepared,
            Err(refusal) => return result(None, Outcome::QuestionRefused(refusal)),
        },
        Err(failure) => return result(None, Outcome::Refresh(failure)),
    };

    let mut scoped = client.for_session(plane, bind, scope);
    if scope.is_some() && matches!(scoped, Cow::Borrowed(_)) {
        return result(Some(prepared.question), Outcome::ScopedTransportUnavailable);
    }
    if !matches!(scoped.asks_for, AsksFor::AnyRun) {
        scoped.to_mut().asks_for = AsksFor::AnyRun;
    }

    if prepared.action != QuestionAction::Repeat {
        let previous_id = match &prepared.action {
            QuestionAction::Replace { previous_id } => Some(previous_id.clone()),
            QuestionAction::Install | QuestionAction::Repeat => None,
        };
        if previous_id.is_some() {
            prepared = match with_second_id(prepared, submission, run, wire_mode) {
                Ok(prepared) => prepared,
                Err(refusal) => return result(None, Outcome::QuestionRefused(refusal)),
            };
        }
        let record = Record::QueuedAdmission(QueuedAdmission {
            submission_id: submission.into(),
            previous_id: previous_id.clone(),
            question: Box::new(prepared.question.clone()),
        });
        if writer.append(&[record], true).await.is_err() {
            return result(Some(prepared.question), Outcome::AppendFailed);
        }
        if let Some(previous_id) = previous_id {
            schedule_release(client, previous_id);
        }
    }

    let saved = &prepared.checked.admission;
    let (checked, asked_saved) =
        match tier_gate(&scoped, saved.params.service_tier.as_deref(), deadline).await {
            Some(blocked) => ((blocked, None), false),
            None => {
                let current = refresh(writer)
                    .await
                    .and_then(|ops| confirm_current(ops, submission, &prepared));
                if let Err(failure) = current {
                    release_if_gone(client, &saved.params.admission_id, &failure);
                    return result(Some(prepared.question), Outcome::Refresh(failure));
                }
                // timeout_at can poll the request even if its deadline has already passed.
                if deadline <= Instant::now() {
                    ((AccountForOutcome::NoDecisionWithinBudget, None), false)
                } else {
                    (scoped.account_for_saved(saved, deadline).await, true)
                }
            }
        };
    let disputed = matches!(&checked.0, AccountForOutcome::Refused(error) if error.spending_placement_changed());
    let pending = PendingAnswer::evaluate(&prepared, checked, listing, catalog_serves, budget_ms);
    let answer = pending.finish(
        refresh(writer).await,
        bind,
        submission,
        now_ms,
        &client.counters,
    );
    let outcome = match answer.outcome {
        Outcome::Refresh(failure) => {
            if !disputed {
                release_if_gone(client, &saved.params.admission_id, &failure);
            }
            Outcome::Refresh(failure)
        }
        // `finish` returns a routing refusal only if the final refresh confirmed the question.
        Outcome::Refused(ChoiceRefusal::Refused(refusal)) if asked_saved => {
            match QueuedSpendLimitProof::from_confirmed_refusal(
                bind, submission, run, &prepared, &refusal,
            ) {
                Some(proof) => Outcome::SpendingRefused { refusal, proof },
                None => Outcome::Refused(ChoiceRefusal::Refused(refusal)),
            }
        }
        other => other,
    };
    result(Some(answer.question), outcome)
}

fn result(
    question: Option<AccountQuestion>,
    outcome: QueuedExchangeOutcome,
) -> QueuedExchangeResult {
    QueuedExchangeResult { question, outcome }
}

async fn refresh<W: Writer + ?Sized>(writer: &mut W) -> Result<&Operations, RefreshFailure> {
    writer
        .caught_up()
        .await
        .map_err(|_| RefreshFailure::ReadFailed)?;
    Ok(writer.operations())
}

fn with_second_id(
    mut prepared: PreparedQuestion,
    submission: &str,
    run: &str,
    wire_mode: bool,
) -> Result<PreparedQuestion, QuestionRefusal> {
    let checked = prepared.checked;
    let mut saved = checked.admission;
    saved.params.admission_id = new_id(run);
    let question = AccountQuestion::new(
        submission,
        AccountQuestionInput {
            params: saved.params,
            auth_method: saved.auth_method,
            conversation_key_source: saved.conversation_key_source,
            pinned_credential_id: saved.pinned_credential_id,
            base_wire_model_id: saved.base_wire_model_id,
            provider: checked.provider,
            model: checked.model,
            scope: checked.scope,
        },
    )
    .map_err(|_| QuestionRefusal::InvalidQuestion)?;
    prepared.checked = question
        .validated(submission, wire_mode)
        .map_err(|_| QuestionRefusal::InvalidQuestion)?;
    prepared.question = question;
    Ok(prepared)
}

async fn tier_gate(
    client: &RoutingClient,
    asked: Option<&str>,
    deadline: Instant,
) -> Option<AccountForOutcome> {
    if deadline <= Instant::now() {
        return Some(AccountForOutcome::NoDecisionWithinBudget);
    }
    let asked = asked?;
    match timeout_at(deadline, client.transport.service_tier_supported()).await {
        Ok(Ok(true)) => None,
        Ok(Ok(false)) => Some(AccountForOutcome::TierRefused(TierRefusal::Unsupported {
            asked: asked.to_owned(),
        })),
        Ok(Err(cause)) => Some(client.no_reply(cause)),
        Err(_) => Some(AccountForOutcome::NoDecisionWithinBudget),
    }
}

fn release_if_gone(client: &RoutingClient, id: &str, failure: &RefreshFailure) {
    if *failure == RefreshFailure::NoLongerCurrent {
        schedule_release(client, id.to_owned());
    }
}

fn schedule_release(client: &RoutingClient, id: String) {
    // A previous ask could have used the full budget even if this exchange had less time left.
    drop(client.give_back(id, Some(Instant::now() + ADMISSION_BUDGET)));
}
