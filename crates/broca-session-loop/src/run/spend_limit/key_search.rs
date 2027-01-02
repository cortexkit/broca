use super::{super::*, CheckError, Priced};
use crate::account_move::{AccountContinue, Answer, KeyRoute, Move, Wall};
use crate::key_search::{self, Round, Routed, SearchEnd};
use crate::spend_limit::{CheckWait, RunBudget};
use broca_protocol::json::Json;
use broca_session_store::record::{
    AuthReplaced, KeySearch, KeySearchGrant, KeySearchLimit, RoutingAdmission, StepSpendQuestion,
};

mod dispatch;
mod dispatch_boundary;
mod reopening;
#[cfg(test)]
mod tests;
mod tracker;
#[cfg(all(debug_assertions, feature = "test-hooks"))]
pub(in crate::run) mod trial_cut;
pub(in crate::run) use dispatch::{defer_resume_for_check, dispatch, keeps_waiting_step, reenter};
pub(in crate::run) use dispatch_boundary::dispatch_boundary;
pub(in crate::run) use reopening::{opening, owns_wake};

pub(super) fn linked_bill(operations: &broca_session_store::fold::operations::Operations) -> bool {
    operations
        .owner
        .billing_binding()
        .is_some_and(|binding| binding.billed_to_parent())
}

pub(in crate::run) async fn abandon_open<W: Writer, P, T>(writer: &W, seams: &Seams<'_, P, T>) {
    if !key_search::searches_another_key_at_a_limit() {
        return;
    }
    if let (Some(accounts), Some(budget), Some(search)) = (
        seams.account_continue,
        spend_check::budget(seams),
        run_state(writer).key_search(),
    ) {
        tracker::abandon(accounts, budget, search).await;
    }
}

pub(in crate::run) async fn precheck<P, T>(
    writer: &impl Writer,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    budget: &RunBudget,
    ordinary_step: bool,
) -> spend_check::Precheck {
    use spend_check::Precheck::{Ordinary, Search};
    if !ordinary_step || run_state(writer).paused == Some(PauseReason::SpendLimit) {
        return Ordinary;
    }
    if eligible(writer, seams, admission, budget).await {
        Search
    } else {
        Ordinary
    }
}

pub(super) async fn eligible<P, T>(
    writer: &impl Writer,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    budget: &RunBudget,
) -> bool {
    let run = run_state(writer);
    if !key_search::searches_another_key_at_a_limit()
        || linked_bill(writer.operations())
        || !crate::account_move::paid::has_admission_permission(run)
        || run.seeded
        || (budget.has_hold() && budget.exact_hold().is_none())
    {
        return false;
    }
    let (Some(accounts), Some(selection)) =
        (seams.account_continue, run_selection(seams, admission))
    else {
        return false;
    };
    if selection.auth_method.as_deref() != Some("apikey") || !budget.needs_check(selection) {
        return false;
    }
    accounts.routes_other_keys(selection).await
}

pub(in crate::run) enum ResultOfSearch<P> {
    Checked(Result<Option<Box<Pause>>, CheckError>),
    Moved(Box<Move<P>>),
    Ended(Finished),
}

pub(in crate::run) struct Step<'a> {
    pub step_id: u64,
    pub opts: &'a CallOptions,
    pub refused: Option<(Box<StepSpendQuestion>, Json)>,
}

pub(in crate::run) async fn run<W: Writer, P: Provider, T>(
    writer: &mut W,
    parts: &dyn Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    step: Step<'_>,
) -> Result<ResultOfSearch<P>, LoopError> {
    let active = run_state(writer).key_search().cloned();
    let (Some(accounts), Some(selection), Some(budget)) = (
        seams.account_continue,
        run_selection(seams, admission),
        spend_check::budget(seams),
    ) else {
        return Err(LoopError::Unsupported(
            "the run's key search lacks its spending or routing service",
        ));
    };
    let run_id = &admission.run_id;
    let records = writer.key_search_rows(run_id).await?;
    let first = step
        .refused
        .as_ref()
        .map(|(question, _)| question.as_ref())
        .or_else(|| last_precheck(&records, active.as_ref()?))
        .ok_or(LoopError::Unsupported(
            "the run's key search lacks its original spending question",
        ))?;
    let since = if active.is_some() {
        records
            .iter()
            .rev()
            .find_map(|(_, record)| match record {
                Record::Pause(pause) if pause.reason == PauseReason::SpendCheck => pause.ts_ms,
                Record::StepSpendQuestion(question) if question.as_ref() == first => {
                    Some((seams.now_ms)())
                }
                _ => None,
            })
            .unwrap_or_else(seams.now_ms)
    } else {
        (seams.now_ms)()
    };
    let wait = CheckWait::for_key_search(run_state(writer), since);
    let config = run_config_of_run(run_state(writer), parts)?;
    let wall = Wall {
        run_id,
        step_id: step.step_id,
        selection,
        predecessor: selection
            .account_decision
            .as_ref()
            .and_then(|d| d.decision_id.as_deref())
            .unwrap_or_default(),
        credential_id: first.credential_id(),
        account: selection.account_ref.as_deref().unwrap_or_default(),
        limit_window: broca_protocol::error::BILLING_EXHAUSTED,
        resets_at_ms: None,
        retry_after_s: None,
        observed_at_ms: since,
        attempt_seq: 0,
        refusals: &[],
        renderer_version: admission.renderer_version,
        render_config: &admission.render_config,
        run_config: &config,
        routed_limits: admission.routed_limits,
        head_turn: admission.head_turn,
        reask: false,
        waited: 0,
    };
    let usage = super::step_usage(seams.provider, run_state(writer).last_step_usage, step.opts)
        .map_err(|error| LoopError::Parts(error.message.clone()))?;
    let estimate = Priced::own(admission)
        .quote(budget, without_cache_reads(usage), false)
        .filter(|cost| cost.complete)
        .map(|cost| cost.nanos);
    let services = tracker::Services {
        accounts,
        budget,
        wall,
        first,
        estimate,
        cancel: &seams.cancel,
        deadline: wait.bound(budget.exact_deadline(), (seams.now_ms)()),
    };
    if wait.expired((seams.now_ms)()) {
        if let Some(active) = &active {
            key_search::Services::abandon(&services, active).await;
        }
        return Ok(ResultOfSearch::Checked(Err(CheckError::ExactEnded(
            Box::new(CheckWait::unavailable()),
            None,
        ))));
    }
    let outcome = if let Some(search) = active {
        key_search::resume(writer, &services, search).await?
    } else {
        let (_, limit) = step
            .refused
            .as_ref()
            .expect("a new search has the first refusal");
        let number = latest_round(&records, run_id)
            .checked_add(1)
            .ok_or(LoopError::Unsupported("key search round overflow"))?;
        key_search::start(
            writer,
            &services,
            Round {
                run_id,
                step_id: step.step_id,
                number,
            },
            first.clone(),
            limit.clone(),
        )
        .await?
    };
    match outcome {
        SearchEnd::Allowed(grant, allowed) => {
            let replaced = match replacement(writer, selection, first, admission).await {
                Ok(replaced) => replaced,
                Err(error) => {
                    tracker::return_on_exit(
                        &services,
                        &grant,
                        allowed.hold.as_deref(),
                        allowed.issuer.as_deref(),
                    )
                    .await;
                    return Err(error);
                }
            };
            let moved = match accounts.prepare_other_key(&services.wall, &grant).await {
                Answer::Move(moved) => moved,
                Answer::End(error) => return refused(&services, &grant, allowed, error).await,
                _ => return refused(&services, &grant, allowed, routing_error()).await,
            };
            if seams.cancel.is_cancelled() {
                tracker::return_on_exit(
                    &services,
                    &grant,
                    allowed.hold.as_deref(),
                    allowed.issuer.as_deref(),
                )
                .await;
                return finish(writer, seams, run_id, RunFinishReason::Cancelled)
                    .await
                    .map(ResultOfSearch::Ended);
            }
            let recorded = crate::account_move::record_move_replacing(
                writer,
                seams,
                admission,
                &moved,
                Some(Box::new(replaced.clone())),
            )
            .await;
            if !matches!(recorded, Ok(true)) {
                tracker::return_on_exit(
                    &services,
                    &grant,
                    allowed.hold.as_deref(),
                    allowed.issuer.as_deref(),
                )
                .await;
                recorded?;
                return finish(writer, seams, run_id, RunFinishReason::Cancelled)
                    .await
                    .map(ResultOfSearch::Ended);
            }
            #[cfg(all(debug_assertions, feature = "test-hooks"))]
            trial_cut::after_refreeze().await;
            budget.use_key_search_placement(&grant.admission_id, Some(step.step_id));
            budget.exact_hold_answer(
                allowed.issuer.as_deref().unwrap_or_default(),
                allowed.hold,
                allowed.expires_at_ms,
            );
            if accounts
                .report_other_key_started(&grant.admission_id, run_id)
                .await
            {
                #[cfg(all(debug_assertions, feature = "test-hooks"))]
                trial_cut::after_started().await;
                release_replaced(accounts, budget, run_id, &replaced).await;
            }
            Ok(ResultOfSearch::Moved(moved))
        }
        SearchEnd::Over(search) => {
            let outcome = search
                .outcome
                .as_ref()
                .expect("a finished search has an outcome");
            let limit = outcome
                .limit
                .as_ref()
                .or_else(|| search.limited.first().map(|entry| &entry.limit));
            if CheckWait::run_refuses_at_limit(run_state(writer))
                || limit.is_some_and(|limit| limit.parse()["reason"] == "declined")
            {
                return terminal_limit(limit, outcome.keys_exhausted == Some(true));
            }
            let last = run_state(writer)
                .step_spend_question()
                .cloned()
                .filter(|question| {
                    question.run_id() == run_id
                        && question.step_id() == step.step_id
                        && question.terms().card().is_none()
                });
            let mut checked = spend_check::last_question(
                writer,
                budget,
                last.as_ref().unwrap_or(first),
                &seams.cancel,
                services.deadline,
                since,
            )
            .await?;
            if outcome.keys_exhausted == Some(true) {
                if let spend_check::ResultOfCheck::Limit(pause, _) = &mut checked {
                    pause.detail.keys_exhausted = true;
                }
            }
            Ok(ResultOfSearch::Checked(super::exact_check_result(
                seams, admission, checked,
            )))
        }
        SearchEnd::Declined(limit) => terminal_limit(Some(&limit), false),
        SearchEnd::Waiting => Ok(ResultOfSearch::Checked(Ok(Some(spend_check::pause(
            run_id, since,
        ))))),
        SearchEnd::Stopped => finish(writer, seams, run_id, RunFinishReason::Cancelled)
            .await
            .map(ResultOfSearch::Ended),
        SearchEnd::Refused(error) => Ok(ResultOfSearch::Checked(Err(CheckError::Request(error)))),
    }
}

fn without_cache_reads(mut usage: broca_protocol::Usage) -> broca_protocol::Usage {
    // The new key cannot use the old key's cache. Price the old reads as ordinary input;
    // don't require a cache-write price for a model that only charges input and reads.
    if let Some(reads) = usage.cached_input_tokens.take() {
        usage.input_tokens = Some(usage.input_tokens.unwrap_or(0).saturating_add(reads));
    }
    usage
}

fn last_precheck<'a>(
    records: &'a [(u64, Record)],
    search: &KeySearch,
) -> Option<&'a StepSpendQuestion> {
    records.iter().rev().find_map(|(_, record)| match record {
        Record::StepSpendQuestion(question)
            if question.run_id() == search.run_id
                && question.step_id() == search.step_id
                && question.terms() == &search.terms =>
        {
            Some(question.as_ref())
        }
        _ => None,
    })
}

fn latest_round(rows: &[(u64, Record)], run_id: &str) -> u64 {
    rows.iter()
        .rev()
        .find_map(|(_, row)| match row {
            Record::KeySearch(row) if row.run_id == run_id => Some(row.round),
            _ => None,
        })
        .unwrap_or(0)
}

async fn replacement(
    writer: &impl Writer,
    selection: &broca_records::record::AuthSelection,
    first: &StepSpendQuestion,
    admission: &Admission,
) -> Result<AuthReplaced, LoopError> {
    let admission_id = selection
        .account_decision
        .as_ref()
        .and_then(|d| d.admission_id.clone())
        .ok_or(LoopError::Unsupported(
            "the present key has no routing admission",
        ))?;
    let records = writer.key_search_rows(&admission.run_id).await?;
    let used = records
        .iter()
        .rev()
        .take_while(|(_, row)| !matches!(row, Record::AuthRefrozen(row) if row.replaces.is_some()))
        .any(|(_, row)| matches!(row, Record::Attempt(attempt) if attempt.sent_at_ms.is_some()));
    let hold_id = first.terms().hold_id().map(str::to_owned);
    let issuer = hold_id.as_ref().map(|_| first.issuer().to_owned());
    Ok(AuthReplaced {
        admission_id,
        hold_id,
        issuer,
        used,
    })
}

async fn release_replaced<P>(
    accounts: &dyn AccountContinue<P>,
    budget: &RunBudget,
    run_id: &str,
    replaced: &AuthReplaced,
) {
    if budget.key_search_replacement_settled(&replaced.admission_id) {
        return;
    }
    let admission = accounts.end_replaced_key(replaced).await;
    let hold = budget
        .return_key_search_hold(
            run_id,
            replaced.hold_id.as_deref(),
            replaced.issuer.as_deref(),
            replaced.used,
        )
        .await;
    if admission && hold {
        budget.settle_key_search_replacement(&replaced.admission_id);
    }
}

async fn refused<P>(
    services: &tracker::Services<'_, P>,
    grant: &KeySearchGrant,
    allowed: tracker::Allowed,
    error: Box<ProviderError>,
) -> Result<ResultOfSearch<P>, LoopError> {
    tracker::return_on_exit(
        services,
        grant,
        allowed.hold.as_deref(),
        allowed.issuer.as_deref(),
    )
    .await;
    Ok(ResultOfSearch::Checked(Err(CheckError::Request(error))))
}

fn terminal_limit<P>(
    limit: Option<&Json>,
    keys_exhausted: bool,
) -> Result<ResultOfSearch<P>, LoopError> {
    let limit = limit.ok_or(LoopError::Unsupported(
        "the search ended without a spending limit",
    ))?;
    let detail = serde_json::from_value(serde_json::json!({"limit":limit.parse()}))
        .map_err(|error| LoopError::Parts(error.to_string()))?;
    let declined = broca_protocol::SpendDeclined::for_policy(&detail, true)
        .expect("the run ends at the recorded limit")
        .with_keys_exhausted(keys_exhausted);
    Ok(ResultOfSearch::Checked(Err(CheckError::Declined(declined))))
}

fn routing_error() -> Box<ProviderError> {
    let mut error = CheckWait::unavailable();
    error.class = broca_protocol::ErrorClass::Permanent;
    error.provider_code = Some("account_not_authorized".into());
    error.message = "Routing did not provide an eligible paid key for the step.".into();
    Box::new(error)
}
