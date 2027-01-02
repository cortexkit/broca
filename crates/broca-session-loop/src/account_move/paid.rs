use broca_protocol::{error::BILLING_EXHAUSTED, PauseReason};
use broca_records::record::{AuthSelection, ACCOUNT_DECISION_ROUTED};
use broca_session_store::{
    fold::operations::Run,
    record::{Pause, Record, SpendLimitQuestion},
};
use cortexkit_role_llm_runner::step_events::account_ref;

use super::{current_auth_selection, predecessor, prepare, AtWall, Refusal, Wall};
use crate::run::{run_config_of_run, run_selection, Admission, LoopError, Seams};
use crate::writer::Writer;

pub const CONTINUES_ON_ANOTHER_PAID_KEY: bool = false;

pub fn continues_on_another_paid_key() -> bool {
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    if std::env::var_os("BROCA_TEST_HOOKS_PAID_KEY_V1").as_deref()
        == Some(std::ffi::OsStr::new("1"))
    {
        return true;
    }
    CONTINUES_ON_ANOTHER_PAID_KEY
}

/// A durable hold, not a timer tick or a writer position, authorizes a new question.
#[derive(Clone, Copy)]
pub struct Question {
    pub hold_seq: Option<u64>,
    pub refuse_at_limit: bool,
}

pub fn can_recover(run: &Run) -> bool {
    has_admission_permission(run)
        && run.pending_prepaid_evidence().is_some()
        && !requires_disabled_spending_policy(run)
}

pub fn recovery_enabled(run: &Run) -> bool {
    continues_on_another_paid_key() && run.cancel.is_none() && can_recover(run)
}

pub(crate) fn requires_disabled_spending_policy(run: &Run) -> bool {
    run.finished.is_none()
        && run.start.as_ref().is_some_and(|start| {
            crate::spend_limit::CheckWait::stored_refuses_at_limit(start)
                && !crate::spend_limit::CheckWait::refuses_at_limit(start)
        })
}

/// A pending refusal or a saved paid move uses the account selection in the log. Asking for an
/// ordinary resume selection would let a lost move observation bring back the refused key.
pub fn keep_recorded_account(run: &Run) -> bool {
    !requires_disabled_spending_policy(run)
        && (can_recover(run)
            || (has_admission_permission(run)
                && run.refrozen_auth.as_ref().is_some_and(|auth| {
                    auth["auth_method"] == "apikey"
                        && run
                            .start
                            .as_ref()
                            .and_then(|start| start.auth_selection.as_ref())
                            .is_some_and(|original| {
                                auth["credential_id"] != original["credential_id"]
                                    && auth["account_decision"]["admission_id"]
                                        == original["account_decision"]["admission_id"]
                            })
                })))
}

pub(crate) fn has_admission_permission(run: &Run) -> bool {
    run.finished.is_none()
        && run
            .start
            .as_ref()
            .and_then(|start| start.run_choices.as_ref())
            .is_some_and(|choices| choices["record"]["prepaid_continue"] == true)
}

pub(crate) fn same_key(left: &AuthSelection, right: &AuthSelection) -> bool {
    left.credential_id == right.credential_id
        && left.auth_method == right.auth_method
        && left.account_ref == right.account_ref
        && left.resolved_credential_id == right.resolved_credential_id
        && left
            .account_decision
            .as_ref()
            .zip(right.account_decision.as_ref())
            .is_some_and(|(left, right)| {
                left.path == right.path
                    && left.admission_id == right.admission_id
                    && left.decision_id == right.decision_id
                    && left.conversation_key == right.conversation_key
                    && left.routed_ref == right.routed_ref
            })
}

/// The scheduling deadline for a paid account hold. It is not a provider quota reset.
pub fn account_hold(run: &Run, seq: u64, pause: &Pause) -> Option<u64> {
    let pending = run.pending_prepaid_evidence()?;
    if seq <= pending.attempt_seq
        || pause.run_id != run.run_id
        || pause.reason != PauseReason::AccountLimit
        || pause.spend_limit.is_some()
    {
        return None;
    }
    let error: broca_protocol::ProviderError =
        serde_json::from_value(pause.error.as_ref()?.parse()).ok()?;
    (error.provider_code.as_deref() == Some(BILLING_EXHAUSTED)).then_some(())?;
    let answer = error.account_continue?;
    (answer.routing_code != "spend_limit_reached").then_some(())?;
    answer.until_ms
}

/// A spending hold can have a limit reset different from Routing's next question deadline.
pub fn spend_hold(run: &Run, seq: u64, pause: &Pause) -> Option<u64> {
    let pending = run.pending_prepaid_evidence()?;
    let spend = pause.spend_limit.as_deref()?;
    if seq <= pending.attempt_seq
        || pause.run_id != run.run_id
        || pause.reason != PauseReason::SpendLimit
        || spend.request_id != pending.admission_id
        || spend.question
            != (SpendLimitQuestion::RoutingContinuation {
                wall_attempt_seq: pending.attempt_seq,
            })
        || run
            .start
            .as_ref()
            .is_some_and(crate::spend_limit::CheckWait::refuses_at_limit)
    {
        return None;
    }
    let answer: broca_protocol::ProviderError =
        serde_json::from_value(pause.error.as_ref()?.parse()).ok()?;
    let answer = answer.account_continue?;
    (answer.routing_code == "spend_limit_reached").then_some(())?;
    answer.until_ms
}

pub(super) fn matched_account<'a>(
    wall: &Wall<'_>,
    selection: &'a AuthSelection,
    offered: &str,
) -> Option<&'a str> {
    let prior = wall.selection.account_decision.as_ref()?;
    let next = selection.account_decision.as_ref()?;
    let decision = next.decision_id.as_deref()?;
    if decision.trim().is_empty()
        || decision == wall.predecessor
        || prior.decision_id.as_deref() == Some(decision)
        || next.admission_id != prior.admission_id
    {
        return None;
    }
    matched_paid_key(wall, selection, offered)
}

pub(super) fn matched_paid_key<'a>(
    wall: &Wall<'_>,
    selection: &'a AuthSelection,
    offered: &str,
) -> Option<&'a str> {
    let key = selection.credential_id.as_str();
    let account = selection.account_ref.as_deref().unwrap_or(key);
    let prior = wall.selection.account_decision.as_ref()?;
    let next = selection.account_decision.as_ref()?;
    if key.is_empty()
        || key == wall.credential_id
        || offered.is_empty()
        || account != offered
        || selection.auth_method.as_deref() != Some("apikey")
        || selection.resolved_credential_id.as_deref() != Some(key)
        || next.path != ACCOUNT_DECISION_ROUTED
        || next.conversation_key != prior.conversation_key
        || next.routed_ref.as_deref() != Some(account_ref(offered, key).as_str())
    {
        return None;
    }
    Some(account)
}

pub(crate) enum Exchange<P> {
    Waiting,
    Answer(AtWall<P>),
}

pub(crate) async fn ask<W: Writer, P, T>(
    writer: &W,
    parts: &dyn crate::parts::Parts,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
) -> Result<Option<Exchange<P>>, LoopError> {
    let Some(run) = writer
        .operations()
        .run
        .as_ref()
        .filter(|run| can_recover(run))
    else {
        return Ok(None);
    };
    let Some(continuer) = seams
        .account_continue
        .filter(|accounts| accounts.paid_key_enabled())
    else {
        return Ok(None);
    };
    let pending = run
        .pending_prepaid_evidence()
        .expect("marked by can_recover");
    let start = run.start.as_ref().expect("a prepaid attempt has a start");
    let refuse_at_limit = crate::spend_limit::CheckWait::refuses_at_limit(start);
    let Some(selection) = current_auth_selection(run, parts)? else {
        return Ok(None);
    };
    let decision = selection.account_decision.as_ref();
    let account = pending.refusal.routed_account.as_str();
    let key = pending.refusal.credential_id.as_str();
    if run.run_id != admission.run_id
        || start.run_id != run.run_id
        || !run_selection(seams, admission).is_some_and(|current| same_key(current, &selection))
        || run.completed_steps.checked_add(1) != Some(pending.step_id)
        || selection.auth_method.as_deref() != Some("apikey")
        || selection.credential_id != key
        || selection.resolved_credential_id.as_deref() != Some(key)
        || selection.account_ref.as_deref().unwrap_or(key) != account
        || !decision.is_some_and(|decision| {
            decision.path == ACCOUNT_DECISION_ROUTED
                && decision.admission_id.as_deref() == Some(pending.admission_id)
                && decision.decision_id.as_deref() == Some(pending.decision_id)
                && decision.routed_ref.as_deref() == Some(account_ref(account, key).as_str())
        })
    {
        return Ok(None);
    }
    let hold_seq = match run.paused {
        Some(PauseReason::AccountLimit | PauseReason::SpendLimit) => {
            let Some((seq, pause)) = writer.newest_pause(&run.run_id).await? else {
                return Ok(Some(Exchange::Waiting));
            };
            let until = match run.paused {
                Some(PauseReason::AccountLimit) => account_hold(run, seq, &pause),
                _ => spend_hold(run, seq, &pause),
            };
            if until.is_none_or(|until| (seams.now_ms)() < until) {
                return Ok(Some(Exchange::Waiting));
            }
            Some(seq)
        }
        Some(PauseReason::Restart) | None => None,
        _ => return Ok(None),
    };
    let run_config = run_config_of_run(run, parts)?;
    let Some(predecessor) = predecessor(
        start.auth_selection.as_ref(),
        start.route_decision_id.as_deref(),
        &selection,
    ) else {
        return Ok(None);
    };
    let refusals = writer
        .newest_answered_step()
        .await?
        .into_iter()
        .filter_map(|(_, record)| {
            let Record::Attempt(attempt) = record else {
                return None;
            };
            if attempt.run_id != run.run_id || attempt.step_id != pending.step_id {
                return None;
            }
            Some(Refusal::signed_out(attempt.prepaid_refusal?.credential_id))
        })
        .collect::<Vec<_>>();
    let wall = Wall {
        run_id: &admission.run_id,
        step_id: pending.step_id,
        selection: &selection,
        predecessor: &predecessor,
        credential_id: key,
        account,
        limit_window: BILLING_EXHAUSTED,
        resets_at_ms: None,
        retry_after_s: None,
        observed_at_ms: pending.refusal.observed_at_ms,
        attempt_seq: pending.attempt_seq,
        refusals: &refusals,
        renderer_version: admission.renderer_version,
        render_config: &admission.render_config,
        run_config: &run_config,
        routed_limits: admission.routed_limits,
        head_turn: admission.head_turn,
        reask: false,
        waited: 0,
    };
    if hold_seq.is_none() {
        let id = format!(
            "{}:{}:credential_refused",
            writer.account_report_prefix(),
            pending.attempt_seq
        );
        tokio::select! {
            biased;
            () = seams.cancel.cancelled() => return Ok(Some(Exchange::Answer(AtWall::Stopped))),
            () = seams.stop.cancelled() => return Ok(Some(Exchange::Answer(AtWall::Stopped))),
            () = continuer.report_prepaid(&id, &wall) => {}
        }
    }
    if seams.is_accepting_drain() {
        return Ok(Some(Exchange::Answer(AtWall::Stopped)));
    }
    let question = Question {
        hold_seq,
        refuse_at_limit,
    };
    Ok(Some(Exchange::Answer(
        prepare(seams, wall, None, Some(question)).await,
    )))
}
