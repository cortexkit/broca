use broca_protocol::caller::PauseReason;
use broca_records::record::{AuthSelection, ACCOUNT_DECISION_ROUTED};
use serde::Deserialize;
use serde_json::Value;

use super::{FoldError, Operations, PendingPrepaidRefusal, Run};
use crate::codec::{DecodeError, DecodeErrorKind};
use crate::record::{Record, SpendLimitQuestion};

/// A durable refusal and the run identity that was current when the attempt was recorded.
pub struct PrepaidEvidence<'a> {
    pub step_id: u64,
    pub attempt_seq: u64,
    pub admission_id: &'a str,
    pub decision_id: &'a str,
    pub refusal: &'a crate::record::PrepaidRefusal,
}

fn nonblank(id: &str) -> bool {
    !id.trim().is_empty()
}

fn evidence_allows_pause(reason: PauseReason) -> bool {
    matches!(
        reason,
        PauseReason::Restart | PauseReason::AccountLimit | PauseReason::SpendLimit
    )
}

impl PendingPrepaidRefusal {
    pub(super) fn matches_refreeze(&self, frozen: &Value) -> bool {
        let Ok(selection) = AuthSelection::deserialize(frozen) else {
            return false;
        };
        if selection.auth_method.as_deref() != Some("apikey")
            || selection.credential_id.is_empty()
            || selection.credential_id == self.refusal.credential_id
            || selection.resolved_credential_id.as_ref() != Some(&selection.credential_id)
        {
            return false;
        }
        // A nonmatching refreeze can replace the run's selection without retiring the refusal.
        // Compare with the admission and decision captured at the refusal, not the latest ones.
        selection.account_decision.is_some_and(|decision| {
            decision.path == ACCOUNT_DECISION_ROUTED
                && decision.admission_id.as_deref().filter(|id| nonblank(id))
                    == Some(self.refused_admission_id.as_str())
                && decision
                    .decision_id
                    .is_some_and(|id| nonblank(&id) && id != self.refused_decision_id)
        })
    }
}

impl Run {
    pub fn pending_prepaid_evidence(&self) -> Option<PrepaidEvidence<'_>> {
        let pending = self.pending_prepaid_refusal.as_deref()?;
        Some(PrepaidEvidence {
            step_id: pending.step_id,
            attempt_seq: pending.attempt_seq,
            admission_id: &pending.refused_admission_id,
            decision_id: &pending.refused_decision_id,
            refusal: &pending.refusal,
        })
    }

    fn refuses_spend_limit(&self) -> bool {
        self.start
            .as_ref()
            .is_some_and(|start| start.refuse_spend_limit == Some(true))
    }

    pub(crate) fn has_prepaid_transition_rules(&self) -> bool {
        self.refuses_spend_limit() || self.pending_prepaid_refusal.is_some()
    }

    /// A finished run no longer holds the session, even when its start had the mode.
    pub fn is_marked(&self) -> bool {
        self.finished.is_none() && self.has_prepaid_transition_rules()
    }

    /// The admission where the prepaid refusal occurred, not any later account selection.
    pub fn pending_prepaid_admission_id(&self) -> Option<&str> {
        self.pending_prepaid_refusal
            .as_ref()
            .map(|pending| pending.refused_admission_id.as_str())
    }

    pub(crate) fn validate_prepaid_refusal_state(&self) -> Result<(), DecodeError> {
        let invalid = |at, why| DecodeError::new(at, DecodeErrorKind::BadValue(why));
        if self.paused == Some(PauseReason::SpendLimit) && self.refuses_spend_limit() {
            return Err(invalid("Run.paused", "run refuses spend-limit pauses"));
        }
        let Some(pending) = &self.pending_prepaid_refusal else {
            return Ok(());
        };
        if !nonblank(&pending.refused_admission_id) {
            return Err(invalid(
                "PendingPrepaidRefusal.refused_admission_id",
                "blank admission id",
            ));
        }
        if !nonblank(&pending.refused_decision_id) {
            return Err(invalid(
                "PendingPrepaidRefusal.refused_decision_id",
                "blank decision id",
            ));
        }
        if self.finished.is_some() || self.start.is_none() {
            return Err(invalid(
                "Run.pending_prepaid_refusal",
                "evidence requires an unfinished run with a start",
            ));
        }
        // A checkpoint keeps the pause reason, not the kind of spending question, its request
        // id or the refused attempt's log sequence recorded in that question.
        if self
            .paused
            .is_some_and(|reason| !evidence_allows_pause(reason))
        {
            return Err(invalid(
                "Run.paused",
                "pause is incompatible with pending prepaid evidence",
            ));
        }
        Ok(())
    }
}

impl Operations {
    pub(crate) fn check_prepaid_run_transitions(&self, record: &Record) -> Result<(), FoldError> {
        let Some(run) = &self.run else {
            return Ok(());
        };
        let marked = run.is_marked();
        let refuse = FoldError::PrepaidRefusalTransition;
        match record {
            Record::RunStart(_) if marked => {
                return Err(refuse("RunStart would replace the current marked run"));
            }
            Record::RunEnd(end) if marked && end.run_id != run.run_id => {
                return Err(refuse("RunEnd does not name the current marked run"));
            }
            Record::Pause(pause) => {
                if marked && pause.run_id != run.run_id {
                    return Err(refuse("Pause does not name the current marked run"));
                }
                if run.refuses_spend_limit() {
                    if run.finished.is_some() {
                        return Err(refuse("Pause would reopen a finished run with the mode"));
                    }
                    if pause.reason == PauseReason::SpendLimit {
                        return Err(refuse("run refuses spend-limit pauses"));
                    }
                }
                if let Some(pending) = &run.pending_prepaid_refusal {
                    if !evidence_allows_pause(pause.reason) {
                        return Err(refuse(
                            "pause is incompatible with pending prepaid evidence",
                        ));
                    }
                    if pause.reason == PauseReason::SpendLimit
                        && !pause.spend_limit.as_ref().is_some_and(|limit| {
                            limit.question
                                == (SpendLimitQuestion::RoutingContinuation {
                                    wall_attempt_seq: pending.attempt_seq,
                                })
                                && limit.request_id == pending.refused_admission_id
                        })
                    {
                        return Err(refuse(
                            "spend-limit pause does not name the refused continuation",
                        ));
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    pub(crate) fn check_prepaid_refusal(
        &self,
        seq: Option<u64>,
        record: &Record,
    ) -> Result<Option<Box<PendingPrepaidRefusal>>, FoldError> {
        let Record::Attempt(attempt) = record else {
            return Ok(None);
        };
        let Some(refusal) = attempt.prepaid_refusal.as_deref() else {
            return Ok(None);
        };
        let refuse = FoldError::PrepaidRefusal;
        let attempt_seq = seq.ok_or_else(|| refuse("the marked attempt has no sequence"))?;
        let run = self
            .run
            .as_ref()
            .filter(|run| run.run_id == attempt.run_id && run.finished.is_none())
            .ok_or_else(|| refuse("the marked attempt does not name the current unfinished run"))?;
        if run.paused.is_some() {
            return Err(refuse("the marked attempt names a paused run"));
        }
        if run.pending_prepaid_refusal.is_some() {
            return Err(refuse(
                "the run already has pending prepaid refusal evidence",
            ));
        }
        // The fold remembers that a provider call started, not the last StepStart's id.
        if run.completed_steps.checked_add(1) != Some(attempt.step_id)
            || !run.provider_call_started
            || run.natural_end.is_some()
        {
            return Err(refuse(
                "the marked attempt does not name the current provider step",
            ));
        }
        let start = run
            .start
            .as_ref()
            .ok_or_else(|| refuse("the current run has no start"))?;
        let frozen = run
            .refrozen_auth
            .as_ref()
            .or(start.auth_selection.as_ref())
            .ok_or_else(|| refuse("the run has no frozen auth selection"))?;
        let selection = AuthSelection::deserialize(frozen)
            .map_err(|_| refuse("the frozen auth selection is unreadable"))?;
        if selection.credential_id != refusal.credential_id {
            return Err(refuse(
                "the selected credential differs from the refused key",
            ));
        }
        if selection.resolved_credential_id.as_ref() != Some(&refusal.credential_id) {
            return Err(refuse(
                "the resolved credential differs from the refused key",
            ));
        }
        if selection.auth_method.as_deref() != Some("apikey") {
            return Err(refuse("the frozen auth method is not apikey"));
        }
        if selection
            .account_ref
            .as_ref()
            .is_some_and(|account| account != &refusal.routed_account)
        {
            return Err(refuse(
                "the selected account differs from the routed account",
            ));
        }
        let decision = selection
            .account_decision
            .filter(|decision| decision.path == ACCOUNT_DECISION_ROUTED)
            .ok_or_else(|| refuse("the frozen selection has no routed account decision"))?;
        let refused_admission_id = decision
            .admission_id
            .filter(|id| nonblank(id))
            .ok_or_else(|| refuse("the routed account decision has no nonblank admission id"))?;
        let refused_decision_id = decision
            .decision_id
            .filter(|id| nonblank(id))
            .ok_or_else(|| refuse("the routed account decision has no nonblank decision id"))?;
        if !decision.conversation_key.is_some_and(|key| !key.is_empty()) {
            return Err(refuse(
                "the routed account decision has no conversation key",
            ));
        }
        if !decision
            .routed_ref
            .is_some_and(|reference| !reference.is_empty())
        {
            return Err(refuse(
                "the routed account decision has no routed reference",
            ));
        }
        Ok(Some(Box::new(PendingPrepaidRefusal {
            step_id: attempt.step_id,
            attempt_seq,
            refusal: refusal.clone(),
            refused_admission_id,
            refused_decision_id,
        })))
    }
}
