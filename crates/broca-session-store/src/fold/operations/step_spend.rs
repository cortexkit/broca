//! Admission and batch preflight for private spending questions about a provider step.

use broca_records::record::{AuthSelection, ACCOUNT_DECISION_ROUTED};
use serde::Deserialize as _;

use super::{FoldError, Operations, Run};
use crate::codec::{DecodeError, DecodeErrorKind};
use crate::record::{Record, RunStart, StepSpendPhase, StepSpendQuestion};

impl Run {
    /// The latest surviving question is evidence of a spending check, not permission to spend.
    /// After recovery that lost ledger records, absence does not prove no question was asked,
    /// and a surviving phase does not prove it was the last phase asked.
    pub fn step_spend_question(&self) -> Option<&StepSpendQuestion> {
        self.step_spend_question.as_deref()
    }

    pub(super) fn validate_step_spend_checkpoint(&self) -> Result<(), DecodeError> {
        if let Some(question) = self.step_spend_question() {
            // The question's own decoder validates its phase and terms. A checkpoint cannot
            // reconstruct the sign-in or cancellation state at the earlier ledger position.
            QuestionRun::from(self)
                .check_position(question)
                .map_err(|why| {
                    DecodeError::new("Run.step_spend_question", DecodeErrorKind::BadValue(why))
                })?;
        }
        Ok(())
    }
}

impl Operations {
    pub(super) fn check_step_spend_transition(&self, record: &Record) -> Result<(), FoldError> {
        if let Some(question) = self.run.as_ref().and_then(Run::step_spend_question) {
            check_transition(question, record).map_err(FoldError::StepSpendQuestion)?;
        }
        Ok(())
    }

    pub(super) fn apply_step_spend_question(
        &mut self,
        question: &StepSpendQuestion,
    ) -> Result<(), FoldError> {
        let refused = FoldError::StepSpendQuestion;
        if self.open_change.is_some() {
            return Err(refused("the log is closed by a change"));
        }
        let run = self.run.as_mut().ok_or_else(|| refused(NO_RUN))?;
        // Only what a reader needs: the question is about this run and this step. How a question
        // may follow another one is checked before an append. A later build can have other rules
        // for that, and a chat it wrote must still open here.
        QuestionRun::from(&*run)
            .check_position(question)
            .map_err(refused)?;
        run.step_spend_question = Some(Box::new(question.clone()));
        Ok(())
    }

    /// Walk a batch in ledger order, starting at the actual run. Only the facts used by the
    /// question are staged; no prior records or other parts of the session are copied.
    /// Records carried into a new log were appended before, maybe by a later build, so they
    /// have to pass only the reader's check.
    pub(crate) fn check_step_spend_records(
        &self,
        records: &[Record],
        carry: bool,
    ) -> Result<(), &'static str> {
        let mut run = self.run.as_ref().map(QuestionRun::from);
        let mut open_change = if carry { None } else { self.open_change };
        for record in records {
            if let Some(question) = run.as_ref().and_then(|run| run.question) {
                check_transition(question, record)?;
            }
            if let Record::StepSpendQuestion(question) = record {
                if open_change.is_some() {
                    return Err("the log is closed by a change");
                }
                let run = run.as_mut().ok_or(NO_RUN)?;
                if carry {
                    run.check_position(question)?;
                } else {
                    run.check_question(question)?;
                }
                run.question = Some(question);
                continue;
            }
            match (record, open_change) {
                (Record::ChangeAborted(aborted), Some(open)) if aborted.change == open => {
                    open_change = None;
                }
                (_, Some(_)) => {}
                (Record::ChangeIntent(intent), None) => open_change = Some(intent.change),
                (Record::RunStart(start), None) => run = Some(QuestionRun::started(start)),
                (_, None) => {
                    if let Some(run) = &mut run {
                        run.advance(record);
                    }
                }
            }
        }
        Ok(())
    }
}

const NO_RUN: &str = "the question requires its actual run start";

/// A borrowed view of the facts that constrain a question. `advance` mirrors the edits to
/// just these facts in `Operations::apply_at`, including legacy handling of unscoped records.
struct QuestionRun<'a> {
    run_id: &'a str,
    start: Option<&'a RunStart>,
    seeded: bool,
    finished: bool,
    cancelled: bool,
    provider_call_started: bool,
    completed_steps: u64,
    refrozen_auth: Option<&'a serde_json::Value>,
    question: Option<&'a StepSpendQuestion>,
}

impl<'a> From<&'a Run> for QuestionRun<'a> {
    fn from(run: &'a Run) -> Self {
        Self {
            run_id: &run.run_id,
            start: run.start.as_ref(),
            seeded: run.seeded,
            finished: run.finished.is_some(),
            cancelled: run.cancel.is_some(),
            provider_call_started: run.provider_call_started,
            completed_steps: run.completed_steps,
            refrozen_auth: run.refrozen_auth.as_ref(),
            question: run.step_spend_question(),
        }
    }
}

impl<'a> QuestionRun<'a> {
    fn started(start: &'a RunStart) -> Self {
        Self {
            run_id: &start.run_id,
            start: Some(start),
            seeded: start.seeded == Some(true),
            finished: false,
            cancelled: false,
            provider_call_started: false,
            completed_steps: 0,
            refrozen_auth: None,
            question: None,
        }
    }

    fn advance(&mut self, record: &'a Record) {
        match record {
            Record::StepStart(_) => self.provider_call_started = true,
            Record::StepEnd(step) if step.stopped != Some(true) => {
                self.completed_steps = self.completed_steps.saturating_add(1);
                self.question = None;
            }
            Record::RunEnd(_) => {
                self.finished = true;
                self.question = None;
            }
            Record::Pause(_) => self.finished = false,
            Record::KeySearch(search)
                if !self.finished && self.question.is_some_and(|q| q.precheck_for(search)) =>
            {
                self.question = None;
            }
            Record::AuthRefrozen(auth) if auth.run_id == self.run_id => {
                self.refrozen_auth = Some(&auth.auth_selection);
            }
            Record::CancelRequest(cancel) if cancel.run_id == self.run_id && !self.finished => {
                self.cancelled = true;
            }
            _ => {}
        }
    }

    fn check_position(&self, question: &StepSpendQuestion) -> Result<&'a RunStart, &'static str> {
        let start = self
            .start
            .filter(|start| start.run_id == self.run_id)
            .ok_or(NO_RUN)?;
        if question.run_id() != self.run_id {
            return Err("the question does not name this run");
        }
        // A queued placement remains readable for old questions. A key change can place
        // the run's next question under the admission frozen with the new sign-in instead.
        // The writer must prove the admission was replaced; the checkpoint only retains the sign-in.
        let placed = match start.queued_placement_id() {
            Ok(Some(marker)) => {
                question.placement_id() == marker
                    || self.current_routed_placement() == Some(question.placement_id())
            }
            Ok(None) => {
                broca_records::admission_id::is_of_run(question.placement_id(), self.run_id)
            }
            Err(_) => return Err("the run has an invalid placement marker"),
        };
        if !placed {
            return Err("the question does not name the run's placement");
        }
        if self.finished || self.seeded || start.seeded == Some(true) {
            return Err("the run is finished or seeded");
        }
        // The flag says some provider step started, not which step. The writer must prove
        // the current StepStart independently before it records a question.
        if !self.provider_call_started
            || self.completed_steps.checked_add(1) != Some(question.step_id())
        {
            return Err("the question does not fit the run's provider step");
        }
        Ok(start)
    }

    fn current_routed_placement(&self) -> Option<&str> {
        let decision = self.refrozen_auth?.get("account_decision")?;
        if decision["path"] != ACCOUNT_DECISION_ROUTED {
            return None;
        }
        decision["admission_id"]
            .as_str()
            .filter(|id| broca_records::admission_id::is_of_run(id, self.run_id))
    }

    fn check_question(&self, question: &StepSpendQuestion) -> Result<(), &'static str> {
        let start = self.check_position(question)?;
        if self.cancelled {
            return Err("the run was cancelled");
        }
        let auth = self
            .refrozen_auth
            .or(start.auth_selection.as_ref())
            .ok_or("the run has no sign-in selection")?;
        let auth = AuthSelection::deserialize(auth)
            .map_err(|_| "the run has an invalid sign-in selection")?;
        let credential = auth
            .resolved_credential_id
            .as_deref()
            .unwrap_or(&auth.credential_id);
        if credential.trim().is_empty() || credential.chars().any(char::is_control) {
            return Err("the selected sign-in identifier is invalid");
        }
        if credential != question.credential_id() {
            return Err("the question does not name the current sign-in");
        }
        // Another sign-in pays another price, so its question starts anew.
        if let Some(previous) = self
            .question
            .filter(|previous| previous.credential_id() == question.credential_id())
        {
            check_chain(previous, question)?;
        }
        Ok(())
    }
}

fn check_transition(question: &StepSpendQuestion, record: &Record) -> Result<(), &'static str> {
    let conflicting_step =
        |run_id: &str, step_id| run_id != question.run_id() || step_id != question.step_id();
    let conflicts = match record {
        Record::StepStart(start) => conflicting_step(&start.run_id, start.step_id),
        Record::StepEnd(end) if end.stopped != Some(true) => {
            conflicting_step(&end.run_id, end.step_id)
        }
        Record::RunEnd(end) => end.run_id != question.run_id(),
        _ => false,
    };
    if conflicts {
        return Err("the transition conflicts with the saved step spending question");
    }
    Ok(())
}

fn check_chain(previous: &StepSpendQuestion, next: &StepSpendQuestion) -> Result<(), &'static str> {
    use StepSpendPhase::{Extension, Lookup};

    let old = previous.terms();
    let new = next.terms();
    if previous.run_id() != next.run_id()
        || previous.step_id() != next.step_id()
        || previous.placement_id() != next.placement_id()
        || previous.started_at_ms() != next.started_at_ms()
        || old.agent_id() != new.agent_id()
        || old.card() != new.card()
        || old.est_cost_nanos() != new.est_cost_nanos()
        || old.kind() != new.kind()
        || old.project_id() != new.project_id()
        || old.run_id() != new.run_id()
    {
        return Err("the question changes the identity, timing or terms of its chain");
    }
    // A question that got no answer binds nothing, so it can be put to the module that took the
    // owner's place. An extension names a hold, and only the owner that placed it knows that hold.
    if previous.issuer() != next.issuer()
        && (previous.phase() == Extension || previous.phase() != next.phase())
    {
        return Err("only an unanswered lookup or placement can go to another owner");
    }
    match (previous.phase(), next.phase()) {
        (phase, Lookup) if phase != Lookup => Err("the question chain cannot return to lookup"),
        (Extension, Extension)
            if (old.hold_id() == new.hold_id()) != (old.request_id() == new.request_id()) =>
        {
            Err("an extension must change both its hold and request identifiers or neither")
        }
        _ => Ok(()),
    }
}
