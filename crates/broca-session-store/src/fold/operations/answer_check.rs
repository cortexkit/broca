use super::{Operations, Resolution, Run};
use crate::codec::{DecodeError, DecodeErrorKind};
use crate::record::StepStart;
use broca_protocol::caller::RunFinishReason;

impl Operations {
    /// Checks a marked start against the end it would extend, without consuming pending input.
    /// Ordinary starts (including a retry of the same step after restart) need no such check.
    pub(crate) fn check_answer_check_start(&self, start: &StepStart) -> Result<(), &'static str> {
        match start.answer_check {
            None => return Ok(()),
            Some(false) => return Err("the answer-check mark must be true or absent"),
            Some(true) => {}
        }
        let run = self
            .run
            .as_ref()
            .filter(|run| run.run_id == start.run_id)
            .ok_or("the step does not name the current run")?;
        if run.seeded {
            return Err("the run is seeded");
        }
        if run.finished == Some(RunFinishReason::Cancelled) {
            return Err("the run was cancelled");
        }
        if run.finished.is_some() {
            return Err("the run is finished");
        }
        if run.cancel.is_some() {
            return Err("the run has a cancellation pending");
        }
        if run.hard_stopped.is_some() {
            return Err("the run is hard-stopped");
        }
        if self.session_hold().is_some_and(|hold| hold.on) {
            return Err("the session is held");
        }
        if run.paused.is_some() {
            return Err("the run is paused");
        }
        if run.account_limit_pause.is_some() {
            return Err("the run is waiting for its account");
        }
        let end = run.natural_end.ok_or("the run has no natural end")?;
        if !matches!(end.stop, None | Some(RunFinishReason::Completed)) {
            return Err("the run's natural end has a limiting stop");
        }
        if !end.extendable {
            return Err("the run's natural end is not extendable");
        }
        // The loop decides which raw provider tokens under Other are failures. That list can
        // change without making an already written chat unreadable to a different reader.
        if !run
            .last_finish_reason
            .is_some_and(|reason| reason.is_natural_end(None))
        {
            return Err("the last step did not record Stop or Other");
        }
        if let Some(batch) = &run.open_batch {
            if batch
                .calls
                .iter()
                .any(|call| call.held.is_some() && call.terminal.is_none())
            {
                return Err("a provider still holds a call");
            }
            return Err("the run has an open tool batch");
        }
        if !run.unknown.is_empty() {
            return Err("the run has unknown tool outcomes");
        }
        if !run.pending_steers.is_empty() {
            return Err("the run has pending steers");
        }
        if !start.steers.is_empty() {
            return Err("the answer-check step would place steers");
        }
        if run.resolution() != Resolution::Idle(RunFinishReason::Completed) {
            return Err("the run does not resolve as idle and completed");
        }
        if run.answer_check_step.is_some() {
            return Err("the run already has an answer-check step");
        }
        if run.completed_steps == 0 {
            return Err("the run has no completed step");
        }
        let next = run
            .completed_steps
            .checked_add(1)
            .ok_or("the next step number overflows")?;
        if start.step_id != next {
            return Err("the answer-check step is not the next step");
        }
        Ok(())
    }
}

pub(super) fn validate_checkpoint(run: &Run) -> Result<(), DecodeError> {
    // Compare the preceding step to the completed count without overflowing that count.
    if run
        .answer_check_step
        .is_some_and(|step| run.seeded || step < 2 || step - 1 > run.completed_steps)
    {
        return Err(DecodeError::new(
            "Run.answer_check_step",
            DecodeErrorKind::BadValue("must be in 2..=completed_steps + 1 on an unseeded run"),
        ));
    }
    Ok(())
}
