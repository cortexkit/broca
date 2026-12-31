use std::sync::Arc;

use super::{CallState, FoldError, OpenBatch, Operations, Run};
use crate::codec::{DecodeError, DecodeErrorKind};
use crate::record::{validate_held_result, HarnessHeldResult, Record, ToolHeld, ToolOutcome};

pub(super) fn matches_hold(held: &ToolHeld, saved: &HarnessHeldResult) -> bool {
    held.batch_id == saved.batch_id
        && held.tool_call_id == saved.tool_call_id
        && held.module == saved.module
        && held.call_key == saved.call_key
}

/// A terminal ends the call its saved result answers only if it names the same run, batch and
/// call key.
pub(super) fn check_terminal(
    saved: &HarnessHeldResult,
    outcome: &ToolOutcome,
) -> Result<(), FoldError> {
    if saved.run_id != outcome.run_id
        || saved.batch_id != outcome.batch_id
        || outcome
            .call_key
            .as_ref()
            .is_some_and(|key| key != &saved.call_key)
    {
        return Err(FoldError::HarnessHeldResult(
            "the terminal does not match the saved call",
        ));
    }
    Ok(())
}

impl OpenBatch {
    fn check_saved_held_result(
        &self,
        position: usize,
        saved: &HarnessHeldResult,
    ) -> Result<(), &'static str> {
        let call = &self.calls[position];
        if self.batch_id != saved.batch_id {
            return Err("the saved result names a different batch");
        }
        if call.id != saved.tool_call_id || self.state(position) != CallState::ProviderHeld {
            return Err("the saved result does not name a nonterminal held call");
        }
        if !call
            .held_reply
            .as_ref()
            .is_some_and(|held| matches_hold(held, saved) && call.held == Some(held.sequential))
            || call.key.as_ref().is_some_and(|key| key != &saved.call_key)
        {
            return Err("the saved result does not match the held reply");
        }
        Ok(())
    }
}

impl Run {
    pub(super) fn validate_saved_held_results(&self) -> Result<(), DecodeError> {
        let Some(batch) = self.open_batch.as_ref() else {
            return Ok(());
        };
        let invalid =
            |why| DecodeError::new("Call.saved_held_result", DecodeErrorKind::BadValue(why));
        for (position, call) in batch.calls.iter().enumerate() {
            let Some(saved) = &call.saved_held_result else {
                continue;
            };
            // Thawing or lifting a session hold does not settle a saved result.
            if self.finished.is_some() || self.run_id != saved.run_id {
                return Err(invalid("the saved result does not name an unfinished run"));
            }
            batch
                .check_saved_held_result(position, saved)
                .map_err(invalid)?;
        }
        Ok(())
    }
}

impl Operations {
    pub(super) fn fold_harness_held_result(
        &mut self,
        saved: &Arc<HarnessHeldResult>,
    ) -> Result<(), FoldError> {
        let hold_on = self.session_hold().is_some_and(|hold| hold.on);
        if !hold_on {
            if self.harness_freeze.is_none() {
                return Err(FoldError::HarnessHeldResult(
                    "the session is neither frozen nor on hold",
                ));
            }
            if !saved.media.is_empty() {
                return Err(FoldError::HarnessHeldResult(
                    "saving media requires an active session hold",
                ));
            }
        }
        validate_held_result(saved).map_err(|error| {
            let DecodeErrorKind::BadValue(why) = error.kind else {
                return FoldError::HarnessHeldResult("the saved result is invalid");
            };
            FoldError::HarnessHeldResult(why)
        })?;
        let batch = self
            .run
            .as_mut()
            .filter(|run| run.finished.is_none() && run.run_id == saved.run_id)
            .ok_or(FoldError::HarnessHeldResult(
                "the saved result does not name an unfinished run",
            ))?
            .open_batch
            .as_mut()
            .ok_or(FoldError::HarnessHeldResult("there is no open tool batch"))?;
        // A model can repeat a call ID within a batch. Only the first copy can have been sent.
        let position = batch
            .calls
            .iter()
            .position(|call| call.id == saved.tool_call_id)
            .ok_or(FoldError::HarnessHeldResult(
                "the saved call is not in the open batch",
            ))?;
        batch
            .check_saved_held_result(position, saved)
            .map_err(FoldError::HarnessHeldResult)?;
        let call = &mut batch.calls[position];
        if call.saved_held_result.is_some() {
            return Err(FoldError::HarnessHeldResult(
                "the held call already has a saved result",
            ));
        }
        call.saved_held_result = Some(Arc::clone(saved));
        Ok(())
    }

    pub(super) fn check_saved_result_transition(&self, record: &Record) -> Result<(), FoldError> {
        let drops_batch = match record {
            Record::RunStart(_) | Record::RunEnd(_) => true,
            Record::StepEnd(step) => {
                step.stopped != Some(true) && step.budget_finalize == Some(true)
            }
            _ => false,
        };
        if drops_batch
            && self
                .run
                .as_ref()
                .and_then(|run| run.open_batch.as_ref())
                .is_some_and(|batch| {
                    batch
                        .calls
                        .iter()
                        .any(|call| call.saved_held_result.is_some())
                })
        {
            return Err(FoldError::HarnessHeldResult(
                "the run cannot leave a saved call without a terminal",
            ));
        }
        Ok(())
    }
}
