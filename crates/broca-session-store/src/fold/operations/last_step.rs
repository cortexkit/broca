//! What the run's last step says about how the run goes on, kept only in memory: that it met a stop
//! condition, or that its tool batch gave up the run's scope. Either way the run only ends.

use super::Run;
use crate::record::Record;

/// Whether an outcome's reason says that the run's own scope is gone, so that the call wasn't
/// sent. The same codes as `broca_core::tool_plane::scope_has_ended`, which this crate can't use.
pub fn scope_has_ended(reason: &str) -> bool {
    matches!(
        reason,
        "scope_ended" | "scope_not_live" | "scope_parent_ended"
    )
}

impl Run {
    /// Folds `record`'s part in [`Run::stop_met`] and [`Run::scope_given_up`].
    ///
    /// A call that wasn't sent because the run's scope was gone for good records that as its
    /// outcome's reason. A refusal that came from the call's provider has a detail beside its
    /// reason, and a call that was sent before its route closed has another reason.
    pub(super) fn fold_last_step(&mut self, record: &Record) {
        match record {
            Record::StepStart(start) if start.run_id == self.run_id => {
                self.stop_met = false;
                self.scope_given_up = false;
            }
            Record::StepEnd(step) if step.run_id == self.run_id => {
                self.stop_met = step.stop_met == Some(true) && step.call_count > 0;
                self.scope_given_up = false;
            }
            Record::RunEnd(_) => {
                self.stop_met = false;
                self.scope_given_up = false;
            }
            Record::ToolOutcome(outcome)
                if outcome.run_id == self.run_id
                    && outcome.detail.is_none()
                    && outcome.reason.as_deref().is_some_and(scope_has_ended)
                    && self
                        .start
                        .as_ref()
                        .is_some_and(|start| start.scope.is_some()) =>
            {
                self.scope_given_up = true;
            }
            _ => {}
        }
    }
}
