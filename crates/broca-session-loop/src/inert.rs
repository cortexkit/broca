//! Dispatch restrictions from the recorded run and queue, shared by reads and the writer.

use broca_protocol::PauseReason;
use broca_session_store::fold::operations::{Operations, Pending, Resolution, Run};
use broca_session_store::record::Record;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MarkedRun {
    Held,
    Ending,
}

/// A view of the restrictions, without consulting history, parts, dependencies or a clock.
pub struct Dispatch<'a> {
    operations: &'a Operations,
}

pub fn dispatch(operations: &Operations) -> Dispatch<'_> {
    Dispatch { operations }
}

pub fn marked_send(pending: &Pending) -> bool {
    blocks_send(pending.refuse_spend_limit)
}

pub fn blocks_send(refuse_spend_limit: Option<bool>) -> bool {
    refuse_spend_limit == Some(true) && !crate::spend_refuse::ends_at_spend_limit()
}

pub fn held_run(run: &Run) -> bool {
    use crate::account_move::paid;
    paid::requires_disabled_spending_policy(run)
        || (run.is_marked()
            && run.pending_prepaid_admission_id().is_some()
            && !paid::recovery_enabled(run))
}

pub fn guarded_send(pending: &Pending) -> bool {
    marked_send(pending) || pending.selected_turn == Some(true)
}

/// Only current records prove that a send is ordinary. A guarded duplicate takes precedence.
pub fn guarded_or_missing<'a>(records: impl IntoIterator<Item = &'a Record>) -> bool {
    let mut found = false;
    for record in records {
        if let Record::QueuedSend(send) = record {
            if send.is_selected_turn() || blocks_send(send.refuse_spend_limit) {
                return true;
            }
            found = true;
        }
    }
    !found
}

pub fn has_marked_send(operations: &Operations, submission_id: &str) -> bool {
    operations.marked_send_count != 0
        && operations
            .queue
            .iter()
            .any(|pending| pending.submission_id == submission_id && marked_send(pending))
}

/// A send that this build cannot start does not block ordinary deliveries at a boundary.
pub fn meets_boundary(pending: &Pending, run_id: &str) -> bool {
    !guarded_send(pending) && pending.meets_boundaries_of(run_id)
}

pub fn starts_a_run(pending: &Pending) -> bool {
    !pending.waits_for_run.unwrap_or(false)
}

/// Whether this run may be ended by a verified ordinary interrupt, without a recorded Stop.
pub fn interruptible(operations: &Operations) -> bool {
    operations.run.as_ref().is_some_and(|run| {
        run.finished.is_none()
            && run.cancel.is_none()
            && (run.paused.is_some() || held_run(run))
            && !crate::freeze::keeps_run(operations)
            && run.paused != Some(PauseReason::ToolHeld)
            && !matches!(run.resolution(), Resolution::ProviderHeld(calls) if !calls.is_empty())
    })
}

impl Dispatch<'_> {
    pub fn marked_run(&self) -> Option<MarkedRun> {
        let run = self.operations.run.as_ref().filter(|run| held_run(run))?;
        Some(if run.cancel.is_some() {
            MarkedRun::Ending
        } else {
            MarkedRun::Held
        })
    }

    /// Only the first starter can start an idle run. A held starter or one waiting on the
    /// vault does not start on its own; a held send that can only join is not a starter.
    pub fn queue_owes_start(&self) -> bool {
        self.marked_run().is_none()
            && self
                .operations
                .queue
                .iter()
                .find(|pending| starts_a_run(pending))
                .is_some_and(|pending| !guarded_send(pending) && pending.vault_wait().is_none())
    }

    pub fn blocks_resume(&self, cancelled: bool) -> bool {
        !cancelled && self.operations.run.as_ref().is_some_and(held_run)
    }
}
