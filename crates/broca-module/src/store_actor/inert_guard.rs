use broca_session_loop::inert::{dispatch, has_marked_send, held_run, MarkedRun};
use broca_session_loop::Finished;
use broca_session_store::fold::operations::{Operations, Run};

use super::*;

#[cfg(test)]
mod queue_tests;
#[cfg(test)]
mod tests;

pub(super) fn may_prepare_stop(run: &Run) -> bool {
    run.finished.is_none()
        && (run.paused.is_some() || held_run(run) || run.pending_prepaid_admission_id().is_some())
}

/// A warm sends on behalf of the latest run. Unlike resume, warming stays disallowed even
/// after that run finishes if its start carried `refuse_spend_limit`.
pub(crate) fn blocks_warm(operations: &Operations) -> bool {
    dispatch(operations).blocks_resume(false)
        || operations
            .run
            .as_ref()
            .and_then(|run| run.start.as_ref())
            .is_some_and(|start| start.refuse_spend_limit == Some(true))
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Blocks regular dispatch, including on a marked run that now owes a cancellation.
    /// Such a run may only take the separate, already-cancelled close-out path.
    pub(super) fn inert_run(&self) -> bool {
        dispatch(self.session.operations()).blocks_resume(false)
    }

    pub(super) fn marked_run_owes_end(&self) -> bool {
        dispatch(self.session.operations()).marked_run() == Some(MarkedRun::Ending)
    }

    pub(super) fn blocks_latest_warm(&self) -> bool {
        let operations = self.session.operations();
        blocks_warm(operations)
            || self.marked_cancelled_run.as_ref().is_some_and(|id| {
                operations
                    .run
                    .as_ref()
                    .is_some_and(|run| run.run_id == id.0)
            })
    }

    pub(super) fn inert_send(&self, id: &str) -> bool {
        has_marked_send(self.session.operations(), id)
    }

    /// A retry can get a pending reply for a send with `refuse_spend_limit`, but that reply
    /// cannot trigger dispatch or cancellation.
    pub(super) fn ordinary_pending(&self, answer: &SendOutcome) -> bool {
        matches!(answer, SendOutcome::Pending { submission_id, .. } if !self.inert_send(&submission_id.0))
    }

    pub(super) async fn verified_ordinary_pending(&self, answer: &SendOutcome) -> bool {
        let SendOutcome::Pending { submission_id, .. } = answer else {
            return false;
        };
        match self.pending(submission_id) {
            Some(pending) => self.pending_original(pending).await.allows_action(),
            None => false,
        }
    }

    pub(super) fn park_refused_resume(&mut self, result: &Result<Finished, StoreRunError>) -> bool {
        if matches!(
            result,
            Err(StoreRunError::Loop(broca_session_loop::LoopError::Held))
        ) {
            self.finish_restart_waiters(Ok(RestartRecovery::NotResumed));
            return true;
        }
        false
    }
}
