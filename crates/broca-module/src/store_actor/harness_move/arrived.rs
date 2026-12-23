//! Aborting a move in the session that it brought the chat to.

use broca_session_loop::Writer as _;
use broca_session_store::backend::SessionBackend;

use super::{unavailable, StoreActor};
use crate::actor::ReleaseOutcome;
use crate::harness_move::{MoveAnswer, MoveCaller, MoveRefusal};

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Gives this session up when the move `move_id` brought its chat here and the chat hasn't
    /// gone on in it. Does nothing when another move did, or none.
    ///
    /// Giving it up is its release: one record, after which the session takes no message. A
    /// module that ends before the session is deleted deletes it at its next start, or when it
    /// is asked again.
    pub(super) async fn drop_arrived(
        &mut self,
        move_id: &str,
        caller: &MoveCaller,
    ) -> Result<MoveAnswer, MoveRefusal> {
        if self.session.operations().imported_ids.is_none() {
            return Ok(MoveAnswer::Aborted);
        }
        let receipt = self.session.import_receipt().await;
        let receipt = receipt
            .map_err(|error| unavailable("the session's import could not be read", error))?;
        if receipt.and_then(|receipt| receipt.move_id).as_deref() != Some(move_id) {
            return Ok(MoveAnswer::Aborted);
        }
        if self.goes_on() {
            return Err(MoveRefusal::Started);
        }
        if self.session.operations().harness_freeze.is_some() {
            // The chat is already on its way from here to somewhere else.
            return Err(MoveRefusal::Conflict);
        }
        let released = self.release(caller.principal.clone(), &caller.scope, None);
        match Box::pin(released).await {
            Ok(()) => Ok(MoveAnswer::Dropped),
            Err(ReleaseOutcome::NotOwner(_) | ReleaseOutcome::Unowned) => {
                Err(MoveRefusal::NotPermitted)
            }
            Err(outcome) => Err(unavailable("the session could not be given up", outcome)),
        }
    }

    /// Whether this session has taken a message since its chat was brought here. One that waits
    /// counts as well: it would be lost with the session.
    fn goes_on(&self) -> bool {
        let operations = self.session.operations();
        let only_imported = operations.owner.episodes == 1
            && operations
                .run
                .as_ref()
                .and_then(|run| run.start.as_ref())
                .is_some_and(|start| start.seeded == Some(true));
        !only_imported || !operations.queue.is_empty() || self.work_in_progress().is_some()
    }
}
