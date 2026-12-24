use super::*;
use crate::actor::LineageCmd;
use crate::harness_move::{check_caller, MoveAnswer, MoveCaller, MoveRefusal, MoveRequest};
use crate::sealed_history::offer::HarnessSwitch;

fn unavailable(error: OpenError) -> MoveRefusal {
    MoveRefusal::Unavailable(error.to_string())
}

impl LineageRegistry {
    /// Offers to move chats between harnesses from now on. The first call decides.
    pub fn offer_harness_switch(&self, switch: HarnessSwitch) {
        let _ = self.inner.harness_switch.set(switch);
    }

    /// The offer to move chats between harnesses, or `None` while there is none.
    pub fn harness_switch(&self) -> Option<&HarnessSwitch> {
        self.inner.harness_switch.get()
    }

    /// Freezes a session for a move to another harness, or aborts a move: lifts the freeze, or
    /// deletes the session that the move brought the chat to.
    pub async fn route_harness_move(
        &self,
        key: &LineageKey,
        caller: MoveCaller,
        request: MoveRequest,
    ) -> Result<MoveAnswer, MoveRefusal> {
        let (principal, scope) = (caller.principal.clone(), caller.scope.clone());
        let answer = self.ask_actor_to_move(key, caller, request).await?;
        if answer == MoveAnswer::Dropped {
            // The actor has recorded the release. This waits until the session is deleted, so
            // that the answer says that the older messages aren't needed here any more.
            let deleted = self.route_session_release(key, principal, &scope, None);
            deleted.await.map_err(unavailable)?;
        }
        Ok(answer)
    }

    async fn ask_actor_to_move(
        &self,
        key: &LineageKey,
        caller: MoveCaller,
        request: MoveRequest,
    ) -> Result<MoveAnswer, MoveRefusal> {
        loop {
            let handle = match self.actor_for(key).await {
                Ok(handle) => handle,
                Err(OpenError::SessionMoving { .. }) => {
                    return self.harness_move_while_cut(key, &caller, &request).await;
                }
                Err(OpenError::SessionLeft) => {
                    // Whether a session was left is its owner's business too.
                    let ownership = self.owner_ownership(key).await.map_err(unavailable)?;
                    check_caller(&ownership, &caller)?;
                    return Err(MoveRefusal::Left);
                }
                Err(OpenError::UnknownSession | OpenError::Expired { .. }) => {
                    return match request {
                        // Nothing of the move is here, so there is nothing to lift.
                        MoveRequest::Abort(_) => Ok(MoveAnswer::Aborted),
                        MoveRequest::Freeze(_) => Err(MoveRefusal::UnknownSession),
                    };
                }
                Err(error) => return Err(unavailable(error)),
            };
            let (reply, answer) = tokio::sync::oneshot::channel();
            let command = LineageCmd::HarnessMove {
                caller: caller.clone(),
                request: Box::new(request.clone()),
                reply,
            };
            if handle.send(command).await.is_err() {
                continue;
            }
            match answer.await {
                Ok(Some(answer)) => return answer,
                Ok(None) | Err(_) => continue,
            }
        }
    }

    /// Answers a request for a session that a move to another computer holds, from the session as
    /// stored: nobody may open it to write.
    async fn harness_move_while_cut(
        &self,
        key: &LineageKey,
        caller: &MoveCaller,
        request: &MoveRequest,
    ) -> Result<MoveAnswer, MoveRefusal> {
        let runtime = self.store_runtime().ok_or(MoveRefusal::UnknownSession)?;
        let view = runtime
            .current_view(key)
            .await
            .map_err(unavailable)?
            .ok_or(MoveRefusal::UnknownSession)?;
        let operations = &view.operations;
        let ownership = broca_session_loop::owner::ownership(&operations.owner).map_err(|error| {
            tracing::warn!(session = %key.session, %error, "read the owner of a session to move");
            MoveRefusal::Unavailable("the session's owner could not be read; try again".into())
        })?;
        check_caller(&ownership, caller)?;
        match request {
            // The session isn't frozen, so there is nothing of a harness move to lift.
            MoveRequest::Abort(_) if operations.harness_freeze.is_none() => Ok(MoveAnswer::Aborted),
            MoveRequest::Abort(_) | MoveRequest::Freeze(_) => Err(MoveRefusal::Conflict),
        }
    }
}
