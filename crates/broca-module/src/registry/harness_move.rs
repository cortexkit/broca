use super::*;
use crate::actor::LineageCmd;
use crate::harness_move::{check_caller, MoveAnswer, MoveCaller, MoveRefusal, MoveRequest};

fn unavailable(error: OpenError) -> MoveRefusal {
    MoveRefusal::Unavailable(error.to_string())
}

impl LineageRegistry {
    /// Routes a request to freeze a session for a move to another harness, or to lift the freeze,
    /// through the session's actor.
    pub async fn route_harness_move(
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
                Err(OpenError::UnknownSession) => {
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
