//! Deleting the copy that a session leaves here when it moves to another computer or into an
//! archive.
//!
//! The copy is hidden behind the session's move fence. Nothing needs it, but nothing deletes it
//! either until the chat is given up for good: then `session.release` does. The fence outlives the
//! copy, so the name stays held and no session can begin at it. Only a move back or a restore
//! clears it.

use std::sync::Arc;

use broca_protocol::{BindPrincipal, SendScope};
use broca_session_store::backend::SessionAddr;
use broca_session_store::codec::hex;
use broca_session_store::session::{Session, SessionError};
use cortexkit_role_llm_runner::session_retention::{ReleaseExpect, ReleaseState};

use super::leaving::not_first_sender;
use super::{LineageKey, LineageRegistry, OpenError};
use crate::actor::ReleaseOutcome;
use crate::closed_view_load;
use crate::store_open::{triple, view_error, StoreRuntime};
use crate::store_read::{StoredLocalView, StoredView};

/// What is here of a session whose fence says that it moved away.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Here {
    Nothing,
    /// The copy that stayed, whose head says the same.
    Copy,
    /// A session whose head doesn't say that it moved. Nothing proves that it is only a copy.
    Session,
}

fn here(runtime: &StoreRuntime, key: &LineageKey) -> Result<Here, OpenError> {
    use broca_session_store::head::Residence;
    let addr = SessionAddr(broca_core::session_addr(key));
    let head = runtime.stored_head_at(&addr).map_err(OpenError::Open)?;
    Ok(match head.map(|head| head.residence) {
        None => Here::Nothing,
        Some(Residence::Moved(_) | Residence::Archived(_)) => Here::Copy,
        Some(_) => Here::Session,
    })
}

/// Who made the first send of the session that `view` holds.
pub(super) fn first_principal(view: &StoredLocalView) -> Result<Option<BindPrincipal>, OpenError> {
    if crate::store_authorization::owner_lost(view) {
        return Err(OpenError::Open(
            crate::store_authorization::OWNER_UNKNOWN.into(),
        ));
    }
    let first = view.operations.owner.first_principal.clone();
    first
        .map(serde_json::from_value)
        .transpose()
        .map_err(|error| OpenError::Open(error.to_string()))
}

impl LineageRegistry {
    /// Whether `session.release` may look at the session `key` at all: also when it was left or
    /// has moved away, but not while a move is taking it away or bringing it back.
    pub(crate) fn check_release(&self, key: &LineageKey) -> Result<(), OpenError> {
        match self.check_move(key, true) {
            // A directory pending deletion can fail a head lookup instead of appearing absent.
            // Let release answer only if retention can establish that no live head remains.
            Err(OpenError::Open(_)) if self.policy_deleted_without_head(key) => Ok(()),
            // The release itself decides whether a session that was left may go.
            Err(OpenError::SessionLeft) => Ok(()),
            Err(moved @ (OpenError::SessionMoved { .. } | OpenError::SessionArchived { .. })) => {
                let Some(runtime) = self.store_runtime() else {
                    return Err(moved);
                };
                runtime.refuse_unfinished_move(key)?;
                // Refuses while the key the copy is locked with hasn't loaded.
                self.store_holding(key)?;
                match here(&runtime, key)? {
                    Here::Nothing | Here::Copy => Ok(()),
                    Here::Session => Err(moved),
                }
            }
            result => result,
        }
    }

    /// Answers `session.release` for a session that moved to another computer or into an archive,
    /// or `None` for any other session. Its first sender deletes the copy that was kept here; a
    /// repeat finishes that deletion when it was cut short, and answers `absent`.
    pub(super) async fn release_moved(
        &self,
        key: &LineageKey,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        expect: Option<&ReleaseExpect>,
    ) -> Result<Option<ReleaseOutcome>, OpenError> {
        let Some(runtime) = self.store_runtime() else {
            return Ok(None);
        };
        match self.check_move(key, false) {
            Err(OpenError::SessionMoved { .. } | OpenError::SessionArchived { .. }) => {}
            // Whether it moved away can't be told, unless no session is left to ask about.
            Err(error @ OpenError::Open(_)) if !self.policy_deleted_without_head(key) => {
                return Err(error);
            }
            _ => return Ok(None),
        }
        // A caller inside broca comes here without the checks of a request. When only the fence
        // says that the session moved and its head doesn't, the rest of this would find no copy to
        // delete and answer `absent`, although the session is here.
        self.check_release(key)?;
        let retention = self
            .handle()
            .retention_service()
            .ok_or_else(|| OpenError::Open("this module deletes no sessions".into()))?;
        let Some(view) = self.moved_view(&runtime, key).await? else {
            retention.finish_moved_deletion(&runtime, key)?;
            return Ok(Some(ReleaseOutcome::Released(ReleaseState::absent())));
        };
        if let Some(refusal) = not_first_sender(first_principal(&view)?, principal) {
            return Ok(Some(refusal));
        }
        let incarnation = hex(&view.head().incarnation.0);
        if let Some(expect) = expect {
            let changed = self
                .changed_revision(&runtime, key, Some(view), (principal, scope), expect)
                .await?;
            if let Some(head) = changed {
                return Ok(Some(ReleaseOutcome::RevisionChanged(head)));
            }
        }
        // Keeps a move from starting while the copy goes.
        let gate = self.cut_gate(key).lock_owned().await;
        let deleted = retention
            .delete_moved_session(&runtime, key, &incarnation, self.now_ms())
            .await;
        drop(gate);
        deleted?;
        Ok(Some(ReleaseOutcome::Released(ReleaseState::deleted())))
    }

    /// The copy kept here of the session `key`, when it moved to another computer or into an
    /// archive. It is read for its release alone, and kept in no cache.
    pub(super) async fn moved_view(
        &self,
        runtime: &StoreRuntime,
        key: &LineageKey,
    ) -> Result<Option<StoredLocalView>, OpenError> {
        let addr = SessionAddr(broca_core::session_addr(key));
        let Some(class) = runtime.class_of(key)? else {
            return Ok(None);
        };
        if here(runtime, key)? != Here::Copy {
            return Ok(None);
        }
        let triple = triple(key);
        let read = Session::view_also_moved(
            runtime.class_backend(class),
            addr.clone(),
            &triple,
            runtime.deployment(),
        );
        match closed_view_load::load(&addr.0, "session.release", read).await {
            Ok(view) => {
                let position = view.position();
                Ok(Some(Arc::new(StoredView::lazy(
                    Box::new(view),
                    position,
                    None,
                ))))
            }
            Err(SessionError::Missing) => Ok(None),
            Err(error) => Err(view_error(key, error)),
        }
    }
}
