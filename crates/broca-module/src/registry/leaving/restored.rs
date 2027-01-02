//! The coordinator's backup may predate a switch whose freeze is in the chat's own backup.
//! The coordinator asks about each current chat, not just ones it knows changed harnesses.

use super::*;
use broca_records::floor::{HARNESS_FREEZE_FEATURE, RESTORE_BOUNDARY_FEATURE};
use broca_session_store::head::Residence;
use broca_session_store::record::HarnessThawed;
use broca_session_store::session::{Session, SessionError};

fn unavailable(error: SessionError) -> SealedHistoryError {
    SealedHistoryError::Transient(format!(
        "the restored session couldn't be checked: {error:?}"
    ))
}

pub(super) async fn untouched(view: &StoredLocalView) -> Result<bool, SealedHistoryError> {
    unused_since_restore::<broca_session_store::backend::LocalBackend>(view).await
}

pub(crate) async fn unused_since_restore<B: broca_session_store::backend::SessionBackend>(
    view: &Session<B>,
) -> Result<bool, SealedHistoryError> {
    if !view
        .head()
        .features
        .iter()
        .any(|name| name == RESTORE_BOUNDARY_FEATURE)
    {
        return Ok(false);
    }
    // A restart can cut a thaw after the writer opens but before it writes HarnessThawed.
    // The writer's generation alone changes nothing about the chat, and neither does the payer
    // that is noted when its owner binds again. A gap between ledger records matters, though:
    // it can contain a newer transcript message.
    let unused =
        |record: &Record| matches!(record, Record::WriterOpened(_) | Record::BillingBinding(_));
    let tail = view
        .ledger_tail_until(|record| !unused(record))
        .await
        .map_err(unavailable)?;
    let mut next = view.next_seq();
    for (seq, record) in tail {
        if seq.checked_add(1) != Some(next) {
            return Ok(false);
        }
        if !unused(&record) {
            return Ok(matches!(record, Record::RestoreBoundary(_)));
        }
        next = seq;
    }
    Ok(false)
}

impl LineageRegistry {
    /// Only the freeze travels with a backup. A leave mark written here is always final.
    /// Never route a restore probe to the ordinary abort: that can discard a destination.
    pub(crate) async fn lift_restored_freeze(
        &self,
        key: &LineageKey,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        request: &crate::harness_move::AbortRequest,
    ) -> Result<bool, SealedHistoryError> {
        check_text("move_id", &request.move_id, MAX_MOVE_ID)?;
        check_text("request_key", &request.request_key, MAX_REQUEST_KEY)?;
        let Some(runtime) = self.store_runtime() else {
            return Ok(false);
        };
        let addr = SessionAddr(broca_core::session_addr(key));
        let Some(head) = runtime
            .stored_head_at(&addr)
            .map_err(SealedHistoryError::Transient)?
        else {
            return Ok(false);
        };
        // Most chats never changed harnesses. Don't load their log or open an actor.
        if principal.is_none()
            || !matches!(head.residence, Residence::Local(()))
            || ![HARNESS_FREEZE_FEATURE, RESTORE_BOUNDARY_FEATURE]
                .iter()
                .all(|feature| head.features.iter().any(|name| name == *feature))
        {
            return Ok(false);
        }
        let Some(before) = self
            .restored_source(&runtime, key, principal, scope)
            .await?
        else {
            return Ok(false);
        };
        let guard = self
            .lock_move_sessions_with_mode(std::slice::from_ref(key), false, CutLockMode::Leave)
            .await?;
        if guard.busy.iter().any(|(_, busy)| busy.is_some()) {
            return Ok(false);
        }
        let _lease = if guard.holds_tenure(key) {
            None
        } else {
            Some(self.try_recovery_lease(key).ok_or_else(|| {
                SealedHistoryError::Transient("the session is in use; try again".into())
            })?)
        };
        let Some(view) = self
            .restored_source(&runtime, key, principal, scope)
            .await?
        else {
            return Ok(false);
        };
        if view.head().incarnation != before.head().incarnation
            || view.next_seq() != before.next_seq()
        {
            return Ok(false);
        }
        let freeze = view
            .operations
            .harness_freeze
            .as_ref()
            .expect("checked restored source");
        if freeze.request_key() == request.request_key {
            return Err(SealedHistoryError::Move(MoveRefusal::KeyReused));
        }
        let thaw = Record::HarnessThawed(HarnessThawed {
            move_id: freeze.move_id().to_owned(),
            request_key: request.request_key.clone(),
        });
        let Some(class) = runtime.class_of(key)? else {
            return Ok(false);
        };
        let mut session = Box::pin(Session::load(
            runtime.backend(class),
            addr,
            &view.head().triple,
            runtime.deployment(),
        ))
        .await
        .map_err(unavailable)?;
        session.append(&[thaw], true).await.map_err(unavailable)?;
        session.close().await.map_err(unavailable)?;
        self.handle().drop_packages(key);
        Ok(true)
    }

    async fn restored_source(
        &self,
        runtime: &StoreRuntime,
        key: &LineageKey,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
    ) -> Result<Option<StoredLocalView>, SealedHistoryError> {
        match self.check_move(key, true) {
            Ok(()) => {}
            Err(
                OpenError::SessionLeft
                | OpenError::SessionMoving { .. }
                | OpenError::SessionMoved { .. }
                | OpenError::SessionArchived { .. },
            ) => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        let Some(view) = runtime.current_view(key).await? else {
            return Ok(None);
        };
        let ops = &view.operations;
        if ops.harness_freeze.is_none()
            || ops.released_at_ms.is_some()
            || !ops.queue.is_empty()
            || ops.owner.awaiting_import_admission()
            || crate::store_open::left::unfinished(ops).is_some()
            || !untouched(&view).await?
        {
            return Ok(None);
        }
        let owner = broca_session_loop::owner::ownership(&ops.owner).map_err(|_| {
            SealedHistoryError::Transient("the session's owner couldn't be read".into())
        })?;
        Ok(may_move(&owner, principal, scope).then_some(view))
    }
}
