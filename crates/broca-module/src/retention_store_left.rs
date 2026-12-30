//! Deleting a session that nothing here runs any more, on the request that released it: one that
//! was left, or its part, and the copy of one that moved to another computer or into an archive. No
//! policy or pass ever makes such a session due.

use super::*;
use crate::registry::OpenError;
use broca_records::move_fence::{self, left, Archived, Moved, Tombstone};
use broca_session_store::codec::hex;
use broca_session_store::head::{Head, Residence, SessionTriple};

/// Why nothing runs the session any more.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Unserved {
    Left,
    MovedAway,
}

/// Why a session wasn't deleted.
enum NotDeleted {
    /// A move began after the request was let in.
    Moving(OpenError),
    Failed(String),
}

impl From<String> for NotDeleted {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

impl From<&str> for NotDeleted {
    fn from(error: &str) -> Self {
        Self::Failed(error.into())
    }
}

/// What the head of a session that moved away says about the move, as its fence says it. `None`
/// for a session that is here.
fn finished_move(head: &Head) -> Option<Tombstone> {
    let lineage_id = hex(&head.session_id.0);
    match &head.residence {
        Residence::Moved(moved) => Some(Tombstone::Moved(Moved {
            cut_id: moved.cut_id.clone(),
            holder: moved.holder.clone(),
            lineage_id,
            holder_box: moved.holder_box.clone(),
        })),
        Residence::Archived(archived) => Some(Tombstone::Archived(Archived {
            cut_id: archived.cut_id.clone(),
            archive: archived.archive.clone(),
            lineage_id,
        })),
        _ => None,
    }
}

impl RetentionService {
    /// Deletes the session `key`, the incarnation `incarnation` of it that was left, as an
    /// expired session is deleted, and then its mark. The mark goes last: what a crash leaves in
    /// between is a mark without a session, which refuses nobody and which
    /// [`Self::finish_left_deletion`] removes. The caller has checked that nobody needs the
    /// session's messages and that none can begin to.
    pub(crate) async fn delete_left_session(
        &self,
        runtime: &StoreRuntime,
        key: &BindIdentity,
        incarnation: &str,
        now_ms: u64,
    ) -> Result<(), String> {
        self.delete_unserved(runtime, key, incarnation, Unserved::Left, now_ms)
            .await
            .map_err(|error| match error {
                NotDeleted::Moving(error) => error.to_string(),
                NotDeleted::Failed(error) => error,
            })
    }

    /// Deletes the copy of the session `key` that stayed here when it moved away, if it is still
    /// that of the incarnation `incarnation`, as an expired session is deleted. The fence that
    /// says where the session went stays, so the name is held at every step and afterwards. What
    /// a crash leaves is the whole copy, or files that no head names, which
    /// [`Self::finish_moved_deletion`] removes.
    pub(crate) async fn delete_moved_session(
        &self,
        runtime: &StoreRuntime,
        key: &BindIdentity,
        incarnation: &str,
        now_ms: u64,
    ) -> Result<(), OpenError> {
        self.delete_unserved(runtime, key, incarnation, Unserved::MovedAway, now_ms)
            .await
            .map_err(|error| match error {
                NotDeleted::Moving(error) => error,
                NotDeleted::Failed(error) => OpenError::Open(error),
            })
    }

    async fn delete_unserved(
        &self,
        runtime: &StoreRuntime,
        key: &BindIdentity,
        incarnation: &str,
        why: Unserved,
        now_ms: u64,
    ) -> Result<(), NotDeleted> {
        let state_root = runtime.state_root();
        let addr = SessionAddr(broca_core::session_addr(key));
        let slot = closed_view_load::acquire(&addr.0, "retention.left").await;
        let _lease = self.lease(key)?;
        let _deleting = Deleting::start(&self.store.deleting, key);
        let class = broca_records::session_storage::session_storage_class(state_root, &addr.0)
            .map_err(|error| error.to_string())?
            .ok_or("the session is gone")?;
        // Asked under the lease, which a move holds while it takes its hold.
        if runtime
            .part_held_by(&addr)
            .map_err(|error| error.to_string())?
            .is_some()
        {
            return Err("a move is copying the part; try again once it has ended".into());
        }
        // Read again under the lease: what is neither left nor moved away may be running.
        let head = runtime
            .stored_head_at(&addr)?
            .ok_or("the session is gone")?;
        let mark = runtime
            .left_mark(&addr)
            .map_err(|error| error.to_string())?;
        let moved = finished_move(&head);
        // Checks for an unfinished move again: one that brings the session back may have begun
        // while the request waited for the gate. This comes before the check of the head, which
        // such a move replaces.
        if moved.is_some() || why == Unserved::MovedAway {
            runtime
                .refuse_unfinished_move(key)
                .map_err(NotDeleted::Moving)?;
        }
        let still = match why {
            Unserved::Left => mark.as_ref().is_some_and(|m| m.incarnation == incarnation),
            Unserved::MovedAway => mark.is_none() && moved.is_some(),
        };
        if !still || hex(&head.incarnation.0) != incarnation {
            return Err("the session isn't the one that was left or moved away".into());
        }
        let backend = LocalBackend::for_state_root(class.store_root(state_root), state_root);
        let triple = crate::store_open::triple(key);
        let view = slot
            .load(Session::view_also_moved(
                &backend,
                addr.clone(),
                &triple,
                runtime.deployment(),
            ))
            .await
            .map_err(described)?;
        let records = view.records_from(0).await.map_err(described)?;
        // Another computer goes on with what a moved session still owes, and nobody does with what
        // an archived one or one that was left owes.
        if !matches!(moved, Some(Tombstone::Moved(_))) {
            self.export_owed_spend(runtime, class, key, &view, &records)
                .await?;
        }
        if let Some(moved) = &moved {
            // From here on the fence alone holds the name, so it goes first.
            move_fence::keep_moved(state_root, &runtime.moved_file(key), moved)
                .map_err(|error| error.to_string())?;
        }
        self.remove_read_session(
            runtime,
            &backend,
            class,
            &addr,
            key,
            &triple,
            &view,
            &records,
            view.position().version,
            now_ms,
            true,
        )
        .await?;
        match why {
            Unserved::Left => {
                left::remove_left(state_root, &addr.0).map_err(|error| error.to_string())?;
                tracing::info!(target: "retention", session = %addr.0,
                    "deleted a session that was left; nobody needs its messages any more");
            }
            Unserved::MovedAway => tracing::info!(target: "retention", session = %addr.0,
                "deleted the copy of a session that is held elsewhere; its name stays held"),
        }
        Ok(())
    }

    /// Writes what the session's runs spent to the usage export, as far as it still owes that. A
    /// run whose own records can't build its spend facts owes them forever, so it holds nothing up.
    /// One whose records or setup only couldn't be read this time fails the deletion.
    async fn export_owed_spend(
        &self,
        runtime: &StoreRuntime,
        class: StorageClass,
        key: &BindIdentity,
        view: &broca_session_store::session::SessionView<&LocalBackend>,
        records: &[(u64, Record)],
    ) -> Result<(), String> {
        use crate::store_billing::BillingFailure;
        let Some(billing) = runtime.billing() else {
            return Ok(());
        };
        let parts = runtime.parts_for(class, view.head().cipher());
        for run_id in &view.operations.billing_owed {
            match billing.insert(view, key, parts, run_id).await {
                Ok(()) => {}
                Err(BillingFailure::Unbillable(_)) if runtime.deployment().has_pending_keys() => {
                    return Err("a run's spend waits for a key to load".into());
                }
                Err(BillingFailure::Unbillable(error)) => {
                    tracing::warn!(target: "retention", session = %key.session, %run_id, %error,
                        "a run's spend can't be read from its records; the session is deleted without exporting it");
                }
                Err(BillingFailure::Failed(error)) => return Err(error),
            }
        }
        if !billing.insert_late_warms(view, key, parts, records).await {
            return Err("what a cache warm cost isn't exported yet".into());
        }
        Ok(())
    }

    /// Finishes what [`Self::delete_moved_session`] began at `key` when it stopped after the head
    /// was gone. A session that is still there, or that a move brings here, is left alone.
    pub(crate) fn finish_moved_deletion(
        &self,
        runtime: &StoreRuntime,
        key: &BindIdentity,
    ) -> Result<(), OpenError> {
        runtime.refuse_unfinished_move(key)?;
        let addr = SessionAddr(broca_core::session_addr(key));
        self.finish_files(runtime, &addr, key)
            .map(|_| ())
            .map_err(OpenError::Open)
    }

    /// Finishes what [`Self::delete_left_session`] began at `addr` when it stopped after the
    /// session's head was gone: removes the files left of the session, then its mark. With
    /// `incarnation`, only when the mark names that one. Answers whether there was a mark to
    /// remove. A session that is still there, or that can't be looked for, is left alone, and so is
    /// one that a move is bringing here, whose mark comes before its head, or that a move holds.
    pub(crate) fn finish_left_deletion(
        &self,
        runtime: &StoreRuntime,
        addr: &SessionAddr,
        incarnation: Option<&str>,
    ) -> Result<bool, String> {
        let state_root = runtime.state_root();
        let Some(mark) = left::read_left(state_root, &addr.0).map_err(|error| error.to_string())?
        else {
            return Ok(false);
        };
        if incarnation.is_some_and(|incarnation| mark.incarnation != incarnation)
            || runtime.stored_incarnation(addr)?.is_some()
        {
            return Ok(false);
        }
        let triple = SessionTriple {
            project_root: mark.triple.project_root.clone(),
            harness: mark.triple.harness.clone(),
            session: mark.triple.session.clone(),
        };
        let read = |cut: std::io::Result<Option<String>>| cut.map_err(|error| error.to_string());
        if read(runtime.part_arrives_with(addr, &triple))?.is_some()
            || read(runtime.part_held_by(addr))?.is_some()
        {
            return Ok(false);
        }
        // Under the lease of whoever could create a session here and leave it again.
        let key = BindIdentity::new(
            mark.triple.project_root,
            mark.triple.harness,
            mark.triple.session,
        );
        let Some(_lease) = self.finish_files(runtime, addr, &key)? else {
            return Ok(false);
        };
        left::remove_left(state_root, &addr.0).map_err(|error| error.to_string())?;
        Ok(true)
    }

    /// Removes what a deletion that a crash cut short left of the session `key` at `addr` after its
    /// head was gone: its files, and what says that it could come due or be recovered. The lease
    /// it was done under, or `None` when a session is there.
    fn finish_files(
        &self,
        runtime: &StoreRuntime,
        addr: &SessionAddr,
        key: &BindIdentity,
    ) -> Result<Option<Box<dyn broca_core::LeaseHandle>>, String> {
        let roots = StorageClass::ALL.map(|class| class.store_root(runtime.state_root()));
        for root in &roots {
            let backend = LocalBackend::for_state_root(root, runtime.state_root());
            if backend.deleted_head(addr).map_err(described)?.is_some() {
                self.finish_store_deletion(runtime, &backend, addr)?;
                if backend.deleted_head(addr).map_err(described)?.is_some() {
                    return Err("the session's remaining files are in use".into());
                }
            }
        }
        let lease = self.lease(key)?;
        if runtime.stored_incarnation(addr)?.is_some() {
            return Ok(None);
        }
        for root in &roots {
            marks::remove(root, addr).map_err(|error| error.to_string())?;
            crate::store_open::recovery_index::remove(root, addr)
                .map_err(|error| error.to_string())?;
        }
        Ok(Some(lease))
    }

    /// Finishes every deletion of a left session that a crash cut short, whether or not the
    /// request for it is repeated.
    pub(super) fn finish_left_deletions(&self, runtime: &StoreRuntime) {
        let marked = match left::left_addresses(runtime.state_root()) {
            Ok(marked) => marked,
            Err(error) => {
                tracing::warn!(target: "retention", %error, "the marks of left sessions can't be listed");
                return;
            }
        };
        for addr in marked.into_iter().map(SessionAddr) {
            if let Err(error) = self.finish_left_deletion(runtime, &addr, None) {
                tracing::warn!(target: "retention", session = %addr.0, %error,
                    "the mark of a deleted session is left to a later pass");
            }
        }
    }
}
