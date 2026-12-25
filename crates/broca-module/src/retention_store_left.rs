//! Deleting a session that was left, on the request that released it or its part. No policy or
//! pass ever makes such a session due.

use super::*;
use broca_records::move_fence::left;
use broca_session_store::head::SessionTriple;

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
        // Read again under the lease: what isn't marked as left may be running.
        if runtime
            .left_mark(&addr)
            .map_err(|error| error.to_string())?
            .is_none_or(|mark| mark.incarnation != incarnation)
        {
            return Err("the session isn't the one that was left".into());
        }
        let backend = LocalBackend::for_state_root(class.store_root(state_root), state_root);
        let triple = crate::store_open::triple(key);
        let deployment = runtime.deployment();
        let position = Session::stored_position(&backend, &addr, deployment)
            .await
            .map_err(described)?
            .ok_or("the session is gone")?;
        let view = slot
            .load(Session::view_at(
                &backend,
                addr.clone(),
                &triple,
                deployment,
                &position,
            ))
            .await
            .map_err(described)?;
        let records = view.records_from(0).await.map_err(described)?;
        self.remove_read_session(
            runtime,
            &backend,
            class,
            &addr,
            key,
            &triple,
            &view,
            &records,
            position.version,
            now_ms,
            true,
        )
        .await?;
        left::remove_left(state_root, &addr.0).map_err(|error| error.to_string())?;
        tracing::info!(target: "retention", session = %addr.0,
            "deleted a session that was left; nobody needs its messages any more");
        Ok(())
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
        for class in StorageClass::ALL {
            let root = class.store_root(state_root);
            let backend = LocalBackend::for_state_root(&root, state_root);
            if backend.deleted_head(addr).map_err(described)?.is_some() {
                self.finish_store_deletion(runtime, &backend, addr)?;
                if backend.deleted_head(addr).map_err(described)?.is_some() {
                    return Err("the session's remaining files are in use".into());
                }
            }
        }
        // Under the lease of whoever could create a session here and leave it again.
        let key = BindIdentity::new(
            mark.triple.project_root,
            mark.triple.harness,
            mark.triple.session,
        );
        let _lease = self.lease(&key)?;
        if runtime.stored_incarnation(addr)?.is_some() {
            return Ok(false);
        }
        for class in StorageClass::ALL {
            let root = class.store_root(state_root);
            marks::remove(&root, addr).map_err(|error| error.to_string())?;
            crate::store_open::recovery_index::remove(&root, addr)
                .map_err(|error| error.to_string())?;
        }
        left::remove_left(state_root, &addr.0).map_err(|error| error.to_string())?;
        Ok(true)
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
