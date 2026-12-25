//! A pass over a session whose log a power cut damaged. Nothing can be decided from such a log, so
//! the pass repairs it, as an open would: a session nobody opens again would otherwise stay on
//! disk for ever, with a warning at each pass.

use super::*;

impl RetentionService {
    /// Whether a pass is repairing the damaged log of the session `key` now, while holding its
    /// lease. An open that finds the lease held waits for that.
    pub(crate) fn store_repair_in_flight(&self, key: &BindIdentity) -> bool {
        self.store
            .repairing
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(key)
    }

    /// Repairs the damaged session `key` at `addr` in the root of `class`, which `backend` reads,
    /// when its lease is free, and deletes it when it was due at or before `now_ms`. Returns who
    /// it was when it was deleted.
    pub(super) async fn repair_then_expire(
        &self,
        runtime: &StoreRuntime,
        backend: &LocalBackend,
        class: StorageClass,
        addr: &SessionAddr,
        key: BindIdentity,
        now_ms: u64,
    ) -> Result<Option<BindIdentity>, String> {
        // Marked for as long as the lease is held: an open that finds the lease held without the
        // mark is refused.
        let _repairing = Deleting::start(&self.store.repairing, &key);
        let Ok(_lease) = self.lease(&key) else {
            // Whoever holds it is opening or repairing the session.
            return Ok(None);
        };
        let repair = runtime.repair_and_decide(&key, class, now_ms, Some(self));
        let repaired = Box::pin(repair).await;
        let due = match repaired {
            Ok(due) => due,
            // It was deleted since the pass read it.
            Err(SessionError::Missing) => None,
            Err(error) => return Err(self.unreadable_store_session(addr, error)),
        };
        if due.is_none() {
            return Ok(None);
        }
        let triple = crate::store_open::triple(&key);
        let deleted = self
            .delete_expired_store_session(
                runtime, backend, class, addr, &key, &triple, now_ms, None,
            )
            .await?;
        Ok(deleted.then_some(key))
    }

    /// Keeps `deadline`, which has come, as the one the session at `addr` had before the repair
    /// that left it at `position`.
    pub(crate) fn keep_repaired_deadline(&self, addr: &str, position: Position, deadline: u64) {
        self.store
            .repaired
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(addr.to_owned(), (position, deadline));
    }

    /// The deadline the session at `addr` had before the repair that left it at `position`, when
    /// it had already come then.
    pub(super) fn repaired_deadline(&self, addr: &str, position: &Position) -> Option<u64> {
        self.store
            .repaired
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(addr)
            .filter(|(at, _)| at == position)
            .map(|(_, deadline)| *deadline)
    }

    pub(super) fn forget_repaired_deadline(&self, addr: &str) {
        self.store
            .repaired
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(addr);
    }
}
