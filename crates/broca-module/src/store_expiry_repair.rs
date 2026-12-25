//! Whether a session whose log had to be repaired had already expired.
//!
//! A repair that may have lost records tells the model so in a message, and it writes that message
//! and the results of calls it can't account for at the time of the repair. They are the session's
//! newest records then, and a storage policy counts its days from the newest record. A session that
//! was due would therefore look freshly used once it is repaired, and would take messages for its
//! whole time again.

use super::*;
use crate::retention::store::{has_work, session_deadline};
use crate::retention::RetentionService;
use broca_session_store::record::Record;

impl StoreRuntime {
    /// Repairs the damaged log of the session `key`, kept in the root of `class`, and returns the
    /// deadline the session had before the repair when that has come at `now_ms`. `retention` keeps
    /// such a deadline for as long as nothing more is written to the session, so every later check
    /// refuses it and retention's next pass deletes it, as it does any other due session. Without
    /// retention nothing expires, and no deadline is looked for. The caller holds the session's
    /// lease.
    pub(crate) async fn repair_and_decide(
        &self,
        key: &BindIdentity,
        class: StorageClass,
        now_ms: u64,
        retention: Option<&RetentionService>,
    ) -> Result<Option<u64>, SessionError> {
        let addr = broca_core::session_addr(key);
        let repair = Box::pin(self.repair_log(key, class));
        let recovery = closed_view_load::writer_load(&addr, repair).await?;
        let Some(retention) = retention else {
            return Ok(None);
        };
        let Some(view) = self.current_view_in(key, class, "expiry").await? else {
            return Ok(None);
        };
        let due = self
            .deadline_before_repair(key, &view, &recovery)
            .await?
            .filter(|deadline| *deadline <= now_ms);
        if let Some(deadline) = due {
            retention.keep_repaired_deadline(&addr, view.position(), deadline);
        }
        Ok(due)
    }

    /// The deadline the session read as `view` had before the repair `recovery`, from the records
    /// the damage left.
    async fn deadline_before_repair(
        &self,
        key: &BindIdentity,
        view: &crate::store_read::StoredView<LocalBackend>,
        recovery: &Recovery,
    ) -> Result<Option<u64>, SessionError> {
        if self.keeps_off(&SessionAddr(broca_core::session_addr(key))) {
            return Ok(None);
        }
        let operations = &view.operations;
        if super::expiry::without_retention(operations) {
            return Ok(None);
        }
        let mut records: Vec<(u64, Record)> = view.records_from(0).await?;
        if let Recovery::Recovered(recovered) = recovery {
            records.retain(|(seq, _)| *seq <= recovered.removed_through);
            // The repair ended a run or a queued send it can't continue. Until then the session
            // had work, which keeps a storage policy or a release from making it due.
            let had_work = has_work(operations)
                || !recovered.interrupted_runs.is_empty()
                || !recovered.ended_sends.is_empty();
            let timed =
                operations.retention_policy.is_some() || operations.released_at_ms.is_some();
            if timed && had_work {
                return Ok(None);
            }
        }
        // A frozen policy that no longer decodes expires nothing, as in every other check.
        Ok(session_deadline(&records, operations).unwrap_or(None))
    }
}
