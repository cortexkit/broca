//! What follows the repair of a session's damaged log: who is told of the work it ended, and
//! whether the session had already expired.
//!
//! A repair that may have lost records tells the model so in a message, which is the session's
//! newest record then, and a storage policy counts its days from the newest record. A session that
//! was due would look freshly used, so the rule that decides a deadline leaves that message out
//! where it has to (`crate::retention::store::session_deadline`). It reads only the records, so
//! every later check decides alike, also in the next process.

use super::*;
use crate::retention::store::{has_work, session_deadline};
use crate::retention::RetentionService;
use broca_session_store::record::Record;

impl StoreRuntime {
    /// Repairs the damaged log of the session `key`, kept in the root of `class`, and returns the
    /// deadline the session had before the repair when that has come at `now_ms`. Every later
    /// check finds that deadline too and refuses the session, and retention's next pass deletes
    /// it, as it does any other due session. Without `retention` nothing expires, and no deadline
    /// is looked for. The caller holds the session's lease.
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
        let told = self.send_states.is_some() || self.run_events.is_some();
        let tells = told && ended_work(&recovery);
        if retention.is_none() && !tells {
            return Ok(None);
        }
        let Some(view) = self.current_view_in(key, class, "expiry").await? else {
            return Ok(None);
        };
        if tells {
            self.tell_of_repair(key, &view).await;
        }
        if retention.is_none() {
            return Ok(None);
        }
        let deadline = self.deadline_before_repair(key, &view, &recovery).await?;
        Ok(deadline.filter(|deadline| *deadline <= now_ms))
    }

    /// Tells whoever waits for it of each run and queued send that the repair which left `view`
    /// ended. The repair is durable, so a failure here only leaves them to ask by themselves.
    async fn tell_of_repair(
        &self,
        key: &BindIdentity,
        view: &crate::store_read::StoredView<LocalBackend>,
    ) {
        let told = async {
            let mut ended = view.open_log_records().await?;
            ended.retain(|(_, record)| match record {
                Record::SendEnded(send) => send.by_repair(),
                Record::RunEnd(run) => run.by_repair(),
                _ => false,
            });
            if let Some(sink) = &self.run_events {
                let sink = Arc::clone(sink);
                crate::store_run_events::tell_repaired(view, key, sink, &ended).await?;
            }
            if let Some(sink) = &self.send_states {
                let sink = Arc::clone(sink);
                crate::store_send_states::tell_repaired(view, key, sink, &ended).await?;
            }
            Ok::<_, SessionError>(())
        };
        if let Err(error) = told.await {
            tracing::warn!(session = ?key, ?error,
                "a repair ended work of a session, but whoever waits for it could not be told");
        }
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
        if matches!(recovery, Recovery::Recovered(_)) {
            // The repair ended a run or a queued send it can't continue. Until then the session
            // had work, which keeps a storage policy or a release from making it due.
            let had_work = has_work(operations) || ended_work(recovery);
            let timed =
                operations.retention_policy.is_some() || operations.released_at_ms.is_some();
            if timed && had_work {
                return Ok(None);
            }
        }
        let records: Vec<(u64, Record)> = view.records_from(0).await?;
        // A frozen policy that no longer decodes expires nothing, as in every other check.
        Ok(session_deadline(&records, operations).unwrap_or(None))
    }
}

/// Whether the repair ended a run or a queued send.
fn ended_work(recovery: &Recovery) -> bool {
    matches!(recovery, Recovery::Recovered(recovered)
        if !recovered.interrupted_runs.is_empty() || !recovered.ended_sends.is_empty())
}
