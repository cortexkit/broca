//! An append observer sends durable records to a task that derives attempt facts and writes them
//! to SQLite without holding up the session writer.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use broca_core::billing::attempt::StepAttemptBilling;
use broca_diagnostics::{spawn_blocking, JobKind};
use broca_protocol::BindIdentity;
use broca_session_loop::billing::{attempt_at, session_records, BillingInput};
use broca_session_loop::parts::SharedParts;
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::Record;
use broca_session_store::session::{Appended, Session};
use tokio::sync::mpsc;

use super::StoreBilling;

type Batch = Vec<(u64, Record)>;

/// A full queue disables this best-effort projection rather than delaying the session writer.
/// The immutable log still owes the normal run-end export.
const MAX_QUEUED_BATCHES: usize = 64;

#[derive(Clone, Default)]
pub(crate) struct StepExports(Arc<Mutex<Option<Pending>>>);

struct Pending {
    run_id: String,
    /// Whether the run's provider reports its attempts, which the run's writer sets.
    evidence: Arc<AtomicBool>,
    sender: mpsc::Sender<Batch>,
    unsynced: Batch,
}

impl StepExports {
    pub(crate) fn attach<B: SessionBackend>(session: &mut Session<B>) -> Self {
        let exports = Self::default();
        let observer = exports.clone();
        session.add_append_observer(Box::new(move |appended| observer.appended(appended)));
        exports
    }

    /// Starts projecting the run `run_id`, whose writer sets the returned flag. A `resumed` run
    /// goes on with the projection it had when it paused in this open of its session, which has
    /// seen every record since. Only without one is the run read again from its start: after a
    /// reopen, or when a full queue, a revert or an error ended the projection.
    pub(crate) async fn start<B: SessionBackend>(
        &self,
        session: &Session<B>,
        billing: &StoreBilling,
        bind: &BindIdentity,
        parts: &SharedParts,
        run_id: &str,
        resumed: bool,
    ) -> Option<Arc<AtomicBool>> {
        if let Some(evidence) = self.projecting(run_id).filter(|_| resumed) {
            return Some(evidence);
        }
        let history = if resumed {
            match session_records(session, run_id).await {
                Ok(history) => history,
                Err(error) => {
                    tracing::warn!(%run_id, %error, "could not rebuild step attempt billing");
                    return None;
                }
            }
        } else {
            Vec::new()
        };
        let (sender, receiver) = mpsc::channel(MAX_QUEUED_BATCHES);
        let evidence = Arc::new(AtomicBool::new(false));
        *self.0.lock().ok()? = Some(Pending {
            run_id: run_id.to_owned(),
            evidence: Arc::clone(&evidence),
            sender,
            unsynced: Vec::new(),
        });
        tokio::spawn(project(
            billing.clone(),
            bind.clone(),
            parts.clone(),
            run_id.to_owned(),
            Arc::clone(&evidence),
            history,
            receiver,
        ));
        Some(evidence)
    }

    /// The flag of the run `run_id` while its projection goes on.
    fn projecting(&self, run_id: &str) -> Option<Arc<AtomicBool>> {
        let slot = self.0.lock().ok()?;
        slot.as_ref()
            .filter(|pending| pending.run_id == run_id && !pending.sender.is_closed())
            .map(|pending| Arc::clone(&pending.evidence))
    }

    fn appended(&self, appended: Appended<'_>) {
        let Ok(mut slot) = self.0.lock() else { return };
        let Some(pending) = slot.as_mut() else { return };
        let durable = match appended {
            Appended::Records {
                first,
                records,
                durable,
            } => {
                pending
                    .unsynced
                    .extend(records.iter().enumerate().filter_map(|(offset, record)| {
                        // Only the facts immediately after a step's end can be its reply.
                        // Tool-result and notice facts must not add traffic to this queue.
                        let reply = matches!(record, Record::EntryFacts(facts) if facts.native)
                            && offset > 0
                            && matches!(&records[offset - 1], Record::StepEnd(_));
                        if matches!(
                            record,
                            Record::RunStart(_)
                                | Record::Attempt(_)
                                | Record::Assistant(_)
                                | Record::StepEnd(_)
                                | Record::StepRefused(_)
                                | Record::ConfigRefrozen(_)
                                | Record::AuthRefrozen(_)
                        ) || reply
                        {
                            Some((first + offset as u64, record.clone()))
                        } else {
                            None
                        }
                    }));
                durable
            }
            Appended::Synced => true,
            Appended::Replaced => {
                *slot = None;
                return;
            }
        };
        if durable
            && !pending.unsynced.is_empty()
            && pending
                .sender
                .try_send(std::mem::take(&mut pending.unsynced))
                .is_err()
        {
            *slot = None;
        }
    }
}

struct Projector {
    billing: StoreBilling,
    bind: BindIdentity,
    parts: SharedParts,
    run_id: String,
    input: BillingInput,
    run: Option<StepAttemptBilling>,
}

impl Projector {
    fn batch(
        &mut self,
        batch: Batch,
        publish: bool,
    ) -> Result<Vec<broca_core::billing::attempt::AttemptFact>, String> {
        let mut facts = Vec::new();
        let mut batch = batch.into_iter().peekable();
        while let Some((seq, raw)) = batch.next() {
            if let Some(attempt) = attempt_at(seq, &raw, &self.run_id) {
                if let Some(run) = &mut self.run {
                    run.attempt(attempt);
                }
            }
            let next = batch.peek().map(|(seq, record)| (*seq, record));
            if let Some(record) =
                self.input
                    .read(seq, &raw, next, &self.run_id, &self.bind, &self.parts)?
            {
                if let Some(run) = &mut self.run {
                    facts.extend(run.apply(&record, publish));
                } else {
                    self.run =
                        StepAttemptBilling::new(&record, self.billing.index.source_instance_id());
                }
            }
        }
        Ok(facts)
    }
}

async fn project(
    billing: StoreBilling,
    bind: BindIdentity,
    parts: SharedParts,
    run_id: String,
    evidence: Arc<AtomicBool>,
    history: Batch,
    mut receiver: mpsc::Receiver<Batch>,
) {
    let mut projector = Projector {
        billing,
        bind,
        parts,
        run_id,
        input: Default::default(),
        run: None,
    };
    if let Err(error) = projector.batch(history, false) {
        tracing::warn!(run_id = %projector.run_id, %error, "could not rebuild step attempt billing");
        return;
    }
    while let Some(batch) = receiver.recv().await {
        let facts = match projector.batch(batch, evidence.load(Ordering::Acquire)) {
            Ok(facts) if facts.is_empty() => continue,
            Ok(facts) => facts,
            Err(error) => {
                tracing::warn!(run_id = %projector.run_id, %error, "could not derive step attempt billing");
                return;
            }
        };
        let index = Arc::clone(&projector.billing.index);
        match spawn_blocking(JobKind::StoreWrite, move || {
            index.emit_step_attempts(&facts)
        })
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(run_id = %projector.run_id, %error, "step attempt export insert failed; the run still owes billing")
            }
            Err(error) => {
                tracing::warn!(run_id = %projector.run_id, %error, "step attempt export task failed; the run still owes billing")
            }
        }
    }
}

#[cfg(test)]
pub(crate) fn measure_enqueue(records: &[Record]) -> (u128, u128) {
    let active = StepExports::default();
    let inactive = StepExports::default();
    let (sender, mut receiver) = mpsc::channel(1);
    *active.0.lock().unwrap() = Some(Pending {
        run_id: String::new(),
        evidence: Arc::default(),
        sender,
        unsynced: Vec::new(),
    });
    let batch = Appended::Records {
        first: 1,
        records,
        durable: true,
    };
    let mut additional = Vec::new();
    for _ in 0..2_000 {
        let start = std::time::Instant::now();
        inactive.appended(batch);
        let control = start.elapsed().as_nanos();
        let start = std::time::Instant::now();
        active.appended(batch);
        additional.push(start.elapsed().as_nanos().saturating_sub(control));
        assert!(receiver.try_recv().is_ok());
    }
    additional.sort_unstable();
    (additional[1_000], additional[1_800])
}

#[cfg(test)]
mod tests {
    use broca_session_loop::parts::MemoryParts;
    use broca_session_store::backend::{MemoryBackend, SessionAddr};
    use broca_session_store::head::SessionTriple;
    use broca_session_store::keys::DeploymentKey;

    use super::*;

    /// A turn that pauses for a held call at every step goes on with one projection, and doesn't
    /// read all of its steps again each time. One whose projection ended reads them once.
    #[tokio::test]
    async fn a_resumed_run_goes_on_with_its_projection() {
        let backend = MemoryBackend::default();
        let triple = SessionTriple {
            project_root: "/project".into(),
            harness: "broca".into(),
            session: "s1".into(),
        };
        let mut session = Session::create(
            &backend,
            SessionAddr("0123456789abcdef".into()),
            triple,
            &DeploymentKey::new(1, &[5; 32]),
            false,
        )
        .await
        .unwrap();
        let start = crate::store_send_states::tests::run_start("r1", None, None);
        session.append(&[start], true).await.unwrap();
        let exports = StepExports::attach(&mut session);
        let billing = StoreBilling {
            index: Arc::new(broca_store::SqliteStore::open_in_memory().unwrap()),
        };
        let bind = BindIdentity::new("/project", "broca", "s1");
        let parts = SharedParts::new(Box::new(MemoryParts::default()));
        let begin = async |resumed| {
            let begun = exports.start(&session, &billing, &bind, &parts, "r1", resumed);
            begun.await.unwrap()
        };
        let first = begin(false).await;
        for _ in 0..100 {
            assert!(Arc::ptr_eq(&first, &begin(true).await));
        }

        *exports.0.lock().unwrap() = None;
        let again = begin(true).await;
        assert!(!Arc::ptr_eq(&first, &again));
    }
}
