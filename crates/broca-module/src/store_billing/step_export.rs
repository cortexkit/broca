//! An append observer sends durable records to a task that derives attempt facts and writes them
//! to SQLite without holding up the session writer.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use broca_core::billing::attempt::StepAttemptBilling;
use broca_core::ChargeBasisResolver;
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

    pub(crate) async fn start<B: SessionBackend>(
        &self,
        session: &Session<B>,
        billing: &StoreBilling,
        bind: &BindIdentity,
        parts: &SharedParts,
        run_id: &str,
        resumed: bool,
    ) -> Option<Arc<AtomicBool>> {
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
        *self.0.lock().ok()? = Some(Pending {
            sender,
            unsynced: Vec::new(),
        });
        let evidence = Arc::new(AtomicBool::new(false));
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

struct Resolver<'a>(&'a dyn ChargeBasisResolver);

impl ChargeBasisResolver for Resolver<'_> {
    fn resolve_charge_basis(&self, provider: &str, method: &str) -> (broca_core::ChargeBasis, u32) {
        self.0.resolve_charge_basis(provider, method)
    }

    fn charge_basis_overrides(&self) -> String {
        self.0.charge_basis_overrides()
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
        let resolver = Resolver(self.billing.resolver.as_ref());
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
                    facts.extend(run.apply(&record, &resolver, publish));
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
