//! Check whether the end named by a prepared spending-card withdrawal reached the chat log.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use broca_protocol::PauseReason;
use broca_session_store::backend::SessionBackend;
use broca_session_store::head;
use broca_session_store::record::{Record, Stream};
use broca_session_store::session::{
    is_dispatch_or_refusal, is_resume_step, Position, SessionError, StoredLedger,
};
use futures::future::BoxFuture;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::delivery::{ReconcileOutcome, Reconciliation};
use super::terminal::pause_card;
use crate::late_results_store::spending::{End, Target, Withdrawal};
use crate::store_open::StoreRuntime;

type Read =
    dyn Fn(Withdrawal, CancellationToken) -> BoxFuture<'static, ReconcileOutcome> + Send + Sync;

struct Flight {
    identity: Withdrawal,
    result: Answer,
    keep: bool,
}

type Answer = watch::Receiver<Option<ReconcileOutcome>>;

#[derive(Default)]
struct Reads {
    active: Option<Flight>,
    kept: HashMap<Withdrawal, Answer>,
    watching_shutdown: bool,
}

enum ReadAt {
    Kept(ReconcileOutcome),
    Waiting { same: bool, result: Answer },
}

/// A read-only adapter for one delivery driver. Cancel `stop` to shut it down.
pub struct StoreReconciliation {
    read: Arc<Read>,
    reads: Arc<Mutex<Reads>>,
    stop: CancellationToken,
}

impl StoreReconciliation {
    /// The registry owns the runtime. Holding it here would keep the executor and the
    /// controller that owns this reader alive after shutdown.
    pub fn new(runtime: &Arc<StoreRuntime>, stop: CancellationToken) -> Self {
        let runtime = Arc::downgrade(runtime);
        Self::with_reader(stop, move |identity, stop| {
            let runtime = runtime.upgrade();
            Box::pin(async move {
                let Some(runtime) = runtime else {
                    return ReconcileOutcome::Unknown;
                };
                read_end(&runtime, &identity, &stop)
                    .await
                    .unwrap_or(ReconcileOutcome::Unknown)
            })
        })
    }

    fn with_reader(
        stop: CancellationToken,
        read: impl Fn(Withdrawal, CancellationToken) -> BoxFuture<'static, ReconcileOutcome>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        Self {
            read: Arc::new(read),
            reads: Arc::default(),
            stop: stop.child_token(),
        }
    }

    fn read_at(&self, identity: &Withdrawal) -> ReadAt {
        let mut reads = self.reads.lock().unwrap();
        if self.stop.is_cancelled() {
            return ReadAt::Kept(ReconcileOutcome::Unknown);
        }
        if let Some(kept) = reads.kept.remove(identity) {
            return ReadAt::Kept(kept.borrow().expect("only finished answers are kept"));
        }
        if let Some(flight) = reads
            .active
            .as_ref()
            .filter(|flight| flight.result.has_changed().is_ok())
        {
            return ReadAt::Waiting {
                same: flight.identity == *identity,
                result: flight.result.clone(),
            };
        }
        if !reads.watching_shutdown {
            reads.watching_shutdown = true;
            let stop = self.stop.clone();
            let reads = Arc::downgrade(&self.reads);
            tokio::spawn(async move {
                stop.cancelled().await;
                if let Some(reads) = reads.upgrade() {
                    reads.lock().unwrap().kept.clear();
                }
            });
        }
        let (send, result) = watch::channel(None);
        reads.active = Some(Flight {
            identity: identity.clone(),
            result: result.clone(),
            keep: true,
        });
        let identity = identity.clone();
        let stop = self.stop.clone();
        let read = self.read.clone();
        let reads = self.reads.clone();
        // The driver can time out before storage answers. Only shutdown, not the last waiter,
        // should cancel the read; keep its slot occupied until the read future has ended.
        tokio::spawn(async move {
            let answer = tokio::select! {
                biased;
                _ = stop.cancelled() => ReconcileOutcome::Unknown,
                answer = read(identity, stop.clone()) => answer,
            };
            let mut reads = reads.lock().unwrap();
            let completed = reads.active.take().expect("the running read is registered");
            if completed.keep
                && !stop.is_cancelled()
                && matches!(
                    answer,
                    ReconcileOutcome::Confirmed | ReconcileOutcome::NotCommitted
                )
            {
                // A definite answer can finish between a call's timeout and its retry. Retain the
                // answer until a waiter takes it, without retaining any of the chat it read.
                reads.kept.insert(completed.identity, completed.result);
            }
            send.send_replace(Some(answer));
        });
        ReadAt::Waiting { same: true, result }
    }

    fn received(&self, identity: &Withdrawal, result: &Answer) {
        let mut reads = self.reads.lock().unwrap();
        if reads
            .kept
            .get(identity)
            .is_some_and(|kept| kept.same_channel(result))
        {
            reads.kept.remove(identity);
        }
    }
}

impl Drop for StoreReconciliation {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

#[async_trait::async_trait]
impl Reconciliation for StoreReconciliation {
    async fn reconcile(&self, identity: &Withdrawal) -> ReconcileOutcome {
        if matches!(identity.end(), End::Delete { .. }) {
            return ReconcileOutcome::Unresolved;
        }
        while !self.stop.is_cancelled() {
            let (same, mut result) = match self.read_at(identity) {
                ReadAt::Kept(answer) => return answer,
                ReadAt::Waiting { same, result } => (same, result),
            };
            tokio::select! {
                biased;
                _ = self.stop.cancelled() => break,
                changed = result.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    if same {
                        self.received(identity, &result);
                        return result.borrow().unwrap_or(ReconcileOutcome::Unknown);
                    }
                }
            }
        }
        ReconcileOutcome::Unknown
    }

    fn discard(&self, identity: &Withdrawal) {
        let mut reads = self.reads.lock().unwrap();
        reads.kept.remove(identity);
        if let Some(flight) = reads
            .active
            .as_mut()
            .filter(|flight| flight.identity == *identity)
        {
            flight.keep = false;
        }
    }
}

async fn read_end(
    runtime: &StoreRuntime,
    identity: &Withdrawal,
    stop: &CancellationToken,
) -> Result<ReconcileOutcome, SessionError> {
    let End::Run { terminal_sequence } = identity.end() else {
        return Ok(ReconcileOutcome::Unresolved);
    };
    let session = identity.session();
    let addr = &session.address;
    let backend = runtime.backend(session.storage_class);
    let Some((stored, version)) = backend.read_head(addr).await? else {
        return Ok(ReconcileOutcome::Unresolved);
    };
    let triple = head::stored_triple(&stored).map_err(SessionError::Head)?;
    let (head, _) = head::open(&stored, runtime.deployment()).map_err(SessionError::Head)?;
    if head.session_id != session.session_id || head.incarnation != session.incarnation {
        return Ok(ReconcileOutcome::Unresolved);
    }
    let Some(open) = head.open_log else {
        return Ok(ReconcileOutcome::Unknown);
    };
    let log = open.change;
    let len = backend.log_end(addr, &log).await?;
    let position = Position { version, log, len };
    let Some(ledger) = Box::pin(StoredLedger::project_at(
        &backend,
        addr.clone(),
        &triple,
        runtime.deployment(),
        Some(position),
        |record| (record.stream() == Stream::Ledger).then_some(record),
        &[],
    ))
    .await?
    else {
        return Ok(ReconcileOutcome::Unknown);
    };
    if stop.is_cancelled() {
        return Ok(ReconcileOutcome::Unknown);
    }
    if ledger.next_seq() <= terminal_sequence {
        return Ok(ReconcileOutcome::NotCommitted);
    }

    let mut found_end = false;
    let mut outcome = ReconcileOutcome::Unresolved;
    ledger
        .visit_ledger_back_from(terminal_sequence, |seq, record| {
            if stop.is_cancelled() {
                return true;
            }
            if !found_end {
                if seq == terminal_sequence {
                    if matches!(record, Record::RunEnd(end) if end.run_id == identity.run().0) {
                        found_end = true;
                        return false;
                    }
                    outcome = ReconcileOutcome::NotCommitted;
                }
                return true;
            }
            if let Some(answer) = question_evidence(record, identity) {
                outcome = answer;
                return true;
            }
            false
        })
        .await?;
    if stop.is_cancelled() {
        return Ok(ReconcileOutcome::Unknown);
    }
    if outcome == ReconcileOutcome::Confirmed {
        if let Some(at) = ledger.open_ledger_position(terminal_sequence) {
            backend.sync_open_log(addr, &at.log, at.version, at.len)?;
        }
    }
    Ok(outcome)
}

fn question_evidence(record: &Record, identity: &Withdrawal) -> Option<ReconcileOutcome> {
    use ReconcileOutcome::{Confirmed, Unresolved};
    if ledger_run(record).is_some_and(|run| run != identity.run().0)
        || is_resume_step(record)
        || is_dispatch_or_refusal(record)
    {
        return Some(Unresolved);
    }
    Some(match record {
        Record::Pause(pause) => match &pause.spend_limit {
            Some(spend) if pause.reason == PauseReason::SpendLimit => {
                let (target, request_id) = pause_card(spend);
                if &target == identity.target() && request_id == identity.request_id() {
                    Confirmed
                } else {
                    Unresolved
                }
            }
            _ => Unresolved,
        },
        Record::Resumed(resumed) if resumed.terminal_batch == Some(true) => return None,
        Record::Resumed(_) => Unresolved,
        Record::RunStart(start)
            if *identity.target() == Target::Routing
                && start.abandoned_routing_admission() == Some(identity.request_id()) =>
        {
            Confirmed
        }
        Record::RunStart(_) => Unresolved,
        _ => return None,
    })
}

fn ledger_run(record: &Record) -> Option<&str> {
    Some(match record {
        Record::RunStart(record) => &record.run_id,
        Record::RunEnd(record) => &record.run_id,
        Record::StepStart(record) => &record.run_id,
        Record::StepEnd(record) => &record.run_id,
        Record::Attempt(record) => &record.run_id,
        Record::BatchStart(record) => &record.run_id,
        Record::BatchEnd(record) => &record.run_id,
        Record::ToolIntent(record) => &record.run_id,
        Record::ToolOutcome(record) => &record.run_id,
        Record::StructuredResult(record) => &record.run_id,
        Record::Event(record) => return record.run_id.as_deref(),
        Record::Pause(record) => &record.run_id,
        Record::BudgetFire(record) => &record.run_id,
        Record::Delivery(record) => &record.run_id,
        Record::CancelRequest(record) => &record.run_id,
        Record::Resumed(record) => &record.run_id,
        Record::StructuredDowngraded(record) => &record.run_id,
        Record::Warmed(record) => &record.run_id,
        Record::ConfigRefrozen(record) => &record.run_id,
        Record::AuthRefrozen(record) => &record.run_id,
        Record::StepRefused(record) => &record.run_id,
        Record::Billed(record) => &record.run_id,
        Record::SendPromoted(record) => return record.run_id.as_deref(),
        _ => return None,
    })
}

#[cfg(test)]
pub(crate) mod tests;
