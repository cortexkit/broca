//! Spend facts for runs kept in the session store, written to the usage export.
//!
//! A run's end makes its billing owed: the operational fold lists it in `billing_owed`. The
//! store actor bills every owed run after a run ends and when it opens the session, before it
//! takes a command: it rebuilds the records read by billing
//! ([`broca_session_loop::billing`]) with the run's model attempts, hands them to the export
//! index's `emit_run_with_attempts`, which writes the run's segment facts and a fact per
//! attempt, and only once that insert has committed appends a `Billed` record, which settles
//! the run. A cache warm recorded after its run was billed is inserted by itself, and a `Billed`
//! record waits for every such warm before it, so after the last one stands every warm whose
//! insert can still be missing. The insert keeps a fact already stored under the same id
//! unchanged, so billing a run twice (after a crash between the insert and its `Billed`) writes
//! nothing new. The detached step exporter can publish attempt facts sooner, without settling the
//! run's billing.

use std::sync::Arc;

use broca_core::ExportIndex;
use broca_diagnostics::{spawn_blocking, JobKind};
use broca_protocol::{BindIdentity, RunId};
use broca_session_loop::parts::{read_checked, PartReadError, Parts};
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::Record;
use broca_session_store::session::Session;

pub(crate) mod step_export;

/// Where a session's spend facts are written: the deployment's usage export.
#[derive(Clone)]
pub struct StoreBilling {
    pub index: Arc<dyn ExportIndex>,
}

impl StoreBilling {
    /// Inserts the spend facts `records` hold for `run_id`: records the caller built, for a
    /// model call no run of a session's own records made (a fork attempt's, see
    /// `crate::fork_spend`). Returns once the insert has committed.
    pub async fn insert_records(
        &self,
        records: Vec<broca_core::billing::BillingRecord>,
        run_id: &str,
    ) -> Result<(), String> {
        let index = Arc::clone(&self.index);
        let run_id = RunId(run_id.to_owned());
        spawn_blocking(JobKind::StoreWrite, move || {
            index.emit_run(&records, &run_id)
        })
        .await
        .map_err(|error| format!("the usage export task failed: {error}"))?
        .map_err(|error| format!("the usage export refused the facts: {error}"))
    }

    /// A tool wait can outlast the refresh's spending hold. Price the refresh from the same
    /// durable records as the final bill, but don't publish any part of the unfinished turn.
    pub(crate) async fn insert_warm<B: SessionBackend>(
        &self,
        session: &Session<B>,
        bind: &BindIdentity,
        parts: &dyn Parts,
        run_id: &str,
        request_id: String,
    ) -> Result<(), String> {
        let records =
            broca_session_loop::billing::run_records(session, run_id, bind, parts).await?;
        let index = Arc::clone(&self.index);
        let run_id = RunId(run_id.to_owned());
        spawn_blocking(JobKind::StoreWrite, move || {
            let segments = broca_core::billing::compute_segments_for_run(
                &records,
                &run_id,
                index.source_instance_id(),
            );
            let refresh = segments
                .iter()
                .find(|segment| {
                    segment.warm && segment.admission_id.as_deref() == Some(request_id.as_str())
                })
                .ok_or_else(|| "the recorded refresh has no matching usage fact".to_string())?;
            index.emit_warm(refresh).map_err(|error| error.to_string())
        })
        .await
        .map_err(|error| format!("the refresh export task failed: {error}"))?
    }

    /// Inserts the spend facts of `run_id`, read from `session`, those of its cache warms among
    /// them. Returns once the insert has committed.
    pub async fn insert<B: SessionBackend>(
        &self,
        session: &Session<B>,
        bind: &BindIdentity,
        parts: &dyn Parts,
        run_id: &str,
    ) -> Result<(), BillingFailure> {
        let records = broca_session_loop::billing::session_records(session, run_id)
            .await
            .map_err(|error| BillingFailure::Failed(error.into()))?;
        self.insert_read(&records, bind, parts, run_id).await
    }

    /// Inserts the spend facts of each run that was billed before one of its cache warms was
    /// recorded, for the warms among `records`, the records of `session` since it last recorded a
    /// run billed or more. A fact the export already holds stays as it is, so this adds only what
    /// a failed insert or a crash left out. Answers whether nothing is left that a later try can
    /// insert.
    pub async fn insert_late_warms<B: SessionBackend>(
        &self,
        session: &Session<B>,
        bind: &BindIdentity,
        parts: &dyn Parts,
        records: &[(u64, Record)],
    ) -> bool {
        use broca_session_loop::billing::{late_warmed_runs, session_records};
        let mut settled = true;
        for run_id in late_warmed_runs(records, &session.operations) {
            let inserted = match session_records(session, &run_id).await {
                Ok(records) => self.insert_read(&records, bind, parts, &run_id).await,
                Err(error) => Err(error.into()),
            };
            if let Err(error) = inserted {
                settled &= matches!(error, BillingFailure::Unbillable(_));
                tracing::warn!(target: "cache_warm", session = %broca_core::session_addr(bind),
                    %run_id, %error, "an earlier run's cache warm could not be billed");
            }
        }
        settled
    }

    /// Inserts the spend facts `records`, a session's records from the start of `run_id` on, hold
    /// for that run.
    async fn insert_read(
        &self,
        records: &[(u64, Record)],
        bind: &BindIdentity,
        parts: &dyn Parts,
        run_id: &str,
    ) -> Result<(), BillingFailure> {
        let attempts = broca_session_loop::billing::attempt_evidence(records, run_id);
        let records = built(records, bind, parts, run_id)?;
        let index = Arc::clone(&self.index);
        let run_id = RunId(run_id.to_owned());
        spawn_blocking(JobKind::StoreWrite, move || {
            index.emit_run_with_attempts(&records, &run_id, &attempts)
        })
        .await
        .map_err(|error| BillingFailure::Failed(format!("the usage export task failed: {error}")))?
        .map_err(|error| {
            BillingFailure::Failed(format!("the usage export refused the facts: {error}"))
        })
    }
}

/// The builder's input records of `run_id`, from `records`, its session's records. The error says
/// whether the same records can build them later: they can when a setup part they name only
/// couldn't be read just now.
fn built(
    records: &[(u64, Record)],
    bind: &BindIdentity,
    parts: &dyn Parts,
    run_id: &str,
) -> Result<Vec<broca_core::billing::BillingRecord>, PartReadError> {
    read_checked(parts, |parts| {
        broca_session_loop::billing::billing_records(records, run_id, bind, parts)
    })
}

/// Whether `session` owes the export of spend that an export can still take. A run whose own
/// records can't build its spend facts owes them for ever, so nothing waits for it: neither the
/// session's deletion nor a move. A run whose setup couldn't be read this time still counts. With
/// `keys_pending`, so does every other, as what can't be read now may be readable once every key
/// has loaded.
pub async fn owes_exportable_spend<B: SessionBackend>(
    session: &Session<B>,
    bind: &BindIdentity,
    parts: &dyn Parts,
    keys_pending: bool,
) -> Result<bool, String> {
    for run_id in &session.operations.billing_owed {
        let records = broca_session_loop::billing::session_records(session, run_id).await?;
        match built(&records, bind, parts, run_id) {
            Ok(_) | Err(PartReadError::Transient(_)) => return Ok(true),
            Err(_) if keys_pending => return Ok(true),
            Err(error) => tracing::warn!(session = %bind.session, %run_id, %error,
                "a run's spend can't be read from its records; nothing waits for its export"),
        }
    }
    Ok(false)
}

/// Why a run's spend facts weren't written.
#[derive(Debug, Clone, PartialEq)]
pub enum BillingFailure {
    /// The run's own records, or the setup they name, don't build its facts. They never change, so
    /// trying again builds nothing either.
    Unbillable(String),
    /// Reading the records or the setup, or the insert, failed; a later try may succeed.
    Failed(String),
}

impl From<PartReadError> for BillingFailure {
    fn from(error: PartReadError) -> Self {
        match error {
            PartReadError::Damaged(error) => Self::Unbillable(error),
            PartReadError::Transient(error) => Self::Failed(error),
        }
    }
}

impl std::fmt::Display for BillingFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unbillable(reason) | Self::Failed(reason) => f.write_str(reason),
        }
    }
}
