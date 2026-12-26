//! Spend facts for runs kept in the session store, written to the usage export.
//!
//! A run's end makes its billing owed: the operational fold lists it in `billing_owed`. The
//! store actor bills every owed run after a run ends and when it opens the session, before it
//! takes a command: it rebuilds the records read by billing
//! ([`broca_session_loop::billing`]) with the run's model attempts, hands them to the export
//! index's `emit_run_with_attempts`, which writes the run's segment facts and a fact per
//! attempt, and only once that insert has committed appends a `Billed` record, which settles
//! the run. The insert keeps a fact already stored under the same id unchanged, so billing
//! a run twice (after a crash between the insert and its `Billed`) writes nothing new. The
//! detached step exporter can publish attempt facts sooner, without settling the run's billing.

use std::sync::Arc;

use broca_core::ExportIndex;
use broca_diagnostics::{spawn_blocking, JobKind};
use broca_protocol::{BindIdentity, RunId};
use broca_session_loop::parts::Parts;
use broca_session_store::backend::SessionBackend;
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

    /// Inserts the spend facts of `run_id`, read from `session`. Returns once the insert has
    /// committed; the caller then records the run billed.
    pub async fn insert<B: SessionBackend>(
        &self,
        session: &Session<B>,
        bind: &BindIdentity,
        parts: &dyn Parts,
        run_id: &str,
    ) -> Result<(), BillingFailure> {
        let records = broca_session_loop::billing::session_records(session, run_id)
            .await
            .map_err(BillingFailure::Failed)?;
        let attempts = broca_session_loop::billing::attempt_evidence(&records, run_id);
        let records = broca_session_loop::billing::billing_records(&records, run_id, bind, parts)
            .map_err(BillingFailure::Unbillable)?;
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

/// Why a run's spend facts weren't written.
#[derive(Debug, Clone, PartialEq)]
pub enum BillingFailure {
    /// The run's own records don't build its facts. They never change, so trying again builds
    /// nothing either.
    Unbillable(String),
    /// Reading the records or the insert failed; a later try may succeed.
    Failed(String),
}

impl std::fmt::Display for BillingFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unbillable(reason) | Self::Failed(reason) => f.write_str(reason),
        }
    }
}
