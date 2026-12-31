//! A run that only settles what is stored: a seal, the end a caller or a model list asked for, the
//! end of a run that gave up its scope, and an end already decided before a freeze. It calls no
//! model and asks nobody for an account.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use broca_core::run::RunControl;
use broca_core::RunRequest;
use broca_module::executor::{StoreRunError, StoreRunMode};
use broca_module_serve::account_routing::RunReporter;
use broca_protocol::error::ProviderError;
use broca_session_loop::parts::Parts;
use broca_session_loop::shared::ActorWriter;
use broca_session_loop::writer::Writer as _;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use super::{epoch_millis, list_check, store_seams, LiveLoopExecutor, OutputEvent};

pub(super) fn placement_changed(
    budget: Option<&broca_session_loop::spend_limit::RunBudget>,
) -> ProviderError {
    if let Some(budget) = budget {
        budget.dispute_placement();
    }
    ProviderError {
        class: broca_protocol::ErrorClass::Permanent,
        message: broca_wire::SPENDING_PLACEMENT_MESSAGE.into(),
        provider_code: Some(broca_wire::ACCOUNT_SELECTION_FINAL.into()),
        cause: Some(broca_protocol::error::SPENDING_PLACEMENT_CHANGED.into()),
        provider_details: None,
        provider_subcode: None,
        refusal: None,
        status: None,
        retry_after_secs: None,
        resets_at_ms: None,
        resets_at_source: None,
        limit_window: None,
        account_ref: None,
        credential_id: None,
        affordable_max_tokens: None,
        account_continue: None,
        media_failure: None,
        pool_reset: None,
    }
}

/// Only refusals that end an admitted run are converted here. Other admission failures
/// return to the actor, which handles them according to the kind of pause.
pub(super) fn resume_refusal(
    error: broca_core::RunError,
    budget: Option<&broca_session_loop::spend_limit::RunBudget>,
) -> Result<ProviderError, StoreRunError> {
    match error {
        broca_core::RunError::CatalogWithdrawn(refusal) => {
            Ok(super::next_request_withdrawn(refusal.cause.as_deref()))
        }
        broca_core::RunError::AccountSelectionRefused(refusal)
            if refusal.spending_placement_changed() =>
        {
            Ok(placement_changed(budget))
        }
        other => Err(StoreRunError::Admission(other)),
    }
}

/// Whether the run was cancelled before it could be carried on.
pub(super) fn is_cancelled_resume(mode: StoreRunMode, control: &RunControl) -> bool {
    let resumes = matches!(
        mode,
        StoreRunMode::Resume
            | StoreRunMode::RecheckSignIn
            | StoreRunMode::ProbeSignIn { .. }
            | StoreRunMode::RecheckSpendLimit
    );
    let cancel = control.cancel.as_ref();
    resumes && cancel.is_some_and(CancellationToken::is_cancelled)
}

/// Whether the run gave up its scope before it was stopped, so that a resume only ends it. That end
/// must not wait for an account or a provider that isn't there yet.
pub(super) fn only_ends(writer: &ActorWriter) -> bool {
    let run = writer.operations().run.as_ref();
    run.is_some_and(broca_session_loop::run::only_ends)
}

impl LiveLoopExecutor {
    /// Settles the session's unfinished run. `refused` is the error a paused run ends with in place
    /// of its resume.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn settle_run(
        &self,
        req: &RunRequest,
        control: &RunControl,
        writer: &mut ActorWriter,
        parts: &mut dyn Parts,
        mode: StoreRunMode,
        refused: Option<ProviderError>,
        out: &mpsc::Sender<OutputEvent>,
    ) -> Result<broca_session_loop::Finished, StoreRunError> {
        let clock = control.clock.clone();
        let now = || {
            clock
                .as_ref()
                .map_or_else(|| epoch_millis().max(0) as u64, |clock| clock.now_ms())
        };
        let tools = self.plane.as_ref();
        let held = control.provider_held_lifecycle.clone();
        let compaction_plane = control.compaction_plane.clone();
        let cancelled_resume = is_cancelled_resume(mode, control);
        // These paths only settle durable state. An end already decided before a freeze
        // must not require fresh account admission, which could pause it for sign-in.
        let provider = broca_core::provider::StubProvider::new(Vec::new());
        let mut seams = store_seams(
            &provider,
            tools,
            req,
            out,
            control,
            held.as_deref(),
            if cancelled_resume {
                None
            } else {
                compaction_plane.as_deref()
            },
            &now,
            None,
            None,
            self.max_same_account_wait,
        );
        seams.model_call_ready = refused.map(list_check::refused);
        // RunEnd clears prepaid evidence. Capture the refused admission before closing the run;
        // a later account selection that leaves the refusal pending doesn't change the obligation.
        let reporter = self.routing.as_ref().and_then(|routing| {
            let run = writer
                .operations()
                .run
                .as_ref()
                .filter(|run| run.finished.is_none())?;
            if let Some(admission_id) = run.pending_prepaid_admission_id() {
                return Some(RunReporter::start(
                    Arc::clone(routing),
                    admission_id.to_owned(),
                    req.run_id.0.clone(),
                    None,
                    writer.durable_head(),
                    writer.account_report_prefix(),
                ));
            }
            let selection = broca_session_loop::account_move::current_auth_selection(run, parts)
                .ok()
                .flatten()?;
            RunReporter::start_for_decision(
                Arc::clone(routing),
                selection.account_decision.as_ref()?,
                req.run_id.0.clone(),
                None,
                writer.durable_head(),
                Some(writer.account_report_prefix()),
            )
        });
        let durable_head = writer.durable_head();
        let finished = match mode {
            StoreRunMode::Seal(cause) => {
                broca_session_loop::seal(writer, parts, &seams, cause).await
            }
            _ => Box::pin(broca_session_loop::resume(writer, parts, &seams)).await,
        }
        .map_err(StoreRunError::Loop)?;
        if let Some(reporter) = reporter.filter(|_| finished.paused.is_none()) {
            reporter.finish(durable_head.load(Ordering::Acquire), finished.reason);
        }
        Ok(finished)
    }
}
