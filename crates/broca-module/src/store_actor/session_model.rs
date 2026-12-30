//! The model of a send that leaves it to the session.
//!
//! Such a send runs on the session's choice at the time its run starts: the latest one a plan made
//! (`plan.model`), or else the latest run's model. While the send waits in the queue, the person
//! may choose another model or effort, and a run that starts after that is on the new one. So the
//! queued record keeps that the model was left to the session, beside the model it was accepted
//! on, and the choice is taken again at the send's turn. A send that names its model keeps it.

use broca_protocol::request::{InheritedParam, SubmissionRequest};
use broca_records::record::PlanManifest;
use broca_session_loop::writer::Writer as _;
use broca_session_store::backend::SessionBackend;
use cortexkit_role_llm_runner::head_selection::PlanModel;

use super::{read_failed, warn_refusal, Start, StoreActor, READ_PLAN_RETRY, RUN_SETTINGS};
use crate::actor::SendOutcome;

/// Whether `request` leaves its model to the session.
pub(super) fn leaves_model(request: &SubmissionRequest) -> bool {
    request.inherit_frozen.contains(&InheritedParam::Model)
}

/// Puts `choice`, its model and its effort, in the request that left them to the session.
pub(super) fn take(request: &mut SubmissionRequest, choice: &PlanModel) {
    let model = broca_protocol::ModelHandle::new(&choice.provider, &choice.model);
    fill(request, model, choice.variant.clone());
}

/// Puts the session's `model`, which runs at `effort`, in the request that left it to the session.
pub(super) fn fill(
    request: &mut SubmissionRequest,
    model: broca_protocol::ModelHandle,
    effort: Option<String>,
) {
    request.model = model;
    request.variant = effort_beside(request, effort);
}

/// What `request` takes of the session's `effort`: none of it when the send names a reasoning mode,
/// which stands in the effort's place.
pub(super) fn effort_beside(request: &SubmissionRequest, effort: Option<String>) -> Option<String> {
    effort.filter(|_| request.reasoning_mode.is_none())
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// The model that the session's plan chooses for a run starting now. A session's first run
    /// starts under `manifest`, the plan its send brings.
    pub(super) fn session_choice(
        &self,
        manifest: Option<&PlanManifest>,
    ) -> Result<Option<PlanModel>, String> {
        let operations = self.session.operations();
        if operations.owner.needs_admission() {
            Ok(manifest.and_then(broca_core::head::manifest_selection))
        } else {
            broca_session_loop::plan::selection(operations, &self.parts)
        }
    }

    /// Gives the queued send whose run would start now the session's model, when it left its own to
    /// the session.
    pub(super) fn take_session_model(&self, start: &mut Start) -> Result<(), SendOutcome> {
        let Start {
            request,
            manifest,
            run_id,
            ..
        } = start;
        if !leaves_model(request) {
            return Ok(());
        }
        let refused = |what: &str, error: &dyn std::fmt::Debug| {
            warn_refusal(&self.key, Some(&run_id.0), what, error);
        };
        let choice = self.session_choice(manifest.as_deref()).map_err(|error| {
            refused("read the session's model for a queued send", &error);
            SendOutcome::Transient(READ_PLAN_RETRY.into())
        })?;
        if let Some(choice) = choice {
            take(request, &choice);
            return Ok(());
        }
        let latest = self.latest_admission().map_err(|error| {
            refused("read the latest run's model for a queued send", &error);
            read_failed(&error, RUN_SETTINGS)
        })?;
        // Without an earlier run the model it was accepted on is the only one there is.
        if let Some(latest) = latest {
            fill(request, latest.model, latest.variant);
        }
        Ok(())
    }
}
