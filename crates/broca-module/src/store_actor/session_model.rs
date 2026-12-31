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

use super::{
    queue, read_failed, warn_refusal, RunId, Start, StoreActor, READ_PLAN_RETRY, RUN_SETTINGS,
};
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

type ModelChoice = (broca_protocol::ModelHandle, Option<String>);

pub(super) struct WaitingModel {
    request: SubmissionRequest,
    manifest: Option<std::sync::Arc<PlanManifest>>,
    run_id: RunId,
    before: ModelChoice,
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
        (request.model, request.variant) =
            self.model_for_inheriting_send(request, manifest.as_deref(), run_id)?;
        Ok(())
    }

    fn model_for_inheriting_send(
        &self,
        request: &SubmissionRequest,
        manifest: Option<&PlanManifest>,
        run_id: &RunId,
    ) -> Result<ModelChoice, SendOutcome> {
        let refused = |what: &str, error: &dyn std::fmt::Debug| {
            warn_refusal(&self.key, Some(&run_id.0), what, error);
        };
        let choice = self.session_choice(manifest).map_err(|error| {
            refused("read the session's model for a queued send", &error);
            SendOutcome::Transient(READ_PLAN_RETRY.into())
        })?;
        if let Some(choice) = choice {
            return Ok((
                broca_protocol::ModelHandle::new(&choice.provider, &choice.model),
                effort_beside(request, choice.variant),
            ));
        }
        let latest = self.latest_admission().map_err(|error| {
            refused("read the latest run's model for a queued send", &error);
            read_failed(&error, RUN_SETTINGS)
        })?;
        // Without an earlier run the model it was accepted on is the only one there is.
        if let Some(latest) = latest {
            return Ok((latest.model, effort_beside(request, latest.variant)));
        }
        Ok((request.model.clone(), request.variant.clone()))
    }

    /// Read the waiting send's choice before a new refresh, so an unchanged or overridden choice
    /// does not advance its alarm. Only the next run's model and effort matter, not plan identity.
    pub(super) async fn account_model_before_refresh(&self) -> Option<WaitingModel> {
        let first = self.account_refresh_submission()?;
        if !self
            .pending_original(self.queued_opted_in(first)?)
            .await
            .allows_action()
        {
            return None;
        }
        let (_, send) = self.queued_record(first).await.ok()??;
        let request = queue::request_of_for_idle(&send, &self.parts).ok()?;
        if !leaves_model(&request) {
            return None;
        }
        let manifest = if self.session.operations().owner.needs_admission() {
            match queue::queued_manifest(&send, &self.parts).ok()? {
                Some(manifest) => Some(manifest),
                None => self.frozen_manifest().ok()?,
            }
        } else {
            None
        };
        let run_id =
            crate::actor::run_id_of_queued(&broca_protocol::SubmissionId(first.to_owned()));
        let before = self
            .model_for_inheriting_send(&request, manifest.as_deref(), &run_id)
            .ok()?;
        Some(WaitingModel {
            request,
            manifest,
            run_id,
            before,
        })
    }

    pub(super) fn account_model_refreshed(&mut self, before: Option<WaitingModel>) {
        if let Some(waiting) = before {
            let after = self.model_for_inheriting_send(
                &waiting.request,
                waiting.manifest.as_deref(),
                &waiting.run_id,
            );
            if after.is_ok_and(|after| after != waiting.before) {
                self.bring_account_check_forward();
            }
        }
    }
}
