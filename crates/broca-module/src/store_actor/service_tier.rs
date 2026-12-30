//! The caller's tier constrains joins. A new turn selects its own tier, and the queue keeps
//! that selection separately from the original request.

use broca_protocol::request::SubmissionRequest;
use broca_records::record::PlanManifest;
use broca_session_loop::parts::{read_checked, PartReadError};
use broca_session_loop::writer::Writer as _;
use broca_session_store::backend::SessionBackend;
use cortexkit_role_llm_runner::service_tier::{ServiceTier, TierProblem};

use super::{session_model, StoreActor};
use crate::actor::SendOutcome;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Validate a join against the admitted run, without rechecking today's provider support.
    pub(super) fn check_join_service_tier(
        &self,
        request: &SubmissionRequest,
    ) -> Result<(), SendOutcome> {
        let requested = requested_level(request)?;
        let Some((run, start)) = self
            .running()
            .and_then(|run| run.start.as_ref().map(|start| (run, start)))
        else {
            return Ok(());
        };
        let config = read_checked(&self.parts, |parts| {
            super::warm::run_config(run, start, parts).map_err(|error| format!("{error:?}"))
        })
        .map_err(|error| {
            super::warn_refusal(
                &self.key,
                Some(&run.run_id),
                "read the running service tier",
                &error,
            );
            super::read_failed(&error, super::RUN_SETTINGS)
        })?;
        let running = broca_protocol::frozen_service_tier(&config.frozen_render_config);
        check_logical_join(requested, running)
            .map(|_| ())
            .map_err(|problem| SendOutcome::ServiceTierInvalid {
                reason: problem.reason(),
                message: if problem == TierProblem::RunTierFixed {
                    format!("The running model call has a fixed {running} service tier. Omit the service tier to join it.")
                } else {
                    "broca does not recognize the running service tier. Start a new run to choose a supported tier.".into()
                },
            })
    }

    /// Pick the logical level of a fresh turn, keeping an explicit Standard distinct from omission.
    /// The level is checked on the model that the turn would run on now, which can be another than
    /// `request` holds when that left its model to the session.
    pub(super) fn fresh_service_tier(
        &self,
        request: &SubmissionRequest,
        manifest: Option<&PlanManifest>,
    ) -> Result<Option<String>, SendOutcome> {
        let requested = requested_level(request)?;
        // The legacy typed `service_tier` overrides the plan without selecting a logical level.
        if request.service_tier.is_some() {
            return Ok(None);
        }
        let operations = self.session.operations();
        let selected = match requested {
            Some(requested) => Some(requested),
            None if operations.owner.needs_admission() => manifest
                .and_then(broca_core::head::manifest_selection)
                .and_then(|model| model.service_tier),
            None => broca_session_loop::plan::selection(operations, &self.parts)
                .map_err(|error| {
                    super::warn_refusal(
                        &self.key,
                        operations.run.as_ref().map(|run| run.run_id.as_str()),
                        "read the session's model selection",
                        error,
                    );
                    SendOutcome::Transient(super::READ_PLAN_RETRY.into())
                })?
                .and_then(|model| model.service_tier),
        };
        let selected = selected.map(|tier| tier.as_str().to_owned());
        let choice = if session_model::leaves_model(request) {
            self.session_choice(manifest).map_err(|error| {
                super::warn_refusal(
                    &self.key,
                    operations.run.as_ref().map(|run| run.run_id.as_str()),
                    "read the session's model for its service tier",
                    error,
                );
                SendOutcome::Transient(super::READ_PLAN_RETRY.into())
            })?
        } else {
            None
        };
        if choice.is_none() && selected == request.service_tier_level {
            self.check_selected_tier(request)?;
        } else {
            let mut effective = request.clone();
            effective.service_tier_level.clone_from(&selected);
            if let Some(choice) = &choice {
                session_model::take(&mut effective, choice);
            }
            self.check_selected_tier(&effective)?;
        }
        Ok(selected)
    }

    fn check_selected_tier(&self, effective: &SubmissionRequest) -> Result<(), SendOutcome> {
        self.executor
            .check_service_tier(effective)
            .map_err(|message| SendOutcome::ServiceTierInvalid {
                reason: "unsupported_tier",
                message,
            })
    }

    pub(super) fn resolve_queued_tier(
        &self,
        start: &mut super::Start,
        frozen: bool,
    ) -> Result<(), SendOutcome> {
        let _ = requested_level(&start.request)?;
        if frozen {
            // Recheck support without consulting the current plan, even when the queue selected
            // Standard by omission.
            return self.check_selected_tier(&start.request);
        }
        // A send without a recorded choice looks up the default that holds now: one that left its
        // model to the session, or one from before the choice was recorded.
        if start.request.service_tier_level.is_none() && start.request.service_tier.is_none() {
            start.request.service_tier_level =
                self.fresh_service_tier(&start.request, start.manifest.as_deref())?;
        }
        Ok(())
    }

    /// The error's text is for the sender. Its kind says whether the same can succeed later.
    pub(super) async fn require_tier_floor(&mut self) -> Result<(), PartReadError> {
        self.session
            .require_logical_service_tier()
            .await
            .map_err(|error| {
                let kind = PartReadError::session(&error);
                super::warn_refusal(
                    &self.key,
                    None,
                    "require the durable service tier feature",
                    error,
                );
                let text = "broca could not save the service tier for this session. Try again.";
                match kind {
                    PartReadError::Transient(_) => PartReadError::Transient(text.into()),
                    PartReadError::Damaged(_) => PartReadError::Damaged(text.into()),
                }
            })
    }
}

pub(super) fn manifest_has_tier(manifest: &PlanManifest) -> bool {
    broca_core::head::manifest_selection(manifest).is_some_and(|model| model.service_tier.is_some())
}

/// A send that names its own level doesn't take the session's frozen one as well.
pub(super) fn own_level_wins(request: &mut SubmissionRequest) {
    if request.service_tier_level.is_some() {
        request
            .inherit_frozen
            .remove(&broca_protocol::request::InheritedParam::ServiceTier);
    }
}

pub(super) fn requested_level(
    request: &SubmissionRequest,
) -> Result<Option<ServiceTier>, SendOutcome> {
    let Some(level) = request.service_tier_level.as_deref() else {
        return Ok(None);
    };
    let message = if request.service_tier.is_some() {
        "A send cannot specify both a legacy typed service tier and an abstract service tier."
    } else if let Some(level) = ServiceTier::parse(level) {
        return Ok(Some(level));
    } else {
        "broca does not recognize the requested service tier. Choose a supported tier and try again."
    };
    Err(SendOutcome::ServiceTierInvalid {
        reason: "unsupported_tier",
        message: message.into(),
    })
}

fn check_logical_join(
    requested: Option<ServiceTier>,
    running: &str,
) -> Result<ServiceTier, TierProblem> {
    let running = ServiceTier::parse(running).ok_or(TierProblem::UnsupportedTier)?;
    if requested.is_some_and(|requested| requested != running) {
        return Err(TierProblem::RunTierFixed);
    }
    Ok(running)
}

#[cfg(test)]
mod actor_tests;
#[cfg(test)]
mod tests;
