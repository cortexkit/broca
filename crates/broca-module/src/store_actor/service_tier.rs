//! Check the requested tier before writing the send. Only sends that can join the active run
//! are constrained by its tier. A queued send keeps exactly the caller's choice, including
//! absence: the plan default can change before it starts a run.

use broca_protocol::request::SubmissionRequest;
use broca_session_loop::writer::Writer as _;
use broca_session_store::backend::SessionBackend;
use cortexkit_role_llm_runner::service_tier::{ServiceTier, TierProblem};

use super::StoreActor;
use crate::actor::SendOutcome;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// The tier if this send lands now. Never copy a provisional answer into the queue.
    pub(super) fn admit_service_tier(
        &self,
        request: &SubmissionRequest,
        manifest: Option<&broca_records::record::PlanManifest>,
        may_join: bool,
    ) -> Result<Option<String>, SendOutcome> {
        use cortexkit_role_llm_runner::head_selection;
        let operations = self.session.operations();
        // The session's choice of next-run model, as the send's model inheritance reads it: a
        // first send's from the plan it fetched, a later one's from the session.
        let selection = if operations.owner.needs_admission() {
            manifest.and_then(broca_core::head::manifest_selection)
        } else {
            broca_session_loop::plan::selection(operations, &self.parts).map_err(|error| {
                super::warn_refusal(
                    &self.key,
                    operations.run.as_ref().map(|run| run.run_id.as_str()),
                    "read the session's model selection",
                    error,
                );
                SendOutcome::Transient(super::READ_PLAN_RETRY.into())
            })?
        };
        if request
            .service_tier_level
            .as_deref()
            .is_some_and(|tier| ServiceTier::parse(tier).is_none())
        {
            super::warn_refusal(
                &self.key,
                operations.run.as_ref().map(|run| run.run_id.as_str()),
                "parse the requested service tier",
                &request.service_tier_level,
            );
            return Err(SendOutcome::ServiceTierInvalid {
                reason: "unsupported_tier",
                message: "broca does not recognize the requested service tier. Choose a supported tier and try again.".into(),
            });
        }
        // A fresh send with explicit parameters has no previous settings or fixed tier to read.
        let joining = may_join && self.running().is_some();
        if !joining
            && request.service_tier_level.is_none()
            && selection
                .as_ref()
                .and_then(|model| model.service_tier)
                .is_none()
        {
            // Standard by omission needs neither route validation nor a copy of the input.
            return Ok(None);
        }
        let latest = if joining || !request.inherit_frozen.is_empty() {
            operations
                .run
                .as_ref()
                .and_then(|run| run.start.as_ref().map(|start| (run, start)))
                .map(|(run, start)| {
                    super::warm::run_config(run, start, &self.parts).map_err(|error| {
                        super::warn_refusal(
                            &self.key,
                            Some(&run.run_id),
                            "read the latest run's settings for service tier admission",
                            error,
                        );
                        SendOutcome::Error(super::READ_RUN_FAILED.into())
                    })
                })
                .transpose()?
        } else {
            None
        };
        if let Some(running) = latest.as_ref().filter(|_| joining).and_then(|config| {
            broca_protocol::frozen_applied_service_tier(&config.frozen_render_config)
        }) {
            // A join does not admit a new model call. An already admitted tier does not
            // require a new capability or quote check to accept another message.
            let requested = request
                .service_tier_level
                .as_deref()
                .and_then(ServiceTier::parse);
            return check_logical_join(requested, running)
                .map(|tier| Some(tier.as_str().to_owned()))
                .map_err(|problem| SendOutcome::ServiceTierInvalid {
                    reason: problem.reason(),
                    message: if problem == TierProblem::RunTierFixed {
                        format!("The running model call has a fixed {running} service tier. Omit the service tier to join it.")
                    } else {
                        "broca does not recognize the running service tier. Start a new run to choose a supported tier.".into()
                    },
                });
        }
        let mut effective = request.clone();
        if let Some(config) = &latest {
            crate::actor::inherit_frozen_parameters(&mut effective, config);
        }
        let fixed = latest
            .as_ref()
            .filter(|_| joining)
            .map(|config| {
                ServiceTier::parse(broca_protocol::frozen_service_tier(
                    &config.frozen_render_config,
                ))
                .ok_or_else(|| SendOutcome::Error(super::READ_RUN_FAILED.into()))
            })
            .transpose()?;
        let model = head_selection::PlanModel::new(
            &effective.model.provider_module_id,
            &effective.model.model_id,
        );
        let wire = self
            .executor
            .head_selection_wire(&model)
            .unwrap_or_default();
        let applied = head_selection::check_send_tier(
            request
                .service_tier_level
                .as_deref()
                .and_then(ServiceTier::parse),
            fixed,
            selection.as_ref(),
            &wire,
            &broca_wire::broca_role_describe(env!("CARGO_PKG_VERSION")).role,
        )
        .map_err(|problem| {
            tracing::warn!(session = ?self.key, run_id = ?operations.run.as_ref().map(|run| &run.run_id), service_tier = ?request.service_tier_level, provider = %effective.model.provider_module_id, model = %effective.model.model_id, error = ?problem.reason(), "service tier refused");
            SendOutcome::ServiceTierInvalid {
                reason: problem.reason(),
                message: match request.service_tier_level.as_deref() {
                    Some(tier) => format!("The {tier} service tier is not available for {}/{} in this send. Choose a supported tier and try again.", effective.model.provider_module_id, effective.model.model_id),
                    None => "The session's service tier is not available for this send. Choose a supported tier and try again.".into(),
                },
            }
        })?;
        effective.service_tier_level = (!applied.is_standard()
            || request.service_tier_level.is_some())
        .then(|| applied.as_str().to_owned());
        self.executor
            .check_service_tier(&effective)
            .map_err(|message| SendOutcome::ServiceTierInvalid {
                reason: "unsupported_tier",
                message,
            })?;
        Ok(effective.service_tier_level)
    }

    /// A recorded level (including Standard) is already a choice. Only a send stored
    /// without one needs the default in force when it reaches `idle_start` or drains.
    pub(super) fn resolve_queued_tier(&self, start: &mut super::Start) -> Result<(), SendOutcome> {
        if start.request.service_tier_level.is_none() && start.request.service_tier.is_none() {
            start.request.service_tier_level =
                self.admit_service_tier(&start.request, start.manifest.as_deref(), false)?;
        }
        Ok(())
    }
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
mod tests;
