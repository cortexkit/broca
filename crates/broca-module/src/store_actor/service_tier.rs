//! A send's service tier level, admitted before anything is written: a level the runner doesn't
//! know, or one the send's model can't be sent at, is refused; a running or paused run keeps
//! the level it froze; and with no level of its own, a session's first run takes the one its
//! plan's model selection names. The send carries its admitted level into the run it starts,
//! where admission applies it, or into the queue to be applied when its run starts.

use broca_protocol::request::SubmissionRequest;
use broca_session_loop::writer::Writer as _;
use broca_session_store::backend::SessionBackend;

use super::StoreActor;
use crate::actor::SendOutcome;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Admits `request`'s service tier level, leaving it at the level its run is sent at, or
    /// answers with the refusal. `manifest` is the plan a session's first send fetched, whose
    /// model selection a first run follows.
    pub(super) fn admit_service_tier(
        &self,
        request: &mut SubmissionRequest,
        manifest: Option<&broca_records::record::PlanManifest>,
    ) -> Result<(), SendOutcome> {
        use cortexkit_role_llm_runner::{head_selection, service_tier::ServiceTier};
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
        let running = self.running().is_some();
        let latest = if running || !request.inherit_frozen.is_empty() {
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
        let mut effective = request.clone();
        if let Some(config) = &latest {
            crate::actor::inherit_frozen_parameters(&mut effective, config);
        }
        let fixed = latest.as_ref().filter(|_| running).and_then(|config| {
            ServiceTier::parse(broca_protocol::frozen_service_tier(
                &config.frozen_render_config,
            ))
        });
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
        request.service_tier_level = (!applied.is_standard()
            || request.service_tier_level.is_some())
        .then(|| applied.as_str().to_owned());
        effective
            .service_tier_level
            .clone_from(&request.service_tier_level);
        self.executor
            .check_service_tier(&effective)
            .map_err(|message| SendOutcome::ServiceTierInvalid {
                reason: "unsupported_tier",
                message,
            })
    }
}
