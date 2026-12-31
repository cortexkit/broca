use broca_core::model_change::{
    accept_refresh, AcceptanceDecision, RefreshInput, RefreshSelection, SelectionContext,
};
use broca_records::record::PlanManifest;
use broca_session_store::{
    backend::SessionBackend,
    record::{ModelMoment, ModelTiming},
};

use super::{service_tier, StoreActor};
use crate::{
    model_change::{self, RefreshChoice},
    serve::SessionChangeError,
};
use broca_session_store::record::Record;

/// Capture the original send's tier before the actor resolves the session default.
pub(super) fn model_follow(
    request: &broca_protocol::request::SubmissionRequest,
) -> Option<broca_session_store::record::ModelFollow> {
    use broca_core::model_change::{SendProvenance, TurnOrigin};
    use broca_protocol::request::{InheritedParam, ServiceTier};

    if !model_change::changes_model_in_a_run()
        || TurnOrigin::from_provenance(Some(SendProvenance {
            model_was_omitted: super::session_model::leaves_model(request),
            is_fork: false, // Forks create their run directly, without a submission request.
            has_explicit_route: request.account_route.is_some(),
            has_route_decision: request.route_decision_id.is_some(),
        })) != TurnOrigin::FollowsSession
    {
        return None;
    }
    let tier = request.service_tier_level.clone().or_else(|| {
        let tier = request.service_tier.filter(|_| {
            !request
                .inherit_frozen
                .contains(&InheritedParam::ServiceTier)
        })?;
        Some(
            match tier {
                ServiceTier::Default => "standard",
                other => other.as_str(),
            }
            .to_owned(),
        )
    });
    Some(broca_session_store::record::ModelFollow { tier })
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) fn model_wait_snapshot(
        &self,
    ) -> Option<(
        broca_session_store::fold::operations::ModelWait,
        serde_json::Value,
    )> {
        if !model_change::changes_model_in_a_run() || self.fanout.is_none() {
            return None;
        }
        let operations = &self.session.operations;
        Some((
            operations.run.as_ref()?.model_wait.clone()?,
            operations.plan.as_ref()?.selection.clone()?,
        ))
    }

    /// Readers respond to the status hint by fetching head, so publish only after the run's
    /// projection (including a withdrawal) and the accepted reader policy are visible.
    pub(super) async fn publish_model_wait(
        &mut self,
        before: Option<(
            broca_session_store::fold::operations::ModelWait,
            serde_json::Value,
        )>,
        explicit: bool,
    ) {
        use broca_wire::RunStatusResponse;

        let after = self.model_wait_snapshot();
        if before == after && !(explicit && after.is_some()) {
            return;
        }
        let Some(run) = self.unfinished_run() else {
            return;
        };
        let run_id = broca_protocol::RunId(run.run_id.clone());
        let live_step = self
            .run
            .as_ref()
            .map(|active| crate::store_reads::LiveStep {
                run_id: active.run_id.0.clone(),
                step: active.step.lock().unwrap().clone(),
            });
        let reader = crate::store_status::Reader {
            labels: crate::store_awaits::Labels(Some(self.executor.clone()), None),
            parts: &self.parts,
            live: true,
            settled: None,
            session_name: &self.key.session,
            live_step: live_step.as_ref(),
        };
        let (state, reason, deadline_ms, awaits) =
            match Box::pin(reader.run_status(&self.session, &run_id)).await {
                Ok(RunStatusResponse::Active {
                    reason,
                    deadline_ms,
                    awaits,
                    ..
                }) => ("active", reason, deadline_ms, awaits),
                Ok(RunStatusResponse::Paused { reason, awaits, .. }) => {
                    ("paused", reason, None, awaits)
                }
                _ => return,
            };
        if let Some(fanout) = &self.fanout {
            let event = broca_protocol::DisplayEvent::RunStatus {
                run_id,
                state: state.into(),
                reason,
                deadline_ms,
                awaits: awaits.map(Box::new),
            };
            let (display, publisher) = fanout.display();
            display.send_model_wait_hint(std::sync::Arc::new(event.clone()));
            publisher.lock().unwrap().publish_ordered(event);
        }
    }

    /// Accepts a plan refresh fetched by the serve layer, checking it with
    /// `crate::plan_change::accept_refresh`: an identical repeat is answered with its original
    /// flags, and a new refresh is answered once its record, with the fetched manifest's parts,
    /// is durable.
    pub(super) async fn session_refresh(
        &mut self,
        generation: u64,
        policy: String,
        manifest: Box<broca_records::record::PlanManifest>,
        refetch: Vec<String>,
        system_note: Option<String>,
        model_change: crate::model_change::RefreshChoice,
    ) -> crate::actor::SessionRefreshOutcome {
        use crate::actor::SessionRefreshOutcome;
        use crate::plan_change::RefreshAcceptance;
        let facts = match self.change_facts(Some(generation), None).await {
            Ok(facts) => facts,
            Err(error) => return SessionRefreshOutcome::Error(error),
        };
        match crate::plan_change::refresh_order_with_choice(
            &facts,
            generation,
            &manifest.plan_identity,
            &policy,
            &refetch,
            system_note.as_deref(),
            &model_change,
        ) {
            Ok(Some((run_in_progress, applies_from_next_run, model_from))) => {
                return SessionRefreshOutcome::Accepted {
                    run_in_progress,
                    applies_from_next_run,
                    model_from,
                };
            }
            Err(error) => return SessionRefreshOutcome::Refused(error),
            Ok(None) => {}
        }
        let (run_in_progress, applies_from_next_run) = match crate::plan_change::accept_refresh(
            &facts,
            generation,
            &policy,
            &manifest,
            &refetch,
            system_note.as_deref(),
            self.run.is_some()
                || (crate::model_change::changes_model_in_a_run()
                    && self.unfinished_run().is_some()),
        ) {
            RefreshAcceptance::Repeat {
                run_in_progress,
                applies_from_next_run,
            } => {
                return SessionRefreshOutcome::Accepted {
                    run_in_progress,
                    applies_from_next_run,
                    model_from: None,
                }
            }
            RefreshAcceptance::Refused(refusal) => return SessionRefreshOutcome::Refused(refusal),
            RefreshAcceptance::Accept {
                run_in_progress,
                applies_from_next_run,
            } => (run_in_progress, applies_from_next_run),
        };
        let accepted_at_ms = (self.now_ms)();
        let model_timing = match self.accept_model_choice(&manifest, model_change, accepted_at_ms) {
            Ok(timing) => timing,
            Err(error) => return SessionRefreshOutcome::Refused(error),
        };
        let model_from = model_timing.as_ref().map(|timing| timing.effective);
        // A note sent with system text that didn't change is ignored, as if absent.
        let system_note = system_note.filter(|_| {
            crate::plan_change::system_text_changed(facts.latest_manifest(), &manifest)
        });
        let mut setup = Vec::new();
        let rest =
            match broca_session_loop::run::manifest_parts(&manifest, &mut self.parts, &mut setup) {
                Ok(rest) => rest,
                Err(error) => return SessionRefreshOutcome::Error(format!("{error:?}")),
            };
        let selection = broca_session_loop::plan::recorded_selection(&manifest);
        let applies_from_next_run = applies_from_next_run
            || (crate::model_change::changes_model_in_a_run()
                && self
                    .session
                    .operations
                    .model_selection_waits(selection.as_ref()));
        let record = Record::SessionRefresh(broca_session_store::record::SessionRefresh {
            generation,
            policy,
            run_in_progress,
            applies_from_next_run,
            setup,
            manifest: rest,
            selection,
            refetch,
            system_note,
            accepted_at_ms: Some(accepted_at_ms),
            model_timing,
        });
        if service_tier::manifest_has_tier(&manifest) {
            if let Err(error) = self.require_tier_floor().await {
                return SessionRefreshOutcome::Error(error.into());
            }
        }
        let before = self.account_model_before_refresh().await;
        let old_model_wait = self.model_wait_snapshot();
        match self.append_own(record).await {
            Ok(()) => {
                // What the new plan takes from a module counts at the running run's next hook call.
                if let Err(error) = self.accepted_plan.set(Some(&manifest)) {
                    return SessionRefreshOutcome::Error(error);
                }
                self.account_model_refreshed(before);
                if manifest
                    .plan
                    .as_json_text()
                    .parse::<serde_json::Value>()
                    .ok()
                    .is_some_and(|plan| plan.get("readers").is_some())
                {
                    if let Some(fanout) = &self.fanout {
                        fanout.recheck_read_access();
                    }
                }
                Box::pin(self.publish_model_wait(old_model_wait, model_from.is_some())).await;
                SessionRefreshOutcome::Accepted {
                    run_in_progress,
                    applies_from_next_run,
                    model_from,
                }
            }
            Err(error) => SessionRefreshOutcome::Error(error),
        }
    }

    pub(super) fn accept_model_choice(
        &self,
        manifest: &PlanManifest,
        choice: RefreshChoice,
        accepted_at_ms: u64,
    ) -> Result<Option<ModelTiming>, SessionChangeError> {
        let invalid = |field: &str, message: &str| SessionChangeError::InvalidParams {
            field: field.into(),
            message: message.into(),
        };
        if choice.basis.as_ref().is_some_and(|basis| {
            choice.from != Some(ModelMoment::NextStep)
                || basis.is_empty()
                || basis.chars().nth(200).is_some()
        }) {
            return Err(invalid(
                "model_basis",
                "model_basis must be 1 to 200 characters and requires next_step",
            ));
        }
        let Some(requested) = choice.from else {
            return Ok(None);
        };
        if !model_change::changes_model_in_a_run() {
            return Err(invalid(
                "model_from",
                "model_from is not supported on this session",
            ));
        }
        let requested_model = broca_core::head::manifest_selection(manifest)
            .ok_or_else(|| invalid("model_from", "model_from requires plan.model"))?;
        let session = &self.session;
        let run = session
            .operations
            .run
            .as_ref()
            .filter(|run| run.finished.is_none());
        let effective = run
            .and_then(|run| run.start.as_ref())
            .map(model_change::selection);
        let context = SelectionContext::new(
            true,
            run.zip(effective.as_ref()).map(|(run, effective)| {
                model_change::running(run, effective, &session.address().0)
            }),
        );
        let accepted = accept_refresh(
            &context,
            RefreshInput {
                selection: RefreshSelection::Requested {
                    requested: &requested_model,
                    effective: &requested_model,
                    previous: None,
                },
                timing: Some(model_change::timing(requested)),
                basis: choice.basis.as_deref(),
                accepted_at_ms,
            },
        )
        .map_err(|error| {
            invalid(
                error.field(),
                "this session cannot accept the requested model timing",
            )
        })?;
        let AcceptanceDecision::Fresh(selection) = accepted else {
            unreachable!("an explicit timing always creates a fresh decision");
        };
        Ok(Some(ModelTiming {
            requested,
            basis: choice.basis,
            effective: model_change::moment(selection.choice.timing),
        }))
    }
}
