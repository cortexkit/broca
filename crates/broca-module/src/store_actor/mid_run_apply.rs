//! Tests a live run's pending refresh against the last request sent to the model provider.
//! A draft or cache warm is not the previous model step's request.

use std::time::Instant;

use super::{
    plan_prefix::HistoryPreview,
    send_preview::{HistoryPhases, PreviewPhases},
    Commands, StoreActor,
};
use broca_records::record::PlanManifest;
use broca_session_loop::writer::{RidingCandidate, RidingRefresh};
use broca_session_store::backend::SessionBackend;
use serde_json::Value;

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) async fn riding_refresh(
        &mut self,
        candidate: RidingCandidate,
        mailbox: Option<&mut Commands>,
        phases: &mut PreviewPhases,
    ) -> Option<RidingRefresh> {
        match Box::pin(self.riding_refresh_inner(candidate, mailbox, phases)).await {
            Ok(record) => record,
            Err(error) => {
                tracing::debug!(session = %self.key.session, %error, "the mid-run refresh is still pending");
                None
            }
        }
    }

    async fn riding_refresh_inner(
        &mut self,
        candidate: RidingCandidate,
        mailbox: Option<&mut Commands>,
        phases: &mut PreviewPhases,
    ) -> Result<Option<RidingRefresh>, String> {
        let operations = &self.session.operations;
        let Some(start) = operations.run.as_ref().and_then(|run| run.start.as_ref()) else {
            return Ok(None);
        };
        if start.run_id != candidate.run_id
            || !start.declares_mid_run_apply()
            || candidate.step <= 1
        {
            return Ok(None);
        }
        let Some(plan) = &operations.plan else {
            return Ok(None);
        };
        let Some(pending) = plan
            .pending
            .as_ref()
            .filter(|pending| pending.policy == broca_core::plan_notes::NOTES_UNTIL_REBUILD)
        else {
            return Ok(None);
        };
        let read = |manifest| {
            broca_session_loop::run::stored_manifest(manifest, &self.parts)
                .map_err(|error| format!("read the refresh's stored manifest: {error:?}"))
        };
        let current = match &plan.current {
            Some(current) => Some(read(current)?),
            None => self.frozen_manifest()?,
        };
        let Some(current) = current else {
            return Ok(None);
        };
        let next = read(&pending.manifest)?;
        if !tools_and_system_only(&current, &next)? {
            return Ok(None);
        }

        let generation = pending.generation;
        let run_id = candidate.run_id.clone();
        let step = candidate.step;
        if !self
            .preview_riding_refresh(candidate, mailbox, phases)
            .await?
        {
            return Ok(None);
        }
        let effective = broca_fetch_plan::session_change::EffectiveState::of(
            &next,
            broca_fetch_plan::session_change::Applying {
                generation,
                applied_by: "fold",
            },
        )
        .applied_change();
        Ok(Some(RidingRefresh {
            run_id,
            applied: broca_session_store::record::RefreshApplied {
                generation: effective.generation,
                applied_by: effective.applied_by,
                manifest_digest: effective.manifest_digest,
                composition_digest: effective.composition_digest,
                absent_items: effective.absent_items,
                reason: None,
                at_step: Some(step),
            },
        }))
    }
}

impl<B: SessionBackend + Send + Sync + 'static> HistoryPreview<'_, B> {
    pub(super) async fn riding_refresh_history(
        &self,
        candidate: &RidingCandidate,
        phases: &mut HistoryPhases,
    ) -> Result<bool, String> {
        let started = Instant::now();
        let last = self.last_send().await;
        phases.replay += started.elapsed();
        let Some(last) = last? else {
            return Ok(false);
        };
        let previous = &last.attempt;
        if previous.run_id == candidate.run_id && previous.step_id == candidate.step {
            return Ok(false);
        }
        let route_changed = route_changed_before_step(
            &previous.run_id,
            &last.model,
            candidate,
            self.session
                .operations
                .run
                .as_ref()
                .is_some_and(|run| run.refrozen_render.is_some()),
        );
        // The elapsed lifetime is a run-start rule. Inside a run it cannot prove that the
        // provider discarded its history cache.
        if route_changed {
            return Ok(true);
        }
        let digest: String = previous
            .request_body_sha256
            .0
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let shape = if let Some(shape) = self.request_shapes.get(&digest) {
            shape
        } else {
            let started = Instant::now();
            let replay = self
                .replay_shape_request_measured(previous, &digest, phases)
                .await;
            phases.replay += started.elapsed();
            let replay = replay?;
            let started = Instant::now();
            let shape = self.rebuild_shape(&replay, phases).await;
            phases.render += started.elapsed();
            shape?
        };
        let started = Instant::now();
        let rides = shape.rides(&candidate.shape, 0);
        phases.render += started.elapsed();
        Ok(rides)
    }
}

fn route_changed_before_step(
    run_id: &str,
    model: &broca_protocol::ModelHandle,
    candidate: &RidingCandidate,
    refrozen: bool,
) -> bool {
    // The logical model from RunStart cannot identify a request after a refreeze. Use the
    // exact history comparison in that case, rather than claiming that a route changed.
    !refrozen && run_id == candidate.run_id && model != &candidate.model
}

fn tools_and_system_only(current: &PlanManifest, next: &PlanManifest) -> Result<bool, String> {
    let other_surfaces = |manifest: &PlanManifest| {
        let mut plan: Value = serde_json::from_str(manifest.plan.as_json_text())
            .map_err(|error| error.to_string())?;
        let fields = plan
            .as_object_mut()
            .ok_or("the stored plan is not an object")?;
        let models = fields
            .get("system_text_items")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|item| item.get("facts").and_then(|facts| facts.get("model")))
            .cloned()
            .collect::<Vec<_>>();
        for field in ["tool_items", "system_text_items", "composition_digest"] {
            fields.remove(field);
        }
        if let Some(composition) = fields.get_mut("composition").and_then(Value::as_object_mut) {
            composition.remove("providers");
        }
        Ok::<_, String>((plan, models))
    };
    Ok(current.declarations == next.declarations
        && other_surfaces(current)? == other_surfaces(next)?
        && (current.tools != next.tools || current.system_text != next.system_text))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn a_reported_lapse_requires_the_cache_sends_model_and_route() {
        use crate::store_actor::tests::{bind, executor};
        use broca_session_store::{
            backend::{MemoryBackend, SessionAddr},
            fold::operations::CacheSend,
            head::SessionTriple,
            keys::DeploymentKey,
            session::Session,
        };
        use std::sync::Arc;
        let key = bind();
        let session = Session::create(
            MemoryBackend::default(),
            SessionAddr("0123456789abcdef".into()),
            SessionTriple {
                project_root: key.project_root.to_string_lossy().into_owned(),
                harness: key.harness.clone(),
                session: key.session.clone(),
            },
            &DeploymentKey::new(1, &[7; 32]),
            true,
        )
        .await
        .unwrap();
        let actor = StoreActor::new(
            key,
            session,
            Arc::new(executor(vec![], None)),
            Box::new(broca_session_loop::parts::MemoryParts::default()),
        );
        let send = CacheSend {
            sent_at_ms: 10,
            requested_ttl_ms: Some(100),
            run_id: "missing-route".into(),
        };
        assert!(
            !actor
                .reported_cache_lapsed(
                    Some(&send),
                    &broca_protocol::ModelHandle::new("anthropic", "opus"),
                    10_000,
                )
                .await
        );
    }

    #[test]
    fn a_refrozen_run_does_not_infer_a_route_change_from_its_start() {
        use std::sync::Arc;
        let shape = broca_provider::cache_evidence::request_shape::from_body(
            broca_provider::spec::WireFamilyId::AnthropicMessages,
            br#"{"messages":[]}"#,
        )
        .unwrap();
        let candidate = RidingCandidate {
            run_id: "same-run".into(),
            step: 2,
            model: broca_protocol::ModelHandle::new("anthropic", "current"),
            shape: Arc::new(shape),
        };
        let start = broca_protocol::ModelHandle::new("anthropic", "start");
        assert!(!route_changed_before_step(
            "same-run", &start, &candidate, true
        ));
        assert!(route_changed_before_step(
            "same-run", &start, &candidate, false
        ));
    }

    fn manifest(plan: Value, system_text: &str) -> PlanManifest {
        serde_json::from_value(json!({
            "plan": plan.to_string(), "plan_identity": "fixture", "composition_digest": "fixture",
            "fetches": [], "tools": [], "system_text": system_text, "system_digest": "fixture",
            "join_version": 1, "role_versions": {},
        }))
        .unwrap()
    }

    #[test]
    fn mid_run_apply_does_not_take_a_changed_model_cache_hook_or_compaction_item() {
        let plan = json!({"system_text_items":[{"facts":{"model":"original"}}]});
        let old = manifest(plan.clone(), "old instructions");
        assert!(tools_and_system_only(&old, &manifest(plan.clone(), "new instructions")).unwrap());
        for field in ["model", "cache", "step_transform_items", "compaction_item"] {
            let mut changed = plan.clone();
            changed[field] = json!({"changed":true});
            assert!(
                !tools_and_system_only(&old, &manifest(changed, "new instructions")).unwrap(),
                "allowed {field}"
            );
        }
        let mut changed = plan;
        changed["system_text_items"][0]["facts"]["model"] = "different".into();
        assert!(!tools_and_system_only(&old, &manifest(changed, "new instructions")).unwrap());
    }
}
