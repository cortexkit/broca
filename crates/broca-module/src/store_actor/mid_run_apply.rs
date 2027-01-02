//! Tests a live run's pending refresh against the last request sent to the model provider.
//! A draft or cache warm is not the previous model step's request.

use std::time::Instant;

use super::{
    plan_prefix::HistoryPreview,
    send_preview::{HistoryPhases, PreviewPhases},
    Commands, StoreActor,
};
use crate::plan_change::NEXT_VIEW_REASON;
use broca_protocol::session_change::ON_NEXT_VIEW;
use broca_records::record::PlanManifest;
use broca_session_loop::writer::{RidingCandidate, RidingRefresh};
use broca_session_store::{backend::SessionBackend, record::Record};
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
        let model_rides = crate::model_change::changes_model_in_a_run()
            && broca_session_loop::run::model_riding_point(operations, candidate.step);
        if start.run_id != candidate.run_id
            || !start.declares_mid_run_apply()
            || (!model_rides
                && !broca_session_loop::run::tests_mid_run_refresh(operations, candidate.step))
        {
            return Ok(None);
        }
        let Some(plan) = &operations.plan else {
            return Ok(None);
        };
        let Some(pending) = &plan.pending else {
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
        // A superseded plan can leave the durable plan naming the previous model even after
        // the run has committed the new one. The model field is no longer a plan change for
        // this request. The ordinary preview still compares with the request the new model sent.
        let model_already_applied = crate::model_change::changes_model_in_a_run()
            && operations
                .run
                .as_ref()
                .and_then(|run| run.model_change())
                .is_some_and(|change| {
                    change.phase == broca_session_store::record::ModelChangePhase::Done
                        && change.generation < pending.generation
                })
            && !operations.model_selection_waits(plan.selection.as_ref());
        let compatible = if model_rides {
            compatible_surfaces(&current, &next, ModelSurface::Rides)?
        } else if model_already_applied {
            compatible_surfaces(&current, &next, ModelSurface::AlreadyApplied)?
        } else {
            tools_and_system_only(&current, &next)?
        };
        if !compatible {
            return Ok(None);
        }
        if hides_a_changed_word(&pending.manifest, &current, &next) {
            return Ok(None);
        }

        let generation = pending.generation;
        let policy = pending.policy.clone();
        let reason = (policy == ON_NEXT_VIEW).then(|| NEXT_VIEW_REASON.into());
        let run_id = candidate.run_id.clone();
        let step = candidate.step;
        if !model_rides
            && !self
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
        let operations = &self.session.operations;
        let notes = operations
            .plan
            .as_ref()
            .map_or(&[][..], |plan| plan.notes.as_slice());
        let earlier = operations
            .run
            .as_ref()
            .filter(|run| run.run_id == run_id)
            .map_or(&[][..], |run| run.removals.as_slice());
        let removals = crate::plan_notes::removal_snapshot(Some(&current), &next, notes, earlier);
        Ok(Some(RidingRefresh {
            run_id,
            policy,
            applied: broca_session_store::record::RefreshApplied {
                generation: effective.generation,
                applied_by: effective.applied_by,
                manifest_digest: effective.manifest_digest,
                composition_digest: effective.composition_digest,
                absent_items: effective.absent_items,
                reason,
                at_step: Some(step),
                removals,
            },
        }))
    }
}

impl<B: SessionBackend + Send + Sync + 'static> HistoryPreview<'_, B> {
    /// The view at acceptance. Returns `None` if the step had already started at acceptance
    /// or has sent an attempt. Resuming the step does not move the original StepStart cutoff.
    async fn view_baseline(
        &self,
        generation: u64,
        step: Option<&RidingCandidate>,
    ) -> Result<Option<u64>, String> {
        // Use the last ViewApplied before the refresh, even if the associated model attempt
        // hasn't been recorded. A crash between ViewApplied and the send can delay the apply
        // until a newer view. A refused or deferred view has no ViewApplied to count.
        let mut accepted = false;
        let mut version = None;
        let mut step_started = step.is_none();
        let mut before_step = step.is_none();
        let mut ineligible = false;
        self.session
            .ledger_tail_until(|record| {
                match record {
                    Record::SessionRefresh(refresh) if refresh.generation == generation => {
                        accepted = true;
                    }
                    Record::ViewApplied(view) if accepted && version.is_none() => {
                        version = Some(view.version);
                    }
                    Record::StepStart(start)
                        if step.is_some_and(|step| step.run_id == start.run_id) =>
                    {
                        let step = step.expect("matched the candidate run");
                        if start.step_id == step.step {
                            step_started = true;
                            ineligible = accepted;
                        } else if start.step_id < step.step {
                            before_step = true;
                        }
                    }
                    Record::RunStart(start)
                        if step.is_some_and(|step| step.run_id == start.run_id) =>
                    {
                        before_step = true;
                    }
                    Record::Attempt(attempt)
                        if step.is_some_and(|step| {
                            step.run_id == attempt.run_id
                                && step.step == attempt.step_id
                                && attempt.sent_at_ms.is_some()
                                && attempt.is_cut()
                        }) =>
                    {
                        ineligible = true
                    }
                    _ => {}
                }
                ineligible || (accepted && version.is_some() && before_step)
            })
            .await
            .map_err(|error| format!("read the refresh's view baseline: {error:?}"))?;
        if ineligible {
            return Ok(None);
        }
        if !accepted {
            return Err(format!(
                "the pending refresh {generation} has no acceptance record"
            ));
        }
        if !step_started {
            return Err("the candidate request has no step start".into());
        }
        Ok(Some(version.unwrap_or(0)))
    }

    pub(super) async fn next_view_at_run_start(&self, generation: u64) -> Result<bool, String> {
        let operations = &self.session.operations;
        let accepted = operations
            .view_accepted
            .as_ref()
            .map_or(0, |view| view.version);
        let applied = operations
            .view_applied
            .as_ref()
            .map_or(0, |view| view.view.version);
        if accepted.max(applied) == 0 {
            return Ok(false);
        }
        let baseline = self.view_baseline(generation, None).await?.unwrap_or(0);
        if applied > baseline {
            return Ok(true);
        }
        if accepted <= baseline {
            return Ok(false);
        }
        // Publication alone isn't a view point. Preview which view the next request can render:
        // a view can become invalid between its acceptance and the step boundary.
        let (opts, _, _) = Box::pin(broca_session_loop::run::next_history_request(
            self.session,
            self.parts,
            self.key,
            None,
            None,
        ))
        .await
        .map_err(|error| format!("preview the next request's view: {error:?}"))?;
        Ok(opts.applied_view_version > baseline)
    }

    pub(super) async fn riding_refresh_history(
        &self,
        candidate: &RidingCandidate,
        phases: &mut HistoryPhases,
    ) -> Result<bool, String> {
        if let Some(pending) = self
            .session
            .operations
            .plan
            .as_ref()
            .and_then(|plan| plan.pending.as_ref())
            .filter(|pending| pending.policy == ON_NEXT_VIEW)
        {
            let Some(baseline) = self
                .view_baseline(pending.generation, Some(candidate))
                .await?
            else {
                return Ok(false);
            };
            if candidate.view_version > baseline {
                return Ok(true);
            }
        }
        let Some(candidate_shape) = &candidate.shape else {
            return Ok(false);
        };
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
            Box::pin(self.cold_previous(previous, last.replay_seq, &digest, phases))
                .await?
                .shape
        };
        let started = Instant::now();
        let rides = shape.rides(candidate_shape, 0);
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

/// Whether the plan `next` ends its turns with another word than `current`, and `pending`, the
/// reference to it, doesn't say so. An earlier build that accepted the refresh kept no word there,
/// so nobody who follows the run could be told of the change. As in that build, such a change waits
/// for the next run.
fn hides_a_changed_word(
    pending: &broca_session_store::fold::operations::ManifestRef,
    current: &PlanManifest,
    next: &PlanManifest,
) -> bool {
    pending.reply().turn_end_word.is_none()
        && current.reply().turn_end_word != next.reply().turn_end_word
}

fn tools_and_system_only(current: &PlanManifest, next: &PlanManifest) -> Result<bool, String> {
    compatible_surfaces(current, next, ModelSurface::Unchanged)
}

#[derive(Clone, Copy)]
enum ModelSurface {
    Unchanged,
    Rides,
    AlreadyApplied,
}

fn compatible_surfaces(
    current: &PlanManifest,
    next: &PlanManifest,
    model: ModelSurface,
) -> Result<bool, String> {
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
        for field in [
            "tool_items",
            "system_text_items",
            "composition_digest",
            "reply_method",
            "turn_end_word",
        ] {
            fields.remove(field);
        }
        if !matches!(model, ModelSurface::Unchanged) {
            fields.remove("model");
        }
        if let Some(composition) = fields.get_mut("composition").and_then(Value::as_object_mut) {
            composition.remove("providers");
        }
        Ok::<_, String>((
            plan,
            (!matches!(model, ModelSurface::Rides)).then_some(models),
        ))
    };
    Ok(current.declarations == next.declarations
        && other_surfaces(current)? == other_surfaces(next)?
        && (matches!(model, ModelSurface::Rides)
            || current.tools != next.tools
            || current.system_text != next.system_text
            || current.reply() != next.reply()))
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
            view_version: 0,
            shape: Some(Arc::new(shape)),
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

    /// What a plan says about replies can change inside a run, alone or with its instructions.
    #[test]
    fn mid_run_apply_takes_a_changed_reply_method_or_end_of_turn_word() {
        let plan = json!({"system_text_items": []});
        let old = manifest(plan.clone(), "instructions");
        assert!(!tools_and_system_only(&old, &old).unwrap());
        for (field, value) in [("reply_method", "say"), ("turn_end_word", "sent")] {
            let mut changed = plan.clone();
            changed[field] = value.into();
            for text in ["instructions", "new instructions"] {
                let next = manifest(changed.clone(), text);
                assert!(tools_and_system_only(&old, &next).unwrap(), "{field}");
            }
        }
    }

    #[test]
    fn a_changed_word_that_an_earlier_build_did_not_keep_waits_for_the_next_run() {
        use broca_session_store::fold::operations::ManifestRef;
        let kept = |rest: Value| ManifestRef {
            parts: Vec::new(),
            rest: Some(rest),
        };
        let old = manifest(json!({}), "instructions");
        let worded = manifest(json!({"turn_end_word": "sent"}), "instructions");
        let earlier = kept(json!({"plan_identity": "fixture"}));
        assert!(hides_a_changed_word(&earlier, &old, &worded));
        assert!(!hides_a_changed_word(&earlier, &worded, &worded));
        let told = kept(json!({"turn_end_word": "sent"}));
        assert!(!hides_a_changed_word(&told, &old, &worded));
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

    #[test]
    fn mid_run_model_a_stale_plan_selection_does_not_block_the_ordinary_ride() {
        let old = manifest(
            json!({"model":{"provider":"stub", "model":"a"}}),
            "old instructions",
        );
        let mut plan = json!({"model":{"provider":"stub", "model":"b"}});
        let next = manifest(plan.clone(), "new instructions");
        assert!(!tools_and_system_only(&old, &next).unwrap());
        assert!(compatible_surfaces(&old, &next, ModelSurface::AlreadyApplied).unwrap());
        assert!(!compatible_surfaces(
            &old,
            &manifest(plan.clone(), "old instructions"),
            ModelSurface::AlreadyApplied
        )
        .unwrap());
        plan["compaction_item"] = json!({"provider":"fixture"});
        assert!(!compatible_surfaces(
            &old,
            &manifest(plan, "new instructions"),
            ModelSurface::AlreadyApplied
        )
        .unwrap());
    }
}
