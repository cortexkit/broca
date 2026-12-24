use broca_core::RunControl;
use broca_protocol::{session_change::NoteKind, tool_addition::ToolAdditionForm, ModelHandle};
use broca_provider::{turn_system, wire::FrozenRenderConfig};
use broca_session_loop::parts::PartReadError;
use broca_session_store::fold::operations::Plan;

pub(crate) fn form(model: &ModelHandle, frozen: &serde_json::Value) -> Option<ToolAdditionForm> {
    let frozen: FrozenRenderConfig = serde_json::from_value(frozen.clone()).ok()?;
    turn_system::tool_addition::frozen_form(&frozen, &model.provider_module_id)
}

pub(crate) fn text_form(frozen: &serde_json::Value) -> Option<bool> {
    serde_json::from_value::<FrozenRenderConfig>(frozen.clone())
        .ok()
        .map(|frozen| turn_system::supported(&frozen))
}

/// The input was already prepared under the previous plan. It is the accepted user input,
/// especially for a queued send, so a late apply changes system instructions and tools without
/// running the hook that prepared the user's input again.
pub fn reconcile_note_route(
    control: &mut RunControl,
    req: &mut broca_core::RunRequest,
    plan: Option<&Plan>,
    parts: &dyn broca_session_loop::parts::Parts,
    frozen: &serde_json::Value,
) -> Result<(), broca_core::RunError> {
    let Some(apply) = control.note_route.take() else {
        return Ok(());
    };
    let Ok(config) = serde_json::from_value::<FrozenRenderConfig>(frozen.clone()) else {
        drop_unrenderable(control, plan);
        return Ok(());
    };
    // Account, endpoint and cloud-project changes alone do not prove that the provider's cache
    // namespace changed. A different wire family or wire model does.
    let route_changed = apply
        .family
        .as_deref()
        .is_some_and(|family| frozen["family_id"] != family)
        || apply
            .wire_model_id
            .as_ref()
            .is_some_and(|model| model != &config.wire_model_id);
    if !route_changed {
        // A missing form is not evidence that the route lost its prefix. Keep removal
        // refusals, which apply even when there is no note to show them to the model.
        if let Some(delivery) = control.plan_notes.as_mut() {
            delivery.notes.retain(|note| {
                turn_system::tool_addition::carries_form(
                    &config,
                    &req.model.provider_module_id,
                    (note.kind == NoteKind::ToolAddition).then_some(note.form.as_str()),
                )
            });
            if delivery.notes.is_empty() && delivery.refused_tools.is_empty() {
                control.plan_notes = None;
            }
        }
        return Ok(());
    }
    use broca_fetch_plan::session_change::{Applying, EffectiveState, PendingState};
    let Some((plan, pending)) = plan.and_then(|plan| Some((plan, plan.pending.as_ref()?))) else {
        drop_unrenderable(control, plan);
        return Ok(());
    };
    let read_manifest = || broca_session_loop::run::stored_manifest(&pending.manifest, parts);
    let manifest = read_manifest()
        .or_else(|_| read_manifest())
        .map_err(|error| {
            let text =
                format!("the late plan apply could not read the pending manifest: {error:?}");
            // A part that couldn't be read just now may be readable later; one that is damaged
            // or missing won't be.
            let damaged = pending
                .manifest
                .parts
                .iter()
                .any(|part| matches!(parts.get_checked(part), Err(PartReadError::Damaged(_))));
            if damaged {
                broca_core::RunError::WaitingCantHelp(text)
            } else {
                broca_core::RunError::Transient(text)
            }
        })?;
    let valid_scope =
        crate::plan_episode::require_confining_scope(Some(&manifest), req.scope.as_ref()).is_ok();
    let valid_model = broca_fetch_plan::session_change::check_applying_model(
        &PendingState {
            generation: pending.generation,
            policy: pending.policy.clone(),
            manifest: manifest.clone(),
        },
        &req.model,
        req.variant.as_deref(),
    )
    .is_ok();
    if !valid_scope || !valid_model {
        drop_unrenderable(control, Some(plan));
        return Ok(());
    }
    let mut change = EffectiveState::of(
        &manifest,
        Applying {
            generation: pending.generation,
            applied_by: "fold",
        },
    )
    .applied_change();
    change.removals =
        super::removal_snapshot(control.manifest.as_deref(), &manifest, &plan.notes, &[]);
    if pending.policy == broca_protocol::session_change::ON_NEXT_VIEW {
        change.reason = Some(crate::plan_change::NEXT_VIEW_REASON.into());
    }
    req.tools = manifest.tools.as_ref().clone();
    req.policy_allowed = req.tools.iter().map(|tool| tool.name.clone()).collect();
    control.new_log_compaction_plan_version =
        crate::plan_episode::plan_compaction_version(Some(&manifest));
    control.manifest = Some(manifest);
    control.applies_refresh = Some(change);
    control.plan_notes = None;
    control.rebuild_point = true;
    Ok(())
}

fn drop_unrenderable(control: &mut RunControl, plan: Option<&Plan>) {
    if let Some(delivery) = control.plan_notes.as_mut() {
        let tracks_removal = super::removals::ORIGINATE_REMOVALS
            || !delivery.moved_tools.is_empty()
            || plan.is_some_and(|plan| {
                let refusals = broca_session_loop::run::plan_notes::pending_refusals(&plan.notes);
                delivery.refused_tools.iter().any(|name| {
                    refusals
                        .get(name.as_str())
                        .is_some_and(|gate| gate.was_moved)
                })
            });
        if tracks_removal && !delivery.refused_tools.is_empty() {
            // A route that cannot carry the correction still keeps the pending gate in force.
            delivery.notes.clear();
            return;
        }
    }
    control.plan_notes = None;
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_core::{run::NoteRouteApply, RunError};
    use broca_protocol::session_change::{DeliveredNote, NotesDelivery, NOTE_FORM_TURN_SYSTEM};
    use broca_session_loop::parts::Parts;
    use broca_session_store::{
        codec::Digest,
        record::{PartKind, PartRef},
    };

    fn run_request() -> broca_core::RunRequest {
        broca_core::RunRequest::from_submission(
            serde_json::from_value(serde_json::json!({
                "model": {"provider_module_id": "anthropic", "model_id": "claude-opus-5-5"},
                "input": [{"role": "user", "content": [{"type": "text", "text": "Read a file"}]}]
            }))
            .unwrap(),
            broca_protocol::RunId("late-route".into()),
            broca_protocol::BindIdentity::new("/synthetic", "tests", "replay"),
            broca_protocol::SubmissionId("submission".into()),
        )
    }

    /// Parts that can't be read, as damaged or only for the moment.
    struct Unreadable {
        damaged: bool,
    }

    impl Parts for Unreadable {
        fn put(&mut self, _: PartKind, _: &serde_json::Value) -> Result<PartRef, String> {
            unreachable!("only reads happen here")
        }

        fn get(&self, _: &PartRef) -> Result<serde_json::Value, String> {
            Err("unreadable".into())
        }

        fn get_checked(&self, _: &PartRef) -> Result<serde_json::Value, PartReadError> {
            Err(if self.damaged {
                PartReadError::Damaged("unreadable".into())
            } else {
                PartReadError::Transient("unreadable".into())
            })
        }
    }

    /// A queued send waits for a stored part that can't be read just now, and not for a damaged
    /// one. Both refusals read the same.
    #[test]
    fn only_a_damaged_pending_manifest_is_a_refusal_no_wait_can_help() {
        let config = broca_provider::families::anthropic_apikey_frozen_config("claude-opus-5-5");
        let frozen = serde_json::to_value(&config).unwrap();
        let mut plan = Plan::default();
        plan.pending.get_or_insert_default().manifest.parts = vec![PartRef {
            kind: PartKind::Plan,
            digest: Digest([7; 32]),
        }];
        let refused = |damaged| {
            let mut control = RunControl {
                note_route: Some(NoteRouteApply {
                    family: None,
                    wire_model_id: Some("another-model".into()),
                }),
                ..Default::default()
            };
            let parts = Unreadable { damaged };
            reconcile_note_route(
                &mut control,
                &mut run_request(),
                Some(&plan),
                &parts,
                &frozen,
            )
            .unwrap_err()
        };
        let (damaged, passing) = (refused(true), refused(false));
        assert!(
            matches!(damaged, RunError::WaitingCantHelp(_)),
            "{damaged:?}"
        );
        assert!(matches!(passing, RunError::Transient(_)), "{passing:?}");
        assert_eq!(damaged.to_string(), passing.to_string());
    }

    #[test]
    fn late_route_without_note_form_preserves_a_recorded_pending_moved_refusal() {
        let config = broca_provider::families::anthropic_apikey_frozen_config("claude-opus-5-5");
        assert!(!turn_system::supported(&config));
        let frozen = serde_json::to_value(&config).unwrap();
        let mut req = run_request();
        let mut control = RunControl {
            note_route: Some(NoteRouteApply {
                family: Some(frozen["family_id"].as_str().unwrap().into()),
                wire_model_id: Some(config.wire_model_id),
            }),
            plan_notes: Some(NotesDelivery {
                generation: 1,
                model_key: "anthropic:claude-opus-5-5".into(),
                refused_tools: vec!["read".into()],
                moved_tools: vec!["read".into()],
                notes: vec![DeliveredNote {
                    kind: NoteKind::ToolRemoval,
                    text: "Tool \"read\" is now available only inside code programs. \
                           Call it as tools.read from codemode, not directly."
                        .into(),
                    form: NOTE_FORM_TURN_SYSTEM.into(),
                    tool: None,
                    tool_dispatch: None,
                }],
            }),
            ..Default::default()
        };
        reconcile_note_route(
            &mut control,
            &mut req,
            None,
            &broca_session_loop::parts::MemoryParts::default(),
            &frozen,
        )
        .unwrap();
        assert!(control.note_route.is_none());
        assert!(control.applies_refresh.is_none());
        let pending = control.plan_notes.unwrap();
        assert!(pending.notes.is_empty());
        assert_eq!(pending.refused_tools, ["read"]);
        assert_eq!(pending.moved_tools, ["read"]);
    }
}
