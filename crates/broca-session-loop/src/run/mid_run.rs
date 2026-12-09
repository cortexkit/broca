//! Rebuild a run's admission from its start and any plan changes it already applied.

use super::*;
use crate::writer::StepBoundary;
use broca_records::record::PlanManifest;
use std::collections::BTreeSet;

pub(super) fn declared(operations: &broca_session_store::fold::operations::Operations) -> bool {
    operations
        .run
        .as_ref()
        .and_then(|run| run.start.as_ref())
        .is_some_and(broca_session_store::record::RunStart::declares_mid_run_apply)
        || operations
            .owner
            .first_start
            .as_ref()
            .is_some_and(broca_session_store::record::RunStart::declares_mid_run_apply)
}

/// Whether this run and pending change are eligible for a mid-run riding decision.
pub fn tests_mid_run_refresh(
    operations: &broca_session_store::fold::operations::Operations,
    step: u64,
) -> bool {
    let ordinary_run = operations
        .run
        .as_ref()
        .and_then(|run| run.start.as_ref())
        .and_then(|start| start.origin.as_ref())
        .is_none_or(|origin| !matches!(origin["kind"].as_str(), Some("fork" | "code_mode")));
    step > 1
        && ordinary_run
        && declared(operations)
        && operations
            .plan
            .as_ref()
            .and_then(|plan| plan.pending.as_ref())
            .is_some_and(|pending| pending.policy == broca_core::plan_notes::NOTES_UNTIL_REBUILD)
}

pub(super) async fn after_refreeze<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    previous: &Admission,
) -> Result<Admission, LoopError> {
    let run = run_state(writer);
    if declared(writer.operations()) || !previous.mid_run.replay.is_empty() {
        let replay = read(writer, parts, &run.run_id, run.completed_steps + 1).await?;
        resumed_admission(run, parts, &replay)
    } else {
        resumed_admission(run, parts, &previous.mid_run.replay)
    }
}

pub(super) async fn apply<W: Writer, P: Provider>(
    writer: &mut W,
    parts: &dyn Parts,
    provider: &P,
    admission: &Admission,
    step: u64,
    opts: &Arc<CallOptions>,
) -> Result<Option<Admission>, LoopError> {
    if !tests_mid_run_refresh(writer.operations(), step) {
        return Ok(None);
    }
    let Some(draft) = provider.draft_request_shape(opts).await else {
        return Ok(None);
    };
    let Some(record) = writer
        .riding_refresh(crate::writer::RidingCandidate {
            run_id: admission.run_id.clone(),
            step,
            model: draft
                .routed_model
                .unwrap_or_else(|| admission.model.clone()),
            shape: draft.shape,
        })
        .await?
    else {
        return Ok(None);
    };
    let Record::RefreshApplied(apply) = &record else {
        return Err(LoopError::Unsupported(
            "a riding decision that is not a refresh",
        ));
    };
    let generation = apply.generation;
    let mut record = Some(record);
    let committed = writer
        .append_with(
            &mut |_, operations, _| {
                operations
                    .plan
                    .as_ref()
                    .and_then(|plan| plan.pending.as_ref())
                    .filter(|pending| {
                        pending.generation == generation
                            && pending.policy == broca_core::plan_notes::NOTES_UNTIL_REBUILD
                    })
                    .and_then(|_| record.take())
                    .into_iter()
                    .collect()
            },
            true,
        )
        .await?;
    if committed.is_empty() {
        return Ok(None);
    }
    let replay = read(writer, parts, &admission.run_id, step).await?;
    let mut next = admission.clone();
    let applied = replay.0.last().ok_or(LoopError::Unsupported(
        "the committed refresh did not replay",
    ))?;
    let mut state = std::mem::take(&mut next.mid_run);
    state.apply(&mut next, applied);
    state.replay = replay;
    next.mid_run = state;
    Ok(Some(next))
}

pub(super) async fn ride_owed<W: Writer>(
    writer: &W,
    run_id: &str,
    step: u64,
) -> Result<bool, LoopError> {
    let records = writer.open_run_tail(run_id, 0).await?;
    Ok(ride_owed_in(&records, run_id, step))
}

fn ride_owed_in(records: &[(u64, Record)], run_id: &str, step: u64) -> bool {
    let mut owed = false;
    for (_, record) in records {
        match record {
            Record::RefreshApplied(apply) if apply.at_step == Some(step) => owed = true,
            Record::ViewApplied(view) if view.step_id == step => owed = false,
            Record::Attempt(attempt)
                if attempt.step_id == step
                    && attempt.run_id == run_id
                    && attempt.sent_at_ms.is_some()
                    && crate::writer::is_cut_attempt(record) =>
            {
                owed = false
            }
            _ => {}
        }
    }
    // A no-view ride leaves nothing to replay, so only a later applied view or a sent request
    // proves that recovery must not repeat the surface-change ride.
    owed
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn rebuild_after_apply<W: Writer, P: Provider, T>(
    writer: &mut W,
    admission: &Admission,
    mut live: CallOptions,
    signed_floor: Option<u64>,
    seams: &Seams<'_, P, T>,
    compaction: Option<&crate::compaction::Ctx>,
    step: u64,
    kept: &mut crate::compaction::prompt::KeptPrompt,
    rendered: &broca_core::compaction_v2::render::RenderCache,
    media_step: &mut crate::compaction::media::Step,
) -> Result<CallOptions, LoopError> {
    live.tools = Arc::clone(&admission.tools);
    Arc::make_mut(&mut live.render_episodes).signed_floor = signed_floor;
    let Some(ctx) = compaction else {
        return Ok(live);
    };
    match crate::compaction::prepare(
        writer, admission, seams, ctx, step, live, kept, rendered, None, None, media_step, false,
        true,
    )
    .await?
    {
        crate::compaction::Send::Ready(ready) => Ok(*ready),
        crate::compaction::Send::Unavailable(message) => Err(LoopError::Parts(message)),
        _ => Err(LoopError::Parts(
            "the surface-change ride could not prepare a request".into(),
        )),
    }
}

pub(super) fn finish_applied_step(
    live: &CallOptions,
    mut rebuilt: CallOptions,
    fallback: &mut Option<CallOptions>,
    shown: &mut Vec<broca_session_store::record::TagRange>,
    project_fallback: impl FnOnce(&CallOptions) -> Result<Option<CallOptions>, LoopError>,
    final_tags: impl FnOnce() -> Vec<broca_session_store::record::TagRange>,
) -> Result<CallOptions, LoopError> {
    rebuilt.step_context.clone_from(&live.step_context);
    *fallback = project_fallback(&rebuilt)?;
    *shown = final_tags();
    Ok(rebuilt)
}

/// A run's frozen choices, including any refreezes. Its input is already in the conversation.
pub(super) fn frozen_admission(
    run: &broca_session_store::fold::operations::Run,
    parts: &dyn Parts,
) -> Result<Admission, LoopError> {
    let start = run.start.as_ref().ok_or(LoopError::Unsupported(
        "a run whose start isn't in the fold",
    ))?;
    // An unfinished run renders under the compaction plan version it froze.
    if let (Some(version), None) = (start.compaction_plan_version, run.finished) {
        broca_core::compaction_v2::conditions::check_plan_version(version)
            .map_err(LoopError::Parts)?;
    }
    let mut admission = admission_of_start(start, parts)?;
    // Refreezes are kept in the ledger rather than shared setup parts.
    if let Some(refrozen) = &run.refrozen_render {
        admission.render_config = Arc::new(refrozen["render_config"].clone());
        admission.renderer_version = decode::<u32>(Some(refrozen["renderer_version"].clone()))?
            .unwrap_or(admission.renderer_version);
    }
    if let Some(selection) = &run.refrozen_auth {
        admission.auth_selection = decode(Some(selection.clone()))?;
    }
    if run.structured_downgraded {
        downgrade_render_config(&mut admission.render_config);
    }
    Ok(admission)
}

pub(super) fn resumed_admission(
    run: &broca_session_store::fold::operations::Run,
    parts: &dyn Parts,
    replay: &Replay,
) -> Result<Admission, LoopError> {
    let mut admission = frozen_admission(run, parts)?;
    replay.overlay(&mut admission, run.completed_steps + 1);
    Ok(admission)
}

#[derive(Debug, Clone, Default)]
pub(super) struct Replay(Arc<[Applied]>);

#[derive(Debug)]
struct Applied {
    step: u64,
    manifest: Arc<PlanManifest>,
    system: Option<Arc<Vec<Message>>>,
    boundary: StepBoundary,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct State {
    pub(super) replay: Replay,
    pub(super) removed_tools: BTreeSet<String>,
    pub(super) signed_floor: Option<StepBoundary>,
}

pub(super) fn has_applied_change<W: Writer>(writer: &W) -> bool {
    writer
        .operations()
        .plan
        .as_ref()
        .is_some_and(|plan| plan.applied_generation != 0)
}

/// A session without an applied change has no step applies. Otherwise read its run's ledger
/// once and keep the frozen parts for any refreeze or account change during the continuation.
pub(super) async fn read<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    run_id: &str,
    step: u64,
) -> Result<Replay, LoopError> {
    if !has_applied_change(writer) {
        return Ok(Replay::default());
    }
    let contract = writer
        .operations()
        .run
        .as_ref()
        .and_then(|run| run.start.as_ref())
        .is_some_and(|start| start.compaction_plan_version.is_some());
    read_for_contract(writer, parts, run_id, step, contract).await
}

pub(super) async fn read_for_contract<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    run_id: &str,
    step: u64,
    contract: bool,
) -> Result<Replay, LoopError> {
    if !has_applied_change(writer) {
        return Ok(Replay::default());
    }
    let mut applies = Vec::new();
    for apply in writer.mid_run_applies(run_id, step).await? {
        let manifest = stored_manifest(&apply.manifest, parts)?;
        let system = contract
            .then(|| manifest_system(&apply.manifest, &manifest, parts))
            .transpose()?;
        applies.push(Applied {
            step: apply.step,
            manifest,
            system,
            boundary: apply.boundary,
        });
    }
    Ok(Replay(applies.into()))
}

impl Replay {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Apply only boundaries the requested step has reached, starting from the original start.
    pub(super) fn overlay(&self, admission: &mut Admission, step: u64) {
        let mut state = State {
            replay: self.clone(),
            ..Default::default()
        };
        for apply in self.0.iter().filter(|apply| apply.step <= step) {
            state.apply(admission, apply);
        }
        admission.mid_run = state;
    }
}

impl State {
    fn apply(&mut self, admission: &mut Admission, apply: &Applied) {
        let system_changed = admission
            .manifest
            .as_ref()
            .map_or("", |plan| plan.system_text.as_str())
            != apply.manifest.system_text;
        let tools = &apply.manifest.tools;
        let tool_set = |tools: &[Tool]| {
            broca_core::signed_floor::tool_set_digest(tools, &admission.render_config)
        };
        if system_changed || tool_set(&admission.tools) != tool_set(tools) {
            self.signed_floor = Some(apply.boundary.clone());
        }
        let offered: BTreeSet<_> = tools.iter().map(|tool| tool.name.as_str()).collect();
        self.removed_tools
            .retain(|name| !offered.contains(name.as_str()));
        self.removed_tools.extend(
            admission
                .tools
                .iter()
                .filter(|tool| !offered.contains(tool.name.as_str()))
                .map(|tool| tool.name.clone()),
        );
        admission.tools = Arc::clone(tools);
        admission.manifest = Some(Arc::clone(&apply.manifest));
        if let Some(system) = &apply.system {
            admission.global_system = Arc::clone(system);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use broca_session_store::record::{RefreshApplied, ViewApplied};

    #[test]
    fn an_apply_replaces_the_fallback_projection_before_a_refusal_can_resend() {
        let live = CallOptions::new(vec![]);
        let rebuilt = CallOptions::new(vec![]);
        let mut fallback = Some(live.clone());
        finish_applied_step(
            &live,
            rebuilt,
            &mut fallback,
            &mut Vec::new(),
            |_| Ok(None),
            Vec::new,
        )
        .unwrap();
        assert!(
            fallback.is_none(),
            "a discarded fallback projection could still be resent"
        );
    }

    #[test]
    fn an_apply_preserves_the_live_session_address_and_selected_account() {
        let mut live = CallOptions::new(vec![]);
        live.step_context = Some(StepContext {
            run_id: "run".into(),
            step_index: 2,
            session_address: Some("session-address".into()),
            credential_id: Some("selected-credential".into()),
            account_ref: Some("selected-account".into()),
            max_output_tokens: Some(64),
        });
        let rebuilt = finish_applied_step(
            &live,
            CallOptions::new(vec![]),
            &mut None,
            &mut Vec::new(),
            |_| Ok(None),
            Vec::new,
        )
        .unwrap();
        assert_eq!(rebuilt.step_context, live.step_context);
    }

    #[test]
    fn an_apply_stamps_the_tags_of_the_final_view() {
        use broca_session_store::record::TagRange;
        let mut shown = TagRange::of_sorted(&[1, 2, 3]);
        let final_tags = TagRange::of_sorted(&[2, 3, 10]);
        finish_applied_step(
            &CallOptions::new(vec![]),
            CallOptions::new(vec![]),
            &mut None,
            &mut shown,
            |_| Ok(None),
            || final_tags.clone(),
        )
        .unwrap();
        assert_eq!(shown, final_tags);
    }

    #[test]
    fn recovery_owes_only_the_surface_ride_until_a_new_view_or_send() {
        let view = || {
            Record::ViewApplied(ViewApplied {
                step_id: 2,
                version: 1,
                checksum: String::new(),
                head_kept: None,
            })
        };
        let apply = Record::RefreshApplied(RefreshApplied {
            generation: 1,
            applied_by: "fold".into(),
            manifest_digest: "changed".into(),
            composition_digest: None,
            absent_items: Vec::new(),
            reason: None,
            at_step: Some(2),
        });
        let mut records = vec![(1, view())];
        assert!(!ride_owed_in(&records, "run", 2));
        records.push((2, apply));
        assert!(ride_owed_in(&records, "run", 2));
        records.push((3, view()));
        assert!(!ride_owed_in(&records, "run", 2));
    }
}
