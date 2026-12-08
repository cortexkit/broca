//! Rebuild a run's admission from its start and any plan changes it already applied.

use super::*;
use crate::writer::StepBoundary;
use broca_records::record::PlanManifest;
use std::collections::BTreeSet;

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
                state.signed_floor = Some(apply.boundary.clone());
            }
            let offered: BTreeSet<_> = tools.iter().map(|tool| tool.name.as_str()).collect();
            state
                .removed_tools
                .retain(|name| !offered.contains(name.as_str()));
            state.removed_tools.extend(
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
        admission.mid_run = state;
    }
}
