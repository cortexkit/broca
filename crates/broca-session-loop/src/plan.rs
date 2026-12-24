//! What a session's fetch plan decides now, read from the store's operational fold
//! (`Operations::plan`) and the setup parts its manifests are stored as: the senders the
//! session admits and the model a send that leaves its model to the session runs on. Both
//! follow the session's latest accepted refresh from its acceptance, before any run applies
//! it, according to `broca_core::head::HeadProjection` and
//! `SessionOwnershipV1::effective_senders`. Every reader in the session store asks here,
//! never the first run's manifest.

use std::sync::Arc;

use broca_session_store::fold::operations::{ManifestRef, Operations};
use cortexkit_role_llm_runner::delivery_order::PlanSender;
use cortexkit_role_llm_runner::head_selection::PlanModel;
use serde_json::Value;

use crate::parts::Parts;

/// The manifest the session's senders come from: the latest accepted refresh's once one was
/// accepted, else the one the session's first run froze. `None` for a session without a plan.
pub fn sender_manifest(
    operations: &Operations,
    parts: &dyn Parts,
) -> Result<Option<Arc<broca_records::record::PlanManifest>>, String> {
    if let Some(accepted) = accepted(operations) {
        return stored(accepted, parts).map(Some);
    }
    first_manifest(operations, parts)
}

/// The plan senders the session admits now, each with its grants and templates: what every
/// sender check in the session store reads.
pub fn senders(operations: &Operations, parts: &dyn Parts) -> Result<Vec<PlanSender>, String> {
    Ok(sender_manifest(operations, parts)?
        .as_deref()
        .map(|manifest| broca_core::admission::plan_senders(&manifest.plan))
        .unwrap_or_default())
}

/// Whether a refresh was accepted, which makes its senders the session's sender policy: from
/// then on a sender its plan doesn't name is refused rather than treated as before.
pub fn refreshed(operations: &Operations) -> bool {
    accepted(operations).is_some()
}

/// The model the session's plan chooses for its next runs: the latest refresh that chooses one,
/// else the first run's plan. `None` when no plan chooses one.
pub fn selection(operations: &Operations, parts: &dyn Parts) -> Result<Option<PlanModel>, String> {
    if let Some(selection) = operations
        .plan
        .as_ref()
        .and_then(|plan| plan.selection.as_ref())
    {
        return serde_json::from_value(selection.clone())
            .map(Some)
            .map_err(|error| format!("a refresh's recorded model choice: {error}"));
    }
    Ok(first_manifest(operations, parts)?
        .as_deref()
        .and_then(broca_core::head::manifest_selection))
}

/// The model selected by the `manifest`'s plan, as recorded by a refresh
/// (`SessionRefresh::selection`), using `broca_core::head::manifest_selection` to read the
/// plan's `model`.
pub fn recorded_selection(manifest: &broca_records::record::PlanManifest) -> Option<Value> {
    broca_core::head::manifest_selection(manifest)
        .map(|selection| serde_json::to_value(selection).expect("a plan model encodes"))
}

fn accepted(operations: &Operations) -> Option<&ManifestRef> {
    operations.plan.as_ref()?.accepted.as_ref()
}

/// The manifest in force for the session's latest run, with every change applied to it since.
pub fn applied_manifest(
    operations: &Operations,
    parts: &dyn Parts,
) -> Result<Option<Arc<broca_records::record::PlanManifest>>, String> {
    if let Some(plan) = &operations.plan {
        return plan
            .current
            .as_ref()
            .map(|manifest| stored(manifest, parts))
            .transpose();
    }
    first_manifest(operations, parts)
}

/// The plan that was in force at step `step_id` of the run `run_id`: the one the run started with,
/// or the last one applied inside it by then. A hook call made for that step later, such as one for
/// a late result, names this plan, as the step's other hook calls did. `None` when the run has no
/// plan.
pub async fn step_manifest<W: crate::writer::Writer>(
    writer: &W,
    parts: &dyn Parts,
    run_id: &str,
    step_id: u64,
) -> Result<Option<Arc<broca_records::record::PlanManifest>>, String> {
    let start = writer
        .run_start(run_id)
        .await
        .map_err(|error| format!("the call's run start: {error:?}"))?;
    let Some(start) = start else {
        return Ok(None);
    };
    if plan_changed(writer.operations()) {
        let applies = writer
            .mid_run_applies(run_id, step_id)
            .await
            .map_err(|error| format!("the plans applied inside the call's run: {error:?}"))?;
        if let Some(last) = applies.last() {
            return stored(last.manifest(), parts).map(Some);
        }
    }
    crate::run::frozen_manifest(&start, parts)
        .map_err(|error| format!("the call's run start: {error:?}"))
}

/// The member of a run start's choices that names the plan its hooks come from, when that isn't the
/// run's own. A program that doesn't know it takes the hooks of the plan in force.
pub(crate) const HOOKS_MANIFEST: &str = "hooks_manifest";

/// The plan `start` names for its hooks; `None` when they come from the run's own.
pub fn hooks_manifest(
    start: &broca_session_store::record::RunStart,
    parts: &dyn Parts,
) -> Result<Option<Arc<broca_records::record::PlanManifest>>, String> {
    let kept = (start.run_choices.as_ref()).and_then(|choices| choices.get(HOOKS_MANIFEST));
    kept.map(|kept| crate::queue::kept_manifest(kept, parts))
        .transpose()
        .map_err(|error| format!("the plan of the run's hooks: {error}"))
}

/// The plan that the hooks of the chat's latest run come from.
pub fn latest_hooks_manifest(
    operations: &Operations,
    parts: &dyn Parts,
) -> Result<Option<Arc<broca_records::record::PlanManifest>>, String> {
    let start = operations.run.as_ref().and_then(|run| run.start.as_ref());
    let Some(start) = start else {
        return applied_manifest(operations, parts);
    };
    if let Some(hooks) = hooks_manifest(start, parts)? {
        return Ok(Some(hooks));
    }
    crate::run::frozen_manifest(start, parts)
        .map_err(|error| format!("the latest run's start: {error:?}"))
}

/// The newest plan of the session when it isn't `applied`, so that a new run or a new message takes
/// its hooks from there.
pub fn newer_hooks_manifest(
    operations: &Operations,
    parts: &dyn Parts,
    applied: Option<&broca_records::record::PlanManifest>,
) -> Result<Option<Arc<broca_records::record::PlanManifest>>, String> {
    let accepted = sender_manifest(operations, parts)?;
    Ok(accepted.filter(|accepted| {
        applied.is_none_or(|applied| {
            accepted.plan != applied.plan || accepted.declarations != applied.declarations
        })
    }))
}

/// Whether any plan change was ever applied to the session.
fn plan_changed(operations: &Operations) -> bool {
    operations
        .plan
        .as_ref()
        .is_some_and(|plan| plan.applied_generation != 0)
}

/// The session's initial applied plan, whether established by adoption or a run start.
pub fn first_manifest(
    operations: &Operations,
    parts: &dyn Parts,
) -> Result<Option<Arc<broca_records::record::PlanManifest>>, String> {
    if let Some(opened) = &operations.owner.opened_plan {
        return crate::run::stored_manifest(opened, parts)
            .map(Some)
            .map_err(|error| format!("the session's opening plan: {error:?}"));
    }
    let Some(first) = operations.owner.first_start.as_ref() else {
        return Ok(None);
    };
    crate::run::frozen_manifest(first, parts)
        .map_err(|error| format!("the session's first run start: {error:?}"))
}

fn stored(
    manifest: &ManifestRef,
    parts: &dyn Parts,
) -> Result<Arc<broca_records::record::PlanManifest>, String> {
    crate::run::stored_manifest(manifest, parts)
        .map_err(|error| format!("the accepted refresh's manifest: {error:?}"))
}
