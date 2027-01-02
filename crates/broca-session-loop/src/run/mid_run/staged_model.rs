use super::*;
use broca_session_store::fold::operations::Operations;
use broca_session_store::record::ModelChangePhase;

/// A pending plan can ride with the exact selection it accompanied, not with
/// an in-flight attempt for a superseded generation.
pub fn model_riding_point(operations: &Operations, step: u64) -> bool {
    let plan = operations
        .plan
        .as_ref()
        .and_then(|plan| plan.pending.as_ref());
    declared(operations)
        && operations
            .run
            .as_ref()
            .and_then(|run| run.model_change())
            .zip(plan)
            .is_some_and(|(change, pending)| {
                change.phase == ModelChangePhase::Sending
                    && change.step_id == step
                    && change.generation == pending.generation
            })
}

pub(in crate::run) async fn stage_model_plan<W: Writer>(
    writer: &mut W,
    parts: &dyn Parts,
    admission: &Admission,
    step: u64,
) -> Result<Option<(crate::writer::RidingRefresh, Admission)>, LoopError> {
    if !model_riding_point(writer.operations(), step) {
        return Ok(None);
    }
    let Some(refresh) = writer
        .riding_refresh(crate::writer::RidingCandidate {
            run_id: admission.run_id.clone(),
            step,
            model: admission.model.clone(),
            view_version: 0,
            shape: None,
        })
        .await?
    else {
        return Ok(None);
    };
    writer.caught_up().await?;
    let Some(pending) = writer
        .operations()
        .plan
        .as_ref()
        .and_then(|plan| plan.pending.as_ref())
        .filter(|pending| pending.generation == refresh.applied.generation)
    else {
        return Ok(None);
    };
    let manifest = stored_manifest(&pending.manifest, parts)?;
    let system = admission
        .compaction_plan_version
        .is_some()
        .then(|| manifest_system(&pending.manifest, &manifest, parts))
        .transpose()?;
    let conversation = writer.conversation();
    let ordinal = (conversation.window_start() - 1) + conversation.messages.len() as u64;
    let mid = if ordinal == 0 {
        String::new()
    } else {
        writer.entry_mid_at(ordinal).await?.unwrap_or_default()
    };
    let staged = Applied {
        step,
        apply_seq: writer.next_seq(),
        was_sent: false,
        started_at_ms: None,
        account_ref: None,
        manifest,
        system,
        boundary: StepBoundary { ordinal, mid },
    };
    let mut next = admission.clone();
    let mut state = std::mem::take(&mut next.mid_run);
    state.apply(&mut next, &staged);
    next.mid_run = state;
    // Hide the pending plan's notes in the trial request without clearing their durable
    // delivery: the previous model still needs them if the trial is definitely refused.
    next.mid_run.staged_generation = Some(refresh.applied.generation);
    Ok(Some((refresh, next)))
}

/// A live outcome follows request preparation, including asking compaction for a view.
/// A recovery outcome can precede preparation; only an applied view proves the ask happened.
pub(super) fn ride_already_taken(records: &[(u64, Record)], run: &str, step: u64) -> bool {
    let mut trying = false;
    let mut cut = false;
    let mut view = false;
    for (_, record) in records {
        match record {
            Record::ModelChange(change) if change.run_id == run && change.step_id == step => {
                match change.phase {
                    ModelChangePhase::Sending => {
                        trying = true;
                        cut = false;
                        view = false;
                    }
                    ModelChangePhase::Done if trying => return !cut || view,
                    ModelChangePhase::Failed | ModelChangePhase::Dropped => trying = false,
                    _ => {}
                }
            }
            Record::ViewApplied(applied) if trying && applied.step_id == step => view = true,
            Record::Pause(paused) if trying && paused.run_id == run => cut = true,
            _ => {}
        }
    }
    false
}
