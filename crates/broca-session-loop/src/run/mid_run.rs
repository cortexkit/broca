//! Rebuild a run's admission from its start and any plan changes it already applied.

use super::*;
use crate::writer::StepBoundary;
use broca_core::compaction_v2::request::AfterApply;

mod route_recovery;
mod staged_model;
use broca_records::record::PlanManifest;
pub(super) use route_recovery::{first_route, FirstRoute};
pub use staged_model::model_riding_point;
pub(super) use staged_model::stage_model_plan;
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

/// Whether this run and pending change may apply at a later step's first request.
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
        && !operations.model_wait_blocks_plan()
        && declared(operations)
        && operations
            .plan
            .as_ref()
            .and_then(|plan| plan.pending.as_ref())
            .is_some_and(|pending| {
                matches!(
                    pending.policy.as_str(),
                    broca_core::plan_notes::NOTES_UNTIL_REBUILD
                        | broca_protocol::session_change::ON_NEXT_VIEW
                )
            })
}

/// Whether to hold the step's message-start announcement until the pending plan is decided.
/// The loop and the replay projection use the same test at the written StepStart boundary.
///
/// Logs already hold steps that were announced by this rule, so it can only grow by cases that no
/// stored plan could be in before. The end-of-turn word is one: earlier builds kept it only in
/// the plan part, so a pending plan that has it here was accepted by a build that knows this rule.
pub fn defers_reply_start(
    operations: &broca_session_store::fold::operations::Operations,
    step: u64,
) -> bool {
    if !tests_mid_run_refresh(operations, step) {
        return false;
    }
    let Some(plan) = &operations.plan else {
        return false;
    };
    let current = plan
        .current
        .as_ref()
        .map(|manifest| manifest.reply())
        .unwrap_or_default();
    let pending = plan
        .pending
        .as_ref()
        .map(|pending| pending.manifest.reply())
        .unwrap_or_default();
    current.reply_method.is_some()
        || pending.reply_method.is_some()
        || (pending.turn_end_word.is_some() && pending.turn_end_word != current.turn_end_word)
}

pub(super) async fn announce_request_ready<W: Writer>(
    writer: &mut W,
    run_id: &str,
    step: u64,
) -> Result<(), SessionError> {
    use broca_session_store::record::{Event, STEP_REQUEST_READY};
    // Like an ordinary StepStart, this announcement does not add a sync. An actual apply
    // provides the boundary instead and must be synced before it can change what we serve.
    writer
        .append(
            &[Record::Event(Event {
                name: STEP_REQUEST_READY.into(),
                run_id: Some(run_id.into()),
                body: Some(json!({"step_id":step})),
            })],
            false,
        )
        .await?;
    Ok(())
}

pub(super) fn waits_for_view(
    operations: &broca_session_store::fold::operations::Operations,
) -> bool {
    !operations.model_wait_blocks_plan()
        && operations
            .plan
            .as_ref()
            .and_then(|plan| plan.pending.as_ref())
            .is_some_and(|pending| pending.policy == broca_protocol::session_change::ON_NEXT_VIEW)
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
    let draft = provider.draft_request_shape(opts).await;
    let view_candidate = opts.applied_view_version > 0 && waits_for_view(writer.operations());
    if draft.is_none() && !view_candidate {
        return Ok(None);
    }
    let Some(refresh) = writer
        .riding_refresh(crate::writer::RidingCandidate {
            run_id: admission.run_id.clone(),
            step,
            model: draft
                .as_ref()
                .and_then(|draft| draft.routed_model.clone())
                .unwrap_or_else(|| admission.model.clone()),
            view_version: opts.applied_view_version,
            shape: draft.map(|draft| draft.shape),
        })
        .await?
    else {
        return Ok(None);
    };
    if writer.commit_riding_refresh(refresh).await?.is_none() {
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
    writer.set_step_plan_display(next.manifest.as_deref());
    Ok(Some(next))
}

pub(super) async fn recovery_ride<W: Writer>(
    writer: &W,
    admission: &Admission,
    cut_step: Option<u64>,
) -> Result<AfterApply, LoopError> {
    let step = run_state(writer).completed_steps + 1;
    if cut_step != Some(step) {
        return Ok(AfterApply::None);
    }
    let run_id = &admission.run_id;
    if writer.records_model_request_facts()
        && run_state(writer).model_change().is_some_and(|change| {
            change.step_id == step
                && change.phase == broca_session_store::record::ModelChangePhase::Done
        })
    {
        let records = writer.open_log_records().await?;
        if staged_model::ride_already_taken(&records, run_id, step) {
            return Ok(AfterApply::RideSettled);
        }
    }
    if !admission.mid_run.replay.is_empty() {
        let records = writer.open_run_tail(run_id, 0).await?;
        let owed = recovery_ride_in(&records, run_id, step);
        if owed != AfterApply::None {
            return Ok(owed);
        }
    }
    // The whole open log, not its part from the run's start on: a compaction cut during the run
    // moves that start to a segment, while the unfinished step's records stay in the open log.
    let records = writer.open_log_records().await?;
    Ok(if restarts_cut_it_unsent(&records, run_id, step) {
        AfterApply::Unsent
    } else {
        AfterApply::None
    })
}

/// Whether the restarts that cut step `step` all came before it sent a request, for instance while
/// it waited for its compaction provider. An orderly stop then writes the restart pause right after
/// the step's start. An attempt in between says that a request went out. So may a resume entry
/// before the pause: a crash's recovery writes one, and so does a stop that lost sight of a
/// request (`sealing::seal_run`).
fn restarts_cut_it_unsent(records: &[(u64, Record)], run_id: &str, step: u64) -> bool {
    let (mut started, mut cut) = (false, false);
    let mut running = false;
    for (_, record) in records {
        match record {
            Record::StepStart(start) if start.run_id == run_id && start.step_id == step => {
                if running {
                    return false;
                }
                (started, running) = (true, true);
            }
            Record::Pause(pause) if started && pause.run_id == run_id => {
                if pause.reason != PauseReason::Restart {
                    return false;
                }
                (cut, running) = (true, false);
            }
            Record::Resumed(resumed) if running && resumed.run_id == run_id => return false,
            Record::Attempt(attempt)
                if attempt.run_id == run_id
                    && attempt.step_id == step
                    && crate::writer::is_cut_attempt(record) =>
            {
                return false;
            }
            _ => {}
        }
    }
    cut
}

fn recovery_ride_in(records: &[(u64, Record)], run_id: &str, step: u64) -> AfterApply {
    let mut owed = AfterApply::None;
    for (_, record) in records {
        match record {
            // The new model's plan is saved after rendering, so recording it does
            // not open another request to the compaction provider for a view.
            Record::ModelChange(change)
                if change.run_id == run_id
                    && change.step_id == step
                    && change.phase == broca_session_store::record::ModelChangePhase::Done =>
            {
                owed = AfterApply::None;
            }
            Record::RefreshApplied(apply) if apply.at_step == Some(step) => {
                owed = AfterApply::SurfaceChange
            }
            Record::ViewApplied(view) if view.step_id == step && owed != AfterApply::None => {
                owed = AfterApply::OverLimit
            }
            Record::Attempt(attempt)
                if attempt.step_id == step
                    && attempt.run_id == run_id
                    && attempt.sent_at_ms.is_some()
                    && crate::writer::is_cut_attempt(record) =>
            {
                return AfterApply::None;
            }
            _ => {}
        }
    }
    // A no-view ride leaves nothing to replay. Once a later view is durable, keep it and ask
    // once more only if the unsent request still doesn't fit.
    owed
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn rebuild_after_apply<W: Writer, P: Provider, T>(
    writer: &mut W,
    parts: &dyn Parts,
    admission: &Admission,
    mut live: CallOptions,
    episodes: &Arc<RenderHistory>,
    seams: &Seams<'_, P, T>,
    compaction: Option<&crate::compaction::Ctx>,
    step: u64,
    kept: &mut crate::compaction::prompt::KeptPrompt,
    rendered: &broca_core::compaction_v2::render::RenderCache,
    media_step: &mut crate::compaction::media::Step,
) -> Result<std::ops::ControlFlow<Finished, Box<CallOptions>>, LoopError> {
    live.tools = Arc::clone(&admission.tools);
    Arc::make_mut(&mut live.render_episodes).signed_floor = episodes.signed_floor;
    let Some(ctx) = compaction else {
        return Ok(std::ops::ControlFlow::Continue(Box::new(live)));
    };
    let prepared = crate::compaction::prepare(
        writer,
        parts,
        admission,
        seams,
        ctx,
        step,
        live,
        episodes,
        kept,
        rendered,
        None,
        None,
        media_step,
        false,
        AfterApply::SurfaceChange,
    )
    .await?;
    finish_applied_preparation(writer, admission, seams, step, prepared).await
}

async fn finish_applied_preparation<W: Writer, P, T>(
    writer: &mut W,
    admission: &Admission,
    seams: &Seams<'_, P, T>,
    step: u64,
    prepared: crate::compaction::Send,
) -> Result<std::ops::ControlFlow<Finished, Box<CallOptions>>, LoopError> {
    super::compaction_setup::finish_preparation(writer, seams, admission, step, prepared, None)
        .await
}

#[cfg(test)]
mod close_out_tests;

pub(super) struct AppliedStepRoute<'a> {
    pub route: &'a mut crate::refusal::Route,
    pub step: u64,
    /// The fallbacks this step may not be sent to (see `fallback_send::blocked`).
    pub blocked: &'a [broca_protocol::request::ModelHandle],
    pub overflowed: bool,
    pub fallback: &'a mut Option<CallOptions>,
    pub shown_tags: &'a mut Vec<broca_session_store::record::TagRange>,
    pub rendered: &'a broca_core::compaction_v2::render::RenderCache,
    pub media: &'a mut crate::compaction::media::Step,
    pub compaction: Option<&'a crate::compaction::Ctx>,
}

pub(super) fn prepare_applied_step<W: Writer, P: Provider, T>(
    writer: &W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    live: &CallOptions,
    rebuilt: CallOptions,
    at: AppliedStepRoute<'_>,
) -> Result<Arc<CallOptions>, LoopError> {
    let rebuilt = finish_applied_step(
        live,
        rebuilt,
        at.fallback,
        at.shown_tags,
        |opts| plan_notes::for_fallback(writer, admission, seams.provider, opts),
        || broca_session_store::record::TagRange::of_sorted(&at.rendered.shown_tags()),
    )?;
    let source = plan_notes::project(writer, admission, rebuilt)?;
    let allowed = plan_notes::fallback_allowed(
        writer,
        admission,
        &source,
        at.fallback.as_ref(),
        at.overflowed,
    );
    at.route
        .refresh_legacy_resend(writer, seams.provider, allowed, at.blocked);
    Ok(client_fallback::routed_options(
        writer,
        seams,
        at.route,
        at.step,
        source,
        at.fallback,
        (at.media, at.compaction),
    ))
}

#[cfg(test)]
mod route_tests;

#[cfg(test)]
mod ride_recovery_tests;

#[cfg(test)]
mod stamp_tests;

#[cfg(test)]
mod model_wait_tests;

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
pub(crate) fn frozen_admission(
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
    if let Some(window) = run.refrozen_context_limit() {
        admission.context_limit = Some(window);
    }
    if let Some(selection) = &run.refrozen_auth {
        admission.auth_selection = decode(Some(selection.clone()))?;
    }
    start_config::set_model_placement(
        &mut admission.auth_selection,
        run.model_placement()
            .map(|placement| placement.admission_id()),
    );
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
    apply_seq: u64,
    was_sent: bool,
    started_at_ms: Option<u64>,
    account_ref: Option<String>,
    manifest: Arc<PlanManifest>,
    system: Option<Arc<Vec<Message>>>,
    boundary: StepBoundary,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct State {
    pub(super) replay: Replay,
    pub(super) removed_tools: BTreeSet<String>,
    pub(super) signed_floor: Option<StepBoundary>,
    pub(super) staged_generation: Option<u64>,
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
            apply_seq: apply.apply_seq,
            was_sent: apply.was_sent,
            started_at_ms: apply.started_at_ms,
            account_ref: apply.account_ref,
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

    pub(super) fn applied_at(&self, step: u64) -> bool {
        self.0.iter().any(|apply| apply.step == step)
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
        // A run keeps the hooks it started with when another plan comes into force inside it.
        let started_with = admission.manifest.replace(Arc::clone(&apply.manifest));
        if admission.hooks_manifest.is_none() {
            admission.hooks_manifest = started_with;
        }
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

    /// Only a plan with the same hooks applies inside a run today (`tools_and_system_only` in the
    /// session's actor). Whatever is let in later, the run has the hooks it started with, and what
    /// another plan adds waits for the next run.
    #[test]
    fn a_plan_that_applies_inside_a_run_brings_no_hooks() {
        let plan = |identity: &str| -> Arc<PlanManifest> {
            let manifest = json!({
                "plan": "{}", "plan_identity": identity, "composition_digest": "", "tools": [],
                "fetches": [], "system_text": "", "system_digest": "", "join_version": 1,
                "role_versions": {},
            });
            Arc::new(serde_json::from_value(manifest).unwrap())
        };
        let apply = |step: u64, identity: &str| Applied {
            step,
            apply_seq: step,
            was_sent: false,
            started_at_ms: None,
            account_ref: None,
            manifest: plan(identity),
            system: None,
            boundary: StepBoundary {
                ordinal: 1,
                mid: "m1".into(),
            },
        };
        let replay = Replay(vec![apply(2, "second"), apply(3, "third")].into());
        // `None`: the run's hooks are its own plan's.
        for (named, hooks) in [(None, "first"), (Some("waiting"), "waiting")] {
            let mut admission = crate::run::start_config::tests::admission();
            admission.manifest = Some(plan("first"));
            admission.hooks_manifest = named.map(plan);
            replay.overlay(&mut admission, 3);
            let identity = |plan: &Option<Arc<PlanManifest>>| {
                plan.as_ref().map(|plan| plan.plan_identity.clone())
            };
            assert_eq!(identity(&admission.manifest).as_deref(), Some("third"));
            assert_eq!(identity(&admission.hooks_manifest).as_deref(), Some(hooks));
        }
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
    fn recovery_owes_the_surface_ride_before_any_post_refresh_view() {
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
            removals: Vec::new(),
        });
        let mut records = vec![(1, view())];
        assert_eq!(recovery_ride_in(&records, "run", 2), AfterApply::None);
        records.push((2, apply));
        assert_eq!(
            recovery_ride_in(&records, "run", 2),
            AfterApply::SurfaceChange
        );
        records.push((3, view()));
        assert_eq!(recovery_ride_in(&records, "run", 2), AfterApply::OverLimit);
    }
}
