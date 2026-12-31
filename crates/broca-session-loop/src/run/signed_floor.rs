//! The cutoff for a run's signed reasoning, from its recorded attempts and the durable
//! boundaries that change which reasoning can be sent again.
use super::*;
use crate::parts::PartReadError;

mod evidence;
use evidence::{retry, FloorEvidence};

pub(super) const UNVERIFIABLE: &str = "the sent Anthropic run's signed cutoff cannot be verified";

#[derive(Default)]
pub struct ToolSetCache {
    /// The tool set of each run read so far, among its other facts (see `run_facts`).
    facts: Arc<RunFacts>,
    /// Lifetime of the live run. A restart reads the attempt, not this cache.
    current: Option<Cut>,
    previous: Option<Box<Prior>>,
}

/// The previous run's durable config, before admission replaces it in the session state.
pub(super) struct Prior {
    start: RunStart,
    refrozen: Option<Value>,
}

impl Prior {
    pub(super) fn of<W: Writer>(writer: &W) -> Option<Box<Self>> {
        let run = writer.operations().run.as_ref()?;
        Some(Box::new(Self {
            start: run.start.clone()?,
            refrozen: run.refrozen_render.clone(),
        }))
    }

    fn config(&self, parts: &dyn Parts) -> Result<Value, FloorEvidence> {
        match self.refrozen.as_ref() {
            Some(refrozen) => refrozen
                .get("render_config")
                .filter(|config| {
                    refrozen_renderer_matches(refrozen["renderer_version"].as_u64(), config)
                })
                .cloned()
                .ok_or(FloorEvidence::Damage),
            None => config_of_start(parts, &self.start),
        }
    }
}

#[derive(Debug)]
struct Cut {
    ordinal: Option<u64>,
    through: Option<String>,
}

impl ToolSetCache {
    pub(super) fn with_previous(previous: Option<Box<Prior>>, facts: Arc<RunFacts>) -> Self {
        Self {
            previous,
            facts,
            ..Self::default()
        }
    }
    pub(super) fn through(&self) -> Option<&Option<String>> {
        self.current.as_ref().map(|cut| &cut.through)
    }
}

/// Moves the run's cutoff when the compaction view its step applied brought back messages that
/// lost signed reasoning in a seal (`compaction::moved_cutoff`), as a plan applied between two
/// steps moves it: the step's attempts record it, and every later request and rebuild follows
/// their record. `episodes`, the run list the run's requests share, states it from here on.
pub(super) async fn follow_view<W: Writer>(
    writer: &W,
    admission: &Admission,
    compaction: Option<&crate::compaction::Ctx>,
    floors: &mut ToolSetCache,
    episodes: &mut Arc<RenderHistory>,
) -> Result<(), LoopError> {
    let Some(ctx) = compaction else {
        return Ok(());
    };
    let floor = episodes.signed_floor;
    if let Some(boundary) = crate::compaction::moved_cutoff(writer, admission, ctx, floor).await? {
        let mut history = RenderHistory::clone(episodes);
        history.signed_floor = Some(boundary.ordinal);
        *episodes = Arc::new(history);
        floors.current = Some(Cut {
            ordinal: Some(boundary.ordinal),
            through: Some(boundary.mid),
        });
    }
    Ok(())
}

pub(super) async fn unavailable<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    detail: &str,
) -> Result<Finished, LoopError> {
    let mut error = crate::compaction::unavailable_error(detail);
    error.class = broca_protocol::ErrorClass::Transient;
    error.provider_code = Some("signed_floor_unavailable".into());
    end_with_error(
        writer,
        seams,
        &admission.run_id,
        RunFinishReason::Error,
        &error,
    )
    .await
}

pub(super) fn unverifiable() -> ProviderError {
    let mut error = crate::compaction::unavailable_error(UNVERIFIABLE);
    error.provider_code = Some("signed_history_unverifiable".into());
    error
}

pub async fn signed_floor<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    floors: &mut ToolSetCache,
) -> Result<Option<u64>, LoopError> {
    let mid_run = if floors.current.is_none() {
        if let Some(run) = &writer.operations().run {
            let step = run.completed_steps + 1;
            let replay = mid_run::read(writer, parts, &run.run_id, step).await?;
            if replay.is_empty() {
                None
            } else {
                resumed_admission(run, parts, &replay)?.mid_run.signed_floor
            }
        } else {
            None
        }
    } else {
        None
    };
    report_floor(writer, parts, floors, mid_run.as_ref()).await
}

pub(super) async fn report_floor<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    floors: &mut ToolSetCache,
    mid_run: Option<&crate::writer::StepBoundary>,
) -> Result<Option<u64>, LoopError> {
    match render_history(writer, parts, floors, mid_run).await {
        Err(LoopError::Unsupported(UNVERIFIABLE))
            if writer
                .operations()
                .run
                .as_ref()
                .is_some_and(|run| run.finished.is_some()) =>
        {
            Ok(None)
        }
        result => Ok(result?.signed_floor),
    }
}

pub(super) async fn render_history<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    floors: &mut ToolSetCache,
    mid_run: Option<&crate::writer::StepBoundary>,
) -> Result<RenderHistory, LoopError> {
    let current = writer.operations().run.as_ref();
    let from = current.and_then(|run| run.start.as_ref());
    let refrozen = current.and_then(|run| run.refrozen_render.as_ref());
    let mut history = RenderHistory::from(
        if refrozen.map_or_else(
            || from.is_some_and(|start| start_drops_reasoning(parts, start)),
            |refrozen| drops_reasoning(&refrozen["render_config"]),
        ) {
            render_episodes_checked(writer, parts)?
        } else {
            render_episodes(writer, parts)?
        },
    );
    let Some(from) = from else {
        history.signed_floor = old_tool_floor(writer, parts, floors).await?;
        return Ok(history);
    };
    let config = refrozen
        .and_then(|refrozen| refrozen.get("render_config"))
        .or_else(|| {
            history
                .episodes
                .last()
                .map(|episode| &*episode.frozen_config)
        })
        .unwrap_or(&Value::Null);
    if !drops_reasoning(config) {
        // A run that froze `preserved_reasoning: false` never cuts, so its requests state no
        // floor. Any other run that doesn't cut keeps the legacy tool-set floor it always had.
        history.signed_floor =
            if broca_core::signed_floor::preserved_reasoning(config) == Some(false) {
                None
            } else {
                old_tool_floor(writer, parts, floors).await?
            };
        return Ok(history);
    }
    if floors.current.is_none() {
        let records = if writer.replay_attempt().is_none() {
            match retry(|| async { writer.cut_records().await.map_err(FloorEvidence::session) })
                .await
            {
                Err(error @ LoopError::FloorRead(_)) => {
                    if current.is_some_and(|run| run.provider_call_started)
                        && run_has_attempt(writer, &from.run_id).await? != Some(false)
                    {
                        return Err(error);
                    }
                    // With no attempt to replay, drop earlier signed thinking rather than
                    // depend on the unreadable ledger to decide which blocks can still echo.
                    Some(Vec::new())
                }
                result => result?,
            }
        } else {
            None
        };
        let attempt = writer.replay_attempt().or_else(|| {
            match records.as_ref().and_then(|records| records.first()) {
                Some(Record::Attempt(attempt)) if attempt.run_id == from.run_id => Some(attempt),
                _ => None,
            }
        });
        let changed_since_attempt = records.as_ref().is_some_and(|records| records.iter().any(|record| {
            matches!(record, Record::ModelChange(change) if change.run_id == from.run_id
                && matches!(change.phase, broca_session_store::record::ModelChangePhase::Sending | broca_session_store::record::ModelChangePhase::Failed))
        }));
        let cut = if changed_since_attempt
            && current.is_some_and(|run| run.model_placement().is_some())
        {
            // The last attempt can belong to the previous model even though it
            // has the same run id. Cut where the new episode sees its history.
            let before =
                run_start_ordinal(writer, &from.run_id).unwrap_or(writer.conversation().placed);
            retry(|| name_cut(writer, before))
                .await?
                .ok_or(LoopError::Unsupported(UNVERIFIABLE))?
        } else if let Some(attempt) = attempt {
            retry(|| resolve_cut(writer, attempt))
                .await?
                .ok_or(LoopError::Unsupported(UNVERIFIABLE))?
        } else {
            if records.is_none() && current.is_some_and(|run| run.provider_call_started) {
                // A damaged earlier ledger segment may leave this run's own records intact.
                if run_has_attempt(writer, &from.run_id).await? != Some(false) {
                    return Err(LoopError::Unsupported(UNVERIFIABLE));
                }
            }
            fresh_cut(
                writer,
                parts,
                from,
                config,
                records.as_deref().unwrap_or_default(),
                floors.previous.as_deref(),
                &history,
            )
            .await?
        };
        floors.current = Some(cut);
    }
    if let Some(boundary) = mid_run.filter(|boundary| {
        floors
            .current
            .as_ref()
            .and_then(|cut| cut.ordinal)
            .unwrap_or(0)
            < boundary.ordinal
    }) {
        // A step can apply a plan after the last recorded attempt. That attempt's cutoff
        // predates the apply and can still include signed thinking from this same tool loop.
        floors.current = Some(Cut {
            ordinal: Some(boundary.ordinal),
            through: Some(boundary.mid.clone()),
        });
    }
    history.signed_floor = floors.current.as_ref().and_then(|cut| cut.ordinal);
    Ok(history)
}

async fn run_has_attempt<W: Writer>(writer: &W, run_id: &str) -> Result<Option<bool>, LoopError> {
    retry(|| async {
        writer
            .run_has_attempt(run_id)
            .await
            .map_err(FloorEvidence::session)
    })
    .await
}

pub(super) async fn preview_floor<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    target: &ModelHandle,
    config: &Value,
) -> Result<Option<u64>, LoopError> {
    // The selected next route is only prospective here. Use the same ledger baseline and
    // place a hypothetical change at the newest entry, never inside the future run's input.
    let start = writer.conversation().placed;
    let prior = Prior::of(writer);
    let history = RenderHistory::from(render_episodes_checked(writer, parts)?);
    let cut = retry(|| async {
        let records = writer
            .cut_records()
            .await
            .map_err(|_| FloorEvidence::Damage)?;
        let old = prior.as_deref().ok_or(FloorEvidence::Damage)?;
        if route_changed(
            &old.start.model,
            &old.config(parts).map_err(|_| FloorEvidence::Damage)?,
            target,
            config,
        ) || history
            .episodes
            .last()
            .is_some_and(|episode| !keeps_effort_prefix(&episode.frozen_config, config))
        {
            return Ok(start);
        }
        derive(writer, parts, None, &records, Some(old), start, &history).await
    })
    .await?
    .unwrap_or(start);
    Ok((cut > writer.conversation().session.messages_before).then_some(cut))
}

pub(super) fn starts(
    conversation: &broca_session_store::fold::conversation::Conversation,
) -> impl DoubleEndedIterator<Item = &broca_session_store::fold::conversation::Episode> {
    conversation
        .sealed_episodes
        .iter()
        .chain(&conversation.episodes)
}

fn run_start_ordinal<W: Writer>(writer: &W, run: &str) -> Option<u64> {
    starts(writer.conversation())
        .rev()
        .find(|episode| episode.run_id == run)
        .map(|episode| episode.start - 1)
}

async fn old_tool_floor<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    cache: &ToolSetCache,
) -> Result<Option<u64>, LoopError> {
    let mut floor = broca_core::signed_floor::SignedFloor::default();
    let runs = || starts(writer.conversation());
    run_facts::learn(writer, parts, &cache.facts, runs(), run_facts::Ask::ToolSet).await?;
    for episode in runs() {
        let digest = run_facts::of(
            writer,
            parts,
            &cache.facts,
            &episode.run_id,
            run_facts::Ask::ToolSet,
        )
        .await?
        .ok_or_else(|| run_facts::no_start("conversation", &episode.run_id))?
        .tool_set
        .flatten();
        if let Some(digest) = digest {
            floor.observe_run(episode.start - 1, digest);
        }
    }
    Ok(floor.floor())
}

async fn fresh_cut<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    run: &RunStart,
    config: &Value,
    records: &[Record],
    prior: Option<&Prior>,
    history: &RenderHistory,
) -> Result<Cut, LoopError> {
    let start = run_start_ordinal(writer, &run.run_id).unwrap_or(writer.conversation().placed);
    let candidate = retry(|| {
        derive(
            writer,
            parts,
            Some((run, config)),
            records,
            prior,
            start,
            history,
        )
    })
    .await?;
    if let Some(ordinal) = candidate.filter(|&ordinal| ordinal < start) {
        if let Some(cut) = retry(|| name_cut(writer, ordinal)).await? {
            return Ok(cut);
        }
    }
    if start == writer.conversation().session.messages_before {
        return Ok(Cut {
            ordinal: None,
            through: None,
        });
    }
    let conversation = writer.conversation();
    let first = conversation
        .entries
        .get((start + 1).saturating_sub(conversation.window_start()) as usize)
        .and_then(|entry| entry.facts.as_ref())
        .filter(|facts| facts.ordinal == start + 1)
        .ok_or_else(|| {
            LoopError::FloorRead("the run's first input has no stable entry id".into())
        })?;
    // A run's input has no signed reasoning. Cutting through it removes exactly the same
    // reasoning as cutting through the preceding entry, without looking that entry up.
    Ok(Cut {
        ordinal: Some(first.ordinal),
        through: Some(first.mid.clone()),
    })
}

/// The cut through message `ordinal`. One before the session's first message cuts nothing: the
/// session sends none of the messages an earlier part of its chat holds.
async fn name_cut<W: Writer>(writer: &W, ordinal: u64) -> Result<Cut, FloorEvidence> {
    let cuts = ordinal > writer.conversation().session.messages_before;
    let through = if !cuts {
        None
    } else {
        Some(
            writer
                .entry_mid_at(ordinal)
                .await
                .map_err(FloorEvidence::session)?
                .ok_or(FloorEvidence::Damage)?,
        )
    };
    Ok(Cut {
        ordinal: cuts.then_some(ordinal),
        through,
    })
}

async fn resolve_cut<W: Writer>(
    writer: &W,
    attempt: &broca_session_store::record::Attempt,
) -> Result<Cut, FloorEvidence> {
    let through = attempt.signed_floor.clone();
    let ordinal = match through.as_deref() {
        Some(mid) => Some(
            writer
                .cut_ordinal(mid)
                .await
                .map_err(FloorEvidence::session)?
                .ok_or(FloorEvidence::Damage)?,
        ),
        None => None,
    };
    Ok(Cut { ordinal, through })
}

async fn derive<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
    current: Option<(&RunStart, &Value)>,
    records: &[Record],
    prior: Option<&Prior>,
    start: u64,
    history: &RenderHistory,
) -> Result<u64, FloorEvidence> {
    let Some((Record::Attempt(attempt), later)) = records.split_first() else {
        return Ok(start);
    };
    // A pre-send refreeze can change top-level thinking or remove per-message effort updates,
    // even though the original episode settings are unchanged. Keep the first attempt's cut
    // for every continuation of this run.
    if current.is_some_and(|(run, _)| {
        later.iter().any(|record| matches!(record, Record::ConfigRefrozen(change) if change.run_id == run.run_id))
    }) {
        return Ok(start);
    }
    let fetched;
    // A pre-send refreeze leaves its own tool loop intact. Once a later run starts, cut
    // through the whole refrozen turn rather than relying on its mixed-config signatures.
    // A refreeze in the prior state can also be a persona-only move after the first send;
    // look for ConfigRefrozen before the first StepStart to tell them apart.
    let anchor = if let Some(old) =
        prior.filter(|old| old.start.run_id == attempt.run_id && old.refrozen.is_none())
    {
        old
    } else {
        let Ok(Some(evidence)) = writer.signing_config(&attempt.run_id).await else {
            return Ok(start);
        };
        if evidence.refrozen.is_some() {
            return Ok(start);
        }
        fetched = Prior {
            start: *evidence.start,
            refrozen: None,
        };
        &fetched
    };
    let mut owner = &anchor.start;
    // The last attempt can belong to a run that changed plan after its start. Compare the next
    // run with the surface that attempt actually sent, not just the surface it started with.
    let anchor_apply = if mid_run::has_applied_change(writer) {
        writer
            .mid_run_applies(&attempt.run_id, attempt.step_id)
            .await
            .map_err(FloorEvidence::session)?
            .pop()
    } else {
        None
    };
    let mut owner_parts = anchor_apply
        .as_ref()
        .map(|apply| apply.manifest.parts.as_slice());
    let mut owner_system = system_digest(owner_parts.unwrap_or(&owner.setup));
    let mut prior_system = owner_system;
    let mut before = anchor.config(parts).map_err(|_| FloorEvidence::Damage)?;
    if !drops_reasoning(&before) {
        return Ok(start);
    }
    let reverted = later
        .iter()
        .filter_map(|record| match record {
            Record::TranscriptReverted(reverted) => Some(reverted.ordinal.saturating_sub(1)),
            _ => None,
        })
        .min();
    let mut cut = match resolve_cut(writer, attempt).await {
        Ok(cut) => cut.ordinal.unwrap_or(0),
        Err(FloorEvidence::Damage) if reverted.is_some() => reverted.unwrap_or(0),
        Err(error) => return Err(error),
    };
    let mut digest = tools_of_parts(parts, owner_parts.unwrap_or(&owner.setup), &before)
        .map_err(|_| FloorEvidence::Damage)?;
    for record in later {
        match record {
            Record::RunStart(next) => {
                let config = config_of_start(parts, next).map_err(|_| FloorEvidence::Damage)?;
                if !drops_reasoning(&config)
                    && !current.is_some_and(|(run, effective)| {
                        run.run_id == next.run_id && drops_reasoning(effective)
                    })
                {
                    return Ok(start);
                }
                let next_digest =
                    tools_of_start(parts, next, &config).map_err(|_| FloorEvidence::Damage)?;
                let next_system = system_digest(&next.setup);
                let changes_route = digest != next_digest
                    || (owner_parts.is_some() && owner_system != next_system)
                    || route_changed(&owner.model, &before, &next.model, &config);
                match run_start_ordinal(writer, &next.run_id) {
                    Some(at) if changes_route || changes_effort_at(history, at) => {
                        cut = cut.max(at)
                    }
                    None if changes_route => return Err(FloorEvidence::Damage),
                    _ => {}
                }
                prior_system = owner_system;
                owner = next;
                owner_parts = None;
                owner_system = next_system;
                before = config;
                digest = next_digest;
            }
            Record::ConfigRefrozen(refrozen) if refrozen.run_id == owner.run_id => {
                if !refrozen_drops_reasoning(
                    Some(u64::from(refrozen.renderer_version)),
                    &refrozen.render_config,
                ) {
                    return Ok(start);
                }
                let next_digest = tools_of_parts(
                    parts,
                    owner_parts.unwrap_or(&owner.setup),
                    &refrozen.render_config,
                )
                .map_err(|_| FloorEvidence::Damage)?;
                if owner.run_id != anchor.start.run_id
                    || digest != next_digest
                    || route_changed(&owner.model, &before, &owner.model, &refrozen.render_config)
                {
                    cut = cut.max(
                        run_start_ordinal(writer, &owner.run_id).ok_or(FloorEvidence::Damage)?,
                    );
                }
                before = refrozen.render_config.clone();
                digest = next_digest;
            }
            Record::RefreshApplied(applied) if applied.at_step.is_none() => {
                // Tool declarations were already compared as canonical sets at RunStart.
                // The apply matters separately only if it changes system text or erases notes.
                let boundary = run_start_ordinal(writer, &owner.run_id).unwrap_or(start);
                if cut < boundary
                    && (prior_system != owner_system
                        || !matches!(
                            writer.apply_may_erase_notes(applied.generation).await,
                            Ok(false)
                        ))
                {
                    cut = boundary;
                }
            }
            Record::TranscriptReverted(reverted) => {
                cut = cut.min(reverted.ordinal.saturating_sub(1))
            }
            _ => {}
        }
    }
    if let Some((run, config)) = current {
        if owner.run_id != run.run_id
            || route_changed(&owner.model, &before, &run.model, config)
            || digest
                != tools_of_parts(parts, owner_parts.unwrap_or(&run.setup), config)
                    .map_err(|_| FloorEvidence::Damage)?
        {
            return Ok(start);
        }
    }
    Ok(cut)
}

fn system_digest(setup: &[PartRef]) -> Option<&Digest> {
    setup
        .iter()
        .find(|part| part.kind == PartKind::SystemText)
        .map(|part| &part.digest)
}

fn route_changed(
    old_model: &ModelHandle,
    old: &Value,
    model: &ModelHandle,
    config: &Value,
) -> bool {
    old_model != model
        || old["wire_model_id"] != config["wire_model_id"]
        || old["family_id"] != config["family_id"]
        || old["reasoning"]["mode"] != config["reasoning"]["mode"]
        || old["reasoning"]["last_turn_only"] != config["reasoning"]["last_turn_only"]
        || old["reasoning"]["cross_model"] != config["reasoning"]["cross_model"]
        || old["reasoning"]["echo_scope"] != config["reasoning"]["echo_scope"]
        || starts_binding(old_model, old, model, config)
}

/// Whether compaction views treat signed reasoning as bound to the history before it under the
/// new config but didn't under the old one, as when the catalog starts stating the model's
/// preserved-reasoning fact. A view applied under the old rules may have edited the history
/// before a reply whose signature is still sent, and the new rules refuse that view on every
/// request until the cut passes the reply.
fn starts_binding(
    old_model: &ModelHandle,
    old: &Value,
    model: &ModelHandle,
    config: &Value,
) -> bool {
    use broca_core::compaction_v2::conditions::binds_reasoning;
    !binds_reasoning(&old_model.model_id, old) && binds_reasoning(&model.model_id, config)
}

fn changes_effort_at(history: &RenderHistory, ordinal: u64) -> bool {
    // The renderer plans historical effort using these same RunStart episode configs. A
    // ConfigRefrozen changes the actual route and tool shape, not those historical settings.
    history
        .episodes
        .windows(2)
        .find(|pair| pair[1].prompt_start as u64 == ordinal)
        .is_some_and(|pair| !keeps_effort_prefix(&pair[0].frozen_config, &pair[1].frozen_config))
}

fn keeps_effort_prefix(old: &Value, config: &Value) -> bool {
    use broca_provider::{effort_change::anthropic_keeps_effort_prefix, wire::FrozenRenderConfig};
    use serde::Deserialize;
    // Only Anthropic sends its effort in the prefix the reasoning is bound to. On the Responses
    // families an effort change leaves earlier input alone, so it never moves the cut; a
    // change of family is a route change instead.
    if config["family_id"] != "anthropic_messages" {
        return true;
    }
    let Ok(before) = FrozenRenderConfig::deserialize(old) else {
        return false;
    };
    let Ok(after) = FrozenRenderConfig::deserialize(config) else {
        return false;
    };
    anthropic_keeps_effort_prefix(&before, &after)
}

fn config_of_start(parts: &dyn Parts, start: &RunStart) -> Result<Value, FloorEvidence> {
    let part = start
        .setup
        .iter()
        .find(|part| part.kind == PartKind::RenderConfig)
        .ok_or(FloorEvidence::Damage)?;
    let config = parts.get_checked(part).map_err(FloorEvidence::part)?;
    start
        .render_config(Arc::new(config))
        .map(Arc::unwrap_or_clone)
        .map_err(|_| FloorEvidence::Damage)
}

fn tools_of_start(
    parts: &dyn Parts,
    start: &RunStart,
    config: &Value,
) -> Result<String, FloorEvidence> {
    tools_of_parts(parts, &start.setup, config)
}

fn tools_of_parts(
    parts: &dyn Parts,
    setup: &[PartRef],
    config: &Value,
) -> Result<String, FloorEvidence> {
    let tools: Vec<Tool> = setup
        .iter()
        .find(|part| part.kind == PartKind::Tools)
        .map(|part| {
            parts
                .get_checked(part)
                .map_err(FloorEvidence::part)
                .and_then(|value| serde_json::from_value(value).map_err(|_| FloorEvidence::Damage))
        })
        .transpose()?
        .unwrap_or_default();
    Ok(broca_core::signed_floor::tool_set_digest(&tools, config))
}

/// Whether a run under `config` cuts the reasoning made before the latest change, so its
/// requests follow the cut this module computes and its attempts record it. Otherwise the
/// legacy tool-set floor stands, which only Anthropic Messages renders.
pub(super) fn drops_reasoning(config: &Value) -> bool {
    broca_core::signed_floor::drops_reasoning_before_change(config)
}

/// Whether the refrozen render config `config`, recorded with renderer version `version`,
/// can be used to compute the cut. Version 4 on Anthropic Messages is the first version that
/// records the floor; keep accepting its historical refreezes. Later versions must agree with
/// the config that will actually render the request, as on other families.
fn refrozen_renderer_matches(version: Option<u64>, config: &Value) -> bool {
    let same_version = version.is_some() && version == config["renderer_version"].as_u64();
    if config["family_id"] == "anthropic_messages" {
        let first = u64::from(broca_core::signed_floor::ANTHROPIC_SIGNED_FLOOR_VERSION);
        version == Some(first) || (same_version && version.is_some_and(|version| version > first))
    } else {
        same_version
    }
}

#[test]
fn anthropic_refreezes_keep_their_recorded_floor_version() {
    let legacy = serde_json::json!({"family_id": "anthropic_messages"});
    assert!(refrozen_renderer_matches(Some(4), &legacy));
    let current = serde_json::json!({"family_id": "anthropic_messages", "renderer_version": 5});
    assert!(refrozen_renderer_matches(Some(5), &current));
    assert!(!refrozen_renderer_matches(Some(6), &current));
}

fn refrozen_drops_reasoning(version: Option<u64>, config: &Value) -> bool {
    refrozen_renderer_matches(version, config) && drops_reasoning(config)
}

/// Whether the run `start` cuts reasoning, read from its own render config. The config is read
/// through the shared decoded parts, as the episode list reads it, so this decodes nothing the
/// run doesn't already hold. If it can't be read here, the start's renderer version and
/// provider decide as they did before the decision existed, and the episode read that follows
/// reports the failure.
fn start_drops_reasoning(parts: &dyn Parts, start: &RunStart) -> bool {
    let config = start
        .setup
        .iter()
        .find(|part| part.kind == PartKind::RenderConfig)
        .and_then(|part| crate::parts::shared::<Value, _>(parts, part).ok())
        .and_then(|config| start.render_config(config).ok());
    match config {
        Some(config) => drops_reasoning(&config),
        None => {
            start.renderer_version >= 4 && start.model.provider_module_id.starts_with("anthropic")
        }
    }
}

pub(super) fn ready(
    readiness: &Result<(), ProviderError>,
    provider: &impl Provider,
    admission: &Admission,
    opts: &CallOptions,
) -> Option<ProviderError> {
    use broca_core::provider_errors::{
        legacy_anthropic_echo_on_route, recorded_render_route, render_identity_error,
    };
    if let Some(error) = readiness.as_ref().err() {
        return Some(error.clone());
    }
    if opts
        .target_model
        .as_ref()
        .is_none_or(|model| model == &admission.model)
    {
        return None;
    }
    let route = recorded_render_route(&admission.render_config, opts.target_model.as_ref());
    if legacy_anthropic_echo_on_route(route) {
        render_identity_error(provider, admission.renderer_version, route)
    } else {
        None
    }
}

pub(super) fn before_start(error: LoopError) -> LoopError {
    match error {
        LoopError::FloorRead(detail) => LoopError::Refused(broca_core::RunError::Transient(detail)),
        other => other,
    }
}

/// The runs' list like [`render_episodes`], from the store itself: each distinct config is read
/// there once per call, whether or not a decoded copy is held, because a held copy doesn't show
/// that a restarted broca could still read the part.
pub(super) fn render_episodes_checked<W: Writer>(
    writer: &W,
    parts: &dyn Parts,
) -> Result<Vec<EpisodeRenderInput>, LoopError> {
    episodes::listed(writer, |episode, part| {
        match crate::parts::checked_value(parts, part) {
            Err(PartReadError::Transient(_)) => crate::parts::checked_value(parts, part),
            result => result,
        }
        .map_err(|error| match error {
            PartReadError::Transient(detail) => LoopError::FloorRead(detail),
            PartReadError::Damaged(detail) => LoopError::Parts(format!(
                "run {}'s historical render config: {detail}",
                episode.run_id
            )),
        })
    })
}

/// Initial preparation and re-render after a seal have the same terminal errors.
pub(super) async fn finish_error<W: Writer, P, T>(
    writer: &mut W,
    seams: &Seams<'_, P, T>,
    admission: &Admission,
    error: LoopError,
) -> Result<Finished, LoopError> {
    let (reason, error) = match error {
        LoopError::Unsupported(UNVERIFIABLE) => (RunFinishReason::Interrupted, unverifiable()),
        LoopError::Parts(detail) if drops_reasoning(&admission.render_config) => {
            let mut error = crate::compaction::unavailable_error(&detail);
            error.provider_code = Some("historical_render_config_unavailable".into());
            (RunFinishReason::Error, error)
        }
        LoopError::FloorRead(detail) => {
            return unavailable(writer, seams, admission, &detail).await
        }
        error => return Err(error),
    };
    end_with_error(writer, seams, &admission.run_id, reason, &error).await
}
