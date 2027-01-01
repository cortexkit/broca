//! Plan notes at a run start (llm-runner `plan_notes`): whether a plan change pending
//! under policy `notes_until_rebuild` applies in full at this run, or what the run tells the
//! model about it while the applied plan's system text and tools keep rendering.

use std::collections::{BTreeMap, BTreeSet};

use broca_core::capability::ProviderTransport;
use broca_protocol::session_change::{
    tool_removal_text, DeliveredNote, NoteKind, NotesDelivery, NOTE_FORM_TURN_SYSTEM,
};
use broca_protocol::{
    json::Json,
    tool_addition::{ToolAdditionForm, ToolDefinition},
};
use broca_records::record::PlanManifest;
use broca_session_loop::run::plan_notes::pending_refusals;
use broca_session_store::record::{PlanNote, PlanNoteKind, PlanNotes};

mod additions;
mod removals;
mod resolved_route;
pub(crate) use removals::snapshot as removal_snapshot;
pub(crate) use resolved_route::form as frozen_addition_form;
pub use resolved_route::reconcile_note_route;
pub(crate) use resolved_route::text_form;

pub(crate) fn declare_baseline(baseline: &mut broca_wire::BaselineWire, declared: bool) {
    if crate::model_change::changes_model_in_a_run() {
        baseline
            .session_capabilities
            .insert("mid_run_model".into(), serde_json::Value::Bool(true));
    }
    if declared {
        baseline.session_capabilities.insert(
            cortexkit_role_llm_runner::capabilities::session::MID_RUN_APPLY.into(),
            serde_json::Value::Bool(true),
        );
    }
}

/// What a run start does with a change pending under `notes_until_rebuild`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AtStart {
    /// The change applies in full at this run.
    Apply,
    /// The change keeps waiting. The run records the delivery, when it delivers anything new.
    Wait(Option<NotesDelivery>),
}

/// What [`at_start`] reads about the session and the run.
pub(crate) struct Facts<'a> {
    /// The manifest the session's latest run froze: the plan that keeps rendering.
    pub current: Option<&'a PlanManifest>,
    /// The refresh whose system change the latest delivered system note describes.
    pub noted_system: Option<&'a PlanManifest>,
    pub pending: &'a PlanManifest,
    pub generation: u64,
    /// The pending refresh's `system_note`.
    pub system_note: Option<&'a str>,
    /// Every delivery since the change was first accepted (the fold's notes).
    pub delivered: &'a [PlanNotes],
    /// The ordinal of the first conversation entry the session still renders: a note anchored
    /// before it went out with the history a compaction cut hides, and renders no more.
    pub window_start: u64,
    /// Anchors that the next request's projected view and renderer can carry. Without that
    /// projection, only anchors before `window_start` are known to be cut.
    pub rendering_anchors: Option<&'a BTreeSet<u64>>,
    /// The removal notes the next request can show. Until the renderer is known,
    /// `rendering_anchors` can be empty to force a backup copy of a tool definition.
    /// That does not mean the model can no longer see an old removal instruction.
    pub removal_anchors: Option<&'a BTreeSet<u64>>,
    pub redelivery_enabled: bool,
    /// This run loses the prompt cache anyway: a flush, a model change, an effort change that
    /// loses the cache, a proven lapse of the cache, or a compaction provider joining.
    pub cache_lost: bool,
    /// The run's route takes a system-role turn mid-conversation.
    pub turn_system: bool,
    pub tool_addition_form: Option<ToolAdditionForm>,
    pub scoped: bool,
    pub model_key: String,
}

pub(crate) fn last_system_note(delivered: &[PlanNotes]) -> Option<(&PlanNotes, &PlanNote)> {
    delivered.iter().rev().find_map(|delivery| {
        delivery
            .notes
            .iter()
            .rev()
            .find(|note| note.kind == PlanNoteKind::System)
            .map(|note| (delivery, note))
    })
}

fn last_tool_note<'a>(
    delivered: &'a [PlanNotes],
    name: &str,
) -> Option<(&'a PlanNotes, &'a PlanNote)> {
    delivered.iter().rev().find_map(|delivery| {
        delivery
            .notes
            .iter()
            .rev()
            .find(|note| {
                matches!(
                    note.kind,
                    PlanNoteKind::ToolRemoval | PlanNoteKind::ToolRestored
                ) && note.named_tool() == Some(name)
            })
            .map(|note| (delivery, note))
    })
}

/// A no-op can apply at the next run unless doing so would erase a delivered note.
pub(crate) fn unchanged_surface(current: &PlanManifest, pending: &PlanManifest) -> bool {
    current.system_text == pending.system_text && current.tools == pending.tools
}

pub(crate) fn has_delivered_notes(delivered: &[PlanNotes]) -> bool {
    delivered.iter().any(|delivery| !delivery.notes.is_empty())
}

/// A pending surface change applies in full at a run start where it costs no extra prompt
/// rewrite. Otherwise the run can deliver the system note, removal wording, and declarations
/// for new tools in forms the route supports. A missing form leaves the change pending without
/// that note. Removed tools are refused at the gate with or without a note.
pub(crate) fn at_start(facts: &Facts<'_>) -> AtStart {
    let Some(current) = facts.current else {
        // Nothing frozen to keep rendering.
        return AtStart::Apply;
    };
    if facts.cache_lost {
        return AtStart::Apply;
    }
    let drops_notes = has_delivered_notes(facts.delivered);
    if !drops_notes && unchanged_surface(current, facts.pending) {
        return AtStart::Apply;
    }
    let system_changed =
        facts.noted_system.unwrap_or(current).system_text != facts.pending.system_text;
    let system_note = if system_changed {
        facts.system_note.filter(|_| facts.turn_system)
    } else {
        // Re-deliver only the note describing the current pending text, not a superseded change.
        facts
            .noted_system
            .and_then(|_| last_system_note(facts.delivered))
            .filter(|(delivery, _)| facts.turn_system && !delivery_renders(facts, delivery))
            .map(|(_, note)| note.text.as_str())
    };
    let mut notes = Vec::new();
    if let Some(text) = system_note {
        notes.push(DeliveredNote {
            kind: NoteKind::System,
            text: text.to_owned(),
            form: NOTE_FORM_TURN_SYSTEM.into(),
            tool: None,
            tool_dispatch: None,
        });
    }
    let kept: BTreeSet<&str> = facts
        .pending
        .tools
        .iter()
        .map(|tool| tool.name.as_str())
        .collect();
    let offered = removals::Offered::new(Some(current), facts.delivered);
    let gates = pending_refusals(facts.delivered);
    let refused: BTreeSet<_> = gates.keys().copied().collect();
    let can_move = removals::ORIGINATE_REMOVALS || gates.values().any(|gate| gate.moved);
    let returned = returned_tools(facts, current, &refused);
    let applied = can_move.then(|| removals::Surface::read(current));
    let selected = can_move.then(|| removals::Surface::read(facts.pending));
    let mut removed = BTreeMap::new();
    for name in offered.names() {
        let gate = gates.get(name).copied();
        let absent = !kept.contains(name);
        if returned.contains(name) {
            continue;
        }
        if !absent
            && !gate.is_some_and(|gate| {
                gate.moved || (gate.was_moved && visible_move_needs_correction(facts, name))
            })
        {
            continue;
        }
        // A tool that comes back changed cannot lift a pending refusal. A newer plain gate also
        // cannot regain moved wording just because the older note is the only one the model saw.
        let moved = absent
            && (removals::ORIGINATE_REMOVALS || gate.is_some_and(|gate| gate.moved))
            && selected
                .as_ref()
                .is_some_and(|surface| surface.moved(name, offered.origin(name, applied.as_ref())));
        removed.insert(name, moved);
    }
    if facts.turn_system {
        for (&name, &moved) in &removed {
            let text = tool_removal_text(name, moved);
            let already_rendering = if removals::ORIGINATE_REMOVALS
                || gates.get(name).is_some_and(|gate| gate.was_moved)
            {
                current_removal_renders(facts, name, &text)
            } else {
                last_tool_note(facts.delivered, name).is_some_and(|(delivery, note)| {
                    delivery_renders(facts, delivery)
                        && note.kind == PlanNoteKind::ToolRemoval
                        && note.text == text
                })
            };
            if !already_rendering {
                notes.push(DeliveredNote {
                    kind: NoteKind::ToolRemoval,
                    text,
                    form: NOTE_FORM_TURN_SYSTEM.into(),
                    tool: None,
                    tool_dispatch: None,
                });
            }
        }
        if !facts.delivered.is_empty() {
            let kept_as_they_were: BTreeSet<_> = current
                .tools
                .iter()
                .filter(|tool| facts.pending.tools.contains(tool))
                .map(|tool| tool.name.as_str())
                .collect();
            for name in kept_as_they_were {
                let reanchor =
                    last_tool_note(facts.delivered, name).is_some_and(|(delivery, note)| {
                        !delivery_renders(facts, delivery)
                            && note.kind == PlanNoteKind::ToolRestored
                    });
                if returned.contains(name) || (reanchor && !refused.contains(name)) {
                    notes.push(DeliveredNote {
                        kind: NoteKind::ToolRestored,
                        text: cortexkit_role_llm_runner::plan_notes::tool_addition(name),
                        form: NOTE_FORM_TURN_SYSTEM.into(),
                        tool: None,
                        tool_dispatch: None,
                    });
                }
            }
        }
    }
    notes.extend(redeliver_additions(facts, &refused));
    additions::append_to(&mut notes, facts, current, &refused);
    let gate_changed = removed
        .iter()
        .any(|(name, moved)| gates.get(name).map(|gate| gate.moved) != Some(*moved));
    if notes.is_empty() && !gate_changed {
        return AtStart::Wait(None);
    }
    AtStart::Wait(Some(NotesDelivery {
        generation: facts.generation,
        notes,
        refused_tools: removed.keys().map(|name| (*name).to_owned()).collect(),
        moved_tools: removed
            .into_iter()
            .filter(|(_, moved)| *moved)
            .map(|(name, _)| name.to_owned())
            .collect(),
        model_key: facts.model_key.clone(),
    }))
}

/// The refused tools that the pending plan offers again just as the applied one did. A text note
/// makes such a tool callable: its definition still renders, and its calls go the way that the
/// applied plan froze for them. With a new definition, or with another way to its provider, it
/// waits until the entire plan is applied. So it does on a route that takes no note, since the
/// model would go on believing the note that took it away.
fn returned_tools<'a>(
    facts: &Facts<'_>,
    current: &'a PlanManifest,
    refused: &BTreeSet<&str>,
) -> BTreeSet<&'a str> {
    if !facts.turn_system {
        return BTreeSet::new();
    }
    let goes_the_same_way = |provider: &str| {
        ProviderTransport::of(current, provider) == ProviderTransport::of(facts.pending, provider)
    };
    current
        .tools
        .iter()
        .filter(|tool| refused.contains(tool.name.as_str()) && facts.pending.tools.contains(tool))
        .filter(|tool| tool.module.as_deref().is_none_or(goes_the_same_way))
        .map(|tool| tool.name.as_str())
        .collect()
}

fn removal_renders(facts: &Facts<'_>, delivery: &PlanNotes) -> bool {
    delivery.anchor >= facts.window_start
        && (delivery.blocks != Some(true)
            || facts
                .removal_anchors
                .or(facts.rendering_anchors)
                .is_none_or(|anchors| anchors.contains(&delivery.anchor)))
}

/// A view can hide the correction but keep the earlier move. Direct calls stay blocked
/// until the pending plan replaces the old tool list. Only the instruction needs repeating.
fn visible_move_needs_correction(facts: &Facts<'_>, name: &str) -> bool {
    for delivery in facts.delivered.iter().rev() {
        for note in delivery
            .notes
            .iter()
            .rev()
            .filter(|note| note.named_tool() == Some(name))
        {
            if note.kind != PlanNoteKind::ToolRemoval {
                return false;
            }
            if removal_renders(facts, delivery) {
                return delivery.moved_tools.iter().any(|moved| moved == name);
            }
        }
    }
    false
}

fn current_removal_renders(facts: &Facts<'_>, name: &str, text: &str) -> bool {
    // A view can restore another copy of this change. Stop at a different change to
    // the same tool; a visible copy from before that change cannot stand in for it.
    facts
        .delivered
        .iter()
        .rev()
        .flat_map(|delivery| {
            delivery
                .notes
                .iter()
                .rev()
                .map(move |note| (delivery, note))
        })
        .filter(|(_, note)| note.named_tool() == Some(name))
        .take_while(|(_, note)| note.kind == PlanNoteKind::ToolRemoval && note.text == text)
        .any(|(delivery, _)| removal_renders(facts, delivery))
}

fn renders(facts: &Facts<'_>, anchor: u64) -> bool {
    anchor >= facts.window_start
        && facts
            .rendering_anchors
            .is_none_or(|anchors| anchors.contains(&anchor))
}

fn delivery_renders(facts: &Facts<'_>, delivery: &PlanNotes) -> bool {
    if delivery.blocks == Some(true) {
        return !facts.redelivery_enabled || renders(facts, delivery.anchor);
    }
    delivery.anchor >= facts.window_start
}

/// Copy a native declaration only while the pending plan still offers the recorded definition.
fn redeliver_additions(facts: &Facts<'_>, refused: &BTreeSet<&str>) -> Vec<DeliveredNote> {
    if !facts.redelivery_enabled {
        return Vec::new();
    }
    let mut notes = Vec::new();
    let marked = facts
        .delivered
        .iter()
        .filter(|delivery| delivery.blocks == Some(true))
        .cloned()
        .collect::<Vec<_>>();
    for previous in broca_session_store::fold::operations::latest_plan_notes(&marked).filter_map(
        |(anchor, note)| {
            (note.kind == PlanNoteKind::ToolAddition && !renders(facts, anchor)).then_some(note)
        },
    ) {
        if facts
            .delivered
            .iter()
            .any(|delivery| renders(facts, delivery.anchor) && delivery.notes.contains(previous))
        {
            continue;
        }
        if previous.kind == PlanNoteKind::ToolAddition {
            let offered = previous.tool.as_ref().is_some_and(|old| {
                !refused.contains(old.name.as_str())
                    && facts.pending.tools.iter().any(|tool| {
                        tool.name == old.name
                            && tool.description == old.description
                            && tool.input_schema.text() == old.input_schema
                    })
            });
            if !offered
                || facts.tool_addition_form.map(ToolAdditionForm::as_str)
                    != Some(previous.form.as_str())
            {
                continue;
            }
        }
        if let Some(note) = delivered_note(previous) {
            if !notes.contains(&note) {
                notes.push(note);
            }
        }
    }
    notes
}

fn delivered_note(note: &PlanNote) -> Option<DeliveredNote> {
    let tool = if let Some(tool) = &note.tool {
        Some(ToolDefinition {
            name: tool.name.clone(),
            description: tool.description.clone(),
            input_schema: Json::from_canonical_text(&tool.input_schema)?,
        })
    } else {
        None
    };
    Some(DeliveredNote {
        kind: match note.kind {
            PlanNoteKind::System => NoteKind::System,
            PlanNoteKind::ToolRemoval => NoteKind::ToolRemoval,
            PlanNoteKind::ToolAddition => NoteKind::ToolAddition,
            PlanNoteKind::ToolRestored => NoteKind::ToolRestored,
        },
        text: note.text.clone(),
        form: note.form.clone(),
        tool,
        tool_dispatch: note.tool_dispatch.clone(),
    })
}

#[cfg(test)]
mod tests;
