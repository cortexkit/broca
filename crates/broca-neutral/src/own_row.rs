//! Results in a row of their own: a message with the results of its own calls, or with a person's
//! words beside the results of earlier calls, becomes two messages. The one with the results is
//! what a harness that stores every result apart would have written.
//!
//! Taking the results out moves the positions of what stands after them, so everything that names
//! a part by its position is renamed with it.

use std::collections::{BTreeSet, HashMap, HashSet};

use broca_protocol::tool_turn::repeated_call_id;
use cortexkit_role_compaction::part::{body_digest, Part, PartBody};
use cortexkit_role_compaction::read::{entry_digest, Entry, Role};
use serde_json::{json, Map, Value};

use crate::normalize::unsupported;
use crate::{ConvertError, NeutralMessage, ResultPlace};

/// Where the parts of a message and the results of its own calls stand, when each result stands
/// right after its call.
pub(crate) struct Layout {
    pub parts: Vec<usize>,
    /// For each part, the position of its result.
    pub results: Vec<Option<usize>>,
}

impl Layout {
    pub fn of(parts: &[Part]) -> Self {
        let mut layout = Self {
            parts: Vec::new(),
            results: Vec::new(),
        };
        let mut next = 0;
        for part in parts {
            layout.parts.push(next);
            let result = answered(part).then_some(next + 1);
            next += 1 + usize::from(result.is_some());
            layout.results.push(result);
        }
        layout
    }
}

fn answered(part: &Part) -> bool {
    matches!(&part.body, PartBody::Tool(tool) if tool.output.is_some())
}

/// Take the results of `message`'s own calls out of it, as the message that is stored under `id`
/// in the row after it.
pub(crate) fn split_own(
    message: &mut NeutralMessage,
    id: String,
) -> Result<NeutralMessage, ConvertError> {
    let layout = Layout::of(&message.entry.parts);
    let mut places = Vec::new();
    for part in message.entry.parts.iter().filter(|part| answered(part)) {
        let PartBody::Tool(tool) = &part.body else {
            continue;
        };
        places.push(ResultPlace {
            call: message.entry.ordinal,
            call_id: tool.call_id.clone(),
            index: places.len(),
        });
    }
    let results = layout.results.iter().flatten().copied().collect::<Vec<_>>();
    let mut own = take_results(message, &layout.parts, &results, places, id)?;
    message.results_inline = false;
    // The results were there when the harness was done with the message.
    let completed = message.facts.get("completed_at").and_then(Value::as_u64);
    if let Some(completed) = completed.filter(|at| *at > own.entry.written_at) {
        own.entry.written_at = completed;
        own.facts.insert("written_at".into(), json!(completed));
    }
    // Only the last row of a run ends it, and that is the results' row now.
    if let Some(run) = message.facts.get_mut("run").and_then(Value::as_object_mut) {
        let ends = run.insert("final".into(), Value::Bool(false));
        if let (Some(run), Some(ends)) = (own.facts.get_mut("run"), ends) {
            run["final"] = ends;
        }
    }
    Ok(own)
}

/// Undo [`split_own`].
pub(crate) fn join_own(
    message: &mut NeutralMessage,
    own: NeutralMessage,
) -> Result<(), ConvertError> {
    let calls = message.entry.parts.iter().filter_map(|part| {
        let PartBody::Tool(tool) = &part.body else {
            return None;
        };
        answered(part).then_some((message.entry.ordinal, tool.call_id.as_str()))
    });
    let given = own.results.iter();
    if !calls.eq(given.map(|place| (place.call, place.call_id.as_str()))) {
        return Err(unsupported(
            own.entry.ordinal,
            "a row of results doesn't hold those of the message before it",
        ));
    }
    let layout = Layout::of(&message.entry.parts);
    let results = layout.results.iter().flatten().copied().collect::<Vec<_>>();
    if let Some(run) = own.facts.get("run") {
        message.facts.insert("run".into(), run.clone());
    }
    give_results(message, &own, &layout.parts, &results)?;
    message.results_inline = true;
    Ok(())
}

/// Take the results of earlier calls out of `message`, whose own words stand beside them, as the
/// message that is stored under `id` in a row before it. What the message says about its sender
/// and its send is about the words, so it stays with them.
pub(crate) fn split_carried(
    message: &mut NeutralMessage,
    id: String,
) -> Result<NeutralMessage, ConvertError> {
    let mut places = std::mem::take(&mut message.results);
    let results = places.iter().map(|place| place.index).collect::<Vec<_>>();
    for (index, place) in places.iter_mut().enumerate() {
        place.index = index;
    }
    let parts = around(&results, message.entry.parts.len());
    let mut carried = take_results(message, &parts, &results, places, id)?;
    if let Some(run) = carried.facts.get_mut("run") {
        run["final"] = Value::Bool(false);
    }
    Ok(carried)
}

/// Undo [`split_carried`], where the results stood at the positions `results`.
pub(crate) fn join_carried(
    message: &mut NeutralMessage,
    mut carried: NeutralMessage,
    results: &[usize],
) -> Result<(), ConvertError> {
    if carried.results.len() != results.len() {
        return Err(unsupported(
            carried.entry.ordinal,
            "a row of results doesn't hold those of its message",
        ));
    }
    let parts = around(results, message.entry.parts.len());
    give_results(message, &carried, &parts, results)?;
    for (place, index) in carried.results.iter_mut().zip(results) {
        place.index = *index;
    }
    message.results = carried.results;
    Ok(())
}

/// The positions of `parts` parts that stand between results at the ascending positions
/// `results`.
pub(crate) fn around(results: &[usize], parts: usize) -> Vec<usize> {
    let all = 0..parts + results.len();
    all.filter(|at| results.binary_search(at).is_err())
        .take(parts)
        .collect()
}

/// Take from `message` what belongs to the results at the positions `results`, and give the parts,
/// which stood at the positions `parts`, positions without gaps.
fn take_results(
    message: &mut NeutralMessage,
    parts: &[usize],
    results: &[usize],
    places: Vec<ResultPlace>,
    id: String,
) -> Result<NeutralMessage, ConvertError> {
    let mut facts = Map::new();
    if message.listed {
        facts.insert("written_at".into(), json!(message.entry.written_at));
        facts.insert("tool_calls".into(), json!([]));
        if let Some(run) = message.facts.get("run") {
            facts.insert("run".into(), run.clone());
        }
        // A notice stays beside the result it rode on.
        if let Some(Value::Array(notices)) = message.facts.remove("notices") {
            let mut stay = Vec::new();
            let mut go = Vec::new();
            for mut notice in notices {
                let named = position(&notice);
                match results.iter().position(|at| Some(*at) == named) {
                    Some(new) => {
                        notice["part"] = json!(new);
                        go.push(notice);
                    }
                    None => stay.push(notice),
                }
            }
            for (facts, notices) in [(&mut message.facts, stay), (&mut facts, go)] {
                if !notices.is_empty() {
                    facts.insert("notices".into(), Value::Array(notices));
                }
            }
        }
        let keys = message.facts.get_mut("part_keys");
        if let Some(keys) = keys.and_then(Value::as_array_mut) {
            if keys.len() == parts.len() + results.len() {
                keys.truncate(parts.len());
            }
        }
    }
    let new = parts.iter().enumerate().map(|(new, old)| (*old, new));
    rename_parts(message, &new.collect())?;
    let written_at = message.entry.written_at;
    Ok(NeutralMessage {
        entry: Entry::new(0, id, Role::User, written_at, Vec::new()),
        left_out: BTreeSet::new(),
        tag_base: None,
        facts,
        results: places,
        results_inline: false,
        media: Vec::new(),
        result_forms: Vec::new(),
        signatures: Vec::new(),
        listed: message.listed,
    })
}

/// Undo [`take_results`] with what `taken` holds.
fn give_results(
    message: &mut NeutralMessage,
    taken: &NeutralMessage,
    parts: &[usize],
    results: &[usize],
) -> Result<(), ConvertError> {
    rename_parts(message, &parts.iter().copied().enumerate().collect())?;
    let facts = &mut message.facts;
    if let Some(Value::Array(notices)) = taken.facts.get("notices") {
        let stayed = facts.entry("notices").or_insert_with(|| json!([]));
        let back = stayed.as_array_mut();
        let back = back.ok_or_else(|| unsupported(taken.entry.ordinal, "invalid notices fact"))?;
        for notice in notices {
            let place = position(notice).and_then(|at| results.get(at));
            let place = place.ok_or_else(|| {
                unsupported(taken.entry.ordinal, "a notice names a missing result")
            })?;
            let mut notice = notice.clone();
            notice["part"] = json!(place);
            back.push(notice);
        }
    }
    if let Some(keys) = facts.get_mut("part_keys") {
        let blocks = 0..parts.len() + results.len();
        *keys = blocks.map(|at| at.to_string()).collect();
    }
    Ok(())
}

fn position(item: &Value) -> Option<usize> {
    usize::try_from(item.get("part")?.as_u64()?).ok()
}

/// Give each part of `message` the position that `new` has for its old one, wherever it is named.
pub(crate) fn rename_parts(
    message: &mut NeutralMessage,
    new: &HashMap<usize, usize>,
) -> Result<(), ConvertError> {
    let ordinal = message.entry.ordinal;
    let moved = |old: Option<usize>| {
        let new = old.and_then(|old| new.get(&old)).copied();
        new.ok_or_else(|| unsupported(ordinal, "a display fact names a part that isn't there"))
    };
    let rename = |id: &mut String| -> Result<(), ConvertError> {
        *id = moved(id.parse().ok())?.to_string();
        Ok(())
    };
    let entry = &mut message.entry;
    for part in &mut entry.parts {
        rename(&mut part.id)?;
    }
    for mark in &mut entry.host_parts {
        rename(&mut mark.part)?;
    }
    for frame in entry.host_frames.iter_mut().flatten() {
        rename(&mut frame.part)?;
    }
    for medium in &mut message.media {
        rename(&mut medium.part)?;
    }
    for signed in &mut message.signatures {
        rename(&mut signed.part)?;
    }
    for form in &mut message.result_forms {
        rename(&mut form.part)?;
    }
    let left_out = std::mem::take(&mut message.left_out).into_iter();
    let left_out = left_out.map(|mut id| rename(&mut id).map(|()| id));
    message.left_out = left_out.collect::<Result<_, _>>()?;
    for name in [
        "notices",
        "host_frames",
        "joined_sends",
        "reasoning_summaries",
    ] {
        let items = message.facts.get_mut(name).and_then(Value::as_array_mut);
        for item in items.into_iter().flatten() {
            item["part"] = json!(moved(position(item))?);
        }
    }
    for name in ["part_orders", "host_parts"] {
        let items = message.facts.get_mut(name).and_then(Value::as_array_mut);
        for item in items.into_iter().flatten() {
            // A mark can name one edge of a part, behind a `#`.
            let named = item.get("part").and_then(Value::as_str).unwrap_or_default();
            let (part, edge) = named.split_at(named.find('#').unwrap_or(named.len()));
            item["part"] = json!(format!("{}{edge}", moved(part.parse().ok())?));
        }
    }
    entry.digest = entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts);
    Ok(())
}

/// Give each call of `message` whose id an earlier call of it has an id that `taken` lacks, and
/// add it there. A result in another row names its call by the id alone. Answers the positions
/// of the changed parts among the message's parts, with the old and the new id.
pub(crate) fn distinct_calls(
    message: &mut NeutralMessage,
    taken: &mut HashSet<String>,
) -> Vec<(usize, String, String)> {
    let mut uses = HashMap::<String, usize>::new();
    let mut renamed = Vec::new();
    for (at, part) in message.entry.parts.iter().enumerate() {
        let PartBody::Tool(tool) = &part.body else {
            continue;
        };
        let count = uses.entry(tool.call_id.clone()).or_default();
        *count += 1;
        if *count == 1 {
            continue;
        }
        let new = repeated_call_id(&tool.call_id, *count, |id| taken.contains(id));
        taken.insert(new.clone());
        renamed.push((at, tool.call_id.clone(), new));
    }
    for (at, _, new) in &renamed {
        name_call(message, *at, new);
    }
    renamed
}

/// Give the call in part `at` another id. Its key stays, since readers find a call by that.
pub(crate) fn name_call(message: &mut NeutralMessage, at: usize, id: &str) {
    let calls = message.entry.parts[..at].iter();
    let before = calls.filter(|part| matches!(part.body, PartBody::Tool(_)));
    let before = before.count();
    if let PartBody::Tool(tool) = &mut message.entry.parts[at].body {
        tool.call_id = id.to_owned();
    }
    let part = &mut message.entry.parts[at];
    part.digest = body_digest(part.seal.clone(), &part.body);
    // Normalizing gave both lists one item for each call, in order.
    for name in ["tool_calls", "tool_times"] {
        let items = message.facts.get_mut(name).and_then(Value::as_array_mut);
        if let Some(item) = items.and_then(|items| items.get_mut(before)) {
            item["tool_call_id"] = json!(id);
        }
    }
    let entry = &mut message.entry;
    entry.digest = entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts);
}
