//! The facts that `session.read` serves beside a message, in the form in which they are stored.

use cortexkit_role_compaction::part::{Part, PartBody, ToolPart, ToolStatus};
use cortexkit_role_compaction::read::{Entry, HostFrame, HostPart};
use cortexkit_role_llm_runner::read::ReplyModel;
use serde_json::{json, Map, Value};

use super::{unsupported, Ids};
use crate::{ConvertError, NeutralMessage, PartSignature, Unstored};

type Facts = Map<String, Value>;

/// The host texts that a compaction provider is told about: Claude Code's notes about an
/// interrupted turn, and OpenCode's own requests to go on. Every other text of the host is marked
/// for readers only, and the provider treats it like ordinary text.
const READ_BY_COMPACTION: [&str; 5] = [
    "interrupted",
    "interrupted_for_tool_use",
    "continued_after_interruption",
    "continued_after_output_limit",
    "continued_after_restart",
];

pub(super) fn normalize(
    message: &mut NeutralMessage,
    ids: &Ids,
    unstored: Unstored,
) -> Result<(), ConvertError> {
    let ordinal = message.entry.ordinal;
    if !message.listed {
        if !message.facts.is_empty() {
            return Err(unsupported(ordinal, "an unlisted message has read facts"));
        }
        return Ok(());
    }
    let (entry, facts) = (&mut message.entry, &mut message.facts);
    written_at(ordinal, entry, facts)?;
    reply_model(facts, &message.signatures);
    part_keys(ordinal, facts, ids)?;
    part_orders(ordinal, facts, ids)?;
    host_frames(ordinal, facts, ids)?;
    joined_sends(ordinal, facts, ids)?;
    notices(ordinal, facts, ids)?;
    tools(ordinal, facts, &entry.parts, unstored)
}

/// One time for the entry and the read facts: the harness's own.
///
/// Claude Code's stored message has no time, so its read row says when the runner took the message
/// in, while the entry has the time from Claude Code's journal. The runner contract allows either
/// for a read row, and the first is only later by the time that taking it in took, so it is given
/// up. A message that the harness gave no time (its entry says 0) keeps the runner's: the time 0
/// would show as a day in 1970.
fn written_at(ordinal: u64, entry: &mut Entry, facts: &mut Facts) -> Result<(), ConvertError> {
    let read = match facts.get("written_at") {
        None => None,
        Some(at) => Some(
            at.as_u64()
                .ok_or_else(|| unsupported(ordinal, "invalid written_at fact"))?,
        ),
    };
    if entry.written_at == 0 {
        entry.written_at = read.unwrap_or(0);
    }
    facts.insert("written_at".into(), json!(entry.written_at));
    Ok(())
}

/// A row names one model for a reply. Beside a signature that is kept it has to be the one that made
/// the signature, or the provider refuses the next request. What a runner wrote itself is no
/// model's, whatever is said beside it. Only a reply keeps signatures, so another message's fact is
/// left for the encoder to refuse.
fn reply_model(facts: &mut Facts, signatures: &[PartSignature]) {
    let made_by = match signatures.first() {
        _ if facts.contains_key("runner_entry") => None,
        Some(signed) => ReplyModel::new(&signed.signature.provider, &signed.signature.model).ok(),
        None => return,
    };
    facts.remove("reply_model");
    if let Some(made_by) = made_by {
        facts.insert("reply_model".into(), json!(made_by));
    }
}

/// The host's frames around a person's words, as the compaction provider reads them.
pub(crate) fn frames(ordinal: u64, facts: &Facts) -> Result<Vec<HostFrame>, ConvertError> {
    items(ordinal, facts, "host_frames")?
        .iter()
        .map(|frame| {
            let number = |name| u32::try_from(frame.get(name)?.as_u64()?).ok();
            Some(HostFrame::new(
                frame.get("part")?.as_u64()?.to_string(),
                frame.get("code")?.as_str()?,
                number("head_bytes")?,
                number("tail_bytes")?,
            ))
        })
        .collect::<Option<_>>()
        .ok_or_else(|| unsupported(ordinal, "invalid host_frames fact"))
}

/// The host's own parts, as the compaction provider reads them.
pub(crate) fn host_parts(ordinal: u64, facts: &Facts) -> Result<Vec<HostPart>, ConvertError> {
    let marks = items(ordinal, facts, "host_parts")?.iter();
    marks
        .filter(|mark| {
            let code = mark.get("host_code").and_then(Value::as_str);
            code.is_some_and(|code| READ_BY_COMPACTION.contains(&code))
        })
        .map(|mark| {
            serde_json::from_value(mark.clone())
                .map_err(|_| unsupported(ordinal, "invalid host_parts fact"))
        })
        .collect()
}

/// The marks of a message with frames: those of its parts, and those that a display row puts on the
/// host's words before and after a person's, which follow from the frames. In the parts' order.
pub(crate) fn with_edges(frames: &Value, marks: Vec<Value>) -> Vec<Value> {
    let mut all = edges_of_frames(frames);
    all.extend(marks);
    let position = |mark: &Value| {
        let part = mark["part"].as_str()?.split('#').next()?;
        part.parse::<u64>().ok()
    };
    all.sort_by_key(position);
    all
}

/// Whether a mark is about the host's words around a person's, not about a part.
pub(crate) fn is_edge(mark: &Value) -> bool {
    let part = mark.get("part").and_then(Value::as_str);
    part.is_some_and(|part| part.contains("#host_frame:"))
}

fn edges_of_frames(frames: &Value) -> Vec<Value> {
    let frames = frames.as_array().into_iter().flatten();
    frames
        .flat_map(|frame| {
            let part = named(frame).unwrap_or_default();
            ["head", "tail"].map(|edge| {
                let part = format!("{part}#host_frame:{edge}");
                json!({"part": part, "host_code": frame["code"]})
            })
        })
        .collect()
}

fn part_keys(ordinal: u64, facts: &mut Facts, ids: &Ids) -> Result<(), ConvertError> {
    let Some(keys) = facts.get_mut("part_keys") else {
        return Ok(());
    };
    let keys = keys
        .as_array_mut()
        .ok_or_else(|| unsupported(ordinal, "part_keys is not an array"))?;
    let all_blocks = keys.len() == ids.blocks;
    if !all_blocks && keys.len() != ids.old.len() {
        return Err(unsupported(
            ordinal,
            "part_keys does not cover the message's parts",
        ));
    }
    for (index, key) in keys.iter_mut().enumerate() {
        let old = key
            .as_str()
            .ok_or_else(|| unsupported(ordinal, "part_keys contains a non-string key"))?;
        let is_result = ids.results.contains(&index) || ids.inline_results.contains(&index);
        *key = Value::String(if all_blocks && is_result {
            index.to_string()
        } else {
            ids.get(ordinal, old)?
        });
    }
    Ok(())
}

/// The orders name each stored block by its position. Pi and Claude Code name a call's part by the
/// call's id, so there the call is found by its place among the parts. A text stored empty is a
/// block with an order, but no part.
fn part_orders(ordinal: u64, facts: &mut Facts, ids: &Ids) -> Result<(), ConvertError> {
    let Some(orders) = facts.get_mut("part_orders") else {
        return Ok(());
    };
    let refuse = || unsupported(ordinal, "part_orders do not match the message's parts");
    let orders = orders.as_array_mut().ok_or_else(refuse)?;
    let known = |order: &Value| {
        let part = order.get("part").and_then(Value::as_str);
        part.is_some_and(|part| ids.new.contains_key(part))
    };
    if orders.len() > ids.old.len() && orders.iter().filter(|o| known(o)).count() == ids.old.len() {
        orders.retain(known);
    }
    if orders.len() != ids.old.len() {
        return Err(refuse());
    }
    for (order, part) in orders.iter_mut().zip(&ids.old) {
        let named = order.get("part").and_then(Value::as_str);
        if named.is_none_or(|named| named != part && ids.new.contains_key(named)) {
            return Err(refuse());
        }
        order["part"] = json!(ids.new[part]);
    }
    if orders.is_empty() {
        facts.remove("part_orders");
    }
    Ok(())
}

fn host_frames(ordinal: u64, facts: &mut Facts, ids: &Ids) -> Result<(), ConvertError> {
    // The two members are two versions of one fact, and a list holds a single frame as well.
    if let Some(frame) = facts.remove("host_frame") {
        if facts
            .insert("host_frames".into(), Value::Array(vec![frame]))
            .is_some()
        {
            return Err(unsupported(
                ordinal,
                "host_frame and host_frames are both present",
            ));
        }
    }
    let marks = facts.remove("host_parts");
    let has_marks = marks.is_some();
    let mut marks = match marks {
        None => Vec::new(),
        Some(Value::Array(marks)) => marks,
        Some(_) => return Err(unsupported(ordinal, "host_parts is not an array")),
    };
    let mut edges = marks.clone();
    if facts.contains_key("host_frames") {
        edges.retain(is_edge);
        marks.retain(|mark| !is_edge(mark));
    }
    for mark in &mut marks {
        let part = mark.get("part").and_then(Value::as_str);
        let part = part.ok_or_else(|| unsupported(ordinal, "invalid host_parts fact"))?;
        let new = ids.get(ordinal, part)?;
        mark["part"] = json!(new);
    }
    if let Some(frames) = facts.get_mut("host_frames") {
        let has_edges = edges.is_empty() || edges == edges_of_frames(frames);
        for frame in frames.as_array_mut().into_iter().flatten() {
            let part = named(frame);
            let part = part.ok_or_else(|| unsupported(ordinal, "invalid host_frames fact"))?;
            let new = ids.get(ordinal, &part)?;
            frame["part"] = json!(new.parse::<u64>().expect("a new id is a position"));
        }
        if !has_edges {
            return Err(unsupported(
                ordinal,
                "host_parts name other edges than those of the host's frames",
            ));
        }
        marks = with_edges(frames, marks);
    }
    if has_marks || !marks.is_empty() {
        facts.insert("host_parts".into(), Value::Array(marks));
    }
    Ok(())
}

/// The list of the sends that one message holds names their parts. The ranges count bytes of the
/// parts' texts, and no text is changed on the way into a row.
fn joined_sends(ordinal: u64, facts: &mut Facts, ids: &Ids) -> Result<(), ConvertError> {
    let Some(sends) = facts.get_mut("joined_sends") else {
        return Ok(());
    };
    let refuse = || unsupported(ordinal, "invalid joined_sends fact");
    for send in sends.as_array_mut().ok_or_else(refuse)? {
        let new = ids.get(ordinal, &named(send).ok_or_else(refuse)?)?;
        send["part"] = json!(new.parse::<u64>().expect("a new id is a position"));
    }
    Ok(())
}

/// A notice names the block that holds the result it rode on. OpenCode has the call and its result
/// in one block, the stored message in two.
fn notices(ordinal: u64, facts: &mut Facts, ids: &Ids) -> Result<(), ConvertError> {
    let Some(notices) = facts.get_mut("notices").and_then(Value::as_array_mut) else {
        return Ok(());
    };
    for notice in notices {
        if let Some(Value::String(part)) = notice.get("part") {
            // The name of a call means its result, wherever that stands.
            let call = ids.get(ordinal, part)?;
            let call = call.parse::<usize>().expect("a new id is a position");
            let inline = ids.inline_results.contains(&(call + 1));
            notice["part"] = json!(call + usize::from(inline));
            continue;
        }
        let part = notice.get("part").and_then(Value::as_u64);
        let part = part.ok_or_else(|| unsupported(ordinal, "a notice names no part"))?;
        let block = part as usize;
        if ids.results.contains(&block) {
            continue;
        }
        let block = match ids.new.get(&part.to_string()) {
            Some(new) => {
                let call = new.parse::<usize>().expect("a new id is a position");
                call + usize::from(ids.inline_results.contains(&(call + 1)))
            }
            None if ids.inline_results.contains(&block) => block,
            None => return Err(unsupported(ordinal, "a notice names a missing part")),
        };
        notice["part"] = json!(block);
    }
    Ok(())
}

/// The id of the part that an item names, by a string or a number.
fn named(item: &Value) -> Option<String> {
    match item.get("part")? {
        Value::String(id) => Some(id.clone()),
        Value::Number(number) => Some(number.as_u64()?.to_string()),
        _ => None,
    }
}

/// A runner counts blocks to name the part of a summary, and so does the row.
pub(super) fn name_summaries(message: &mut NeutralMessage, ids: &Ids) -> Result<(), ConvertError> {
    let ordinal = message.entry.ordinal;
    let summaries = message.facts.get_mut("reasoning_summaries");
    for summary in summaries
        .and_then(Value::as_array_mut)
        .into_iter()
        .flatten()
    {
        if let Some(Value::String(part)) = summary.get("part") {
            let new = ids.get(ordinal, part)?;
            summary["part"] = json!(new.parse::<u64>().expect("a new id is a position"));
        }
    }
    Ok(())
}

/// One item for each call in both lists, in the calls' order. A call that the harness recorded
/// nothing about has an item with its ids only, which says what a missing item says.
fn tools(
    ordinal: u64,
    facts: &mut Facts,
    parts: &[Part],
    unstored: Unstored,
) -> Result<(), ConvertError> {
    let tools: Vec<_> = parts
        .iter()
        .filter_map(|part| match &part.body {
            PartBody::Tool(tool) => Some(tool),
            _ => None,
        })
        .collect();
    let mut calls = in_call_order(ordinal, facts, "tool_calls", &tools)?;
    let mut times = in_call_order(ordinal, facts, "tool_times", &tools)?;
    for ((call, time), tool) in calls.iter_mut().zip(&mut times).zip(&tools) {
        call.entry("indeterminate").or_insert(Value::Bool(false));
        for name in ["call_key", "call_carrier"] {
            match (call.get(name).cloned(), time.get(name).cloned()) {
                (Some(a), Some(b)) if a != b => {
                    return Err(unsupported(
                        ordinal,
                        format!("tool_calls and tool_times name another {name}"),
                    ));
                }
                (Some(value), None) => drop(time.insert(name.into(), value)),
                (None, Some(value)) => drop(call.insert(name.into(), value)),
                _ => {}
            }
        }
        derived(ordinal, time, tool, unstored)?;
    }
    if !times.is_empty() {
        facts.insert("tool_times".into(), json!(times));
    }
    facts.insert("tool_calls".into(), json!(calls));
    Ok(())
}

fn in_call_order(
    ordinal: u64,
    facts: &mut Facts,
    name: &str,
    tools: &[&ToolPart],
) -> Result<Vec<Facts>, ConvertError> {
    let mut items = match facts.remove(name) {
        None => Vec::new(),
        Some(Value::Array(items)) => items,
        Some(_) => return Err(unsupported(ordinal, format!("{name} is not an array"))),
    };
    let ordered = tools
        .iter()
        .map(|tool| {
            let id = json!(tool.call_id);
            let found = items
                .iter()
                .position(|item| item.get("tool_call_id") == Some(&id));
            match found.map(|at| items.remove(at)) {
                Some(Value::Object(item)) => item,
                _ => Map::from_iter([("tool_call_id".to_owned(), id)]),
            }
        })
        .collect();
    if items.is_empty() {
        Ok(ordered)
    } else {
        Err(unsupported(
            ordinal,
            format!("{name} name a call that the message doesn't make"),
        ))
    }
}

/// Members of a `tool_times` item that say what the call's part says. In a sealed file they are
/// compared and then taken off, so that a copy with them equals one without. No harness runner
/// serves them today, so such a file refuses a difference.
///
/// Model Runner records how a call ended and how much it gave, and shows both with the call. A chat
/// that moves keeps them, or its readers would miss them afterwards. They can say more than the
/// part: that an error came from a cancel, and the size of a result with its files counted. Only an
/// outcome that says the opposite of the part is refused.
fn derived(
    ordinal: u64,
    time: &mut Facts,
    tool: &ToolPart,
    unstored: Unstored,
) -> Result<(), ConvertError> {
    let bytes = tool.output.as_ref().map(|output| json!(output.len()));
    let outcome = match (time.get("unanswered"), &tool.status) {
        (Some(word), _) => Some(word.clone()),
        _ if tool.output.is_none() => None,
        (None, ToolStatus::Completed) => Some(json!("ok")),
        (None, ToolStatus::Error) => Some(json!("error")),
        (None, ToolStatus::Denied) => Some(json!("denied")),
        _ => None,
    };
    let by_provider = tool.provider_executed.then_some(Value::Bool(true));
    for (name, expected) in [
        ("output_bytes", bytes),
        ("outcome", outcome),
        ("provider_executed", by_provider),
    ] {
        let Some(had) = time.remove(name) else {
            continue;
        };
        if Some(&had) == expected.as_ref() {
            if unstored == Unstored::LeaveOut && name != "provider_executed" {
                time.insert(name.into(), had);
            }
            continue;
        }
        let succeeded = tool.status == ToolStatus::Completed;
        let says_more = match name {
            "outcome" => had.is_string() && (had == "ok") == succeeded,
            "output_bytes" => had.is_u64(),
            _ => false,
        };
        if says_more && unstored == Unstored::LeaveOut {
            time.insert(name.into(), had);
        } else {
            return Err(unsupported(
                ordinal,
                format!("tool_times.{name} contradicts the call's part"),
            ));
        }
    }
    Ok(())
}

fn items<'a>(ordinal: u64, facts: &'a Facts, name: &str) -> Result<&'a [Value], ConvertError> {
    match facts.get(name) {
        None => Ok(&[]),
        Some(Value::Array(items)) => Ok(items),
        Some(_) => Err(unsupported(ordinal, format!("{name} is not an array"))),
    }
}
