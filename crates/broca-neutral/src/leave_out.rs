//! What a chat that moves goes on without: parts of a message, and details of them, that no row has
//! a place for and no model would be sent. A chat that couldn't move because of one odd old message
//! would be worse off than one that lost a marker.

use std::collections::{HashMap, HashSet};

use broca_protocol::json::Json;
use cortexkit_role_compaction::part::{
    body_digest, AttachmentItem, Delivered, FileMedia, PartBody, ToolInput, ToolPart, ToolStatus,
};
use cortexkit_role_compaction::read::entry_digest;
use serde_json::{json, Value};

use crate::normalize::normalize_for;
use crate::own_row::{around, rename_parts, Layout};
use crate::{ConvertError, NeutralMessage, ResultForm, Signatures, Unstored};

/// Something that a row doesn't have.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeftOut {
    /// The message's number and the part's id at the source.
    pub source: u64,
    pub part: String,
    /// The id of an attachment of that part, when it is about one.
    pub attachment: Option<String>,
    pub kind: LeftOutKind,
}

/// What was left out. The first two are whole parts or attachments. After the others the part is
/// still there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeftOutKind {
    /// Content of this kind that only its provider understands.
    Opaque(String),
    /// Reasoning that shows no words and has no signature that the next request could send back.
    Reasoning,
    /// A person's approval of a call, or their refusal.
    Approval,
    /// That a call was denied, where the denial came with files. It is stored as an error with the
    /// same text and files.
    Denied,
    /// The name of a file in a result.
    FileName,
    FileDuration,
    /// The width and height of a file that isn't a picture, or of a picture where they are damaged.
    FileSize,
    /// That a file was part of the model's reasoning.
    FileReasoning,
    /// Where another agent's name ends in a person's text. The text is whole.
    Attribution,
    /// That a text went out with a call's result, where no notice says so to a reader. What the
    /// model was sent isn't lost: [`crate::Converted::rides`] has the text.
    Ride,
    /// A notice that a text went out with a call's result, where the call doesn't have that text.
    /// A row tells both by the notice alone, and a notice must not add to what a model was sent.
    Notice,
    /// The runner that minted a call's key, of a call that has no key.
    CallCarrier,
    /// The call with whose result the message went out, where that call isn't in the page. That it
    /// went out with a result stays. The part is the message's first.
    CarryingCall,
}

/// The calls of a page up to a message, by their keys, with the runner that minted each key.
#[derive(Default)]
pub(crate) struct KnownCalls(HashMap<String, Option<Value>>);

impl KnownCalls {
    /// Bring what `message` says about earlier calls into the form in which a row holds it, and
    /// add the message's own calls. A row names the call that a message went out with by its id,
    /// and only the calling message knows that. So a call that isn't in the page is left out.
    pub fn meet(&mut self, message: &mut NeutralMessage, left_out: &mut Vec<LeftOut>) {
        let delivery = message.facts.get_mut("delivered_as");
        if let Some(delivery) = delivery.and_then(Value::as_object_mut) {
            if !self.complete(delivery) {
                delivery.remove("call_key");
                delivery.remove("call_carrier");
                let part = message.entry.parts.first();
                left_out.push(LeftOut {
                    source: message.entry.ordinal,
                    part: part.map(|part| part.id.clone()).unwrap_or_default(),
                    attachment: None,
                    kind: LeftOutKind::CarryingCall,
                });
            }
        }
        for list in ["tool_calls", "tool_times"] {
            let calls = message.facts.get(list).and_then(Value::as_array);
            for call in calls.into_iter().flatten() {
                if let Some(key) = call.get("call_key").and_then(Value::as_str) {
                    let carrier = self.0.entry(key.to_owned()).or_default();
                    *carrier = call.get("call_carrier").cloned().or(carrier.take());
                }
            }
        }
        let notices = message
            .facts
            .get_mut("notices")
            .and_then(Value::as_array_mut);
        for notice in notices.into_iter().flatten() {
            if let Some(notice) = notice.as_object_mut() {
                self.complete(notice);
            }
        }
    }

    /// Add the carrier of the call that `item` names, if only the call says it. Answers whether
    /// the call is known. An item that names none has nothing to complete.
    fn complete(&self, item: &mut serde_json::Map<String, Value>) -> bool {
        let Some(key) = item.get("call_key").and_then(Value::as_str) else {
            return true;
        };
        let Some(carrier) = self.0.get(key) else {
            return false;
        };
        if let (Some(carrier), false) = (carrier, item.contains_key("call_carrier")) {
            item.insert("call_carrier".into(), carrier.clone());
        }
        true
    }
}

/// Let the calls of a page and its notices say the same about the texts that went out with a
/// result. A row has only the notices. A text is paired with the first notice that names its call
/// and has its sender and words.
pub(crate) fn pair_notices(messages: &mut [NeutralMessage], left_out: &mut Vec<LeftOut>) {
    let mut notices = HashMap::<String, Vec<(usize, usize)>>::new();
    for (at, message) in messages.iter().enumerate() {
        let items = message.facts.get("notices").and_then(Value::as_array);
        for (nth, notice) in items.into_iter().flatten().enumerate() {
            if let Some(key) = notice.get("call_key").and_then(Value::as_str) {
                notices.entry(key.to_owned()).or_default().push((at, nth));
            }
        }
    }
    let mut dropped = HashSet::new();
    for at in 0..messages.len() {
        let NeutralMessage { entry, facts, .. } = &mut messages[at];
        let mut keys = Vec::new();
        for part in &entry.parts {
            if let PartBody::Tool(tool) = &part.body {
                let nth = keys.len();
                let mut key = |list| {
                    let item = fact_of(facts, list, tool, nth)?;
                    item.get("call_key")?.as_str().map(str::to_owned)
                };
                keys.push(key("tool_calls").or_else(|| key("tool_times")));
            }
        }
        let mut keys = keys.into_iter();
        for part in 0..messages[at].entry.parts.len() {
            let PartBody::Tool(tool) = &messages[at].entry.parts[part].body else {
                continue;
            };
            let mut texts = tool.delivered().unwrap_or_default().to_vec();
            let named = keys.next().flatten().and_then(|key| notices.remove(&key));
            let mut said = Vec::new();
            let mut report = |kind| {
                left_out.push(LeftOut {
                    source: messages[at].entry.ordinal,
                    part: messages[at].entry.parts[part].id.clone(),
                    attachment: None,
                    kind,
                });
            };
            for (holder, nth) in named.unwrap_or_default() {
                let notice = &messages[holder].facts["notices"][nth];
                match texts.iter().position(|text| tells_of(notice, text)) {
                    Some(text) => said.push(texts.remove(text)),
                    None => {
                        dropped.insert((holder, nth));
                        report(LeftOutKind::Notice);
                    }
                }
            }
            for _ in texts {
                report(LeftOutKind::Ride);
            }
            if let PartBody::Tool(tool) = &mut messages[at].entry.parts[part].body {
                tool.set_delivered(said);
            }
        }
    }
    for (at, message) in messages.iter_mut().enumerate() {
        if let Some(Value::Array(items)) = message.facts.get_mut("notices") {
            let mut nth = 0..;
            items.retain(|_| !dropped.contains(&(at, nth.next().expect("endless"))));
            if items.is_empty() {
                message.facts.remove("notices");
            }
        }
    }
}

/// Whether `notice` is about the text `sent`.
pub(crate) fn tells_of(notice: &Value, sent: &Delivered) -> bool {
    let words = sent.text.as_ref().map(|text| text.as_str());
    notice["sender"] == *sent.sender && notice["text"].as_str() == words
}

/// Normalize `message` and take from it what no row can hold. Answers the message, and for each of
/// its remaining parts its position among those it came with.
pub(crate) fn leave_out(
    mut message: NeutralMessage,
    signatures: &Signatures,
    left_out: &mut Vec<LeftOut>,
) -> Result<(NeutralMessage, Vec<usize>), ConvertError> {
    details(&mut message, left_out);
    let ids = message.entry.parts.iter().map(|part| {
        let attached = match &part.body {
            PartBody::Tool(tool) => tool.attachments(),
            _ => &[],
        };
        let attached = attached.iter().map(|attachment| attachment.id.clone());
        (part.id.clone(), attached.collect())
    });
    let ids: Vec<(_, Vec<_>)> = ids.collect();
    let mut message = normalize_for(message, signatures, Unstored::LeaveOut)?;
    let kept = parts(&mut message, &ids, left_out)?;
    Ok((message, kept))
}

/// Take the details without a place off the message's parts. Its parts keep their ids and places.
fn details(message: &mut NeutralMessage, left_out: &mut Vec<LeftOut>) {
    let source = message.entry.ordinal;
    if let Some(fact) = message.facts.remove("attribution") {
        let named = match &fact["part"] {
            Value::String(id) => id.clone(),
            number => number.to_string(),
        };
        left_out.push(LeftOut {
            source,
            part: named,
            attachment: None,
            kind: LeftOutKind::Attribution,
        });
    }
    let mut calls = 0;
    for part in &mut message.entry.parts {
        let mut report = |attachment: Option<&str>, kind| {
            left_out.push(LeftOut {
                source,
                part: part.id.clone(),
                attachment: attachment.map(str::to_owned),
                kind,
            });
        };
        match &mut part.body {
            PartBody::File(file) => file_details(file, &mut |kind| report(None, kind)),
            PartBody::Tool(tool) => {
                if tool.approval().is_some() {
                    tool.set_approval(None);
                    report(None, LeftOutKind::Approval);
                }
                let mut attachments = tool.attachments().to_vec();
                attachments.retain_mut(|attachment| match &mut attachment.item {
                    AttachmentItem::Opaque(opaque) => {
                        let kind = LeftOutKind::Opaque(opaque.provider_kind.clone());
                        report(Some(&attachment.id), kind);
                        false
                    }
                    AttachmentItem::File(file) => {
                        let mut report = |kind| report(Some(&attachment.id), kind);
                        if file.name.take().is_some_and(|name| !name.is_empty()) {
                            report(LeftOutKind::FileName);
                        }
                        file_details(file, &mut report);
                        true
                    }
                    _ => true,
                });
                tool.set_attachments(attachments);
                let ordered = |form: &ResultForm| form.part == part.id && !form.order.is_empty();
                let has_parts =
                    !tool.attachments().is_empty() || message.result_forms.iter().any(ordered);
                let denied = tool.status == ToolStatus::Denied && has_parts;
                if denied {
                    tool.status = ToolStatus::Error;
                    report(None, LeftOutKind::Denied);
                }
                respell(tool);
                if keyless_carrier(&mut message.facts, tool, calls) {
                    report(None, LeftOutKind::CallCarrier);
                }
                let nth = calls;
                calls += 1;
                if let Some(time) = time_of(&mut message.facts, tool, nth) {
                    if denied {
                        time.remove("outcome");
                    }
                    // A stored call without a result and without another reason was interrupted.
                    let word = time.get("unanswered").and_then(Value::as_str);
                    if tool.output.is_none() && word == Some("interrupted") {
                        time.remove("unanswered");
                    }
                }
            }
            _ => {}
        }
    }
}

fn file_details(file: &mut FileMedia, report: &mut impl FnMut(LeftOutKind)) {
    if file.duration_ms.take().is_some() {
        report(LeftOutKind::FileDuration);
    }
    if std::mem::take(&mut file.reasoning) {
        report(LeftOutKind::FileReasoning);
    }
    let fits = |size: Option<u64>| size.is_none_or(|size| u32::try_from(size).is_ok());
    let sized = file.is_image() && fits(file.width) && fits(file.height);
    if !sized && (file.width.is_some() || file.height.is_some()) {
        (file.width, file.height) = (None, None);
        report(LeftOutKind::FileSize);
    }
}

/// A row holds the input in one spelling. A sealed file also keeps the spelling, or refuses it.
fn respell(tool: &mut ToolPart) {
    if Json::from_canonical_text(tool.input.as_str()).is_none() {
        if let Ok(json) = Json::from_text(tool.input.as_str()) {
            tool.input = ToolInput::from_text(json.text()).unwrap_or_else(|_| tool.input.clone());
        }
    }
}

/// Take the carrier off the facts of a message's `nth` call if they have no key that it could have
/// minted. Answers whether they had one.
fn keyless_carrier(
    facts: &mut serde_json::Map<String, Value>,
    tool: &ToolPart,
    nth: usize,
) -> bool {
    let lists = ["tool_calls", "tool_times"];
    if lists.iter().any(|list| {
        fact_of(facts, list, tool, nth).is_some_and(|item| item.contains_key("call_key"))
    }) {
        return false;
    }
    let mut had = false;
    for list in lists {
        let item = fact_of(facts, list, tool, nth);
        had |= item.is_some_and(|item| item.remove("call_carrier").is_some());
    }
    had
}

/// What the facts say about the times and the end of a message's `nth` call.
fn time_of<'a>(
    facts: &'a mut serde_json::Map<String, Value>,
    tool: &ToolPart,
    nth: usize,
) -> Option<&'a mut serde_json::Map<String, Value>> {
    fact_of(facts, "tool_times", tool, nth)
}

/// The item of a message's `nth` call in the fact `list`. It has the same place there or is found
/// by its id.
fn fact_of<'a>(
    facts: &'a mut serde_json::Map<String, Value>,
    list: &str,
    tool: &ToolPart,
    nth: usize,
) -> Option<&'a mut serde_json::Map<String, Value>> {
    let times = facts.get_mut(list)?.as_array_mut()?;
    let is_its = |time: &Value| time["tool_call_id"] == json!(tool.call_id);
    let at = match times.get(nth) {
        Some(time) if is_its(time) => nth,
        _ => times.iter().position(is_its)?,
    };
    times[at].as_object_mut()
}

/// Take whole parts out of a normalized message. `ids` are those that its parts had, with their
/// attachments' ids. Answers the position of each remaining part among them.
fn parts(
    message: &mut NeutralMessage,
    ids: &[(String, Vec<String>)],
    left_out: &mut Vec<LeftOut>,
) -> Result<Vec<usize>, ConvertError> {
    let source = message.entry.ordinal;
    let summaries = message.facts.get("reasoning_summaries");
    let named = |list: Option<&Value>, id: &str| {
        let mut items = list.and_then(Value::as_array).into_iter().flatten();
        items.any(|item| {
            item["part"]
                .as_u64()
                .is_some_and(|part| part.to_string() == id)
        })
    };
    let mut kept = Vec::new();
    for (at, part) in message.entry.parts.iter_mut().enumerate() {
        let kind = match &mut part.body {
            PartBody::Opaque(opaque) => LeftOutKind::Opaque(opaque.provider_kind.clone()),
            PartBody::Reasoning {
                text: None,
                text_bytes: None | Some(0),
            } if !message.signatures.iter().any(|s| s.part == part.id)
                && !named(summaries, &part.id) =>
            {
                LeftOutKind::Reasoning
            }
            body => {
                // Only now it is known whether a picture's bytes say its size.
                let mut half_sized = |file: &mut FileMedia, attachment: Option<&str>| {
                    if file.width.is_some() != file.height.is_some() {
                        (file.width, file.height) = (None, None);
                        left_out.push(LeftOut {
                            source,
                            part: ids[at].0.clone(),
                            attachment: attachment.map(str::to_owned),
                            kind: LeftOutKind::FileSize,
                        });
                    }
                };
                match body {
                    PartBody::File(file) => half_sized(file, None),
                    PartBody::Tool(tool) => {
                        let mut attachments = tool.attachments().to_vec();
                        for (attachment, id) in attachments.iter_mut().zip(&ids[at].1) {
                            if let AttachmentItem::File(file) = &mut attachment.item {
                                half_sized(file, Some(id));
                            }
                        }
                        tool.set_attachments(attachments);
                    }
                    _ => {}
                }
                part.digest = body_digest(part.seal.clone(), &part.body);
                kept.push(at);
                continue;
            }
        };
        left_out.push(LeftOut {
            source,
            part: ids[at].0.clone(),
            attachment: None,
            kind,
        });
    }
    if kept.len() == message.entry.parts.len() {
        let entry = &mut message.entry;
        entry.digest = entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts);
        return Ok(kept);
    }

    // Everything after such a part moves forward, so what names a part by its position does too.
    let (places, results) = if message.results_inline {
        let layout = Layout::of(&message.entry.parts);
        (layout.parts, layout.results.into_iter().flatten().collect())
    } else {
        let results: Vec<_> = message.results.iter().map(|place| place.index).collect();
        (around(&results, message.entry.parts.len()), results)
    };
    let blocks = places.len() + results.len();
    let mut remaining: Vec<_> = kept.iter().map(|at| places[*at]).collect();
    remaining.extend(&results);
    remaining.sort_unstable();
    let new: HashMap<_, _> = remaining.iter().enumerate().map(|(n, o)| (*o, n)).collect();
    let is_left = |part: &str| {
        let part = part.split('#').next().and_then(|part| part.parse().ok());
        part.is_some_and(|part: usize| !new.contains_key(&part))
    };
    for name in ["part_orders", "host_parts"] {
        if let Some(Value::Array(items)) = message.facts.get_mut(name) {
            items.retain(|item| !item["part"].as_str().is_some_and(is_left));
            if items.is_empty() {
                message.facts.remove(name);
            }
        }
    }
    if let Some(Value::Array(keys)) = message.facts.get_mut("part_keys") {
        let all = keys.len() == blocks;
        let rows = new
            .values()
            .copied()
            .filter(|at| all || !results.iter().any(|result| new[result] == *at));
        let mut rows: Vec<_> = rows.collect();
        rows.sort_unstable();
        *keys = rows.iter().map(|at| json!(at.to_string())).collect();
    }
    let entry = &mut message.entry;
    entry.host_parts.retain(|mark| !is_left(&mark.part));
    let mut at = 0..;
    entry
        .parts
        .retain(|_| kept.binary_search(&at.next().expect("endless")).is_ok());
    for place in &mut message.results {
        place.index = new[&place.index];
    }
    rename_parts(message, &new)?;
    Ok(kept)
}
