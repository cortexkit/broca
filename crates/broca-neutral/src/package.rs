//! Messages as entries of the package in which a chat moves between runners, and back.
//!
//! [`to_package`] and [`from_package`] take a page that holds every call whose result it carries,
//! and every result of the calls it makes, because the package names a result's place at its call.
//! They read and write nothing. The caller encodes the entries, which checks them as a whole.
//!
//! An entry's `facts` are what `session.read` serves beside the message: its sender, its run, the
//! keys of its calls. A string there that names a part is the id of one of the entry's parts. A
//! number counts the entry's parts and the results of earlier calls that the message carries, in
//! their original order, and names a part. Only a notice can name a result. If that stands inside
//! its call, it has no number of its own, and the notice names the call.
//!
//! [`NeutralMessage::facts`] counts a result inside its call as well, right after it, so both
//! directions convert the numbers.
//!
//! # What doesn't travel
//!
//! - `§N§` numbers, and that a message's numbers are unknown. The other runner counts its own, and
//!   the move's list translates them.
//! - `usage` and `generated_under` of a reply, and the template of a notice. They are about
//!   requests that the source sent.
//! - The sender of a note that a runner wrote itself. No read serves it. The note stays marked as
//!   the host's words.
//! - Of a message that was never listed, everything but its parts and its time.
//! - The role of a message that holds only results. It arrives as a tool's.
//! - The marks of the host's words around a person's (`0#host_frame:head`). They name no part and
//!   follow from the frames, which travel.
//! - The keys of a message's parts. They follow from the parts.
//! - That a runner called an output JSON which isn't.
//! - Which parts were never in the message ([`NeutralMessage::left_out`]). They travel as reasoning
//!   with only words, and the other runner decides whether its own messages have a place for that.
//! - The harness's own word for why a call ended without a result (`reason` in `tool_times`), which
//!   the contract's read reply has no member for. The reason that both know, `unanswered`, travels.

use std::collections::{BTreeSet, HashMap};

use cortexkit_role_compaction::part::{
    Approval, Attachment, AttachmentItem, Delivered, FileMedia, Opaque, OutputFormat, Part,
    PartBody, Seal, ToolPart, ToolStatus, Transport,
};
use cortexkit_role_compaction::read::{Entry, NoticeOrigin, Role};
use cortexkit_role_compaction::text::Text;
use cortexkit_role_llm_runner::harness_move::{self as package, ResultPart};
use serde_json::{json, Map, Value};

use crate::normalize::{is_edge, unsupported};
use crate::own_row::{around, Layout};
use crate::result_form::is_plain;
use crate::{
    ConvertError, Fetch, Medium, MediumBytes, NeutralMessage, PartSignature, ResultForm,
    ResultItem, ResultPlace,
};

/// The facts beside the entry that name a part by a number.
const NUMBERED: [&str; 7] = [
    "attribution",
    "file_names",
    "host_frame",
    "host_frames",
    "joined_sends",
    "notices",
    "reasoning_summaries",
];

/// The fact that says which word of its plan a reply could end with.
const TURN_END_WORD: &str = "turn_end_word";

/// A page of messages as package entries.
pub fn to_package(messages: &[NeutralMessage]) -> Result<Vec<package::Entry>, ConvertError> {
    // Where the results of a message's calls stand, by the call's id and in their order.
    let mut slots = HashMap::<(u64, String), Vec<package::ResultSlot>>::new();
    for message in messages.iter().rev() {
        for place in message.results.iter().rev() {
            let slot = package::ResultSlot::new(message.entry.ordinal, place.index as u64);
            let slots = slots
                .entry((place.call, place.call_id.clone()))
                .or_default();
            slots.push(slot);
        }
    }
    let mut entries = Vec::with_capacity(messages.len());
    for message in messages {
        let mut facts = facts_to(message)?;
        let numbers = numbers_of(message);
        let parts = message
            .entry
            .parts
            .iter()
            .zip(numbers)
            .map(|(part, number)| {
                let mut answered = |call_id: &str| {
                    let slots = slots.get_mut(&(message.entry.ordinal, call_id.to_owned()));
                    slots.and_then(Vec::pop)
                };
                part_to(
                    message,
                    part,
                    summary(&facts, &json!(number)),
                    &mut answered,
                )
            });
        let parts = parts.collect::<Result<_, _>>()?;
        let role = match message.entry.role {
            Role::Assistant => package::Role::Assistant,
            Role::System => package::Role::System,
            Role::User if !message.results.is_empty() && message.entry.parts.is_empty() => {
                package::Role::Tool
            }
            Role::User => package::Role::User,
            _ => return Err(unsupported(message.entry.ordinal, "unknown entry role")),
        };
        let (ordinal, mid) = (message.entry.ordinal, message.entry.mid.clone());
        let mut entry = package::Entry::new(ordinal, mid, role, parts);
        // 0 stands for a time that nobody recorded.
        let at = i64::try_from(message.entry.written_at).ok();
        entry.at_ms = at.filter(|at| *at > 0);
        let run = message.facts.get("run").and_then(|run| run.get("run_id"));
        entry.run = run.and_then(Value::as_str).map(str::to_owned);
        if facts.is_empty() && message.listed {
            // Without any fact the message would count as never listed.
            facts.insert("written_at".into(), json!(message.entry.written_at));
        }
        if !facts.is_empty() {
            entry.facts = Some(typed(ordinal, facts)?);
        }
        entries.push(entry);
    }
    if let Some(((call, _), _)) = slots.iter().find(|(_, slots)| !slots.is_empty()) {
        return Err(unsupported(*call, "a result names no call of this page"));
    }
    Ok(entries)
}

/// Stands for the position behind everything that a message has, until its parts are counted.
const AFTER_ALL: usize = usize::MAX;

/// Package entries as messages, for [`crate::convert`]. `media` gives what reads the bytes of a
/// `media_ref`; they are read only when their row is stored.
///
/// The source's sender marks become the entry's own again. A text that the package calls written by
/// a host, and that no fact says this of, is named in the fact `host_parts`.
pub fn from_package(
    entries: Vec<package::Entry>,
    media: &dyn Fn(&str) -> Fetch,
) -> Result<Vec<NeutralMessage>, ConvertError> {
    let mut results = HashMap::<u64, Vec<ResultPlace>>::new();
    let mut messages = Vec::with_capacity(entries.len());
    let mut unclaimed = empty_answers(&entries);
    for mut entry in entries {
        let ordinal = entry.source_entry;
        let facts = match entry.facts.take().map(serde_json::to_value) {
            Some(Ok(Value::Object(facts))) => facts,
            None => Map::new(),
            Some(_) => return Err(unsupported(ordinal, "the facts can't be read")),
        };
        let role = match entry.role {
            package::Role::Assistant => Role::Assistant,
            package::Role::System => Role::System,
            package::Role::User | package::Role::Tool => Role::User,
            _ => return Err(unsupported(ordinal, "unknown entry role")),
        };
        let at = entry.at_ms.and_then(|at| u64::try_from(at).ok());
        let mut message = NeutralMessage {
            entry: Entry::new(ordinal, entry.source_mid, role, at.unwrap_or(0), Vec::new()),
            left_out: BTreeSet::new(),
            tag_base: None,
            listed: !facts.is_empty(),
            facts,
            results: results.remove(&ordinal).unwrap_or_default(),
            results_inline: false,
            result_forms: Vec::new(),
            media: Vec::new(),
            signatures: Vec::new(),
        };
        message.results.sort_by_key(|place| place.index);
        let own_parts = entry.parts.len();
        for (nth, place) in message.results.iter_mut().enumerate() {
            if place.index == AFTER_ALL {
                place.index = own_parts + nth;
            }
        }
        let ids: Vec<_> = entry
            .parts
            .iter()
            .map(|part| part.id().to_owned())
            .collect();
        facts_from(&mut message, &ids)?;
        message.entry.notice = notice(&message);
        // The answered calls in order, and the messages with the results that don't stand here.
        let mut answered = Vec::new();
        for part in entry.parts {
            let part = part_from(&mut message, part, media)?;
            if let Some((call_id, slot)) = part {
                let later = slot.as_ref().map(|slot| slot.source_entry);
                answered.push((call_id.clone(), later));
                let Some(slot) = slot else {
                    continue;
                };
                let index = usize::try_from(slot.index)
                    .map_err(|_| unsupported(ordinal, "a result's position is out of range"))?;
                if slot.source_entry <= ordinal {
                    return Err(unsupported(ordinal, "a result stands before its call"));
                }
                results
                    .entry(slot.source_entry)
                    .or_default()
                    .push(ResultPlace {
                        call: ordinal,
                        call_id,
                        index,
                    });
            }
        }
        // A row has the results of all its calls or of none. When only some stand at their calls,
        // these go to the later messages, too, so no message is added and no number changes.
        let apart = answered.iter().filter(|(_, later)| later.is_some());
        let apart: Vec<_> = apart.cloned().collect();
        message.results_inline = apart.is_empty() && !answered.is_empty();
        if let Some(first) = apart.iter().filter_map(|(_, later)| *later).min() {
            for at in 0..answered.len() {
                let (call_id, None) = answered[at].clone() else {
                    continue;
                };
                if apart.iter().any(|(id, _)| *id == call_id) {
                    // Results with one id are told apart only by the order of their calls.
                    return Err(unsupported(
                        ordinal,
                        "calls with the same id have their results in different places",
                    ));
                }
                let own = answer_between(&mut unclaimed, ordinal, &answered, at);
                answered[at].1 = own;
                let entry = results.entry(own.unwrap_or(first)).or_default();
                entry.push(ResultPlace {
                    call: ordinal,
                    call_id,
                    index: AFTER_ALL,
                });
            }
        }
        message.facts.remove("file_names");
        if let Some(Value::Array(marks)) = message.facts.get_mut("host_parts") {
            // Reading the parts appended a mark for each text that only its part calls the host's.
            // The contract wants all marks in the order of the parts.
            marks.sort_by_key(|mark| ids.iter().position(|id| mark["part"] == **id));
        }
        if message.listed {
            let keys = part_keys(&message);
            message.facts.insert("part_keys".into(), keys);
        }
        messages.push(message);
    }
    if let Some(place) = results.values().flatten().next() {
        return Err(unsupported(
            place.call,
            "the message that carries a result isn't in the page",
        ));
    }
    Ok(messages)
}

/// The messages with nothing in them that no call names. A harness can keep an empty answer as such
/// a message, among those of the other calls, and say only at the call that it was answered.
fn empty_answers(entries: &[package::Entry]) -> BTreeSet<u64> {
    let is_empty = |entry: &&package::Entry| {
        let role = matches!(entry.role, package::Role::User | package::Role::Tool);
        role && entry.parts.is_empty()
    };
    let empty = entries.iter().filter(is_empty);
    let mut empty: BTreeSet<_> = empty.map(|entry| entry.source_entry).collect();
    for part in entries.iter().flat_map(|entry| &entry.parts) {
        if let package::Part::Tool(call) = part {
            if let Ok(Some(slot)) = call.result_slot() {
                empty.remove(&slot.source_entry);
            }
        }
    }
    empty
}

/// The one of these messages that stands between the results of the calls around `answered[at]`,
/// where the result of that call would be. It is taken out of `empty`.
fn answer_between(
    empty: &mut BTreeSet<u64>,
    calls: u64,
    answered: &[(String, Option<u64>)],
    at: usize,
) -> Option<u64> {
    let before = answered[..at].iter().rev().find_map(|(_, later)| *later);
    let from = before.unwrap_or(calls) + 1;
    let after = answered[at + 1..].iter().find_map(|(_, later)| *later);
    // Behind the last result only the very next message can be meant.
    let to = after.unwrap_or(from + 1);
    let found = (from < to).then(|| empty.range(from..to).next().copied())??;
    empty.remove(&found);
    Some(found)
}

/// The facts as the contract's type. A refusal names the first that it has no place for.
fn typed(ordinal: u64, facts: Map<String, Value>) -> Result<package::EntryFacts, ConvertError> {
    let parse = |facts: Map<String, Value>| serde_json::from_value(Value::Object(facts));
    parse(facts.clone()).map_err(|error| {
        let mut alone = facts.into_iter();
        let refused = alone.find_map(|(name, fact)| {
            let refused = parse(Map::from_iter([(name.clone(), fact)])).err();
            refused.map(|error| (name, error))
        });
        // Two facts can also exclude each other.
        let (name, error) = refused.unwrap_or_else(|| ("facts".into(), error));
        let name: String = name.chars().take(80).collect();
        unsupported(ordinal, format!("{name} doesn't fit the package: {error}"))
    })
}

/// The number of each part of `message` in the package's facts.
fn numbers_of(message: &NeutralMessage) -> Vec<usize> {
    let results: Vec<_> = message.results.iter().map(|place| place.index).collect();
    around(&results, message.entry.parts.len())
}

/// Every item of the fact `name` that names a part by a number, or the one that is no list.
fn numbered<'a>(
    facts: &'a mut Map<String, Value>,
    name: &str,
) -> impl Iterator<Item = &'a mut Value> {
    let (one, list) = match facts.get_mut(name) {
        Some(Value::Array(items)) => (None, Some(items)),
        other => (other, None),
    };
    one.into_iter().chain(list.into_iter().flatten())
}

/// The facts of `message` as the package has them.
fn facts_to(message: &NeutralMessage) -> Result<Map<String, Value>, ConvertError> {
    let ordinal = message.entry.ordinal;
    let mut facts = message.facts.clone();
    facts.remove("part_keys");
    // The contract's type leaves out what says nothing, and refuses it.
    facts.retain(|name, fact| {
        // Here `null` does say something: the reply's plan had no word.
        let says_nothing = fact.is_null() && name != TURN_END_WORD;
        *fact != json!([]) && *fact != json!(false) && !says_nothing
    });
    let times = facts.get_mut("tool_times").and_then(Value::as_array_mut);
    for time in times.into_iter().flatten() {
        if let Some(time) = time.as_object_mut() {
            time.remove("reason");
        }
    }
    let parts = &message.entry.parts;
    if let Some(Value::Array(marks)) = facts.get_mut("host_parts") {
        marks.retain(|mark| !is_edge(mark));
        if marks.is_empty() {
            facts.remove("host_parts");
        }
    }
    let numbers = numbers_of(message);
    let layout = message.results_inline.then(|| Layout::of(parts));
    let blocks = layout.as_ref().map_or(&numbers, |layout| &layout.parts);
    let by_id = |id: &str| {
        let only = parts.len() == 1 && id == "0";
        let at = parts.iter().position(|part| part.id == id);
        at.or(only.then_some(0))
    };
    let is_result = |number: usize| message.results.iter().any(|place| place.index == number);
    for name in NUMBERED {
        for item in numbered(&mut facts, name) {
            let named = match &item["part"] {
                Value::String(id) => by_id(id).map(|at| numbers[at]),
                Value::Number(number) => {
                    let id = number.to_string();
                    let number = number.as_u64().and_then(|n| usize::try_from(n).ok());
                    number.and_then(|number| match name {
                        "reasoning_summaries" => {
                            let at = blocks.iter().position(|block| *block == number);
                            at.map(|at| numbers[at])
                        }
                        "notices" if is_result(number) => Some(number),
                        "notices" => {
                            let results = layout.iter().flat_map(|layout| &layout.results);
                            let inline = results.enumerate();
                            let mut inline = inline.filter(|(_, at)| **at == Some(number));
                            let at = by_id(&id).or_else(|| Some(inline.next()?.0));
                            at.map(|at| numbers[at])
                        }
                        _ => by_id(&id).map(|at| numbers[at]),
                    })
                }
                _ => None,
            };
            let named = named.ok_or_else(|| {
                unsupported(ordinal, format!("the fact {name} names a missing part"))
            })?;
            item["part"] = json!(named);
        }
    }
    // A row serves the summary of an item that it keeps encrypted as a fact, although a message
    // has it as the part's own words.
    let known = facts.get("reasoning_summaries").and_then(Value::as_array);
    let mut summaries = known.cloned().unwrap_or_default();
    for (part, number) in parts.iter().zip(&numbers) {
        if let (Seal::Encrypted, PartBody::Reasoning { text, .. }) = (&part.seal, &part.body) {
            let kept = message
                .signatures
                .iter()
                .any(|signed| signed.part == part.id);
            let told = summaries.iter().any(|item| item["part"] == json!(number));
            if let (Some(words), true, false) = (text, kept, told) {
                summaries.push(json!({"part": number, "text": words}));
            }
        }
    }
    if message.listed && !summaries.is_empty() {
        summaries.sort_by_key(|item| item["part"].as_u64());
        facts.insert("reasoning_summaries".into(), summaries.into());
    }
    let names = parts.iter().zip(&numbers).filter_map(|(part, number)| {
        let PartBody::File(file) = &part.body else {
            return None;
        };
        Some(json!({"part": number, "name": file.name.as_ref()?}))
    });
    let names: Vec<_> = names.collect();
    if message.listed && !names.is_empty() {
        facts.insert("file_names".into(), names.into());
    }
    Ok(facts)
}

/// Let the numbers in the facts of `message`, which came with the package, name the parts by their
/// ids `ids`. The number of a result stays, since a message counts its results in the same way.
fn facts_from(message: &mut NeutralMessage, ids: &[String]) -> Result<(), ConvertError> {
    let ordinal = message.entry.ordinal;
    let results: Vec<_> = message.results.iter().map(|place| place.index).collect();
    let numbers = around(&results, ids.len());
    for name in NUMBERED {
        for item in numbered(&mut message.facts, name) {
            let number = item["part"].as_u64().and_then(|n| usize::try_from(n).ok());
            let part = number.and_then(|number| numbers.iter().position(|at| *at == number));
            if let Some(part) = part {
                item["part"] = json!(ids[part]);
            } else if name != "notices" || !number.is_some_and(|n| results.contains(&n)) {
                return Err(unsupported(
                    ordinal,
                    format!("the fact {name} names a missing part"),
                ));
            }
        }
    }
    Ok(())
}

/// A key for each block that the message is going to have.
fn part_keys(message: &NeutralMessage) -> Value {
    let blocks = message.entry.parts.iter().flat_map(|part| {
        let answered = matches!(&part.body, PartBody::Tool(tool) if tool.output.is_some());
        let result = (message.results_inline && answered).then(String::new);
        [Some(part.id.clone()), result].into_iter().flatten()
    });
    let mut keys: Vec<_> = blocks.collect();
    for place in &message.results {
        keys.insert(place.index.min(keys.len()), String::new());
    }
    for (at, key) in keys.iter_mut().enumerate() {
        // A result has no id. Its key is its position.
        if key.is_empty() {
            *key = at.to_string();
        }
    }
    json!(keys)
}

/// Who sent a message that wasn't typed by the person, as the store records it from the send.
fn notice(message: &NeutralMessage) -> Option<NoticeOrigin> {
    let fact = |name: &str| message.facts.get(name);
    let sender = fact("sender")?.as_str()?;
    let is_notice = fact("notice") == Some(&Value::Bool(true));
    let speaks_for = fact("speaks_for").is_some();
    let named = match message.entry.role {
        Role::User => is_notice || !speaks_for,
        _ => is_notice,
    };
    named.then(|| {
        let keep = fact("keep") == Some(&Value::Bool(true));
        let origin = json!({"sender": sender, "keep": keep});
        serde_json::from_value(origin).expect("a sender makes an origin")
    })
}

/// Whether a host wrote the text `part`, not the person or the model. A message that some module
/// sent for the person has an origin too, but nothing marks it as a notice.
fn host_written(message: &NeutralMessage, part: &str) -> bool {
    let notice = message.entry.notice.as_ref();
    let is_notice = message.facts.get("notice") == Some(&Value::Bool(true))
        || !message.facts.contains_key("sender");
    let noticed = notice.is_some_and(|notice| is_notice && !notice.keep);
    noticed || in_host_parts(message, part)
}

fn in_host_parts(message: &NeutralMessage, part: &str) -> bool {
    let marks = message.facts.get("host_parts").and_then(Value::as_array);
    let mut marks = marks.into_iter().flatten();
    marks.any(|mark| mark["part"] == part) || {
        let mut marks = message.entry.host_parts.iter();
        marks.any(|mark| mark.part == part)
    }
}

/// The readable words that the facts keep for the reasoning part `part`.
fn summary<'a>(facts: &'a Map<String, Value>, part: &Value) -> Option<&'a str> {
    let items = facts.get("reasoning_summaries")?.as_array()?;
    let own = |item: &&Value| item["part"] == *part;
    items.iter().find(own)?["text"].as_str()
}

fn seal_to(seal: &Seal) -> Option<package::Seal> {
    Some(match seal {
        Seal::None => package::Seal::None,
        Seal::Signed => package::Seal::Signed,
        Seal::Encrypted => package::Seal::Encrypted,
        _ => return None,
    })
}

fn seal_from(seal: package::Seal) -> Option<Seal> {
    Some(match seal {
        package::Seal::None => Seal::None,
        package::Seal::Signed => Seal::Signed,
        package::Seal::Encrypted => Seal::Encrypted,
        _ => return None,
    })
}

fn part_to(
    message: &NeutralMessage,
    part: &Part,
    summary: Option<&str>,
    answered: &mut dyn FnMut(&str) -> Option<package::ResultSlot>,
) -> Result<package::Part, ConvertError> {
    let ordinal = message.entry.ordinal;
    let refuse = |why: &str| unsupported(ordinal, why);
    let id = part.id.clone();
    let seal = seal_to(&part.seal).ok_or_else(|| refuse("part has an unknown provider seal"))?;
    let mut signatures = message.signatures.iter();
    let signature = signatures.find(|signed| signed.part == part.id);
    let signature = signature.map(|signed| signed.signature.clone());
    macro_rules! shared {
        ($part:ident) => {
            $part.seal = seal;
            $part.omitted = part.omitted;
            $part.signature = signature;
        };
    }
    Ok(match &part.body {
        PartBody::Text { text } => {
            let mut new = package::TextPart::new(id, text.to_string());
            shared!(new);
            new.host_written = host_written(message, &part.id);
            package::Part::Text(new)
        }
        PartBody::Reasoning { text, text_bytes } => {
            let mut new = package::ReasoningPart::new(id);
            // The words beside a provider's encrypted text are the summary it gave of it.
            let words = text.as_ref().map(ToString::to_string);
            if part.seal == Seal::Encrypted && words.is_some() {
                new.summary = words;
            } else {
                new.text = words;
                new.text_bytes = *text_bytes;
                new.summary = summary.map(str::to_owned);
            }
            shared!(new);
            package::Part::Reasoning(new)
        }
        PartBody::File(file) => {
            let mut new = package::FilePart::new(id, file_to(message, &part.id, None, file)?);
            shared!(new);
            package::Part::File(new)
        }
        PartBody::Opaque(opaque) => {
            let mut new = package::OpaquePart::new(id, opaque.provider_kind.clone());
            shared!(new);
            new.size = opaque.size;
            package::Part::Opaque(new)
        }
        PartBody::Tool(tool) => {
            let status = status_to(message, part, tool)
                .ok_or_else(|| refuse("a call has an unknown status"))?;
            let (call_id, name) = (tool.call_id.clone(), tool.name.clone());
            let mut new = package::ToolPart::new(id, call_id, name, tool.input.parse(), status);
            shared!(new);
            new.provider_executed = tool.provider_executed;
            new.approval = tool.approval().map(|approval| {
                let mut new = package::Approval::new(approval.approved);
                new.reason.clone_from(&approval.reason);
                new
            });
            let rides = tool.delivered().unwrap_or_default().iter();
            let rides = rides.map(|ride| ride_to(ride).ok_or(()));
            new.delivered = rides
                .collect::<Result<_, _>>()
                .map_err(|()| refuse("a delivered text is missing"))?;
            if tool.output.is_some() {
                result_to(message, part, tool, &mut new)?;
                if !message.results_inline {
                    let slot = answered(&tool.call_id);
                    let slot = slot.ok_or_else(|| refuse("a call's result is in no message"))?;
                    new.set_result_slot(Some(slot));
                }
            }
            package::Part::Tool(Box::new(new))
        }
        _ => return Err(refuse("part of an unknown kind")),
    })
}

/// A call's status. A closed call without a result has ended, and its facts say why.
fn status_to(
    message: &NeutralMessage,
    part: &Part,
    tool: &ToolPart,
) -> Option<package::ToolStatus> {
    if tool.output.is_none() {
        let mut calls = message.entry.parts.iter();
        let calls = calls
            .by_ref()
            .take_while(|other| other.id != part.id)
            .filter(|other| matches!(other.body, PartBody::Tool(_)));
        let time = time_of(&message.facts, &tool.call_id, calls.count());
        let denied = time.is_some_and(|time| time["unanswered"] == "denied");
        return Some(if denied || tool.status == ToolStatus::Denied {
            package::ToolStatus::Denied
        } else {
            package::ToolStatus::Error
        });
    }
    Some(match tool.status {
        ToolStatus::Completed => package::ToolStatus::Completed,
        ToolStatus::Error => package::ToolStatus::Error,
        ToolStatus::Denied => package::ToolStatus::Denied,
        _ => return None,
    })
}

/// What the facts say about the `nth` call's times and end.
fn time_of<'a>(facts: &'a Map<String, Value>, call_id: &str, nth: usize) -> Option<&'a Value> {
    let times = facts.get("tool_times")?.as_array()?;
    let is_its = |time: &&Value| time["tool_call_id"] == call_id;
    let placed = times.get(nth).filter(is_its);
    placed.or_else(|| times.iter().find(is_its))
}

fn ride_to(ride: &Delivered) -> Option<package::Delivered> {
    let text = ride.text.as_ref()?.to_string();
    let mut new = package::Delivered::new(ride.sender.clone(), text);
    new.template.clone_from(&ride.template);
    new.send_id.clone_from(&ride.send_id);
    new.forms = ride.forms.as_ref().map(|forms| {
        let names = forms.iter().map(|form| json!(form));
        names
            .filter_map(|name| name.as_str().map(str::to_owned))
            .collect()
    });
    Some(new)
}

fn result_to(
    message: &NeutralMessage,
    part: &Part,
    tool: &ToolPart,
    new: &mut package::ToolPart,
) -> Result<(), ConvertError> {
    let refuse = |why: &str| unsupported(message.entry.ordinal, why);
    let output = tool.output.as_ref().map_or("", |text| text.as_str());
    let mut forms = message.result_forms.iter();
    let form = forms.find(|form| form.part == part.id);
    new.cut = form.and_then(|form| form.cut);
    let order = form.map_or(&[][..], |form| &form.order);
    if !order.is_empty() {
        let items = order.iter().map(|item| match item {
            ResultItem::Text(text) => {
                Ok(ResultPart::Text(package::ResultText::new(text.to_string())))
            }
            ResultItem::File(id) => {
                let mut attached = tool.attachments().iter();
                match attached.find(|item| item.id == *id).map(|item| &item.item) {
                    Some(AttachmentItem::File(file)) => {
                        let file = file_to(message, &part.id, Some(id), file)?;
                        Ok(ResultPart::File(Box::new(file)))
                    }
                    _ => Err(refuse("the order of a result names a missing file")),
                }
            }
        });
        new.output_parts = Some(items.collect::<Result<_, _>>()?);
        return Ok(());
    }
    let mut attachments = Vec::new();
    for attachment in tool.attachments() {
        let id = attachment.id.clone();
        attachments.push(match &attachment.item {
            AttachmentItem::File(file) => {
                let file = file_to(message, &part.id, Some(&attachment.id), file)?;
                package::Attachment::File(package::FileAttachment::new(id, file))
            }
            AttachmentItem::Opaque(opaque) => {
                let mut new = package::OpaqueAttachment::new(id, opaque.provider_kind.clone());
                new.size = opaque.size;
                package::Attachment::Opaque(new)
            }
            _ => return Err(refuse("an attachment of an unknown kind")),
        });
    }
    // A result that is nothing but files has no text of its own.
    if attachments.is_empty() || !output.is_empty() {
        new.output_format = Some(match tool.output_format {
            OutputFormat::Text => package::OutputFormat::Text,
            OutputFormat::Json => package::OutputFormat::Json,
            _ => return Err(refuse("unknown tool result format")),
        });
        // A runner can call an output JSON that isn't. The package takes nobody's word for it.
        if serde_json::from_str::<Value>(output).is_err() {
            new.output_format = Some(package::OutputFormat::Text);
        }
        new.output = Some(output.to_owned());
        new.output_bytes = Some(output.len() as u64);
    }
    new.attachments = (!attachments.is_empty()).then_some(attachments);
    Ok(())
}

fn file_to(
    message: &NeutralMessage,
    part: &str,
    attachment: Option<&str>,
    file: &FileMedia,
) -> Result<package::MediaRef, ConvertError> {
    let is_its =
        |medium: &&Medium| medium.part == part && medium.attachment.as_deref() == attachment;
    let medium = message.media.iter().find(is_its);
    let medium = medium.ok_or_else(|| unsupported(message.entry.ordinal, "file has no bytes"))?;
    let sha256 = medium.bytes.sha256();
    // The package gives each reference one type, and a chat can hold the same bytes under two.
    let reference = format!("{sha256}:{}", file.mime);
    let mut new = package::MediaRef::new(reference, file.mime.clone(), medium.bytes.size(), sha256);
    new.name.clone_from(&file.name);
    new.width = file.width;
    new.height = file.height;
    new.duration_ms = file.duration_ms;
    new.reasoning = file.reasoning;
    Ok(new)
}

/// Add `part` to `message`. For a call with a result, answers its id and the place of the result
/// if that is in another message.
#[allow(clippy::type_complexity)]
fn part_from(
    message: &mut NeutralMessage,
    part: package::Part,
    media: &dyn Fn(&str) -> Fetch,
) -> Result<Option<(String, Option<package::ResultSlot>)>, ConvertError> {
    let ordinal = message.entry.ordinal;
    let refuse = |why: &str| unsupported(ordinal, why);
    let mut answer = None;
    let id = part.id().to_owned();
    let (body, seal, omitted, signature) = match part {
        package::Part::Text(text) => {
            if text.host_written && !message.facts.is_empty() && !host_written(message, &id) {
                let marks = message.facts.entry("host_parts");
                let marks = marks.or_insert_with(|| json!([])).as_array_mut();
                let marks = marks.ok_or_else(|| refuse("host_parts is not an array"))?;
                marks.push(json!({"part": id}));
            }
            let body = PartBody::Text {
                text: text.text.into(),
            };
            (body, text.seal, text.omitted, text.signature)
        }
        package::Part::Reasoning(thought) => {
            let mut words = thought.text.map(Text::from);
            let mut text_bytes = thought.text_bytes;
            // The facts can hold the summary already, and then it stays there.
            if words.is_none() && summary(&message.facts, &json!(id)).is_none() {
                words = thought.summary.map(Text::from);
            }
            if let Some(words) = &words {
                text_bytes = Some(words.len() as u64);
            }
            let body = PartBody::Reasoning {
                text: words,
                text_bytes,
            };
            (body, thought.seal, thought.omitted, thought.signature)
        }
        package::Part::File(file) => {
            let shared = (file.seal, file.omitted, file.signature.clone());
            let reference = (file.media_ref, file.sha256, file.bytes);
            let name = file.name.or_else(|| file_name(message, &id));
            let mut new = file_from(file.mime, name, file.width, file.height);
            new.size = Some(file.bytes);
            new.duration_ms = file.duration_ms;
            new.reasoning = file.reasoning;
            medium_from(message, &id, None, &new, reference, media);
            (PartBody::File(new), shared.0, shared.1, shared.2)
        }
        package::Part::Opaque(opaque) => {
            let mut new = Opaque::new(opaque.provider_kind);
            new.size = opaque.size;
            let body = PartBody::Opaque(new);
            (body, opaque.seal, opaque.omitted, opaque.signature)
        }
        package::Part::Tool(mut call) => {
            let slot = call.result_slot();
            let slot = slot.map_err(|_| refuse("a result's place is incomplete"))?;
            let shared = (call.seal, call.omitted, call.signature.take());
            let mut tool = tool_from(message, &call, media)?;
            // What a harness calls completed has a result, even one that says nothing.
            let answered = tool.output.is_some()
                || slot.is_some()
                || call.status == package::ToolStatus::Completed;
            if answered {
                if tool.output.is_none() {
                    tool = tool.with_output("").with_output_bytes(0);
                }
                answer = Some((tool.call_id.clone(), slot));
            } else if tool.status == ToolStatus::Denied {
                tool.status = ToolStatus::Error;
                let mut calls = message.entry.parts.iter();
                let calls = calls
                    .by_ref()
                    .filter(|p| matches!(p.body, PartBody::Tool(_)));
                let nth = calls.count();
                say_denied(message, &tool.call_id, nth)?;
            }
            (PartBody::Tool(tool), shared.0, shared.1, shared.2)
        }
        _ => return Err(refuse("part of an unknown kind")),
    };
    let seal = seal_from(seal).ok_or_else(|| refuse("part has an unknown provider seal"))?;
    let mut new = Part::new(&id, body).with_seal(seal);
    new.omitted = omitted;
    message.entry.parts.push(new);
    message
        .signatures
        .extend(signature.map(|signature| PartSignature {
            part: id,
            signature,
        }));
    Ok(answer)
}

/// The name that the facts have for the file part `part`. The part itself holds it from now on.
fn file_name(message: &NeutralMessage, part: &str) -> Option<String> {
    let names = message.facts.get("file_names")?.as_array()?;
    let named = names.iter().find(|file| file["part"] == part)?;
    named["name"].as_str().map(str::to_owned)
}

/// Put the reason of a call that ended without a result into the facts, if they lack it.
fn say_denied(message: &mut NeutralMessage, call_id: &str, nth: usize) -> Result<(), ConvertError> {
    if !message.listed
        || time_of(&message.facts, call_id, nth)
            .is_some_and(|time| time.get("unanswered").is_some())
    {
        return Ok(());
    }
    let ordinal = message.entry.ordinal;
    let times = message.facts.entry("tool_times");
    let times = times.or_insert_with(|| json!([])).as_array_mut();
    let times = times.ok_or_else(|| unsupported(ordinal, "tool_times is not an array"))?;
    let is_its = |time: &Value| time["tool_call_id"] == call_id;
    let at = match times.get(nth) {
        Some(time) if is_its(time) => Some(nth),
        _ => times.iter().position(is_its),
    };
    match at {
        Some(at) => times[at]["unanswered"] = json!("denied"),
        None => times.push(json!({"tool_call_id": call_id, "unanswered": "denied"})),
    }
    Ok(())
}

fn tool_from(
    message: &mut NeutralMessage,
    call: &package::ToolPart,
    media: &dyn Fn(&str) -> Fetch,
) -> Result<ToolPart, ConvertError> {
    let refuse = |why: &str| unsupported(message.entry.ordinal, why);
    let status = match call.status {
        package::ToolStatus::Completed => ToolStatus::Completed,
        // The source is frozen, so nothing of it still runs.
        package::ToolStatus::Error | package::ToolStatus::Running => ToolStatus::Error,
        package::ToolStatus::Denied => ToolStatus::Denied,
        _ => return Err(refuse("a call has an unknown status")),
    };
    let rides = call.delivered.iter().map(|ride| {
        let mut new = Delivered::new(&ride.sender, ride.text.as_str());
        new.template.clone_from(&ride.template);
        new.send_id.clone_from(&ride.send_id);
        // Decoding skips the forms that this version doesn't know.
        let forms = ride.forms.as_ref().map(|forms| {
            let ride = json!({"sender": "", "text_bytes": 0, "forms": forms});
            serde_json::from_value::<Delivered>(ride).map(|ride| ride.forms)
        });
        new.forms = forms.and_then(Result::ok).flatten();
        new
    });
    let mut tool = ToolPart::new(&call.call_id, &call.name, &call.input, status)
        .with_provider_executed(call.provider_executed)
        .with_delivered(rides.collect());
    if let Some(approval) = &call.approval {
        let mut new = Approval::new(approval.approved);
        new.reason.clone_from(&approval.reason);
        tool.set_approval(Some(new));
    }
    let mut form = ResultForm {
        part: call.id.clone(),
        cut: call.cut,
        order: Vec::new(),
    };
    let mut attachments = Vec::new();
    if let Some(parts) = &call.output_parts {
        let mut texts = Vec::new();
        for (at, item) in parts.iter().enumerate() {
            match item {
                ResultPart::Text(text) => {
                    texts.push(text.text.as_str());
                    form.order.push(ResultItem::Text(text.text.as_str().into()));
                }
                ResultPart::File(file) => {
                    let id = at.to_string();
                    let new = attached(message, &call.id, &id, file, media);
                    attachments.push(Attachment::new(&id, AttachmentItem::File(new)));
                    form.order.push(ResultItem::File(id));
                }
                _ => return Err(unsupported(message.entry.ordinal, "unknown result part")),
            }
        }
        let output = texts.join("\n");
        tool = tool
            .with_output_bytes(output.len() as u64)
            .with_output(output);
        if is_plain(&form.order) {
            form.order.clear();
        }
    } else {
        for attachment in call.attachments.iter().flatten() {
            let (id, item) = match attachment {
                package::Attachment::File(file) => {
                    let id = file.id.clone();
                    let mut reference = package::MediaRef::new(
                        file.media_ref.clone(),
                        file.mime.clone(),
                        file.bytes,
                        file.sha256.clone(),
                    );
                    reference.name.clone_from(&file.name);
                    reference.width = file.width;
                    reference.height = file.height;
                    reference.duration_ms = file.duration_ms;
                    reference.reasoning = file.reasoning;
                    let new = attached(message, &call.id, &id, &reference, media);
                    (id, AttachmentItem::File(new))
                }
                package::Attachment::Opaque(opaque) => {
                    let mut new = Opaque::new(&opaque.provider_kind);
                    new.size = opaque.size;
                    (opaque.id.clone(), AttachmentItem::Opaque(new))
                }
                _ => return Err(unsupported(message.entry.ordinal, "unknown attachment")),
            };
            attachments.push(Attachment::new(id, item));
        }
        if call.output.is_some() || !attachments.is_empty() {
            let output = call.output.clone().unwrap_or_default();
            tool = tool
                .with_output_bytes(output.len() as u64)
                .with_output(output);
        }
        if call.output_format == Some(package::OutputFormat::Json) {
            tool = tool.with_output_format(OutputFormat::Json);
        }
    }
    tool.set_attachments(attachments);
    if !form.is_empty() {
        message.result_forms.push(form);
    }
    Ok(tool)
}

fn attached(
    message: &mut NeutralMessage,
    part: &str,
    id: &str,
    file: &package::MediaRef,
    media: &dyn Fn(&str) -> Fetch,
) -> FileMedia {
    let mut new = file_from(
        file.mime.clone(),
        file.name.clone(),
        file.width,
        file.height,
    );
    new.size = Some(file.bytes);
    new.duration_ms = file.duration_ms;
    new.reasoning = file.reasoning;
    let reference = (file.media_ref.clone(), file.sha256.clone(), file.bytes);
    medium_from(message, part, Some(id), &new, reference, media);
    new
}

fn file_from(
    mime: String,
    name: Option<String>,
    width: Option<u64>,
    height: Option<u64>,
) -> FileMedia {
    let mut new = FileMedia::new(mime, Transport::Reference);
    new.name = name;
    new.width = width;
    new.height = height;
    new
}

fn medium_from(
    message: &mut NeutralMessage,
    part: &str,
    attachment: Option<&str>,
    file: &FileMedia,
    (reference, sha256, size): (String, String, u64),
    media: &dyn Fn(&str) -> Fetch,
) {
    message.media.push(Medium {
        part: part.to_owned(),
        attachment: attachment.map(str::to_owned),
        mime: file.mime.clone(),
        bytes: MediumBytes::fetched(sha256, size, media(&reference)),
    });
}
