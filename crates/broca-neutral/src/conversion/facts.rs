//! What `session.entries` and `session.read` serve beside a message, as the store's facts records.

use std::sync::Arc;

use broca_protocol::content::{ContentBlock, Message, Role as StoredRole};
use broca_protocol::ids::ToolCallId;
use broca_protocol::json::Json;
use broca_protocol::request::ModelHandle;
use broca_protocol::tags::ReplyCleaning;
use broca_protocol::turn_end_stamp::{self, TurnEndStamp};
use broca_session_store::imported_display::{check_own_send, Member};
use broca_session_store::record::{
    CallDisplayFact, CallFacts, EntryFacts, Notice, ReasoningSummary, RichUi, RideNotice,
    StepUsage, TurnFacts, Unanswered, ViewRef,
};
use cortexkit_role_compaction::part::{Delivered, PartBody};
use cortexkit_role_compaction::read::{Entry, NoticeOrigin};
use cortexkit_role_compaction::view::AppliedView;
use cortexkit_role_llm_runner::read::ReplyModel;
use serde_json::{json, Map, Value};

use super::marks::Marks;
use super::{counted, Answer, ClosedRow, Row};
use crate::normalize::{frames, host_parts, is_edge, unsupported, with_edges};
use crate::signatures::hides_words;
use crate::{ConvertError, NeutralMessage};

/// How a riding notice went out when nothing else is stored about it.
const WITH_THE_RESULT: &str = "tool_result";

/// Members that keep their name and form.
const AS_THEY_ARE: [Member; 9] = [
    Member::CompletedAt,
    Member::PartKeys,
    Member::Run,
    Member::RunnerEntry,
    Member::LiveId,
    Member::HostFrames,
    Member::JoinedSends,
    Member::PartOrders,
    Member::ModelFallback,
];

pub(super) fn encode(
    messages: &[NeutralMessage],
    at: usize,
    message: &Message,
    turn: Option<&TurnFacts>,
    mut marks: Marks,
) -> Result<EntryFacts, ConvertError> {
    let source = &messages[at];
    let entry = &source.entry;
    let ordinal = entry.ordinal;
    let mut display = source.facts.clone();
    // The entry and `TurnFacts` have these.
    for name in ["written_at", "tool_calls", "tool_times"] {
        display.remove(name);
    }
    if message.role == StoredRole::Assistant {
        // The message's origin says it.
        display.remove("reply_model");
    }
    let sender = take::<String>(&mut display, ordinal, "sender")?.map(Into::into);
    let client_message_id = take(&mut display, ordinal, "client_message_id")?;
    let send_id = take(&mut display, ordinal, "send_id")?;
    let changed_by: Vec<String> = take(&mut display, ordinal, "changed_by")?.unwrap_or_default();
    if !changed_by.is_empty() {
        if message.role != StoredRole::User {
            return Err(unsupported(
                ordinal,
                "changed_by on another message than a user's",
            ));
        }
        cortexkit_role_llm_runner::hooked_message::check_changed_by(&changed_by)
            .map_err(|problem| unsupported(ordinal, problem))?;
    }
    let created_at_ms = take(&mut display, ordinal, "created_at")?;
    let reply_method = take::<String>(&mut display, ordinal, "reply_method")?.map(Into::into);
    // `null` is an answer here: the reply's plan had no word.
    let turn_end_word = take::<TurnEndStamp>(&mut display, ordinal, "turn_end_word")?
        .map(|stamp| turn_end_stamp::stored(&stamp).into());
    if turn_end_word.is_some() && message.role != StoredRole::Assistant {
        return Err(unsupported(
            ordinal,
            "turn_end_word on a non-assistant message",
        ));
    }
    let rich_ui = display
        .remove("rich_ui")
        .map(|value| {
            Ok::<_, ConvertError>(
                RichUi {
                    dialect: required(&value, ordinal, "dialect")?,
                    catalog_digest: required(&value, ordinal, "catalog_digest")?,
                }
                .into(),
            )
        })
        .transpose()?;
    let mut reasoning_summaries = array(&mut display, ordinal, "reasoning_summaries")?
        .iter()
        .map(|value| {
            Ok(ReasoningSummary {
                part: required(value, ordinal, "part")?,
                text: required(value, ordinal, "text")?,
            })
        })
        .collect::<Result<Vec<_>, ConvertError>>()?;
    let served = reasoning_summaries.len();
    for part in &entry.parts {
        let PartBody::Reasoning {
            text: Some(words), ..
        } = &part.body
        else {
            continue;
        };
        let block = part.id.parse::<u32>().expect("a new id is a position");
        if hides_words(&message.content[block as usize]) {
            reasoning_summaries.push(ReasoningSummary {
                part: block,
                text: words.to_string(),
            });
        }
    }
    if reasoning_summaries.len() > served {
        reasoning_summaries.sort_by_key(|summary| summary.part);
    }
    let served_notices = array(&mut display, ordinal, "notices")?;
    let modes: Vec<_> = served_notices.iter().map(notice_mode).collect();
    if modes.iter().any(|mode| !mode.is_null()) {
        marks.set(Member::NoticeModes, Value::Array(modes));
    }
    let notices = served_notices
        .iter()
        .map(|value| {
            let speaks_for = value.get("speaks_for").cloned();
            Ok(RideNotice {
                part: required(value, ordinal, "part")?,
                send_id: required(value, ordinal, "send_id")?,
                sender: required(value, ordinal, "sender")?,
                call_key: required(value, ordinal, "call_key")?,
                text: required(value, ordinal, "text")?,
                named_speaker: speaks_for
                    .as_ref()
                    .and_then(|speaker| speaker.get("name"))
                    .is_some()
                    .then_some(true),
                speaks_for,
            })
        })
        .collect::<Result<Vec<_>, ConvertError>>()?;
    let delivery = display.remove("delivered_as");
    let delivery_mode = delivery
        .as_ref()
        .map(|delivery| required::<String>(delivery, ordinal, "mode"))
        .transpose()?;
    let delivery_tool_call_id = delivery
        .as_ref()
        .and_then(|delivery| delivery.get("call_key"))
        .map(|key| {
            call_with_key(&messages[..at], key).ok_or_else(|| {
                unsupported(ordinal, "delivered_as.call_key names no call of this page")
            })
        })
        .transpose()?;
    let notice = entry.notice.as_ref().map(|notice| {
        Notice {
            sender: notice.sender.clone(),
            template: notice.template.clone(),
            answer_check: None,
        }
        .into()
    });
    let mut sent = Map::new();
    for name in ["notice", "keep", "speaks_for"] {
        if let Some(value) = display.remove(name) {
            sent.insert(name.to_owned(), value);
        }
    }
    if !source.listed {
        // Only the entry says these of a message that was never listed.
        if let Some(notice) = &entry.notice {
            sent.insert("notice".into(), Value::Bool(true));
            if notice.keep {
                sent.insert("keep".into(), Value::Bool(true));
            }
        }
        add(&mut sent, "speaks_for", entry.speaks_for.as_ref());
    }
    let named_speaker = sent
        .get("speaks_for")
        .and_then(|speaker| speaker.get("name"))
        .is_some()
        .then_some(true);
    let kept_notice = (sent.get("keep") == Some(&Value::Bool(true))).then_some(true);
    let sent = (!sent.is_empty()).then(|| Value::Object(sent).into());
    encode_marks(source, message, &mut display, &mut marks)?;
    if !display.is_empty() {
        return Err(unsupported(
            ordinal,
            format!(
                "facts need an imported display field (remaining session.read keys: {})",
                display.keys().cloned().collect::<Vec<_>>().join(", ")
            ),
        ));
    }
    let usage = entry.usage.map(|usage| StepUsage {
        prompt_tokens: usage.prompt_tokens,
        cache_read_tokens: usage.cache_read_tokens,
        cache_write_tokens: usage.cache_write_tokens,
        output_tokens: usage.output_tokens,
        reasoning_tokens: usage.reasoning_tokens,
    });
    let generated_under = entry.generated_under.as_ref().map(|view| {
        ViewRef {
            version: view.version,
            checksum: view.checksum.to_string(),
        }
        .into()
    });
    let imported_display = marks.finish(ordinal, message, turn, &notices)?;
    let facts = EntryFacts {
        ordinal,
        written_at_ms: Some(entry.written_at),
        tag_base: tag_base(source)?,
        notice,
        usage,
        generated_under,
        native: false,
        render_tags: false,
        clean_reply: false,
        mid: entry.mid.clone(),
        // An imported row belongs to no run of Model Runner's. `imported_display` names the
        // harness's.
        run_id: None,
        created_at_ms,
        delivery_mode: delivery_mode.map(Into::into),
        delivery_tool_call_id: delivery_tool_call_id.map(Into::into),
        client_message_id,
        sender,
        marks: sent,
        no_display_facts: None,
        reasoning_summaries,
        rich_ui,
        runner_tag_base: None,
        legacy_view_seq: None,
        notices,
        named_speaker,
        send_id,
        kept_notice,
        reply_method,
        turn_end_word,
        imported_display,
        changed_by,
        reply_cleaning: None,
    };
    check_own_send(&facts).map_err(|error| unsupported(ordinal, error.to_string()))?;
    Ok(facts)
}

/// A package carries text already exposed by its source, not the rule that produced it.
/// Use rule 6 where the old rule would take out a section sign the source left in.
pub(crate) fn preserve_cleaned_reply(row: &mut Row) {
    if let Some(rule) = ReplyCleaning::SECTION_SIGNS.when_text_differs_from_legacy(&row.message) {
        Arc::make_mut(&mut row.facts).reply_cleaning = Some(rule);
    }
}

/// The model that wrote the reply `source`, as the fact beside it says.
pub(super) fn written_by(source: &NeutralMessage) -> Result<Option<ModelHandle>, ConvertError> {
    let Some(fact) = source.facts.get("reply_model") else {
        return Ok(None);
    };
    let fact: ReplyModel = serde_json::from_value(fact.clone())
        .map_err(|_| unsupported(source.entry.ordinal, "invalid reply_model fact"))?;
    Ok(Some(ModelHandle::new(fact.provider, fact.model)))
}

/// The model that wrote a stored reply, as readers are told it: this module's own replies, moved
/// ones and closed rows alike. `None` when nobody recorded it, for an entry that a runner wrote
/// itself, and for an id that the contract doesn't allow.
pub fn reply_model(message: &Message, facts: &EntryFacts) -> Option<ReplyModel> {
    // An import takes a person's message with whatever origin its caller gave it.
    if message.role != StoredRole::Assistant {
        return None;
    }
    let made_by = message.made_by()?;
    let marks = facts.imported_display.as_deref().map(Json::parse);
    if marks.is_some_and(|marks| marks.get(Member::RunnerEntry.as_str()).is_some()) {
        return None;
    }
    ReplyModel::new(&made_by.provider_module_id, &made_by.model_id).ok()
}

/// The number before the message. The page's messages are numbered before they become rows.
fn tag_base(source: &NeutralMessage) -> Result<u64, ConvertError> {
    let refuse = || {
        unsupported(
            source.entry.ordinal,
            "the message has no part number before it",
        )
    };
    source.tag_base.ok_or_else(refuse)
}

/// How a notice went out, or null for one that went out with the result it rode on.
fn notice_mode(notice: &Value) -> Value {
    match notice.get("delivered_as") {
        Some(mode) if mode != WITH_THE_RESULT => mode.clone(),
        _ => Value::Null,
    }
}

/// The id of the call that an earlier message made under `key`.
fn call_with_key(earlier: &[NeutralMessage], key: &Value) -> Option<String> {
    let mut calls = earlier
        .iter()
        .rev()
        .filter_map(|message| message.facts.get("tool_calls")?.as_array())
        .flatten();
    let call = calls.find(|call| call.get("call_key") == Some(key))?;
    Some(call.get("tool_call_id")?.as_str()?.to_owned())
}

/// The facts that only `imported_display` can hold.
fn encode_marks(
    source: &NeutralMessage,
    message: &Message,
    display: &mut Map<String, Value>,
    marks: &mut Marks,
) -> Result<(), ConvertError> {
    let entry = &source.entry;
    let ordinal = entry.ordinal;
    if !source.listed {
        marks.set(Member::Listed, Value::Bool(false));
        // Here the entry alone names the host's parts, by the same positions.
        if !entry.host_parts.is_empty() {
            display.insert("host_parts".into(), json!(entry.host_parts));
        }
        if let Some(frames) = &entry.host_frames {
            let position = |part: &str| part.parse::<u64>().ok();
            let frames = frames.iter().map(|frame| {
                let mut stored = json!(frame);
                stored["part"] = json!(position(&frame.part));
                stored
            });
            let frames = Value::Array(frames.collect());
            display.insert("host_frames".into(), frames);
        }
    }
    let mut host_parts = display.remove("host_parts");
    if let Some(Value::Array(parts)) = &mut host_parts {
        if display.contains_key("host_frames") {
            // The edges of the host's frames follow from the frames.
            parts.retain(|mark| !is_edge(mark));
            host_parts.take_if(|parts| *parts == json!([]));
        }
    }
    if let Some(parts) = host_parts {
        marks.set(Member::HostParts, parts);
    }
    for member in AS_THEY_ARE {
        if let Some(value) = display.remove(member.as_str()) {
            marks.set(member, value);
        }
    }
    let position = |id: &str| id.parse::<usize>().expect("a new id is a position");
    let omitted = entry.parts.iter().filter(|part| part.omitted);
    let omitted: Vec<_> = omitted.map(|part| json!(position(&part.id))).collect();
    if !omitted.is_empty() {
        marks.set(Member::Omitted, Value::Array(omitted));
    }
    let mut left_out: Vec<_> = source.left_out.iter().map(|id| position(id)).collect();
    if !left_out.is_empty() {
        left_out.sort_unstable();
        marks.set(Member::LeftOut, json!(left_out));
    }
    let tag_base = tag_base(source)?;
    let mut numbers = vec![None; message.content.len()];
    for part in &entry.parts {
        numbers[position(&part.id)] = part.tag;
    }
    if entry.numbers_unknown {
        if numbers.iter().any(Option::is_some) {
            return Err(unsupported(
                ordinal,
                "a message with unknown part numbers has a numbered part",
            ));
        }
        marks.set(Member::NumbersUnknown, Value::Bool(true));
    } else if counted(ordinal, message, tag_base).ok().as_ref() != Some(&numbers) {
        if numbers.iter().flatten().any(|tag| *tag <= tag_base) {
            return Err(unsupported(
                ordinal,
                "a part number isn't above the numbers given before the message",
            ));
        }
        marks.set(Member::PartNumbers, json!(numbers));
    }
    Ok(())
}

pub(super) fn decode(
    entry: &mut Entry,
    served: &mut Map<String, Value>,
    rows: &[ClosedRow<'_>],
    at: usize,
    marks: &Marks,
) -> Result<(), ConvertError> {
    let stored = rows[at].facts;
    let ordinal = entry.ordinal;
    if let Some(notice) = &stored.notice {
        entry.notice = Some(serde_json::from_value::<NoticeOrigin>(json!({
            "sender": notice.sender, "template": notice.template, "keep": stored.kept_notice == Some(true),
        })).map_err(|_| unsupported(ordinal, "stored notice is invalid"))?);
    }
    if let Some(usage) = stored.usage {
        let mut projected = cortexkit_role_compaction::read::StepUsage::new();
        projected.prompt_tokens = usage.prompt_tokens;
        projected.cache_read_tokens = usage.cache_read_tokens;
        projected.cache_write_tokens = usage.cache_write_tokens;
        projected.output_tokens = usage.output_tokens;
        projected.reasoning_tokens = usage.reasoning_tokens;
        entry.usage = Some(projected);
    }
    if let Some(view) = &stored.generated_under {
        entry.generated_under = Some(AppliedView::new(view.version, view.checksum.as_str()));
    }
    if let Some(sent) = &stored.marks {
        for name in ["notice", "keep", "speaks_for"] {
            if let Some(value) = sent.get(name) {
                served.insert(name.to_owned(), value.clone());
            }
        }
        if let Some(value) = sent.get("speaks_for") {
            entry.speaks_for = Some(
                serde_json::from_value(value.clone())
                    .map_err(|_| unsupported(ordinal, "stored speaker mark is invalid"))?,
            );
        }
    }
    add(served, "written_at", stored.written_at_ms);
    add(served, "sender", stored.sender.as_deref());
    add(served, "send_id", stored.send_id.as_deref());
    add(
        served,
        "client_message_id",
        stored.client_message_id.as_deref(),
    );
    add(served, "created_at", stored.created_at_ms);
    if !stored.changed_by.is_empty() {
        served.insert("changed_by".into(), json!(stored.changed_by));
    }
    add(served, "reply_method", stored.reply_method.as_deref());
    if rows[at].message.role == StoredRole::Assistant {
        add(served, "turn_end_word", stored.reply().turn_end_word);
    }
    add(served, "reply_model", reply_model(rows[at].message, stored));
    add(
        served,
        "rich_ui",
        stored.rich_ui.as_deref().map(rich_ui_stamp),
    );
    // The words of a block that has no place for them are the part's own.
    let content = &rows[at].message.content;
    let summaries = stored.reasoning_summaries.iter();
    let summaries: Vec<_> = summaries
        .filter(|summary| !content.get(summary.part as usize).is_some_and(hides_words))
        .collect();
    if !summaries.is_empty() {
        served.insert("reasoning_summaries".into(), json!(summaries));
    }
    if let Some(mode) = &stored.delivery_mode {
        let mut call = None;
        if let Some(id) = stored.delivery_tool_call_id.as_deref() {
            let mut earlier = rows[..at].iter().rev();
            call = earlier.find_map(|row| facts_of(row, |call| call.tool_call_id.0 == id));
            if call.is_none() {
                return Err(unsupported(
                    ordinal,
                    "the call that carried the message is missing",
                ));
            }
        }
        served.insert("delivered_as".into(), delivered_as(mode, call));
    }
    if !stored.notices.is_empty() {
        let notices = decode_notices(rows, at, marks);
        served.insert("notices".into(), Value::Array(notices));
    }
    for member in AS_THEY_ARE.into_iter().chain([Member::HostParts]) {
        add(served, member.as_str(), marks.get(member));
    }
    if let Some(frames) = served.get("host_frames") {
        let marks = marks.get(Member::HostParts).and_then(Value::as_array);
        let marks = with_edges(frames, marks.cloned().unwrap_or_default());
        served.insert("host_parts".into(), Value::Array(marks));
    }
    let framed = frames(ordinal, served)?;
    entry.host_frames = (!framed.is_empty()).then_some(framed);
    entry.host_parts = host_parts(ordinal, served)?;
    if marks.listed() {
        decode_calls(entry, served, &rows[at], marks);
    } else {
        // Reads never served anything beside a message that they didn't list.
        served.clear();
    }
    Ok(())
}

/// Add to `served`, what `session.read` serves beside the message of `row`, the facts that only
/// a row that came from another runner holds and no read says: how the message was delivered, that
/// a reply was made for rich display, and everything in `EntryFacts::imported_display`. [`crate::restore`] gives the same ones. `earlier`
/// has the calls of the rows before, the nearest last: a notice names one, and so does a message
/// that went out with a result.
///
/// A fact that `served` has stays as it is, except where a read can't tell a stored fact from its
/// absence: it says of every call that it isn't `indeterminate`, of every notice that it went out
/// as `tool_result`, and it shows the key that converting made up for a call without one. A
/// message that its runner never listed has no facts, and nothing is added for it.
pub fn add_imported_facts(
    row: &ClosedRow<'_>,
    earlier: &[Arc<TurnFacts>],
    served: &mut Map<String, Value>,
) -> Result<(), ConvertError> {
    let marks = Marks::read(row.facts.ordinal, row.message, row.turn, row.facts)?;
    if marks.listed() {
        add_marked(row, &marks, earlier, served);
    }
    Ok(())
}

/// [`add_imported_facts`] of a listed row whose `marks` are read.
fn add_marked(
    row: &ClosedRow<'_>,
    marks: &Marks,
    earlier: &[Arc<TurnFacts>],
    served: &mut Map<String, Value>,
) {
    let facts = row.facts;
    let calls = || earlier.iter().rev().flat_map(|turn| &turn.calls);
    if let Some(mode) = &facts.delivery_mode {
        if !served.contains_key("delivered_as") {
            let id = facts.delivery_tool_call_id.as_deref();
            let call = calls().find(|call| id == Some(&call.tool_call_id.0));
            served.insert("delivered_as".into(), delivered_as(mode, call));
        }
    }
    if facts.imported_display.is_none() {
        return;
    }
    let missing = |served: &mut Map<String, Value>, name: &str, value: Option<&Value>| {
        if let Some(value) = value {
            served.entry(name).or_insert_with(|| value.clone());
        }
    };
    for member in AS_THEY_ARE.into_iter().chain([Member::HostParts]) {
        missing(served, member.as_str(), marks.get(member));
    }
    // A read tells the stamps of a session's own runs only.
    let stamp = facts.rich_ui.as_deref().map(rich_ui_stamp);
    missing(served, "rich_ui", stamp.as_ref());
    if let Some(frames) = marks.get(Member::HostFrames) {
        // Nothing but the row knows of frames, so a read has no marks of their edges.
        let marks = served.get("host_parts").and_then(Value::as_array);
        let marks = marks.cloned().unwrap_or_default();
        if !marks.iter().any(is_edge) {
            served.insert("host_parts".into(), with_edges(frames, marks).into());
        }
    }
    let modes = marks.get(Member::NoticeModes).and_then(Value::as_array);
    let notices = served.get_mut("notices").and_then(Value::as_array_mut);
    for (index, notice) in notices.into_iter().flatten().enumerate() {
        let Some(notice) = notice.as_object_mut() else {
            continue;
        };
        if let Some(mode @ Value::String(_)) = modes.and_then(|modes| modes.get(index)) {
            notice.insert("delivered_as".into(), mode.clone());
        }
        // A result can stand in the message that made its call.
        let own = row.turn.iter().flat_map(|turn| &turn.calls);
        let call = own
            .chain(calls())
            .find(|call| notice.get("call_key") == Some(&json!(call.call_key)));
        let carrier = call.and_then(|call| call.carrier.as_deref());
        missing(
            notice,
            "call_carrier",
            carrier.map(|name| json!(name)).as_ref(),
        );
    }
    let blocks = row.message.content.iter().enumerate();
    let calls = blocks.filter(|(_, block)| matches!(block, ContentBlock::ToolCall(_)));
    let calls: Vec<_> = calls.map(|(block, _)| block).collect();
    for name in ["tool_calls", "tool_times"] {
        let items = served.get_mut(name).and_then(Value::as_array_mut);
        // `session.read` serves one item for each call, in order.
        for (item, block) in items.into_iter().flatten().zip(&calls) {
            let Some(item) = item.as_object_mut() else {
                continue;
            };
            let key = item.get("call_key").and_then(Value::as_str);
            if key.is_some_and(is_minted) {
                item.remove("call_key");
            }
            if name == "tool_times" {
                missing(item, "name", marks.tool(*block, "name"));
                missing(item, "reason", marks.tool(*block, "unanswered"));
            } else if marks.tool(*block, "indeterminate").is_some() {
                item.insert("indeterminate".into(), Value::Bool(true));
            }
        }
    }
}

/// [`add_imported_facts`] for a reader of the row, who gets no entry beside it: also what the entry
/// that the converter makes of the row says in its parts, the names of files and which calls the
/// model provider ran.
pub fn add_served_facts(
    row: &ClosedRow<'_>,
    earlier: &[Arc<TurnFacts>],
    served: &mut Map<String, Value>,
) -> Result<(), ConvertError> {
    let marks = Marks::read(row.facts.ordinal, row.message, row.turn, row.facts)?;
    if !marks.listed() {
        return Ok(());
    }
    add_marked(row, &marks, earlier, served);
    add(served, "file_names", marks.get(Member::FileNames));
    let blocks = row.message.content.iter().enumerate();
    let calls = blocks.filter(|(_, block)| matches!(block, ContentBlock::ToolCall(_)));
    let times = served.get_mut("tool_times").and_then(Value::as_array_mut);
    for (time, (block, _)) in times.into_iter().flatten().zip(calls) {
        if marks.provider_executed(block) {
            time["provider_executed"] = Value::Bool(true);
        }
    }
    Ok(())
}

fn rich_ui_stamp(stamp: &RichUi) -> Value {
    json!({"dialect": stamp.dialect, "catalog_digest": stamp.catalog_digest})
}

/// How a message went out: `mode`, with the result of `call` if it says so.
fn delivered_as(mode: &str, call: Option<&CallFacts>) -> Value {
    let mut delivery = Map::from_iter([("mode".into(), json!(mode))]);
    if let Some(call) = call {
        add(&mut delivery, "call_key", Some(&call.call_key));
        add(&mut delivery, "call_carrier", call.carrier.as_deref());
    }
    Value::Object(delivery)
}

/// The facts of the first call in `row` that `wanted` picks.
fn facts_of<'a>(row: &ClosedRow<'a>, wanted: impl Fn(&CallFacts) -> bool) -> Option<&'a CallFacts> {
    row.turn?.calls.iter().find(|call| wanted(call))
}

/// The facts of the call in block `block`. An id can stand twice in a message whose facts list
/// every call, so the call's place goes first.
fn facts_at<'a>(row: &ClosedRow<'a>, block: usize) -> Option<&'a CallFacts> {
    let call_id = |block: &ContentBlock| match block {
        ContentBlock::ToolCall(call) => Some(call.tool_call_id.clone()),
        _ => None,
    };
    let id = call_id(row.message.content.get(block)?)?;
    let before = row.message.content[..block].iter().filter_map(call_id);
    let placed = row.turn?.calls.get(before.count());
    placed
        .filter(|call| call.tool_call_id == id)
        .or_else(|| facts_of(row, |call| call.tool_call_id == id))
}

fn decode_notices(rows: &[ClosedRow<'_>], at: usize, marks: &Marks) -> Vec<Value> {
    let modes = marks.get(Member::NoticeModes).and_then(Value::as_array);
    let caller = super::caller(rows, at);
    let notices = rows[at].facts.notices.iter().enumerate();
    notices
        .map(|(index, notice)| {
            let mode = modes.and_then(|modes| modes[index].as_str());
            let mut shown = Map::from_iter([
                ("part".into(), json!(notice.part)),
                ("call_key".into(), json!(notice.call_key)),
                ("send_id".into(), json!(notice.send_id)),
                ("sender".into(), json!(notice.sender)),
                ("text".into(), json!(notice.text)),
                (
                    "delivered_as".into(),
                    json!(mode.unwrap_or(WITH_THE_RESULT)),
                ),
            ]);
            add(&mut shown, "speaks_for", notice.speaks_for.as_ref());
            // A notice names the runner that minted the key of the call it rode on.
            let call = caller.and_then(|row| facts_of(&row, |c| c.call_key == notice.call_key));
            add(
                &mut shown,
                "call_carrier",
                call.and_then(|call| call.carrier.as_deref()),
            );
            Value::Object(shown)
        })
        .collect()
}

/// The sends that rode on a call's result: the notices of the message that holds the result.
pub(super) fn delivered(row: &ClosedRow<'_>, block: usize, answer: &Answer<'_>) -> Vec<Delivered> {
    let Some(call) = facts_at(row, block) else {
        return Vec::new();
    };
    let notices = answer.row.facts.notices.iter();
    notices
        .filter(|notice| notice.call_key == call.call_key)
        .map(|notice| Delivered::new(&notice.sender, notice.text.as_str()))
        .collect()
}

/// The key under which a call without one is stored. Its harness never handed the call to a tool,
/// so nobody was ever told a key, and reads don't show this one.
fn minted(ordinal: u64, block: usize) -> String {
    format!("closed/{ordinal}/{block}")
}

/// Whether a stored call key is one that converting made up for a call without a key. Nobody was
/// told such a key, so no read shows it and none finds a call by it.
pub fn is_minted(key: &str) -> bool {
    let number = |part: Option<&str>| {
        let part = part?;
        let number = part.parse::<u64>().ok()?;
        (number.to_string() == part).then_some(number)
    };
    let mut parts = key.split('/');
    parts.next() == Some("closed")
        && number(parts.next()).is_some()
        && number(parts.next()).is_some()
        && parts.next().is_none()
}

pub(super) fn encode_calls(
    source: &NeutralMessage,
    marks: &mut Marks,
) -> Result<Option<TurnFacts>, ConvertError> {
    let ordinal = source.entry.ordinal;
    let refuse = |why: &str| unsupported(ordinal, why);
    let nothing = Vec::new();
    let list = |name: &str| {
        let items = source.facts.get(name).and_then(Value::as_array);
        items.unwrap_or(&nothing).iter()
    };
    // Normalizing gave both lists one item for each call, in order.
    let (mut attributes, mut times) = (list("tool_calls"), list("tool_times"));
    let mut calls = Vec::new();
    for part in &source.entry.parts {
        let PartBody::Tool(tool) = &part.body else {
            continue;
        };
        let block = part.id.parse::<usize>().expect("a new id is a position");
        let attrs = attributes.next().unwrap_or(&Value::Null);
        let time = times.next().unwrap_or(&Value::Null);
        const OF_BOTH: [&str; 3] = ["tool_call_id", "call_key", "call_carrier"];
        for (name, item, known) in [
            (
                "tool_calls",
                attrs,
                &["indeterminate", "dispatched_to", "tool_route"][..],
            ),
            (
                "tool_times",
                time,
                &[
                    "schema_pin",
                    "started_at",
                    "finished_at",
                    "outcome",
                    "output_bytes",
                    "unanswered",
                    "reason",
                    "name",
                ],
            ),
        ] {
            let mut names = item.as_object().into_iter().flat_map(Map::keys);
            if names.any(|n| !OF_BOTH.contains(&n.as_str()) && !known.contains(&n.as_str())) {
                return Err(unsupported(
                    ordinal,
                    format!("{name} have a member without a stored form"),
                ));
            }
        }
        let call_key = match attrs.get("call_key").map(Value::as_str) {
            // The runner that recorded a call is known also where it gave the call no key.
            None => minted(ordinal, block),
            Some(Some(key)) if !key.is_empty() && !is_minted(key) => key.to_owned(),
            Some(_) => return Err(refuse("tool call key is empty or reserved")),
        };
        let word = optional::<String>(time, ordinal, "unanswered")?;
        let has_result = tool.output.is_some();
        let unanswered = match word.as_deref() {
            // The harness never uses this word. Without a result and a word of the harness, it is
            // what a stored call without an answer says.
            Some("interrupted") if !has_result => {
                return Err(refuse(
                    "an unanswered call named interrupted reads like one without a reason",
                ))
            }
            Some(word) => Some(
                Unanswered::from_name(word)
                    .ok_or_else(|| refuse("tool_times.unanswered has no stored reason"))?,
            ),
            None => (!has_result).then_some(Unanswered::Interrupted),
        };
        if attrs.get("indeterminate") == Some(&Value::Bool(true)) {
            if unanswered != Some(Unanswered::Interrupted) {
                return Err(refuse(
                    "tool_calls.indeterminate is on a call that was answered or stopped",
                ));
            }
            marks.set_tool(block, "indeterminate", Value::Bool(true));
        }
        for (name, stored) in [("reason", "unanswered"), ("name", "name")] {
            if let Some(value) = time.get(name) {
                marks.set_tool(block, stored, value.clone());
            }
        }
        calls.push(CallFacts {
            tool_call_id: ToolCallId(tool.call_id.clone()),
            call_key,
            schema_pin: time.get("schema_pin").cloned().map(Into::into),
            carrier: optional::<String>(attrs, ordinal, "call_carrier")?.map(Into::into),
            dispatched_to: optional::<String>(attrs, ordinal, "dispatched_to")?.map(Into::into),
            dispatched_at_ms: optional(time, ordinal, "started_at")?,
            finished_at_ms: optional(time, ordinal, "finished_at")?,
            unanswered,
            display_fact: display_fact(time, ordinal)?,
            tool_route: attrs.get("tool_route").map(Json::from_value),
        });
    }
    Ok((!calls.is_empty()).then_some(TurnFacts { ordinal, calls }))
}

/// How a call ended, where its part doesn't say it all. Normalizing took it off elsewhere.
fn display_fact(time: &Value, ordinal: u64) -> Result<Option<Box<CallDisplayFact>>, ConvertError> {
    let fact = CallDisplayFact {
        finished_at_ms: None,
        outcome: optional(time, ordinal, "outcome")?,
        output_bytes: optional(time, ordinal, "output_bytes")?,
    };
    Ok((fact.outcome.is_some() || fact.output_bytes.is_some()).then(|| fact.into()))
}

fn decode_calls(
    entry: &Entry,
    served: &mut Map<String, Value>,
    row: &ClosedRow<'_>,
    marks: &Marks,
) {
    let mut attributes = Vec::new();
    let mut times = Vec::new();
    let blocks = row.message.content.iter().enumerate();
    for (block, call) in blocks.filter_map(|(block, content)| match content {
        ContentBlock::ToolCall(call) => Some((block, call)),
        _ => None,
    }) {
        let stored = facts_at(row, block);
        let mut shared = Map::from_iter([("tool_call_id".to_owned(), json!(call.tool_call_id.0))]);
        let key = stored.map(|call| &call.call_key);
        add(
            &mut shared,
            "call_key",
            key.filter(|key| **key != minted(entry.ordinal, block)),
        );
        let carrier = stored.and_then(|call| call.carrier.as_deref());
        add(&mut shared, "call_carrier", carrier);
        let mut attrs = shared.clone();
        let mut time = shared;
        let indeterminate = marks.tool(block, "indeterminate").is_some();
        attrs.insert("indeterminate".into(), Value::Bool(indeterminate));
        add(&mut time, "name", marks.tool(block, "name"));
        add(&mut time, "reason", marks.tool(block, "unanswered"));
        if let Some(call) = stored {
            add(&mut attrs, "dispatched_to", call.dispatched_to.as_deref());
            add(
                &mut attrs,
                "tool_route",
                call.tool_route.as_ref().map(Json::parse),
            );
            add(&mut time, "schema_pin", call.schema_pin.as_deref());
            add(&mut time, "started_at", call.dispatched_at_ms);
            add(&mut time, "finished_at", call.finished_at_ms);
            let end = call.display_fact.as_ref();
            add(
                &mut time,
                "outcome",
                end.and_then(|end| end.outcome.as_ref()),
            );
            add(
                &mut time,
                "output_bytes",
                end.and_then(|end| end.output_bytes),
            );
            let has_result = entry.parts.iter().any(|part| {
                part.id == block.to_string()
                    && matches!(&part.body, PartBody::Tool(tool) if tool.output.is_some())
            });
            let word = call
                .unanswered
                .filter(|reason| has_result || *reason != Unanswered::Interrupted);
            add(&mut time, "unanswered", word.map(Unanswered::as_str));
        }
        attributes.push(Value::Object(attrs));
        times.push(Value::Object(time));
    }
    served.insert("tool_calls".into(), Value::Array(attributes));
    if !times.is_empty() {
        served.insert("tool_times".into(), Value::Array(times));
    }
}

fn add<T: serde::Serialize>(map: &mut Map<String, Value>, name: &str, value: Option<T>) {
    if let Some(value) = value {
        map.insert(name.into(), json!(value));
    }
}

fn take<T: serde::de::DeserializeOwned>(
    map: &mut Map<String, Value>,
    ordinal: u64,
    name: &str,
) -> Result<Option<T>, ConvertError> {
    map.remove(name)
        .map(|value| {
            serde_json::from_value(value)
                .map_err(|_| unsupported(ordinal, format!("invalid {name} fact")))
        })
        .transpose()
}

fn required<T: serde::de::DeserializeOwned>(
    value: &Value,
    ordinal: u64,
    name: &str,
) -> Result<T, ConvertError> {
    value
        .get(name)
        .and_then(|value| serde_json::from_value(value.clone()).ok())
        .ok_or_else(|| unsupported(ordinal, format!("invalid {name} fact")))
}

fn optional<T: serde::de::DeserializeOwned>(
    value: &Value,
    ordinal: u64,
    name: &str,
) -> Result<Option<T>, ConvertError> {
    value
        .get(name)
        .map(|_| required(value, ordinal, name))
        .transpose()
}

fn array(
    map: &mut Map<String, Value>,
    ordinal: u64,
    name: &str,
) -> Result<Vec<Value>, ConvertError> {
    Ok(take(map, ordinal, name)?.unwrap_or_default())
}
