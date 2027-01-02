//! Rows another module wrote into its sealed parts.
//!
//! They are rows of this store's format, but the store has no field for much of what another
//! runner knows of a message: which parts a host wrote, what a file was called, that part numbers
//! were lost. `broca_neutral` puts that into the row (`EntryFacts::imported_display`) and reads
//! it out again, so both the entry that `session.entries` serves and the facts that
//! `session.read` serves beside a message come from there, never from a second projection here.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use broca_core::compaction_v2::protocol::part::{PartBody, Seal};
use broca_core::compaction_v2::protocol::read::Entry;
use broca_neutral::{carries_results, served_entry, shown_entry, ClosedRow};
use broca_protocol::tags::PartTags;
use broca_protocol::{ContentBlock, Message};
use broca_session_store::session::{PageDirection, PartError, SessionError, StoredEntry};
use broca_wire::{SessionReadMessage, SessionReadResponse};
use cortexkit_role_llm_runner::sealed::row_shapes;
use cortexkit_role_llm_runner::{attribution, delivery_order, display, read, rich_ui};
use serde_json::{Map, Value};

use super::{PartRows, Rows};

#[cfg(test)]
mod tests;

/// A closed row as reads serve it.
pub(crate) struct ClosedMessage {
    /// What `session.entries` serves, in full. Thinking that was only shown beside the message isn't
    /// in it, though the row and `session.read` have it.
    pub(crate) entry: Entry,
    /// What `session.read` serves beside the message, with every display fact.
    facts: Map<String, Value>,
    /// Whether `session.read` lists the message. One that was never shown to the person has a
    /// number and an entry all the same.
    listed: bool,
    /// The number each block of the row was shown to a model with.
    shown: Vec<Option<u64>>,
}

/// How many rows one step takes on the way to a tool turn's end. Most turns have a row or two.
const TURN_ROWS: usize = 8;

/// `entries`, neighbours read from `rows`, as reads serve them, one for each. A call is served
/// with its result, a result by its call, and a message that went out with a result names that
/// call. So what a page cuts off of these is read too.
pub(crate) async fn read(
    rows: &PartRows,
    entries: &[StoredEntry],
) -> Result<Vec<ClosedMessage>, SessionError> {
    read_with(rows, entries, broca_neutral::read_closed, served_entry).await
}

/// As [`read`] for a page that shows the messages: nobody is served these entries, so they have no
/// digests.
pub(crate) async fn show(
    rows: &PartRows,
    entries: &[StoredEntry],
) -> Result<Vec<ClosedMessage>, SessionError> {
    read_with(rows, entries, broca_neutral::show_closed, shown_entry).await
}

async fn read_with(
    rows: &PartRows,
    entries: &[StoredEntry],
    decode: for<'a> fn(
        &[ClosedRow<'a>],
    )
        -> Result<Vec<broca_neutral::ClosedMessage>, broca_neutral::ConvertError>,
    served: fn(Entry, &BTreeSet<String>) -> Entry,
) -> Result<Vec<ClosedMessage>, SessionError> {
    let (Some(first), Some(last)) = (entries.first(), entries.last()) else {
        return Ok(Vec::new());
    };
    let mut turn: Vec<StoredEntry> = Vec::new();
    while let Some(missing) = missing_before(turn.iter().chain(entries)) {
        let start = turn.first().map_or(first.ordinal, |entry| entry.ordinal);
        if start <= rows.served().first {
            break;
        }
        // A result follows its call directly. A message that went out with a result can stand
        // further away, so each step for one reads as much again as all steps before it.
        let count = match missing {
            Missing::Turn => TURN_ROWS,
            Missing::Call => TURN_ROWS.max(turn.len()),
        };
        let mut before = rows
            .entries(start - 1, PageDirection::Backward, count)
            .await?;
        if before.is_empty() {
            return Err(rows.fail(PartError::Damaged));
        }
        before.append(&mut turn);
        turn = before;
    }
    let lead = turn.len();
    turn.extend_from_slice(entries);
    let mut end = last.ordinal;
    if may_be_answered_later(last) {
        'turn: while end < rows.served().newest {
            let after = rows
                .entries(end + 1, PageDirection::Forward, TURN_ROWS)
                .await?;
            for entry in after {
                if !carries_results(&entry.message) {
                    break 'turn;
                }
                end = entry.ordinal;
                turn.push(entry);
            }
        }
    }
    let stored: Vec<ClosedRow> = turn.iter().map(row).collect();
    let read = decode(&stored).map_err(|error| {
        tracing::warn!(%error, "a closed row can't be read");
        // A writer checks that every row it stores reads back, so one that knows more than this
        // reader wrote the row.
        rows.fail(PartError::Unsupported)
    })?;
    let mut shown = shown_numbers(&turn, &read);
    let shown = shown.drain(..).skip(lead);
    let read = read.into_iter().skip(lead).take(entries.len());
    Ok(read
        .zip(shown)
        .map(|(message, shown)| ClosedMessage {
            entry: served(message.entry, &message.left_out),
            facts: message.facts,
            listed: message.listed,
            shown,
        })
        .collect())
}

/// The number that a model was shown before each block of `turn`'s rows, which `read` are. A call
/// and its result have one number, and the model saw it before the result.
fn shown_numbers(
    turn: &[StoredEntry],
    read: &[broca_neutral::ClosedMessage],
) -> Vec<Vec<Option<u64>>> {
    // The newest call with an id is the one that a result with the id answers.
    let mut calls: HashMap<&str, Option<u64>> = HashMap::new();
    let mut rows = Vec::with_capacity(turn.len());
    for (stored, message) in turn.iter().zip(read) {
        let given: HashMap<usize, u64> = message
            .entry
            .parts
            .iter()
            .filter_map(|part| Some((part.id.parse().ok()?, part.tag?)))
            .collect();
        let blocks = stored.message.content.iter().enumerate();
        rows.push(
            blocks
                .map(|(at, block)| match block {
                    ContentBlock::ToolCall(call) => {
                        calls.insert(&call.tool_call_id.0, given.get(&at).copied());
                        None
                    }
                    ContentBlock::ToolResult(result) => {
                        calls.get(result.tool_call_id.0.as_str()).copied()?
                    }
                    _ => given.get(&at).copied(),
                })
                .collect(),
        );
    }
    rows
}

/// Where a model was shown part number `number`: the message's number and the block. The library
/// finds a call by its number, and the number stood before the call's result (see
/// [`shown_numbers`]). For rows that no run of this module wrote, among `rows`, whose newest
/// message is `newest`.
pub(crate) async fn shown_at(
    rows: &impl Rows,
    newest: u64,
    number: u64,
) -> Result<Option<(u64, usize)>, SessionError> {
    let Some((ordinal, block)) = rows.by_number(number).await? else {
        return Ok(None);
    };
    let mut from = ordinal;
    let mut call = None;
    while from <= newest {
        let entries = rows
            .entries(from, PageDirection::Forward, TURN_ROWS)
            .await?;
        for entry in &entries {
            let content = &entry.message.content;
            let mut skipped = 0;
            if entry.ordinal == ordinal {
                match content.get(block) {
                    Some(ContentBlock::ToolCall(made)) => call = Some(made.tool_call_id.clone()),
                    _ => return Ok(Some((ordinal, block))),
                }
                skipped = block + 1;
            } else if !carries_results(&entry.message) {
                return Ok(None);
            }
            let answers = |block: &ContentBlock| {
                matches!(block, ContentBlock::ToolResult(result)
                    if call.as_ref() == Some(&result.tool_call_id))
            };
            if let Some(at) = content.iter().skip(skipped).position(answers) {
                return Ok(Some((entry.ordinal, skipped + at)));
            }
        }
        let Some(last) = entries.last() else {
            break;
        };
        from = last.ordinal + 1;
    }
    Ok(None)
}

/// Whether results of the turn that `entry` belongs to can stand in rows after it.
fn may_be_answered_later(entry: &StoredEntry) -> bool {
    let calls = |block: &ContentBlock| matches!(block, ContentBlock::ToolCall(_));
    carries_results(&entry.message) || entry.message.content.iter().any(calls)
}

/// What rows lack that have to be read together.
enum Missing {
    /// The rows between the first one, which answers calls, and the message that made them.
    Turn,
    /// The call whose result a message went out with.
    Call,
}

/// What the rows before `rows` hold that `rows` can't be read without.
fn missing_before<'a>(rows: impl Iterator<Item = &'a StoredEntry> + Clone) -> Option<Missing> {
    let mut before = rows.clone();
    if before
        .next()
        .is_some_and(|first| carries_results(&first.message))
    {
        return Some(Missing::Turn);
    }
    let mut calls: HashSet<&str> = HashSet::new();
    for entry in rows {
        let facts = entry.state.facts.as_ref();
        let carrier = facts.and_then(|facts| facts.delivery_tool_call_id.as_deref());
        if carrier.is_some_and(|id| !calls.contains(id)) {
            return Some(Missing::Call);
        }
        let made = entry.state.turn.iter().flat_map(|turn| &turn.calls);
        calls.extend(made.map(|call| call.tool_call_id.0.as_str()));
    }
    None
}

/// `entry` as the converter takes a row.
fn row(entry: &StoredEntry) -> ClosedRow<'_> {
    let facts = entry.state.facts.as_deref();
    ClosedRow {
        message: &entry.message,
        facts: facts.expect("a part's rows are read with their facts"),
        turn: entry.state.turn.as_deref(),
    }
}

/// The facts of a closed row that `session.read` has members for.
#[derive(serde::Deserialize)]
struct Facts {
    send_id: Option<String>,
    speaks_for: Option<broca_protocol::SpeaksFor>,
    #[serde(default)]
    notice: bool,
    #[serde(default)]
    keep: bool,
    sender: Option<String>,
    #[serde(default)]
    notices: Vec<read::NoticeFact>,
    created_at: Option<u64>,
    completed_at: Option<u64>,
    #[serde(default)]
    reasoning_summaries: Vec<read::ReasoningSummary>,
    client_message_id: Option<String>,
    #[serde(default)]
    tool_times: Vec<read::ToolTime>,
    rich_ui: Option<rich_ui::RichUiStamp>,
    #[serde(
        default,
        deserialize_with = "broca_protocol::reply_method::deserialize_optional"
    )]
    reply_method: Option<broca_protocol::reply_method::ReplyMethod>,
    #[serde(
        default,
        deserialize_with = "broca_protocol::turn_end_stamp::deserialize_optional"
    )]
    turn_end_word: Option<broca_protocol::turn_end_stamp::TurnEndStamp>,
    model_fallback: Option<display::ModelFallback>,
    #[serde(default)]
    joined_sends: Vec<read::JoinedSend>,
    run: Option<broca_core::RunAttribution>,
    #[serde(default)]
    tool_calls: Vec<broca_wire::SessionReadToolCall>,
    #[serde(default)]
    part_orders: Vec<read::PartOrder>,
    delivered_as: Option<delivery_order::EntryDelivery>,
    #[serde(default)]
    host_parts: Vec<read::HostPart>,
    host_frames: Option<Vec<attribution::HostFrame>>,
    runner_entry: Option<display::RunnerEntry>,
    #[serde(default)]
    file_names: Vec<read::FileName>,
    #[serde(default)]
    changed_by: Vec<String>,
}

/// Makes `response`, a page built from the stored rows that `closed` reads, a page of closed
/// rows: the facts beside each message are the row's own, as far as `request` asks for them, and
/// a message that was never listed is left out.
pub(crate) fn serve(
    rows: &PartRows,
    response: &mut SessionReadResponse,
    closed: Vec<ClosedMessage>,
    request: &crate::store_reads::PageRequest,
) -> Result<(), SessionError> {
    let messages = std::mem::take(&mut response.messages);
    for (mut message, closed) in messages.into_iter().zip(closed) {
        if !closed.listed {
            continue;
        }
        set_closed(&mut message, closed.facts, &closed.entry, request).map_err(|error| {
            tracing::warn!(ordinal = message.ordinal, %error, "a closed row's facts can't be read");
            rows.fail(PartError::Unsupported)
        })?;
        // For this module's own readers of a page, which look up what a number names.
        message.message.set_tags(Some(Arc::new(PartTags {
            parts: closed.shown,
            computed: None,
        })));
        response.messages.push(message);
    }
    response.row_shape = Some(row_shapes::BROCA.to_owned());
    Ok(())
}

/// Puts what a closed row says beside `message` into it, as far as `request` asks for it: `facts`,
/// and what stands in the parts of `entry`.
pub(crate) fn set_closed(
    message: &mut SessionReadMessage,
    facts: Map<String, Value>,
    entry: &Entry,
    request: &crate::store_reads::PageRequest,
) -> Result<(), String> {
    let mut facts: Facts =
        serde_json::from_value(Value::Object(facts)).map_err(|error| error.to_string())?;
    add_what_parts_say(&mut facts, entry);
    name_parts(&mut facts, message.ordinal).ok_or(NO_PART)?;
    keep_frames_that_fit(&mut facts, &message.message, message.ordinal);
    set(message, facts, request);
    Ok(())
}

const NO_PART: &str = "a fact names no part";

/// Puts `facts`, what a row of an open session that came along with its chat says beside `message`,
/// into it, as far as `request` asks for them. The parts of the row are named by their positions.
pub(crate) fn set_open(
    message: &mut SessionReadMessage,
    facts: Map<String, Value>,
    request: &crate::store_reads::PageRequest,
) -> Result<(), String> {
    let mut facts: Facts =
        serde_json::from_value(Value::Object(facts)).map_err(|error| error.to_string())?;
    name_parts(&mut facts, message.ordinal).ok_or(NO_PART)?;
    keep_frames_that_fit(&mut facts, &message.message, message.ordinal);
    if !request.include_display_facts {
        // An open session's own rows show these two only with the other display facts.
        facts.completed_at = None;
        facts.file_names = Vec::new();
    }
    set(message, facts, request);
    Ok(())
}

/// The name of block `at` of message `ordinal` on a page of closed rows.
///
/// **A closed row names its parts as this module's own rows do in the same operation**, whichever
/// runner serves it, so a part keeps its name when the chat moves between them:
/// `session.entries` names a part by the block's position alone, and `session.read` and
/// `session.history` name the message too.
pub(crate) fn part_name(ordinal: u64, at: usize) -> String {
    broca_protocol::tags::part_key(ordinal.saturating_sub(1), at)
}

/// Adds the facts that a harness's own row had in the message itself, which the converter gives as
/// the entry's parts: the name of a file, that the model provider ran a call, and the summary of a
/// thought that the provider encrypted, whose words a page's message has no place for.
fn add_what_parts_say(facts: &mut Facts, entry: &Entry) {
    let mut times = std::mem::take(&mut facts.tool_times).into_iter().peekable();
    for part in &entry.parts {
        match &part.body {
            PartBody::File(file) => {
                if let (Some(name), Ok(at)) = (&file.name, part.id.parse()) {
                    facts.file_names.push(read::FileName::new(at, name));
                }
            }
            PartBody::Tool(tool) => {
                // In the order of the calls: a model may use one id for two calls of a message.
                let time = times.next_if(|time| time.tool_call_id == tool.call_id);
                let ran = tool.provider_executed;
                let time = time.or_else(|| ran.then(|| read::ToolTime::new(&tool.call_id)));
                if let Some(mut time) = time {
                    time.provider_executed = ran;
                    facts.tool_times.push(time);
                }
            }
            PartBody::Reasoning {
                text: Some(words), ..
            } if part.seal == Seal::Encrypted => {
                if let Ok(at) = part.id.parse() {
                    let summaries = &mut facts.reasoning_summaries;
                    summaries.push(read::ReasoningSummary::new(at, words.to_string()));
                    summaries.sort_by_key(|summary| summary.part);
                }
            }
            _ => {}
        }
    }
    facts.tool_times.extend(times);
}

/// Turns the bare positions that the row's facts name parts by into [`part_name`]s. A member that
/// counts positions as numbers keeps them. The edge of a part that a host framed is named by the
/// part and what follows a `#`, which stays. `None` when a name starts with no position.
fn name_parts(facts: &mut Facts, ordinal: u64) -> Option<()> {
    let hosts = facts.host_parts.iter_mut().map(|host| &mut host.part);
    let orders = facts.part_orders.iter_mut().map(|order| &mut order.part);
    for name in hosts.chain(orders) {
        let (at, edge) = name.split_at(name.find('#').unwrap_or(name.len()));
        *name = part_name(ordinal, at.parse().ok()?) + edge;
    }
    Some(())
}

fn set(message: &mut SessionReadMessage, facts: Facts, request: &crate::store_reads::PageRequest) {
    // No run of the session that serves the page wrote the message.
    message.run = facts.run.map(|run| broca_core::RunAttribution {
        elsewhere: true,
        ..run
    });
    message.tool_calls = facts.tool_calls;
    message.delivered_as = facts.delivered_as;
    // The stored form has no other place for these two, so every page of closed rows has them.
    message.completed_at = facts.completed_at;
    message.file_names = facts.file_names;
    message.changed_by = facts.changed_by;
    if request.include_rich_ui {
        message.rich_ui = facts.rich_ui;
    }
    if request.include_reply_method {
        message.reply_method = facts.reply_method;
    }
    if request.include_turn_end_word {
        message.turn_end_word = facts.turn_end_word;
    }
    if !request.include_display_facts {
        return;
    }
    message.send_id = facts.send_id;
    message.speaks_for = facts.speaks_for;
    message.notice = facts.notice;
    message.keep = facts.keep;
    message.sender = facts.sender;
    message.notices = facts.notices;
    message.created_at = facts.created_at;
    message.reasoning_summaries = facts.reasoning_summaries;
    message.client_message_id = facts.client_message_id;
    message.tool_times = facts.tool_times;
    message.model_fallback = facts.model_fallback;
    message.joined_sends = facts.joined_sends;
    message.part_orders = facts.part_orders;
    message.host_parts = facts.host_parts;
    message.host_frames = facts.host_frames;
    message.runner_entry = facts.runner_entry;
}

/// The text that `frame` names in `message`, as what the host wrote before the person's words, the
/// words, and what it wrote after them. `None` when the text isn't framed that way, or by a host
/// that only a later build knows.
fn framed<'a>(message: &'a Message, frame: &attribution::HostFrame) -> Option<[&'a str; 3]> {
    let ContentBlock::Text { text } = message.content.get(frame.part as usize)? else {
        return None;
    };
    if !attribution::verify_host_frame(frame, text) {
        return None;
    }
    let (head, rest) = text.split_at(frame.head_bytes as usize);
    let (words, tail) = rest.split_at(rest.len() - frame.tail_bytes as usize);
    Some([head, words, tail])
}

/// The names of what a host wrote before and after the words in the part `name`.
fn edges(name: &str) -> [String; 2] {
    ["head", "tail"].map(|edge| format!("{name}#host_frame:{edge}"))
}

/// Leaves out the frames that a reader couldn't cut out of the message's text: it shows that text
/// whole.
fn keep_frames_that_fit(facts: &mut Facts, message: &Message, ordinal: u64) {
    let Some(frames) = &mut facts.host_frames else {
        return;
    };
    let mut left_out = Vec::new();
    frames.retain(|frame| {
        let fits = framed(message, frame).is_some();
        if !fits {
            left_out.extend(edges(&part_name(ordinal, frame.part as usize)));
        }
        fits
    });
    if frames.is_empty() {
        facts.host_frames = None;
    }
    let shown = |host: &read::HostPart| !left_out.contains(&host.part);
    facts.host_parts.retain(shown);
}

/// Whether `message` says anything that [`display`] puts into its row.
pub(crate) fn says_of_parts(message: &SessionReadMessage) -> bool {
    let of_call = |time: &read::ToolTime| time.name.is_some() || time.provider_executed;
    message.host_frames.is_some()
        || !message.host_parts.is_empty()
        || !message.file_names.is_empty()
        || message.tool_times.iter().any(of_call)
}

/// Puts what only a row that another runner wrote says about its parts into `row`, the display row
/// of `message`.
pub(crate) fn display(message: &SessionReadMessage, row: &mut display::DisplayRow) {
    use display::{DisplayPart, TextPart};
    let mut words = Vec::new();
    let mut calls = 0;
    for part in std::mem::take(&mut row.parts) {
        let key = part.part().to_owned();
        let mut frames = message.host_frames.iter().flatten();
        let frame = frames.find(|frame| part_name(message.ordinal, frame.part as usize) == key);
        if let Some(frame) = frame {
            if let Some([head, said, tail]) = framed(&message.message, frame) {
                let [before, after] = edges(&key);
                let host = |key: String, text: &str| {
                    DisplayPart::Text(TextPart::new(key, text)).with_host_code(&frame.code)
                };
                row.parts.push(host(before, head));
                row.parts.push(DisplayPart::Text(TextPart::new(key, said)));
                row.parts.push(host(after, tail));
                words.push(said);
                continue;
            }
        }
        let part = match message.host_parts.iter().find(|host| host.part == key) {
            Some(read::HostPart {
                host_code: Some(code),
                ..
            }) => part.with_host_code(code.as_str()),
            Some(_) => part.with_host(true),
            None => part,
        };
        row.parts.push(match part {
            DisplayPart::File(file) => {
                let named =
                    |name: &&read::FileName| part_name(message.ordinal, name.part as usize) == key;
                DisplayPart::File(match message.file_names.iter().find(named) {
                    Some(name) => file.with_filename(name.name.as_str()),
                    None => file,
                })
            }
            DisplayPart::ToolCall(mut call) => {
                let time = message.tool_times.get(calls);
                calls += 1;
                if let Some(time) = time.filter(|time| time.tool_call_id == call.tool_call_id) {
                    // The name that the runner shows to people, where the model knows another.
                    call.name = time.name.clone().unwrap_or(call.name);
                    call.provider_executed = time.provider_executed;
                }
                DisplayPart::ToolCall(call)
            }
            DisplayPart::ToolResult(result) => {
                let ran = provider_ran(message, &result.tool_call_id);
                DisplayPart::ToolResult(result.with_provider_executed(ran))
            }
            part => part,
        });
    }
    if !words.is_empty() {
        // The row is the person's message, and only their words are its text.
        row.role = cortexkit_role_llm_runner::read::role::USER.into();
        row.text = cortexkit_role_llm_runner::run::join_text_parts(words);
    }
}

/// Whether the model provider ran the call with id `id` itself.
fn provider_ran(message: &SessionReadMessage, id: &str) -> bool {
    let mut times = message.tool_times.iter();
    times.any(|time| time.tool_call_id == id && time.provider_executed)
}
