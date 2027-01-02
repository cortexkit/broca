//! Messages as rows, one row for each. Only the store's message and facts records carry them. The
//! same projection is used for the check before a write and for reads, so a writer cannot append a
//! row the reader would interpret differently.

mod content;
mod facts;
pub(crate) use facts::preserve_cleaned_reply;
mod marks;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use broca_protocol::content::{ContentBlock, Message, Role as StoredRole, ToolResult};
use broca_protocol::request::ModelHandle;
use broca_protocol::tags::compaction::{numbered_parts_of, NumberingKind};
use broca_session_store::record::{EntryFacts, Input, Placement, Record, TurnFacts};
use broca_session_store::session::{ImportMedia, NewInputMedia};
use cortexkit_role_compaction::part::{body_digest, Part, PartBody, ToolPart};
use cortexkit_role_compaction::read::{entry_digest, Entry, Role};
use serde_json::{Map, Value};

use crate::normalize::unsupported;
use crate::result_form::result_form;
use crate::signatures::{of_block, seal_block, seal_of};
use crate::{
    ConvertError, MediumBytes, NeutralMessage, PartSignature, ResultForm, ResultPlace, Signatures,
};
pub use facts::{add_imported_facts, add_served_facts, is_minted, reply_model};
use marks::Marks;

/// One stored row: a message with the records beside it.
#[derive(Clone, Debug)]
pub struct Row {
    pub message: Arc<Message>,
    pub facts: Arc<EntryFacts>,
    /// The facts of the message's calls, if it makes any.
    pub turn: Option<Arc<TurnFacts>>,
    pub media: Vec<RowMedium>,
}

/// A stored row without the bytes of its files. Its message names each by digest, size and type.
#[derive(Clone, Copy, Debug)]
pub struct ClosedRow<'a> {
    pub message: &'a Message,
    pub facts: &'a EntryFacts,
    /// The facts of the message's calls, if it makes any.
    pub turn: Option<&'a TurnFacts>,
}

/// What a reader is served of a stored message.
#[derive(Clone, Debug, PartialEq)]
pub struct ClosedMessage {
    /// The message with all its parts, as in [`NeutralMessage::entry`]. [`served_entry`] makes of it
    /// what `session.entries` serves.
    pub entry: Entry,
    /// The parts of `entry` that were never in the message, as in [`NeutralMessage::left_out`].
    /// `session.read` shows them like any other.
    pub left_out: BTreeSet<String>,
    /// What `session.read` serves beside it when every display fact is asked for. Empty for a
    /// message that isn't listed.
    pub facts: Map<String, Value>,
    /// Whether `session.read` lists the message.
    pub listed: bool,
}

/// The bytes of a picture or file that a row's message names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RowMedium {
    /// The block that holds the picture or file, or the result it belongs to.
    pub block: u32,
    /// Its position among the parts of that result.
    pub part: Option<u32>,
    pub bytes: MediumBytes,
}

impl Row {
    /// The row without the bytes of its files.
    pub fn closed(&self) -> ClosedRow<'_> {
        ClosedRow {
            message: &self.message,
            facts: &self.facts,
            turn: self.turn.as_deref(),
        }
    }

    /// Add the row's records to `records` and its media to `media`, as an import of the session
    /// store takes them. Media that aren't in memory are fetched here, so a caller that turns
    /// one page of rows after the other into records holds one page's media at a time. Those that
    /// are gone are named as lost.
    pub fn into_records(
        self,
        run_id: &str,
        records: &mut Vec<Record>,
        media: &mut ImportMedia,
    ) -> Result<(), ConvertError> {
        let at = records.len();
        let ordinal = self.facts.ordinal;
        for medium in self.media {
            if medium.bytes.is_gone() {
                media.lost.insert(medium.bytes.sha256());
                continue;
            }
            let bytes = medium.bytes.read();
            let bytes = bytes.map_err(|error| ConvertError::Media { ordinal, error })?;
            drop(medium.bytes);
            media.brought.push(NewInputMedia {
                record: at,
                message: 0,
                block: medium.block,
                part: medium.part,
                bytes: Arc::unwrap_or_clone(bytes),
            });
        }
        records.push(Record::Input(Input {
            run_id: run_id.to_owned(),
            placement: Placement::Imported,
            message: self.message,
            written_at_ms: self.facts.written_at_ms,
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: Vec::new(),
            media: Vec::new(),
        }));
        if let Some(turn) = self.turn {
            records.push(Record::TurnFacts(turn));
        }
        records.push(Record::EntryFacts(self.facts));
        Ok(())
    }
}

/// Encode a page of normalized messages, one row for each, and check that it reads back as it
/// was. It must end on a whole tool turn. Keeping just that page lets the caller verify it before
/// any write and still stream a long import in bounded batches.
///
/// With `goes_on`, a model is still sent the messages. Its requests move a stored system message to
/// their top or leave it out, unless its row says that it belongs to its place in the chat.
pub(crate) fn encode_page(
    messages: &[NeutralMessage],
    signatures: &Signatures,
    goes_on: bool,
) -> Result<Vec<Row>, ConvertError> {
    let mut answers = Answers::of(messages)?;
    let rows = (0..messages.len())
        .map(|at| encode_row(messages, at, &mut answers, signatures, goes_on))
        .collect::<Result<Vec<_>, _>>()?;
    if let Some((ordinal, _)) = answers.left.iter().min() {
        return Err(unsupported(*ordinal, "a result names no call in this page"));
    }
    for (source, read) in messages.iter().zip(decode_page(&rows)?) {
        same(source, &read)?;
    }
    Ok(rows)
}

/// Refuse a message that isn't read back as it was, and say what differs.
pub(crate) fn same(source: &NeutralMessage, read: &NeutralMessage) -> Result<(), ConvertError> {
    if source == read {
        return Ok(());
    }
    Err(unsupported(source.entry.ordinal, difference(source, read)))
}

/// The calls of a page whose results stand in later messages.
struct Answers<'a> {
    calls: HashMap<(u64, &'a str), (&'a NeutralMessage, &'a Part, &'a ToolPart)>,
    /// The results whose call hasn't been met yet.
    left: HashSet<(u64, &'a str)>,
}

impl<'a> Answers<'a> {
    fn of(messages: &'a [NeutralMessage]) -> Result<Self, ConvertError> {
        let mut left = HashSet::new();
        for message in messages {
            for place in &message.results {
                if !left.insert((place.call, place.call_id.as_str())) {
                    return Err(unsupported(
                        message.entry.ordinal,
                        "two results name the same call",
                    ));
                }
            }
        }
        Ok(Self {
            calls: HashMap::new(),
            left,
        })
    }
}

fn encode_row<'a>(
    messages: &'a [NeutralMessage],
    at: usize,
    answers: &mut Answers<'a>,
    signatures: &Signatures,
    goes_on: bool,
) -> Result<Row, ConvertError> {
    let source = &messages[at];
    let ordinal = source.entry.ordinal;
    let refuse = |why: &str| unsupported(ordinal, why);
    let role = match source.entry.role {
        Role::User if !source.results.is_empty() && source.entry.parts.is_empty() => {
            StoredRole::Tool
        }
        // A person's own words beside the results of earlier calls, in one message.
        Role::User => StoredRole::User,
        Role::System => StoredRole::System,
        Role::Assistant => StoredRole::Assistant,
        _ => return Err(refuse("unknown entry role")),
    };
    if !source.results.is_empty() && source.entry.role != Role::User {
        return Err(refuse(
            "earlier tool results must be carried by a user message",
        ));
    }
    let mut blocks = Vec::new();
    let mut media = Vec::new();
    let mut marks = Marks::default();
    let mut ids = HashSet::new();
    let mut parts = source.entry.parts.iter().peekable();
    let mut places = source.results.iter().peekable();
    while parts.peek().is_some() || places.peek().is_some() {
        let at = blocks.len();
        if let Some(place) = places.next_if(|place| place.index == at) {
            let (caller, part, tool) = answers
                .calls
                .remove(&(place.call, place.call_id.as_str()))
                .ok_or_else(|| refuse("result names no earlier call in this page"))?;
            let (result, attachments) =
                content::encode_result(ordinal, part, tool, caller, at, &mut marks)?;
            blocks.push(ContentBlock::ToolResult(result));
            media.extend(attachments);
            continue;
        }
        let part = parts
            .next()
            .ok_or_else(|| refuse("a result's position disagrees with the stored block order"))?;
        let (block, medium) = content::encode_part(ordinal, part, &source.media, at, &mut marks)?;
        let signed = source
            .signatures
            .iter()
            .find(|signed| signed.part == part.id);
        let block = match signed {
            Some(signed) => {
                let stored = signatures.keep(part, &signed.signature);
                seal_block(
                    block,
                    stored.ok_or_else(|| refuse("a signature has no stored form"))?,
                )
            }
            None => block,
        };
        blocks.push(block);
        media.extend(medium);
        let PartBody::Tool(tool) = &part.body else {
            continue;
        };
        if role != StoredRole::Assistant || tool.call_id.is_empty() {
            return Err(refuse(
                "a call must be in an assistant message and have an id",
            ));
        }
        // OpenCode can store one id twice in a message. A result beside its call is still found
        // by its place; one in a later message names its call by the id alone.
        if !ids.insert(&tool.call_id) && !source.results_inline {
            return Err(refuse("a call id repeats and its results stand elsewhere"));
        }
        let answered_later = answers.left.remove(&(ordinal, tool.call_id.as_str()));
        match (tool.output.is_some(), source.results_inline, answered_later) {
            (true, true, false) => {
                let at = blocks.len();
                let (result, attachments) =
                    content::encode_result(ordinal, part, tool, source, at, &mut marks)?;
                blocks.push(ContentBlock::ToolResult(result));
                media.extend(attachments);
            }
            (true, false, true) => {
                answers
                    .calls
                    .insert((ordinal, tool.call_id.as_str()), (source, part, tool));
            }
            (false, _, false) => content::check_unanswered(ordinal, tool)?,
            (true, false, false) => {
                return Err(refuse("a call's result is in no message of this page"))
            }
            (true, true, true) => return Err(refuse("a call has two results")),
            (false, _, true) => return Err(refuse("a message carries a result that is empty")),
        }
    }
    let mut message = Message::new(role, blocks);
    message.turn_system = goes_on && role == StoredRole::System;
    // A request sends a signature back only if the message names the model that made it. Without
    // one, the origin only says which model wrote the reply.
    message.origin = match source.signatures.first() {
        Some(signed) => {
            let made_by = &signed.signature;
            Some(ModelHandle::new(&made_by.provider, &made_by.model))
        }
        None if role == StoredRole::Assistant => facts::written_by(source)?,
        None => None,
    };
    let turn = facts::encode_calls(source, &mut marks)?;
    let facts = facts::encode(messages, at, &message, turn.as_ref(), marks)?;
    Ok(Row {
        message: Arc::new(message),
        facts: Arc::new(facts),
        turn: turn.map(Arc::new),
        media,
    })
}

/// Project a range beginning at a tool group's first row and ending at its last row or later.
pub(crate) fn decode_page(rows: &[Row]) -> Result<Vec<NeutralMessage>, ConvertError> {
    let closed: Vec<_> = rows.iter().map(Row::closed).collect();
    let messages = (0..rows.len()).map(|at| {
        let read = decode_row(&closed, at, Digests::Computed)?;
        let ordinal = read.message.entry.ordinal;
        let media = read
            .files
            .into_iter()
            .map(|file| file.medium(ordinal, rows));
        Ok(NeutralMessage {
            entry: read.message.entry,
            left_out: read.message.left_out,
            tag_base: Some(rows[at].facts.tag_base),
            facts: read.message.facts,
            results: read.results,
            results_inline: read.results_inline,
            result_forms: read.result_forms,
            media: media.collect::<Result<_, _>>()?,
            signatures: read.signatures,
            listed: read.message.listed,
        })
    });
    messages.collect()
}

/// Read stored rows as a reader is served them, one message for each. `rows` must start at the
/// first row of a tool turn and end at the last row of one. No file is fetched: a message shows
/// of a file only what its row says.
///
/// The entry and the facts are those that [`crate::restore`] gives, which adds what a move needs.
pub fn read_closed(rows: &[ClosedRow<'_>]) -> Result<Vec<ClosedMessage>, ConvertError> {
    let messages = (0..rows.len()).map(|at| Ok(decode_row(rows, at, Digests::Computed)?.message));
    messages.collect()
}

/// As [`read_closed`] for a reader that only shows the messages. Every digest of an entry and of
/// its parts is empty: computing them takes longer than all the rest.
pub fn show_closed(rows: &[ClosedRow<'_>]) -> Result<Vec<ClosedMessage>, ConvertError> {
    let messages = (0..rows.len()).map(|at| Ok(decode_row(rows, at, Digests::Empty)?.message));
    messages.collect()
}

/// Whether a decoded row's entry and its parts get their digests.
#[derive(Clone, Copy, PartialEq)]
enum Digests {
    Computed,
    Empty,
}

/// `entry` as `session.entries` serves it: without the parts `left_out`, which were never in the
/// message. The digest is that of the message as it was served before it was closed. The other
/// parts keep their ids, because an id is a block's position in the row.
pub fn served_entry(entry: Entry, left_out: &BTreeSet<String>) -> Entry {
    let mut entry = shown_entry(entry, left_out);
    if !left_out.is_empty() {
        entry.digest = entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts);
    }
    entry
}

/// As [`served_entry`], with the digest that `entry` had.
pub fn shown_entry(mut entry: Entry, left_out: &BTreeSet<String>) -> Entry {
    if !left_out.is_empty() {
        entry.parts.retain(|part| !left_out.contains(&part.id));
        entry
            .host_parts
            .retain(|mark| !left_out.contains(&mark.part));
    }
    entry
}

/// A decoded row.
struct Decoded {
    message: ClosedMessage,
    results: Vec<ResultPlace>,
    results_inline: bool,
    result_forms: Vec<ResultForm>,
    signatures: Vec<PartSignature>,
    /// The files of the message's parts and of its calls' results.
    files: Vec<content::NamedFile>,
}

fn decode_row(
    rows: &[ClosedRow<'_>],
    at: usize,
    digests: Digests,
) -> Result<Decoded, ConvertError> {
    let row = rows[at];
    let facts = row.facts;
    let ordinal = facts.ordinal;
    let role = match row.message.role {
        StoredRole::User | StoredRole::Tool => Role::User,
        StoredRole::Assistant => Role::Assistant,
        StoredRole::System => Role::System,
    };
    let marks = Marks::read(ordinal, row.message, row.turn, facts)?;
    let numbers = numbers(ordinal, row.message, facts)?;
    let mut parts = Vec::new();
    let mut files = Vec::new();
    let mut places = Vec::new();
    let mut signed = Vec::new();
    let mut result_forms = Vec::new();
    let mut results_inline = false;
    let mut blocks = row.message.content.iter().enumerate().peekable();
    while let Some((index, block)) = blocks.next() {
        let id = index.to_string();
        let body = match block {
            ContentBlock::ToolCall(call) => {
                let call_id = &call.tool_call_id.0;
                let inline = blocks.next_if(|(_, next)| {
                    matches!(next, ContentBlock::ToolResult(result) if result.tool_call_id.0 == *call_id)
                });
                let answer = match inline {
                    Some((index, ContentBlock::ToolResult(result))) => {
                        results_inline = true;
                        Some(Answer {
                            at,
                            row,
                            index,
                            result,
                        })
                    }
                    _ => later_result(rows, at, call_id)?,
                };
                let mut tool = content::decode_call(ordinal, call)?
                    .with_provider_executed(marks.provider_executed(index));
                if let Some(answer) = answer {
                    let format = Marks::format_of(&answer.row, answer.index)?;
                    let (answered, attachments) = content::decode_result(
                        ordinal,
                        &id,
                        tool,
                        answer.result,
                        (answer.at, answer.index),
                        format,
                    )?;
                    tool = answered.with_delivered(facts::delivered(&row, index, &answer));
                    files.extend(attachments);
                    result_forms.extend(result_form(&id, answer.result));
                }
                PartBody::Tool(tool)
            }
            ContentBlock::ToolResult(result) => {
                let call_id = &result.tool_call_id;
                let makes = |block: &ContentBlock| matches!(block, ContentBlock::ToolCall(call) if call.tool_call_id == *call_id);
                let caller = caller(rows, at)
                    .filter(|row| row.message.content.iter().any(makes))
                    .ok_or_else(|| {
                        unsupported(ordinal, "a tool result follows no message with its call")
                    })?;
                places.push(ResultPlace {
                    call: caller.facts.ordinal,
                    call_id: result.tool_call_id.0.clone(),
                    index,
                });
                continue;
            }
            ContentBlock::Media(reference) => {
                files.push(content::NamedFile::new(&id, (at, index), None, reference));
                let mut file = content::project_file(reference);
                file.name = marks.file_name(index).map(str::to_owned);
                PartBody::File(file)
            }
            _ => {
                let mut summaries = facts.reasoning_summaries.iter();
                let words = summaries.find(|summary| summary.part as usize == index);
                content::decode_part(ordinal, block, words.map(|words| words.text.as_str()))?
            }
        };
        let signature = of_block(row.message, block).map_err(|why| unsupported(ordinal, why))?;
        if let Some(signature) = signature {
            signed.push(PartSignature {
                part: id.clone(),
                signature,
            });
        }
        // `Part::new` and `Entry::new` digest what they are given, so they get the content after.
        let nothing = PartBody::Text {
            text: Default::default(),
        };
        let mut part = Part::new(id, nothing);
        part.body = body;
        part.seal = seal_of(block);
        part.digest = match digests {
            Digests::Computed => body_digest(part.seal.clone(), &part.body),
            Digests::Empty => "".into(),
        };
        part.tag = numbers[index];
        part.omitted = marks.omits(index);
        parts.push(part);
    }
    let written_at = facts
        .written_at_ms
        .ok_or_else(|| unsupported(ordinal, "no written time stored"))?;
    let mut entry = Entry::new(ordinal, &facts.mid, role, written_at, Vec::new());
    entry.parts = parts;
    entry.numbers_unknown = marks.numbers_unknown();
    let mut served = Map::new();
    facts::decode(&mut entry, &mut served, rows, at, &marks)?;
    entry.digest = match digests {
        Digests::Computed => entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts),
        Digests::Empty => "".into(),
    };
    Ok(Decoded {
        message: ClosedMessage {
            entry,
            left_out: marks.left_out(),
            facts: served,
            listed: marks.listed(),
        },
        results: places,
        results_inline,
        result_forms,
        signatures: signed,
        files,
    })
}

/// A call's result and where it stands.
struct Answer<'a> {
    /// The row's position in the page.
    at: usize,
    row: ClosedRow<'a>,
    index: usize,
    result: &'a ToolResult,
}

/// Whether a stored message carries results of earlier calls.
pub fn carries_results(message: &Message) -> bool {
    let mut blocks = message.content.iter();
    message.role != StoredRole::Assistant
        && blocks.any(|block| matches!(block, ContentBlock::ToolResult(_)))
}

/// The result of row `at`'s call among the rows that answer it, which follow it directly.
fn later_result<'a>(
    rows: &[ClosedRow<'a>],
    at: usize,
    call_id: &str,
) -> Result<Option<Answer<'a>>, ConvertError> {
    let mut found = rows
        .iter()
        .enumerate()
        .skip(at + 1)
        .take_while(|(_, row)| carries_results(row.message))
        .flat_map(|(at, row)| {
            let blocks = row.message.content.iter().enumerate();
            blocks.filter_map(move |(index, block)| match block {
                ContentBlock::ToolResult(result) if result.tool_call_id.0 == call_id => {
                    Some(Answer {
                        at,
                        row: *row,
                        index,
                        result,
                    })
                }
                _ => None,
            })
        });
    let answer = found.next();
    if found.next().is_some() {
        return Err(unsupported(
            rows[at].facts.ordinal,
            "a call has two results",
        ));
    }
    Ok(answer)
}

/// The message whose calls row `at` answers, or the row itself when it answers none.
fn caller<'a>(rows: &[ClosedRow<'a>], at: usize) -> Option<ClosedRow<'a>> {
    let mut before = rows[..=at].iter().rev();
    before.find(|row| !carries_results(row.message)).copied()
}

/// The part number of each stored block. Without stored numbers every text and call takes the next
/// one after the row's checkpoint, as the storage library counts them.
pub(crate) fn numbers(
    ordinal: u64,
    message: &Message,
    facts: &EntryFacts,
) -> Result<Vec<Option<u64>>, ConvertError> {
    let stored = facts.imported_display.as_deref().map(|marks| marks.parse());
    if let Some(stored) = &stored {
        if let Some(numbers) = stored.get("part_numbers").and_then(Value::as_array) {
            return Ok(numbers.iter().map(Value::as_u64).collect());
        }
        if stored.get("numbers_unknown").is_some() {
            return Ok(vec![None; message.content.len()]);
        }
    }
    counted(ordinal, message, facts.tag_base)
}

fn counted(
    ordinal: u64,
    message: &Message,
    tag_base: u64,
) -> Result<Vec<Option<u64>>, ConvertError> {
    let mut high = tag_base;
    let blocks = message.content.iter();
    blocks
        .map(|block| {
            if numbered_parts_of(message.role, [NumberingKind::of(block)]) == 0 {
                return Ok(None);
            }
            high = high
                .checked_add(1)
                .ok_or_else(|| unsupported(ordinal, "part number overflow"))?;
            Ok(Some(high))
        })
        .collect()
}

/// The highest `§N§` number up to and including a stored message.
pub fn tag_through(message: &Message, facts: &EntryFacts) -> Result<u64, ConvertError> {
    let numbers = numbers(facts.ordinal, message, facts)?;
    let high = numbers.into_iter().flatten().max();
    Ok(high.unwrap_or(0).max(facts.tag_base))
}

fn difference(source: &NeutralMessage, read: &NeutralMessage) -> String {
    if source.entry != read.entry {
        if let (Ok(source), Ok(read)) = (
            serde_json::to_value(&source.entry),
            serde_json::to_value(&read.entry),
        ) {
            if let Some(path) = field_difference(&source, &read, "entry") {
                return format!("{path} changes when read back");
            }
        }
        "entry fields change when read back".into()
    } else if source.left_out != read.left_out {
        "which parts were never in the message changes when read back".into()
    } else if source.facts != read.facts {
        let path = source
            .facts
            .keys()
            .chain(read.facts.keys())
            .find(|key| source.facts.get(*key) != read.facts.get(*key));
        format!(
            "session.read fact {:?} changes when read back",
            path.map(|key| key.chars().take(80).collect::<String>())
                .unwrap_or_default()
        )
    } else if source.media != read.media {
        "media bytes or their part and attachment references change when read back".into()
    } else if source.result_forms != read.result_forms {
        "a result's cut or the order of its texts and files changes when read back".into()
    } else if source.signatures != read.signatures {
        "provider signatures change when read back".into()
    } else {
        "result placement or row metadata changes when read back".into()
    }
}

fn field_difference(source: &Value, read: &Value, path: &str) -> Option<String> {
    if source == read {
        return None;
    }
    match (source, read) {
        (Value::Object(source), Value::Object(read)) => source
            .keys()
            .chain(read.keys())
            .filter(|key| key.as_str() != "digest")
            .find_map(|key| {
                field_difference(
                    source.get(key).unwrap_or(&Value::Null),
                    read.get(key).unwrap_or(&Value::Null),
                    &format!("{path}.{key}"),
                )
            }),
        (Value::Array(source), Value::Array(read)) if source.len() == read.len() => source
            .iter()
            .zip(read)
            .enumerate()
            .find_map(|(index, (source, read))| {
                field_difference(source, read, &format!("{path}[{index}]"))
            }),
        _ => Some(path.to_owned()),
    }
}

#[cfg(test)]
mod tests;
