//! The messages of a session in neutral form (`broca_neutral`), for a chat that moves to another
//! runner. Nothing is written, and the same session gives the same messages every time.
//!
//! A message's parts come from its stored row, because `session.read` leaves things out: files in
//! results, a text's signature. They have the shape in which `session.entries` serves them. The
//! facts beside a message are what `session.read` serves when every display fact is asked for,
//! from the function that serves it, so the two can never say different things. Two kinds of rows
//! stand side by side in one session:
//!
//! - Rows that a run wrote, or an import from a file. They hold more about a provider's answer
//!   than another runner can use, and that is left out: OpenAI's state of a text or a call, the
//!   provider's code on a failed result, and a signature without the model that made it.
//! - Rows that came from another runner in neutral form, with facts that no other field holds
//!   (`EntryFacts::imported_display`). `broca_neutral` made them and reads them back.
//!
//! Every media file is named by its digest and read later, with what the caller gives for that.

use std::collections::HashMap;
use std::sync::Arc;

use broca_neutral::{
    add_imported_facts, carries_results, provider_signature, result_form, ConvertError, Fetch,
    Medium, MediumBytes, NeutralMessage, PartSignature, ResultPlace, Row, RowMedium,
};
use broca_protocol::content::{
    ContentBlock, MediaRef, Message, Role, ToolOutput, ToolOutputPart, ToolResult,
};
use broca_session_loop::parts::Parts;
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::{EntryFacts, Notice, TurnFacts};
use broca_session_store::session::{Session, SessionError, StoredEntry};
use cortexkit_role_compaction::part::{body_digest, PartBody, ToolStatus};
use cortexkit_role_compaction::read::{entry_digest, Role as NeutralRole};
use serde_json::{json, Map, Value};

use crate::chat_border::Served;

/// Why messages weren't exported.
#[derive(Debug)]
pub enum ExportError {
    /// The session has no such messages.
    OutOfRange,
    /// The range starts or ends between a call and one of its results.
    InsideToolTurn { ordinal: u64 },
    /// The range holds a message of a run that is still going.
    Running { run_id: String },
    /// The rows couldn't be read.
    Session(SessionError),
    /// What `session.read` serves beside the messages couldn't be read.
    Facts(crate::serve::ServeError),
    /// A stored row can't be shown as a compaction entry.
    Project { ordinal: u64, reason: String },
    /// A row from another runner can't be read back.
    Row(ConvertError),
}

impl From<SessionError> for ExportError {
    fn from(error: SessionError) -> Self {
        Self::Session(error)
    }
}

impl From<ConvertError> for ExportError {
    fn from(error: ConvertError) -> Self {
        Self::Row(error)
    }
}

/// The messages after message `after`, through message `through`, in order. `after` is a message
/// that ends a whole turn, or 0 for the start of the session, whatever number its first one has. `parts` holds the setup of the
/// session's runs, and `media` reads the session's own media by their digests.
///
/// Reads the messages of the range and at most one further on each side: `session.read` looks at
/// the next message to tell whether one ends its run.
pub async fn neutral_messages<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    after: u64,
    through: u64,
    media: &Fetch,
) -> Result<Vec<NeutralMessage>, ExportError> {
    let mut export = Export::new(session, parts, after, through, media)?;
    Ok(export.next(usize::MAX).await?.unwrap_or_default())
}

/// The same messages, a few at a time, for a caller that stops when they become too much.
pub struct Export<'a, B: SessionBackend> {
    session: &'a Session<B>,
    parts: &'a dyn Parts,
    media: &'a Fetch,
    /// The next message to read, and the last one.
    next: u64,
    through: u64,
    /// The calls of the messages read so far. A later message can name one.
    calls: Option<Vec<Arc<TurnFacts>>>,
}

impl<'a, B: SessionBackend> Export<'a, B> {
    /// The range is that of [`neutral_messages`]. Reads nothing yet.
    pub fn new(
        session: &'a Session<B>,
        parts: &'a dyn Parts,
        after: u64,
        through: u64,
        media: &'a Fetch,
    ) -> Result<Self, ExportError> {
        let served = Served::of(session);
        let after = if after == 0 { served.first - 1 } else { after };
        if through > served.newest || after > through || after + 1 < served.first {
            return Err(ExportError::OutOfRange);
        }
        Ok(Self {
            session,
            parts,
            media,
            next: after + 1,
            through,
            calls: None,
        })
    }

    /// The next messages, about `limit` of them but always whole turns, or `None` after the last
    /// one. The package names a result's place at its call, so what is read together has to hold
    /// both.
    pub async fn next(&mut self, limit: usize) -> Result<Option<Vec<NeutralMessage>>, ExportError> {
        if self.next > self.through {
            return Ok(None);
        }
        let from = self.next;
        let left = usize::try_from(self.through - from + 1).map_err(|_| ExportError::OutOfRange)?;
        let mut count = limit.clamp(1, left);
        let (entries, following) = loop {
            let mut entries = crate::store_read::served_compaction_entries(
                self.session,
                from,
                count.saturating_add(1),
            )
            .await?;
            if count == left {
                let following = entries
                    .last()
                    .is_some_and(|entry| entry.ordinal > self.through)
                    .then(|| entries.pop())
                    .flatten();
                break (entries, following);
            }
            let starts_a_turn = |entry: &StoredEntry| !carries_results(&entry.message);
            match entries.iter().rposition(starts_a_turn) {
                Some(at) if at > 0 => {
                    let following = entries.drain(at..).next();
                    break (entries, following);
                }
                // One turn is longer than that.
                _ => count = count.saturating_mul(2).min(left),
            }
        };
        check_range(self.session, &entries, following.as_ref())?;
        // A neutral package carries the projected text but not the rule that produced it.
        // Importing it as a native row could apply the original rule again and change that text.
        for entry in &entries {
            if let Some(rule) = entry
                .state
                .facts
                .as_ref()
                .and_then(|facts| facts.reply_cleaning)
            {
                return Err(ExportError::Project {
                    ordinal: entry.ordinal,
                    reason: format!(
                        "reply_cleaning {} cannot be carried in a neutral export",
                        rule.plan_version()
                    ),
                });
            }
        }
        let last = entries.last().map_or(self.through, |entry| entry.ordinal);

        let mut facts = facts(self.session, self.parts, from, last).await?;
        let mut messages = Vec::with_capacity(entries.len());
        let calls = match &mut self.calls {
            Some(calls) => calls,
            None => {
                let calls = calls_before(self.session, &entries[0]).await?;
                self.calls.insert(calls)
            }
        };
        let mut rest = entries.as_slice();
        while let Some((first, more)) = rest.split_first() {
            let results = more
                .iter()
                .take_while(|entry| carries_results(&entry.message));
            let (turn, after) = rest.split_at(1 + results.count());
            rest = after;
            // Only its own converter can read a row that came in neutral form, and a reply that
            // holds its own results.
            let neutral = turn.iter().any(|entry| {
                let facts = entry.state.facts.as_ref();
                facts.is_some_and(|facts| {
                    facts.imported_display.is_some() || delivered_elsewhere(facts)
                })
            }) || holds_own_results(&first.message);
            calls.extend(first.state.turn.clone());
            if neutral {
                came_in(turn, calls, &mut facts, self.media, &mut messages)?;
            } else {
                stored_here(turn, &mut facts, self.media, &mut messages)?;
            }
        }
        self.next = last + 1;
        Ok(Some(messages))
    }
}

/// Whether another runner delivered the message. A read says how a message went out only of the
/// messages of this runner's runs.
fn delivered_elsewhere(facts: &EntryFacts) -> bool {
    facts.run_id.is_none() && facts.delivery_mode.is_some()
}

/// The calls of the turn before `first`, if that message went out elsewhere with one of their
/// results. No other fact of a message needs what stands before the range.
async fn calls_before<B: SessionBackend>(
    session: &Session<B>,
    first: &StoredEntry,
) -> Result<Vec<Arc<TurnFacts>>, ExportError> {
    let facts = first.state.facts.as_ref();
    let by_call = |facts: &&Arc<EntryFacts>| {
        delivered_elsewhere(facts) && facts.delivery_tool_call_id.is_some()
    };
    let mut at = first.ordinal;
    if facts.filter(by_call).is_none() {
        return Ok(Vec::new());
    }
    while at > session.first_ordinal() {
        at -= 1;
        let entries = crate::store_read::served_compaction_entries(session, at, 1).await?;
        let Some(entry) = entries.into_iter().next() else {
            break;
        };
        // The words that waited for the same results stand between the two.
        if entry.state.turn.is_some() || entry.message.role == Role::Assistant {
            return Ok(entry.state.turn.into_iter().collect());
        }
    }
    Ok(Vec::new())
}

/// Refuse a range that cuts through a tool turn or into a run that is going.
fn check_range<B: SessionBackend>(
    session: &Session<B>,
    entries: &[StoredEntry],
    following: Option<&StoredEntry>,
) -> Result<(), ExportError> {
    let split = |entry: &StoredEntry| carries_results(&entry.message);
    let first = entries.first().ok_or(ExportError::OutOfRange)?;
    for entry in [first].into_iter().chain(following) {
        if split(entry) {
            return Err(ExportError::InsideToolTurn {
                ordinal: entry.ordinal,
            });
        }
    }
    // A frozen session has no such message once it is idle: its last run ended, and that answered
    // or closed every call. This keeps whoever exports earlier from handing over half a turn.
    if let Some(open) = entries.iter().find(|entry| entry.open) {
        return Err(ExportError::InsideToolTurn {
            ordinal: open.ordinal,
        });
    }
    let run = session.operations.run.as_ref();
    // A paused run waits for somebody and writes nothing by itself.
    let going = run.filter(|run| {
        run.finished.is_none()
            && (run.paused.is_none()
                || broca_session_loop::freeze::run_goes_on(&session.operations))
    });
    if let Some(run) = going {
        let is_its = |entry: &StoredEntry| {
            let facts = entry.state.facts.as_ref();
            facts.and_then(|facts| facts.run_id.as_deref()) == Some(run.run_id.as_str())
        };
        if entries.iter().rev().any(is_its) {
            return Err(ExportError::Running {
                run_id: run.run_id.clone(),
            });
        }
    }
    Ok(())
}

fn holds_own_results(message: &Message) -> bool {
    let mut blocks = message.content.iter();
    message.role == Role::Assistant
        && blocks.any(|block| matches!(block, ContentBlock::ToolResult(_)))
}

/// What `session.read` serves beside each message of the range, by the message's number.
async fn facts<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    mut from: u64,
    through: u64,
) -> Result<HashMap<u64, Map<String, Value>>, ExportError> {
    let mut facts = HashMap::new();
    while from <= through {
        let request = crate::store_reads::PageRequest {
            from_ordinal: Some(from),
            limit: Some((through - from + 1).min(broca_core::SESSION_READ_MAX_LIMIT)),
            include_display_facts: true,
            include_rich_ui: true,
            include_reply_method: true,
            include_turn_end_word: true,
            without_imported_facts: true,
            ..Default::default()
        };
        // Nobody subscribes from this page, so no cursor is looked up for it. Only the session's own
        // messages are exported, so nothing finds the chat's earlier parts.
        let page = crate::store_read::page(session, parts, None, &request, Some(None))
            .await
            .map_err(ExportError::Facts)?;
        let messages = page.response.messages;
        from = messages.last().ok_or(ExportError::OutOfRange)?.ordinal + 1;
        for mut message in messages {
            // The parts come from the row.
            message.message.content = Vec::new();
            let Ok(Value::Object(mut served)) = serde_json::to_value(&message) else {
                return Err(ExportError::OutOfRange);
            };
            for name in [
                "message",
                "ordinal",
                "mid",
                "role",
                "digest",
                "part_digests",
            ] {
                served.remove(name);
            }
            facts.insert(message.ordinal, served);
        }
    }
    Ok(facts)
}

/// Export a tool turn, or one other message, whose rows this runner wrote or took from a file.
pub(crate) fn stored_here(
    turn: &[StoredEntry],
    facts: &mut HashMap<u64, Map<String, Value>>,
    media: &Fetch,
    messages: &mut Vec<NeutralMessage>,
) -> Result<(), ExportError> {
    let (caller, rows) = turn.split_first().expect("a turn has a first row");
    // An import can keep the results of one turn in several rows, and a person's row can hold some.
    let results = rows.iter().flat_map(|row| {
        let blocks = row.message.content.iter();
        blocks.filter(|block| matches!(block, ContentBlock::ToolResult(_)))
    });
    let results = Message::new(Role::Tool, results.cloned().collect());
    let mut message = project(caller, Some(&results))?;
    let mut answers = Answers::new(&results);
    for part in &mut message.entry.parts {
        let PartBody::Tool(tool) = &mut part.body else {
            continue;
        };
        let Some(result) = answers.next(&tool.call_id) else {
            // Its turn is over, so it has ended.
            tool.status = ToolStatus::Error;
            part.digest = body_digest(part.seal.clone(), &part.body);
            continue;
        };
        if result.is_error && tool.status == ToolStatus::Completed {
            tool.status = ToolStatus::Error;
        }
        message.result_forms.extend(result_form(&part.id, result));
        if let ToolOutput::Parts { parts } = &result.output {
            for (at, item) in parts.iter().enumerate() {
                if let ToolOutputPart::Media { media: file } = item {
                    let attachment = Some(at.to_string());
                    message
                        .media
                        .push(medium(&part.id, attachment, file, media));
                }
            }
        }
        part.digest = body_digest(part.seal.clone(), &part.body);
    }
    let call = caller.ordinal;
    finish(message, caller, call, facts, media, messages);
    for row in rows {
        finish(project(row, None)?, row, call, facts, media, messages);
    }
    Ok(())
}

/// The results of a turn, found as `session.entries` finds them: in their order, for calls that
/// share an id.
struct Answers<'a>(HashMap<&'a str, std::collections::VecDeque<&'a ToolResult>>);

impl<'a> Answers<'a> {
    fn new(results: &'a Message) -> Self {
        let mut answers = HashMap::<_, std::collections::VecDeque<_>>::new();
        for block in &results.content {
            if let ContentBlock::ToolResult(result) = block {
                let id = result.tool_call_id.0.as_str();
                answers.entry(id).or_default().push_back(result);
            }
        }
        Self(answers)
    }

    fn next(&mut self, call_id: &str) -> Option<&'a ToolResult> {
        self.0.get_mut(call_id)?.pop_front()
    }
}

/// `row` as `session.entries` serves it in full, without its files and signatures. `results` are
/// those of its calls.
fn project(row: &StoredEntry, results: Option<&Message>) -> Result<NeutralMessage, ExportError> {
    let mut row = row.clone();
    row.next = results
        .filter(|results| !results.content.is_empty())
        .map(|results| Arc::new(results.clone()));
    let mut tag_base = None;
    if let Some(facts) = &mut row.state.facts {
        tag_base = Some(facts.tag_base);
        if facts.written_at_ms.is_none() {
            // Converted from a log that kept no times. 0 stands for a time nobody knows.
            Arc::make_mut(facts).written_at_ms = Some(0);
        }
    }
    for delivered in &mut row.state.delivered {
        // Outside the current compaction contract only the envelope says who sent the text.
        if let (None, Some(ride)) = (&delivered.notice, &delivered.ride) {
            delivered.notice = Some(Notice {
                sender: ride.sender.clone(),
                template: None,
                answer_check: None,
            });
        }
    }
    let ordinal = row.ordinal;
    let entry = broca_session_loop::entries::project(&row)
        .map_err(|reason| ExportError::Project { ordinal, reason })?;
    Ok(NeutralMessage {
        entry,
        tag_base,
        facts: Map::new(),
        results: Vec::new(),
        results_inline: false,
        result_forms: Vec::new(),
        left_out: Default::default(),
        media: Vec::new(),
        signatures: Vec::new(),
        listed: true,
    })
}

/// Add to `message`, the projection of `row`, its files, signatures, the places of the results it
/// carries and its facts. `call` is the message whose calls it answers.
fn finish(
    mut message: NeutralMessage,
    row: &StoredEntry,
    call: u64,
    facts: &mut HashMap<u64, Map<String, Value>>,
    media: &Fetch,
    messages: &mut Vec<NeutralMessage>,
) {
    let mut files = std::mem::take(&mut message.media);
    // The blocks that are exported, as parts or as results.
    let mut blocks = Vec::new();
    for (at, block) in row.message.content.iter().enumerate() {
        let id = at.to_string();
        if let ContentBlock::ToolResult(result) = block {
            message.results.push(ResultPlace {
                call,
                call_id: result.tool_call_id.0.clone(),
                index: blocks.len(),
            });
            blocks.push(at);
            continue;
        }
        if !message.entry.parts.iter().any(|part| part.id == id) {
            continue;
        }
        blocks.push(at);
        if let ContentBlock::Media(file) = block {
            message.media.push(medium(&id, None, file, media));
        }
        while files.first().is_some_and(|medium| medium.part == id) {
            message.media.push(files.remove(0));
        }
        if row.message.role == Role::Assistant {
            let signature = provider_signature(&row.message, block);
            let signature = signature.map(|signature| PartSignature {
                part: id,
                signature,
            });
            message.signatures.extend(signature);
        }
    }
    if row.message.role == Role::Tool {
        // `session.entries` counts a row of results to the reply before it.
        message.entry.role = NeutralRole::User;
    }
    let entry = &mut message.entry;
    entry.digest = entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts);
    message.facts = facts.remove(&row.ordinal).unwrap_or_default();
    name_blocks(&mut message.facts, &blocks);
    if row
        .state
        .facts
        .as_deref()
        .is_some_and(crate::store_read::answer_check::marked)
    {
        // The entry already names the stored block by position.
        message
            .facts
            .insert("host_parts".into(), json!(entry.host_parts));
    }
    messages.push(message);
}

/// Let the facts name a part by its position in the message, as the entry does, and leave out
/// those of blocks that aren't exported. `session.read` adds the message's position in the session,
/// which is another one after a move. A number counts only the `blocks` that are exported.
fn name_blocks(facts: &mut Map<String, Value>, blocks: &[usize]) {
    let position = |key: &Value| {
        let (_, position) = key.as_str()?.rsplit_once('#')?;
        let position = position.parse::<usize>().ok()?;
        blocks.contains(&position).then(|| position.to_string())
    };
    if let Some(Value::Array(keys)) = facts.get_mut("part_keys") {
        *keys = keys
            .iter()
            .filter_map(position)
            .map(Value::String)
            .collect();
    }
    if let Some(Value::Array(orders)) = facts.get_mut("part_orders") {
        orders.retain_mut(|order| match position(&order["part"]) {
            Some(part) => {
                order["part"] = json!(part);
                true
            }
            None => false,
        });
    }
    for name in ["notices", "reasoning_summaries"] {
        let items = facts.get_mut(name).and_then(Value::as_array_mut);
        for item in items.into_iter().flatten() {
            let named = item["part"].as_u64();
            let place = blocks.iter().position(|block| Some(*block as u64) == named);
            if let Some(place) = place {
                item["part"] = json!(place);
            }
        }
    }
}

/// Export a tool turn, or one other message, whose rows came from another runner. `calls` are those
/// of the messages before, and the turn's own.
fn came_in(
    turn: &[StoredEntry],
    calls: &[Arc<TurnFacts>],
    facts: &mut HashMap<u64, Map<String, Value>>,
    media: &Fetch,
    messages: &mut Vec<NeutralMessage>,
) -> Result<(), ExportError> {
    let mut rows = Vec::with_capacity(turn.len());
    for entry in turn {
        let Some(stored) = &entry.state.facts else {
            return Err(ExportError::Project {
                ordinal: entry.ordinal,
                reason: "the message has no entry facts".into(),
            });
        };
        rows.push(Row {
            message: Arc::clone(&entry.message),
            facts: Arc::clone(stored),
            turn: entry.state.turn.clone(),
            media: files_of(&entry.message, media),
        });
    }
    // How a message went out is added below. The rows of one turn may lack the call it names.
    let mut alone = rows.clone();
    for row in &mut alone {
        if row.facts.delivery_mode.is_some() {
            let facts = Arc::make_mut(&mut row.facts);
            (facts.delivery_mode, facts.delivery_tool_call_id) = (None, None);
        }
    }
    let restored = broca_neutral::restore(&alone)?.into_iter();
    for ((mut message, row), entry) in restored.zip(&rows).zip(turn) {
        if !entry.state.delivered.is_empty() {
            rides_for_the_model(&mut message, entry)?;
        }
        let mut served = facts.remove(&row.facts.ordinal).unwrap_or_default();
        // Nothing was ever served beside a message that its runner didn't list.
        if message.listed {
            let blocks: Vec<_> = (0..row.message.content.len()).collect();
            name_blocks(&mut served, &blocks);
            add_imported_facts(&row.closed(), calls, &mut served)?;
            message.facts = served;
        }
        messages.push(message);
    }
    Ok(())
}

/// Give the calls of `message` the texts that the model got with their results. The records of
/// `row` for the model say more about them than the notices for readers, or have some alone.
fn rides_for_the_model(message: &mut NeutralMessage, row: &StoredEntry) -> Result<(), ExportError> {
    let projected = project(row, None)?.entry.parts;
    for part in &mut message.entry.parts {
        let PartBody::Tool(tool) = &mut part.body else {
            continue;
        };
        let its = projected.iter().find(|other| other.id == part.id);
        if let Some(PartBody::Tool(sent)) = its.map(|other| &other.body) {
            if let Some(sent) = sent.delivered().filter(|sent| !sent.is_empty()) {
                tool.set_delivered(sent.to_vec());
                part.digest = body_digest(part.seal.clone(), &part.body);
            }
        }
    }
    let entry = &mut message.entry;
    entry.digest = entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts);
    Ok(())
}

fn medium(part: &str, attachment: Option<String>, file: &MediaRef, media: &Fetch) -> Medium {
    Medium {
        part: part.to_owned(),
        attachment,
        mime: file.mime.clone(),
        bytes: named(file, media),
    }
}

fn named(file: &MediaRef, media: &Fetch) -> MediumBytes {
    MediumBytes::fetched(file.sha256.as_str(), file.byte_size, Arc::clone(media))
}

/// The files of a row, by the blocks that hold them.
fn files_of(message: &Message, media: &Fetch) -> Vec<RowMedium> {
    let mut files = Vec::new();
    let mut add = |block: usize, part: Option<usize>, file: &MediaRef| {
        files.push(RowMedium {
            block: block as u32,
            part: part.map(|part| part as u32),
            bytes: named(file, media),
        });
    };
    for (at, block) in message.content.iter().enumerate() {
        match block {
            ContentBlock::Media(file) => add(at, None, file),
            ContentBlock::ToolResult(ToolResult {
                output: ToolOutput::Parts { parts },
                ..
            }) => {
                for (place, item) in parts.iter().enumerate() {
                    if let ToolOutputPart::Media { media: file } = item {
                        add(at, Some(place), file);
                    }
                }
            }
            _ => {}
        }
    }
    files
}

#[cfg(test)]
pub(crate) mod tests;
