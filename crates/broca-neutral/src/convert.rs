//! A page of messages into rows and back, with the numbers they get.

use std::collections::{HashMap, HashSet, VecDeque};

use broca_protocol::content::Role as StoredRole;
use broca_protocol::tags::compaction::{numbered_parts_of, NumberingKind};
use cortexkit_role_compaction::part::{Delivered, PartBody};
use cortexkit_role_compaction::read::{entry_digest, Entry, Role};
use serde_json::Value;

use crate::conversion::{decode_page, encode_page, preserve_cleaned_reply, same, Row};
use crate::leave_out::{leave_out, pair_notices, tells_of, KnownCalls};
use crate::normalize::unsupported;
use crate::own_row::{
    distinct_calls, join_carried, join_own, name_call, split_carried, split_own, Layout,
};
use crate::{normalize, ConvertError, LeftOut, NeutralMessage, Signatures};

/// Where results stand.
pub enum Results<'a> {
    /// Where the source has them: right after their calls, or in the later message that carries
    /// them, beside a person's words too. Every message becomes one row.
    Inline,
    /// In a row that holds nothing else, because requests to every provider take results only
    /// from such rows. All results of a turn follow the row that made the calls, in the source's
    /// order. After them come the words that stood beside them, in the source's order too.
    ///
    /// A results row is added for a message that has something else as well: its own calls or a
    /// person's words. A message that holds only results is its own row, unless words of the same
    /// turn stood before it. Then its results get an added row before those words, and the
    /// message has no row of its own.
    ///
    /// If a message uses one call id twice, the later calls get ids of their own, because a
    /// result in another row names its call by the id alone.
    OwnRow {
        /// The id of an added row, from the row's number and the id of the message whose results
        /// it holds. The store refuses an id that another message of the session has. A session
        /// that was created to start at a given number also refuses one of the form in which the
        /// store names its own messages.
        id: &'a mut dyn FnMut(u64, &str) -> String,
    },
}

/// What becomes of a part that no row can hold.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Unstored {
    /// Its message is refused, for a store that promises every message in full.
    #[default]
    Refuse,
    /// The part, or what of it has no place, is left out and named in [`Converted::left_out`]. No
    /// model would be sent it. A page that contradicts itself is refused all the same: a result
    /// without its call, or a file without bytes.
    LeaveOut,
}

/// How [`convert`] writes a page.
pub struct Options<'a> {
    /// The number of the first row. Rows are numbered without gaps from there.
    pub first: u64,
    /// The highest `§N§` number given before the first message. Messages without numbers of their
    /// own count on from it.
    pub tag_before: u64,
    pub results: Results<'a>,
    pub signatures: Signatures,
    pub unstored: Unstored,
}

/// A converted page.
#[derive(Clone, Debug)]
pub struct Converted {
    pub rows: Vec<Row>,
    pub places: Places,
    /// The texts that were delivered with a result, in the order of the calls. The rows keep them
    /// as notices for readers only. A session that goes on has to record them for the model too.
    pub rides: Vec<Ride>,
    /// What the rows don't have, in order. Always empty with [`Unstored::Refuse`].
    pub left_out: Vec<LeftOut>,
    /// The highest `§N§` number given up to and including the last row: the next page's
    /// [`Options::tag_before`].
    pub tag_through: u64,
}

impl Converted {
    /// Keep a package's already-cleaned reply text when the destination exposes these rows.
    pub fn preserve_cleaned_replies(&mut self) {
        self.rows.iter_mut().for_each(preserve_cleaned_reply);
    }
}

/// Where the messages of a page went. With this, [`restore_source`] gives them back as they were.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Places {
    /// One for each message, in their order.
    pub messages: Vec<MessagePlace>,
    /// The calls that got another id, in order.
    pub new_call_ids: Vec<NewCallId>,
}

/// Where a message went.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessagePlace {
    /// The message's number and id at the source.
    pub source: u64,
    pub mid: String,
    /// The number of the row that has the message's id. `None` when only an added row holds what
    /// the message had, its results.
    pub row: Option<u64>,
    /// The number of the row that was added for results of this message.
    pub added_row: Option<u64>,
    /// The row that a list of the rows and their sources names this message with, so that the
    /// sources in such a list never go down: `row`, or that of the last words before it.
    pub listed_with: u64,
    /// The highest `§N§` number before the message as the source gave it. `None` when it gave no
    /// numbers.
    pub tag_base: Option<u64>,
    /// The message's own parts, in order.
    pub parts: Vec<PartPlace>,
    /// The results of earlier calls that it carries, as in [`NeutralMessage::results`].
    pub results: Vec<CarriedPlace>,
}

/// Where a part went.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartPlace {
    /// The part's id at the source.
    pub part: String,
    /// `None` for a part that was left out.
    pub block: Option<BlockPlace>,
    /// The result of a call, whichever message had it.
    pub result: Option<BlockPlace>,
    /// The part's `§N§` number.
    pub tag: Option<u64>,
    /// Whether its provider signature is stored.
    pub signed: bool,
}

/// Where the result of an earlier call went.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CarriedPlace {
    /// Its position in the source message, as [`crate::ResultPlace::index`] gives it.
    pub index: usize,
    pub block: BlockPlace,
}

/// A block of a row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockPlace {
    /// The row's number.
    pub row: u64,
    /// The block's position in the row's message.
    pub block: usize,
}

/// A call that got another id. Its call key didn't change.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewCallId {
    /// The calling message's number and the call's part at the source.
    pub source: u64,
    pub part: String,
    pub old: String,
    pub new: String,
}

/// A text that the model got together with a result.
#[derive(Clone, Debug, PartialEq)]
pub struct Ride {
    /// The calling message's number and the call's part at the source.
    pub source: u64,
    pub part: String,
    pub call: BlockPlace,
    /// The call's id in the rows.
    pub call_id: String,
    pub result: BlockPlace,
    /// Its place among the texts that this result carried.
    pub index: usize,
    /// The text as the source gave it, with its sender, template, send id and forms.
    pub sent: Delivered,
    /// What the stored notice says about it: the call's key, the send and how it went out. `None`
    /// when the source had no notice of it.
    pub notice: Option<Value>,
}

/// A normalized message and what it became.
struct Source {
    message: NeutralMessage,
    /// The ids its parts had, the left-out ones included.
    parts: Vec<String>,
    /// For each part of `message`, its position in `parts`.
    kept: Vec<usize>,
    /// Where the results it carries stood, as [`crate::ResultPlace::index`] gave it.
    results: Vec<usize>,
    /// The texts that its calls' results carried, by the calls' positions among the parts.
    rides: Vec<(usize, Delivered)>,
    /// The positions of its rows in the page.
    row: Option<usize>,
    added: Option<usize>,
    listed_with: usize,
    /// Calls with another id: the part's position among the parts, the old id and the new one.
    renamed: Vec<(usize, String, String)>,
}

/// The rows of a page while they are still messages.
#[derive(Default)]
struct Placed {
    messages: Vec<NeutralMessage>,
    /// The number of the source message that each row comes from.
    sources: Vec<u64>,
}

/// Convert a page of messages. It must hold every result of the calls it makes, and every call
/// whose result it carries. The rows are read back before they are answered, so a message that
/// they don't hold in full is refused.
pub fn convert(
    mut messages: Vec<NeutralMessage>,
    options: Options<'_>,
) -> Result<Converted, ConvertError> {
    let Options {
        first,
        tag_before,
        mut results,
        signatures,
        unstored,
    } = options;
    let goes_on = matches!(results, Results::OwnRow { .. });
    let mut left_out = Vec::new();
    let mut sources = Vec::with_capacity(messages.len());
    let mut last = 0;
    let mut calls = KnownCalls::default();
    let given: Vec<_> = messages.iter().map(rides_of).collect();
    if unstored == Unstored::LeaveOut {
        pair_notices(&mut messages, &mut left_out);
    }
    for (mut message, rides) in messages.into_iter().zip(given) {
        if message.entry.ordinal <= last {
            let ordinal = message.entry.ordinal;
            return Err(unsupported(ordinal, "the messages are not in order"));
        }
        last = message.entry.ordinal;
        if unstored == Unstored::LeaveOut {
            calls.meet(&mut message, &mut left_out);
        }
        let mut source = Source::of(message, rides, &signatures, unstored, &mut left_out)?;
        if goes_on {
            // The row stays the same when it is closed, so there is no other form of the message
            // that it would have to be told from.
            source.message.left_out.clear();
        }
        sources.push(source);
    }
    left_out.sort_by_key(|left| left.source);

    let mut placed = Placed::default();
    placed.place(&mut sources, first, &mut results)?;
    let of_row = std::mem::take(&mut placed.sources);
    let at_source = |error| match error {
        ConvertError::Unsupported { ordinal, reason } => {
            let row = ordinal.checked_sub(first).map(|row| row as usize);
            let source = row.and_then(|row| of_row.get(row));
            unsupported(source.copied().unwrap_or(ordinal), reason)
        }
        other => other,
    };
    let mut placed = placed.messages;
    let tag_through = number(&mut placed, tag_before).map_err(at_source)?;
    let rows = encode_page(&placed, &signatures, goes_on).map_err(at_source)?;
    let places = Places::of(&sources, &placed);
    // The rows hold what they were made from. Now check that this leads back to the source.
    for (source, read) in sources.iter().zip(restore_source(&rows, &places)?) {
        same(&source.message, &read)?;
    }
    Ok(Converted {
        rides: rides(&sources, &placed, &places),
        rows,
        places,
        left_out,
        tag_through,
    })
}

/// Read rows back, one message for each row, under the row's number and id. `rows` must start at
/// the first row of a tool turn and end at the last row of one.
///
/// A row that was added for results is a message that carries the results of earlier calls, and a
/// call that got another id keeps that one. That is how the chat stands in the store now.
pub fn restore(rows: &[Row]) -> Result<Vec<NeutralMessage>, ConvertError> {
    decode_page(rows)
}

/// Read a page of rows back into the messages it was made from, normalized: with their numbers,
/// ids and call ids, and each result where the source had it. `places` is what [`convert`]
/// answered with the rows, since the rows alone don't say where the source had a result.
pub fn restore_source(rows: &[Row], places: &Places) -> Result<Vec<NeutralMessage>, ConvertError> {
    let decoded = decode_page(rows)?.into_iter();
    let mut decoded: HashMap<_, _> = decoded
        .map(|message| (message.entry.ordinal, message))
        .collect();
    let numbers = places.messages.iter();
    let numbers: HashMap<_, _> = numbers
        .filter_map(|place| Some((place.row?, place.source)))
        .collect();
    let mut messages = Vec::with_capacity(places.messages.len());
    for place in &places.messages {
        let refuse = |why: &str| unsupported(place.source, why);
        let mut take = |row: u64| {
            let row = decoded.remove(&row);
            row.ok_or_else(|| refuse("the rows lack one of the message"))
        };
        let mut message = match (place.row, place.added_row) {
            (Some(row), None) => take(row)?,
            (None, Some(added)) => {
                let mut message = take(added)?;
                message.entry.mid.clone_from(&place.mid);
                message
            }
            (Some(row), Some(added)) => {
                let (mut message, results) = (take(row)?, take(added)?);
                if place.results.is_empty() {
                    join_own(&mut message, results)?;
                } else {
                    join_carried(&mut message, results, &place.kept_results())?;
                }
                message
            }
            (None, None) => return Err(refuse("the message has no row")),
        };
        message.entry.ordinal = place.source;
        for result in &mut message.results {
            let call = numbers.get(&result.call);
            result.call = *call.ok_or_else(|| refuse("a result names a call of another page"))?;
            let mut new_ids = places.new_call_ids.iter();
            let new = new_ids.find(|new| new.source == result.call && new.new == result.call_id);
            if let Some(new) = new {
                result.call_id.clone_from(&new.old);
            }
        }
        message.tag_base = place.tag_base;
        if place.tag_base.is_none() {
            for part in &mut message.entry.parts {
                part.tag = None;
            }
            checksum(&mut message.entry);
        }
        let new_ids = places.new_call_ids.iter();
        for new in new_ids.filter(|new| new.source == place.source) {
            let mut parts = place.parts.iter().filter(|part| part.block.is_some());
            let at = parts.position(|part| part.part == new.part);
            let at = at.filter(|at| *at < message.entry.parts.len());
            let at = at.ok_or_else(|| refuse("a changed call id names no part"))?;
            name_call(&mut message, at, &new.old);
        }
        messages.push(message);
    }
    Ok(messages)
}

impl MessagePlace {
    /// Where the results it carries stood among its results and the parts that were kept.
    fn kept_results(&self) -> Vec<usize> {
        let mut parts = self.parts.iter();
        let (mut next, mut kept) = (0, 0);
        let results = self.results.iter().map(|result| {
            let before = parts.by_ref().take(result.index - next);
            kept += before.filter(|part| part.block.is_some()).count();
            next = result.index + 1;
            kept += 1;
            kept - 1
        });
        results.collect()
    }
}

impl Source {
    fn of(
        message: NeutralMessage,
        mut rides: Vec<(usize, Delivered)>,
        signatures: &Signatures,
        unstored: Unstored,
        left_out: &mut Vec<LeftOut>,
    ) -> Result<Self, ConvertError> {
        let parts = &message.entry.parts;
        let ids: Vec<_> = parts.iter().map(|part| part.id.clone()).collect();
        let results = message.results.iter().map(|place| place.index).collect();
        let mut kept = (0..ids.len()).collect();
        let message = match unstored {
            Unstored::Refuse => normalize(message, signatures)?,
            Unstored::LeaveOut => {
                let (message, remaining) = leave_out(message, signatures, left_out)?;
                kept = remaining;
                message
            }
        };
        // No call is ever left out.
        for (part, _) in &mut rides {
            *part = kept.partition_point(|at| at < part);
        }
        Ok(Self {
            parts: ids,
            kept,
            results,
            rides,
            message,
            row: None,
            added: None,
            listed_with: 0,
            renamed: Vec::new(),
        })
    }

    fn number(&self) -> u64 {
        self.message.entry.ordinal
    }

    /// Whether the message holds nothing but results of earlier calls.
    fn only_results(&self) -> bool {
        !self.message.results.is_empty() && self.message.entry.parts.is_empty()
    }
}

impl Placed {
    /// Add a row and answer its position.
    fn add(
        &mut self,
        first: u64,
        source: u64,
        mut message: NeutralMessage,
    ) -> Result<usize, ConvertError> {
        message.entry.ordinal = self.next(first, source)?;
        self.messages.push(message);
        self.sources.push(source);
        Ok(self.messages.len() - 1)
    }

    fn next(&self, first: u64, source: u64) -> Result<u64, ConvertError> {
        first
            .checked_add(self.messages.len() as u64)
            .filter(|ordinal| *ordinal > 0)
            .ok_or_else(|| unsupported(source, "the number of its row is out of range"))
    }

    fn place(
        &mut self,
        sources: &mut [Source],
        first: u64,
        results: &mut Results<'_>,
    ) -> Result<(), ConvertError> {
        let mut calls = CallIds::of(sources);
        // The new ids of answered calls whose results stand in later messages, by the message
        // that makes them and their old id.
        let mut renamed = HashMap::<(u64, String), VecDeque<String>>::new();
        // The row of each message, for the results that name it.
        let mut numbers = HashMap::new();
        let mut mids: HashSet<String> = HashSet::new();
        mids.extend(
            sources
                .iter()
                .map(|source| source.message.entry.mid.clone()),
        );
        let mut rest = sources;
        while let Some(head) = rest.first() {
            // The messages that carry results of one turn follow each other.
            let carries = |source: &Source| !source.message.results.is_empty();
            let turn = if carries(head) {
                rest.iter().take_while(|source| carries(source)).count()
            } else {
                1
            };
            let (turn, after) = std::mem::take(&mut rest).split_at_mut(turn);
            rest = after;

            // Words that come after all results of the turn, by the messages' places in it.
            let mut words: Vec<(usize, NeutralMessage)> = Vec::new();
            let mut waiting = Vec::new();
            for (at, source) in turn.iter_mut().enumerate() {
                let number = source.number();
                let mut message = source.message.clone();
                for place in &mut message.results {
                    place.call = *numbers.get(&place.call).ok_or_else(|| {
                        unsupported(number, "result names no earlier call in this page")
                    })?;
                }
                let Results::OwnRow { id } = results else {
                    numbers.insert(number, self.next(first, number)?);
                    source.row = Some(self.add(first, number, message)?);
                    continue;
                };
                let mut added_id = |row: u64, mid: &str| {
                    let id = id(row, mid);
                    if mids.insert(id.clone()) {
                        Ok(id)
                    } else {
                        Err(unsupported(number, "the id of its results' row is taken"))
                    }
                };
                for place in source.message.results.iter().zip(&mut message.results) {
                    let (given, place) = place;
                    let ids = renamed.get_mut(&(given.call, given.call_id.clone()));
                    if let Some(id) = ids.and_then(VecDeque::pop_front) {
                        place.call_id = id;
                    }
                }
                if message.results.is_empty() {
                    source.renamed = distinct_calls(&mut message, &mut calls.taken);
                    if calls.answered_later.contains(&number) {
                        let old = source.message.entry.parts.iter();
                        for (old, new) in old.zip(&message.entry.parts) {
                            let (PartBody::Tool(old), PartBody::Tool(new)) = (&old.body, &new.body)
                            else {
                                continue;
                            };
                            let is_new = |(_, id, _): &(_, String, _)| *id == old.call_id;
                            if new.output.is_some() && source.renamed.iter().any(is_new) {
                                let ids = renamed.entry((number, old.call_id.clone()));
                                ids.or_default().push_back(new.call_id.clone());
                            }
                        }
                    }
                    let row = self.next(first, number)?;
                    numbers.insert(number, row);
                    message.entry.ordinal = row;
                    let own = if message.results_inline {
                        let id = added_id(row.saturating_add(1), &message.entry.mid)?;
                        let own = split_own(&mut message, id);
                        Some(own.map_err(|error| about(number, error))?)
                    } else {
                        None
                    };
                    source.row = Some(self.add(first, number, message)?);
                    if let Some(own) = own {
                        source.added = Some(self.add(first, number, own)?);
                    }
                } else if !source.only_results() {
                    let id = added_id(self.next(first, number)?, &message.entry.mid)?;
                    let carried = split_carried(&mut message, id);
                    let carried = carried.map_err(|error| about(number, error))?;
                    source.added = Some(self.add(first, number, carried)?);
                    words.push((at, message));
                } else if words.is_empty() {
                    source.row = Some(self.add(first, number, message)?);
                } else {
                    message.entry.mid = added_id(self.next(first, number)?, &message.entry.mid)?;
                    // Its own checkpoint counts the words, which come later now.
                    message.tag_base = None;
                    source.added = Some(self.add(first, number, message)?);
                    waiting.push((at, words.len() - 1));
                }
            }
            let mut rows = Vec::new();
            for (at, message) in words {
                let row = self.add(first, turn[at].number(), message)?;
                turn[at].row = Some(row);
                rows.push(row);
            }
            for (at, words) in waiting {
                turn[at].listed_with = rows[words];
            }
            for source in turn {
                source.listed_with = source.row.unwrap_or(source.listed_with);
            }
        }
        Ok(())
    }
}

/// `error` about the message with this number.
fn about(ordinal: u64, error: ConvertError) -> ConvertError {
    match error {
        ConvertError::Unsupported { reason, .. } => unsupported(ordinal, reason),
        other => other,
    }
}

/// What the page's calls are called.
struct CallIds {
    /// Every id that a call or a result of the page has.
    taken: HashSet<String>,
    /// The messages whose results stand in later ones.
    answered_later: HashSet<u64>,
}

impl CallIds {
    fn of(sources: &[Source]) -> Self {
        let mut calls = Self {
            taken: HashSet::new(),
            answered_later: HashSet::new(),
        };
        for source in sources {
            for place in &source.message.results {
                calls.answered_later.insert(place.call);
                calls.taken.insert(place.call_id.clone());
            }
            for part in &source.message.entry.parts {
                if let PartBody::Tool(tool) = &part.body {
                    calls.taken.insert(tool.call_id.clone());
                }
            }
        }
        calls
    }
}

/// Give the messages that came without numbers the next ones, as the store counts them, and check
/// that the others go on from those before. Answers the highest number.
fn number(placed: &mut [NeutralMessage], tag_before: u64) -> Result<u64, ConvertError> {
    let mut high = tag_before;
    for message in placed {
        let entry = &mut message.entry;
        let refuse = |why: &str| unsupported(entry.ordinal, why);
        match message.tag_base {
            Some(base) if base < high => return Err(refuse("part numbering goes backwards")),
            Some(base) => high = base,
            None if entry.parts.iter().any(|part| part.tag.is_some()) => {
                return Err(refuse(
                    "a part has a number, but not the message the one before it",
                ));
            }
            None => {
                message.tag_base = Some(high);
                let role = match entry.role {
                    Role::User => StoredRole::User,
                    Role::Assistant => StoredRole::Assistant,
                    _ => StoredRole::System,
                };
                let mut next = high;
                for part in entry.parts.iter_mut().filter(|_| !entry.numbers_unknown) {
                    let kind = match &part.body {
                        PartBody::Text { text } if !text.is_empty() => NumberingKind::Text,
                        PartBody::Tool(_) => NumberingKind::ToolCall,
                        _ => NumberingKind::Other,
                    };
                    if numbered_parts_of(role, [kind]) > 0 {
                        next = next
                            .checked_add(1)
                            .ok_or_else(|| unsupported(entry.ordinal, "part number overflow"))?;
                        part.tag = Some(next);
                    }
                }
            }
        }
        checksum(entry);
        let tags = message.entry.parts.iter().filter_map(|part| part.tag);
        high = tags.max().unwrap_or(0).max(high);
    }
    Ok(high)
}

/// The checksum of an entry covers its parts' numbers.
fn checksum(entry: &mut Entry) {
    entry.digest = entry_digest(entry.role.clone(), entry.notice.as_ref(), &entry.parts);
}

impl Places {
    fn of(sources: &[Source], placed: &[NeutralMessage]) -> Self {
        let mut later = HashMap::new();
        for message in placed {
            for place in &message.results {
                let block = BlockPlace {
                    row: message.entry.ordinal,
                    block: place.index,
                };
                later.insert((place.call, place.call_id.as_str()), block);
            }
        }
        let number = |row: usize| placed[row].entry.ordinal;
        let place = |source: &Source| {
            let row = source.row.map(|row| &placed[row]);
            let parts = parts_of(source, row, &later);
            let holds = source.added.filter(|_| !source.message.results.is_empty());
            let holds = holds.or(source.row).map(|row| &placed[row]);
            let results = holds.into_iter().flat_map(|message| {
                let stored = message.results.iter();
                stored
                    .zip(&source.results)
                    .map(|(stored, given)| CarriedPlace {
                        index: *given,
                        block: BlockPlace {
                            row: message.entry.ordinal,
                            block: stored.index,
                        },
                    })
            });
            MessagePlace {
                source: source.number(),
                mid: source.message.entry.mid.clone(),
                row: source.row.map(number),
                added_row: source.added.map(number),
                listed_with: number(source.listed_with),
                tag_base: source.message.tag_base,
                parts,
                results: results.collect(),
            }
        };
        let new_call_ids = sources.iter().flat_map(|source| {
            source.renamed.iter().map(|(at, old, new)| NewCallId {
                source: source.number(),
                part: source.parts[source.kept[*at]].clone(),
                old: old.clone(),
                new: new.clone(),
            })
        });
        Self {
            messages: sources.iter().map(place).collect(),
            new_call_ids: new_call_ids.collect(),
        }
    }
}

/// Where the parts of `source` went, whose row is `message` if it has one. `later` has the results in other
/// rows, by their calls.
fn parts_of(
    source: &Source,
    message: Option<&NeutralMessage>,
    later: &HashMap<(u64, &str), BlockPlace>,
) -> Vec<PartPlace> {
    let left_out = source.parts.iter().map(|id| PartPlace {
        part: id.clone(),
        block: None,
        result: None,
        tag: None,
        signed: false,
    });
    let mut places: Vec<_> = left_out.collect();
    let Some(message) = message else {
        return places;
    };
    let row = message.entry.ordinal;
    let inline = message.results_inline;
    let layout = inline.then(|| Layout::of(&message.entry.parts));
    for (at, part) in message.entry.parts.iter().enumerate() {
        let place = &mut places[source.kept[at]];
        *place = PartPlace {
            part: std::mem::take(&mut place.part),
            block: Some(BlockPlace {
                row,
                block: part.id.parse().expect("a new id is a position"),
            }),
            result: match (&layout, &part.body) {
                (Some(layout), _) => layout.results[at].map(|block| BlockPlace { row, block }),
                (None, PartBody::Tool(tool)) => later.get(&(row, tool.call_id.as_str())).copied(),
                _ => None,
            },
            tag: part.tag,
            signed: message.signatures.iter().any(|s| s.part == part.id),
        };
    }
    places
}

/// The texts that went out with the results of the message's calls, by the calls' positions among
/// its parts.
fn rides_of(message: &NeutralMessage) -> Vec<(usize, Delivered)> {
    let parts = message.entry.parts.iter().enumerate();
    let rides = parts.flat_map(|(at, part)| {
        let sent = match &part.body {
            PartBody::Tool(tool) => tool.delivered().unwrap_or_default(),
            _ => &[],
        };
        sent.iter().map(move |sent| (at, sent.clone()))
    });
    rides.collect()
}

fn rides(sources: &[Source], placed: &[NeutralMessage], places: &Places) -> Vec<Ride> {
    let mut rides = Vec::new();
    let mut told = HashSet::new();
    let first = placed.first().map_or(0, |message| message.entry.ordinal);
    for (source, place) in sources.iter().zip(&places.messages) {
        let mut before = (usize::MAX, 0);
        for (at, sent) in &source.rides {
            let index = if before.0 == *at { before.1 + 1 } else { 0 };
            before = (*at, index);
            let part = &place.parts[source.kept[*at]];
            let (Some(block), Some(result)) = (part.block, part.result) else {
                continue;
            };
            let holds = &placed[(result.row - first) as usize];
            let notices = holds.facts.get("notices").and_then(Value::as_array);
            let mut notices = notices.into_iter().flatten().enumerate();
            let notice = notices.find(|(nth, notice)| {
                let part = notice.get("part").and_then(Value::as_u64);
                part == Some(result.block as u64)
                    && tells_of(notice, sent)
                    && told.insert((result.row, *nth))
            });
            let calls = &placed[(block.row - first) as usize].entry.parts[*at];
            let PartBody::Tool(tool) = &calls.body else {
                continue;
            };
            rides.push(Ride {
                source: place.source,
                part: part.part.clone(),
                call: block,
                call_id: tool.call_id.clone(),
                result,
                index,
                sent: sent.clone(),
                notice: notice.map(|(_, notice)| notice.clone()),
            });
        }
    }
    rides
}
