//! Whether the stored messages are the package's, each part and result at its own place.
//!
//! The converter answers where it put everything. This follows that answer from the package into
//! the rows as the store reads them back, so a mistake in either is found before anybody can see
//! the session.

use std::collections::HashSet;

use broca_neutral::{BlockPlace, CarriedPlace, Converted, LeftOutKind, MessagePlace, PartPlace};
use broca_protocol::content::{ContentBlock, ToolOutput, ToolOutputPart};
use broca_session_store::session::StoredEntry;
use cortexkit_role_llm_runner::harness_move::{
    Attachment, DecodedEntry, OriginalSlot, Part, ResultPart, ToolPart,
};

/// Compares the messages of a package with the rows `stored`, which `converted` says they became.
/// An error names the first message at the source that differs.
pub(crate) fn compare(
    entries: &[DecodedEntry],
    converted: &Converted,
    stored: &[StoredEntry],
) -> Result<(), u64> {
    let places = &converted.places.messages;
    let source_of = |row: u64| {
        let place = places
            .iter()
            .find(|place| place.row == Some(row) || place.added_row == Some(row));
        place.map_or(0, |place| place.source)
    };
    if entries.len() != places.len() {
        return Err(entries.last().map_or(0, |last| last.entry.source_entry));
    }
    for (index, row) in converted.rows.iter().enumerate() {
        let differs = || source_of(row.facts.ordinal);
        let entry = stored.get(index).ok_or_else(differs)?;
        let facts = entry.state.facts.as_ref().ok_or_else(differs)?;
        let same = entry.ordinal == row.facts.ordinal
            && (&facts.mid, facts.tag_base) == (&row.facts.mid, row.facts.tag_base)
            && entry.message == row.message
            && entry.state.turn == row.turn;
        if !same {
            return Err(differs());
        }
    }
    let mut blocks = Blocks {
        first: converted.rows.first().map_or(0, |row| row.facts.ordinal),
        stored,
        named: HashSet::new(),
    };
    for (decoded, place) in entries.iter().zip(places) {
        let entry = &decoded.entry;
        let same = (entry.source_entry, &entry.source_mid) == (place.source, &place.mid)
            && parts(decoded, place, converted, &mut blocks)
            && results(decoded, place, places)
            && rides(decoded, place, &blocks);
        if !same {
            return Err(entry.source_entry);
        }
    }
    // Every stored block came from somewhere.
    for entry in stored {
        for block in 0..entry.message.content.len() {
            let place = (entry.ordinal, block);
            if !blocks.named.contains(&place) {
                return Err(source_of(entry.ordinal));
            }
        }
    }
    if stored.len() != converted.rows.len() {
        return Err(places.last().map_or(0, |last| last.source));
    }
    Ok(())
}

/// The stored blocks, and those that a part or result was found in.
struct Blocks<'a> {
    first: u64,
    stored: &'a [StoredEntry],
    named: HashSet<(u64, usize)>,
}

impl<'a> Blocks<'a> {
    fn entry(&self, row: u64) -> Option<&'a StoredEntry> {
        self.stored
            .get(usize::try_from(row.checked_sub(self.first)?).ok()?)
    }

    /// The block at `place`, once: two parts never became the same one.
    fn take(&mut self, place: BlockPlace) -> Option<&'a ContentBlock> {
        let block = self.entry(place.row)?.message.content.get(place.block)?;
        self.named.insert((place.row, place.block)).then_some(block)
    }
}

/// Whether each part of the message became the block that `place` names, in the same order, or was
/// left out and said to be.
fn parts(
    decoded: &DecodedEntry,
    place: &MessagePlace,
    converted: &Converted,
    blocks: &mut Blocks<'_>,
) -> bool {
    let entry = &decoded.entry;
    if entry.parts.len() != place.parts.len() {
        return false;
    }
    let mut last = None;
    entry.parts.iter().zip(&place.parts).all(|(part, to)| {
        if part.id() != to.part {
            return false;
        }
        let Some(at) = to.block else {
            return converted.left_out.iter().any(|left| {
                (left.source, &left.part, &left.attachment) == (place.source, &to.part, &None)
                    && matches!(left.kind, LeftOutKind::Opaque(_) | LeftOutKind::Reasoning)
            });
        };
        let follows = place.row == Some(at.row) && last < Some(at.block);
        last = Some(at.block);
        let Some(block) = blocks.take(at).filter(|_| follows) else {
            return false;
        };
        match (part, block) {
            (Part::Text(part), ContentBlock::Text { text })
            | (Part::Text(part), ContentBlock::TextWithState { text, .. }) => {
                part.text.as_str() == &**text
            }
            (
                Part::Reasoning(_),
                ContentBlock::Reasoning { .. } | ContentBlock::RedactedReasoning { .. },
            ) => true,
            (Part::File(part), ContentBlock::Media(file)) => part.sha256 == file.sha256,
            (Part::Tool(part), ContentBlock::ToolCall(call)) => {
                part.name == call.tool_name && result(part, to, &call.tool_call_id.0, blocks)
            }
            _ => false,
        }
    })
}

/// Whether the call's result, if it had one, is the block that `to` names.
fn result(part: &ToolPart, to: &PartPlace, call_id: &str, blocks: &mut Blocks<'_>) -> bool {
    let had = part.output.is_some() || part.output_parts.is_some() || part.attachments.is_some();
    let Some(at) = to.result else {
        // What a call that never ended says is in its facts. A result that stood in a later
        // message is never without a place there.
        return part.result_entry.is_none() && !had;
    };
    let Some(ContentBlock::ToolResult(result)) = blocks.take(at) else {
        return false;
    };
    result.tool_call_id.0 == call_id && files(part) == stored_files(&result.output)
}

/// The digests of the files in a call's result, in order.
fn files(part: &ToolPart) -> Vec<&str> {
    let attached = part
        .attachments
        .iter()
        .flatten()
        .filter_map(|item| match item {
            Attachment::File(file) => Some(file.sha256.as_str()),
            _ => None,
        });
    let ordered = part
        .output_parts
        .iter()
        .flatten()
        .filter_map(|item| match item {
            ResultPart::File(file) => Some(file.sha256.as_str()),
            _ => None,
        });
    attached.chain(ordered).collect()
}

fn stored_files(output: &ToolOutput) -> Vec<&str> {
    let ToolOutput::Parts { parts } = output else {
        return Vec::new();
    };
    let files = parts.iter().filter_map(|part| match part {
        ToolOutputPart::Media { media } => Some(media.sha256.as_str()),
        ToolOutputPart::Text { .. } => None,
    });
    files.collect()
}

/// Whether the results of earlier calls that the message carried stand in the order they had, each
/// at the place that its call names. Behind them can be results that stood at their calls, while
/// others of the same calls stood in later messages.
fn results(decoded: &DecodedEntry, place: &MessagePlace, places: &[MessagePlace]) -> bool {
    let carried = decoded.slots.iter().enumerate();
    let carried: Vec<_> = carried
        .filter_map(|(index, slot)| match slot {
            OriginalSlot::Result(call) => Some((index, call)),
            _ => None,
        })
        .collect();
    let Some((own, joined)) = place.results.split_at_checked(carried.len()) else {
        return false;
    };
    let at = |source: u64| places.binary_search_by_key(&source, |place| place.source);
    let mut last = None;
    let mut follows = |to: &CarriedPlace| {
        let at = Some((to.block.row, to.block.block));
        std::mem::replace(&mut last, at) < at
    };
    let own = carried.iter().zip(own).all(|((index, call), to)| {
        let caller = at(call.source_entry).map_or(&[][..], |at| &places[at].parts);
        let part = caller.iter().find(|part| part.part == call.part_id);
        follows(to) && to.index == *index && part.and_then(|part| part.result) == Some(to.block)
    });
    if !own || joined.is_empty() {
        return own;
    }
    // Which call each of these belongs to was checked with the call's own part.
    let before = at(place.source).map_or(&[][..], |at| &places[..at]);
    let results = |place: &MessagePlace| place.parts.iter().any(|part| part.result.is_some());
    let calls = before.iter().rev().find(|place| results(place));
    let Some(calls) = calls else {
        return false;
    };
    joined.iter().zip(decoded.slots.len()..).all(|(to, index)| {
        let mut results = calls.parts.iter().filter_map(|part| part.result);
        follows(to) && to.index == index && results.any(|result| result == to.block)
    })
}

/// Whether the session has every text that went out with a result of the message's calls, for the
/// next request.
fn rides(decoded: &DecodedEntry, place: &MessagePlace, blocks: &Blocks<'_>) -> bool {
    decoded
        .entry
        .parts
        .iter()
        .zip(&place.parts)
        .all(|(part, to)| {
            let Part::Tool(tool) = part else {
                return true;
            };
            let sent: Vec<_> = tool
                .delivered
                .iter()
                .map(|sent| sent.text.as_str())
                .collect();
            let Some(at) = to.block.filter(|_| to.result.is_some()) else {
                // No request sends a text after a result that isn't there.
                return true;
            };
            let stored = blocks.entry(at.row).map(|entry| &entry.state.delivered);
            let stored = stored.into_iter().flatten();
            let stored = stored.filter(|sent| sent.part as usize == at.block);
            stored.map(|sent| sent.text.as_str()).eq(sent)
        })
}
