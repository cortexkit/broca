//! Requests back to the run's own model leave out reasoning a Claude refusal fallback model
//! wrote wherever the run's own reasoning comes before it in the same turn.
//!
//! When the run's own model refuses part-way through a turn and a fallback target continues the
//! answer, the turn holds the own model's signed thinking followed by the target's. While that
//! turn is the latest, Anthropic refuses the request back to the own model ("thinking blocks in
//! the latest assistant message cannot be modified"); it accepts the turn without the target's
//! thinking. The removal is made on every later request back, not only while the turn is the
//! latest, so the prefix the own model saw when it wrote its later thinking, and the prompt
//! cache, stay the same from one request to the next: it is rebuilt each time from the marks the
//! committed answers recorded (`EntryState::fallback_reasoning`), never guessed. A message whose
//! marks are missing (a state written without them) leaves nothing out.
//!
//! A turn is the assistant messages and tool results between two user messages; system
//! messages placed in it don't end it. A block is kept when leaving it out would leave its
//! message empty.

use std::sync::Arc;

use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::request::ModelHandle;
use broca_session_store::fold::conversation::{BlockRef, Conversation};
use broca_session_store::record::RemovedReasoning;

use crate::compaction::sealed::SealedEntry;

/// A reasoning block a provider signed: the only kind a request echoes.
pub(crate) fn is_reasoning(block: &ContentBlock) -> bool {
    match block {
        ContentBlock::Reasoning { signature, .. } => signature.is_some(),
        ContentBlock::RedactedReasoning { data, .. } => !data.is_empty(),
        _ => false,
    }
}

/// Whether `sent` is `stored` block for block where `marks` point: the same number of blocks,
/// and each marked block the same signed reasoning in both. A stored block can be released from
/// memory although the request sends it: a compaction view hid it before, and only the request
/// got its content back. Its shape still tells that it is the same block.
fn lines_up<'a>(
    stored: impl ExactSizeIterator<Item = BlockRef<'a>>,
    sent: &[ContentBlock],
    marks: &[u32],
) -> bool {
    if marks.is_empty() {
        return true;
    }
    let stored: Vec<_> = stored.collect();
    stored.len() == sent.len()
        && marks.iter().all(|at| {
            let at = *at as usize;
            let stored = match (stored.get(at), sent.get(at)) {
                (Some(BlockRef::Held(stored)), _) => Some(*stored),
                (Some(BlockRef::Released(shape)), Some(sent)) => {
                    return is_reasoning(sent) && shape.is_of(sent);
                }
                _ => None,
            };
            match (stored, sent.get(at)) {
                (
                    Some(ContentBlock::Reasoning {
                        signature: Some(stored),
                        ..
                    }),
                    Some(ContentBlock::Reasoning {
                        signature: Some(sent),
                        ..
                    }),
                ) => stored == sent,
                (
                    Some(ContentBlock::RedactedReasoning { data: stored, .. }),
                    Some(ContentBlock::RedactedReasoning { data: sent, .. }),
                ) => stored == sent && !stored.is_empty(),
                _ => false,
            }
        })
}

/// Anthropic checks the latest assistant's signed reasoning even after a new user message.
/// A continued answer has the fallback's origin, but only the blocks marked at commit came
/// from the fallback. The other signed blocks came from the round's source model.
pub(super) fn latest_has_source_reasoning(
    conversation: &Conversation,
    prompt: &[Message],
    source: &ModelHandle,
) -> bool {
    let Some(message) = prompt
        .iter()
        .rfind(|message| message.role == Role::Assistant)
    else {
        return false;
    };
    let marks = message
        .ordinal
        .and_then(|ordinal| conversation.window_entry(ordinal + 1))
        .and_then(|(stored, entry)| {
            let marks = entry.fallback_reasoning.as_slice();
            lines_up(stored.blocks(), &message.content, marks).then_some(marks)
        })
        .unwrap_or_default();
    (message.origin.as_ref() == Some(source) || !marks.is_empty())
        && message
            .content
            .iter()
            .enumerate()
            .any(|(at, block)| is_reasoning(block) && !marks.contains(&(at as u32)))
}

/// Leaves the fallback reasoning out of `prompt` (see the module doc), returning each block left
/// out by its entry id and its position in the stored message. `sealed` are the messages from
/// before the window that a compaction view may send again, in order.
pub(crate) fn strip(
    conversation: &Conversation,
    sealed: &[Arc<SealedEntry>],
    prompt: &mut [Message],
) -> Vec<RemovedReasoning> {
    if conversation
        .entries
        .iter()
        .chain(conversation.open_entry.iter())
        .chain(sealed.iter().map(|sealed| &sealed.state))
        .all(|entry| entry.fallback_reasoning.is_empty())
    {
        return Vec::new();
    }
    let mut removed = Vec::new();
    let mut own_in_turn = false;
    for message in prompt.iter_mut() {
        match message.role {
            Role::User => {
                own_in_turn = false;
                continue;
            }
            Role::Assistant => {}
            _ => continue,
        }
        let window = message
            .ordinal
            .and_then(|ordinal| conversation.window_entry(ordinal + 1));
        let before = message.ordinal.filter(|_| window.is_none()).and_then(|at| {
            let found = sealed.binary_search_by_key(&(at + 1), |sealed| sealed.ordinal);
            Some(&sealed[found.ok()?])
        });
        let entry = window
            .map(|(_, entry)| entry)
            .or(before.map(|sealed| &sealed.state));
        let marks = entry.map_or(&[][..], |entry| entry.fallback_reasoning.as_slice());
        // The marks are positions in the stored message. They apply to the message the request
        // sends only when its blocks line up with the stored ones: the same number of blocks, and
        // each marked one the same signed reasoning. A message a compaction view or a projection
        // rewrote fails that, and is sent as it is; its own model's reasoning then still counts
        // for the rest of the turn.
        let aligned = match (window, before) {
            (Some((stored, _)), _) => lines_up(stored.blocks(), &message.content, marks),
            (None, Some(sealed)) => {
                let stored = sealed.message.content.iter().map(BlockRef::Held);
                lines_up(stored, &message.content, marks)
            }
            (None, None) => false,
        };
        let marks = if aligned { marks } else { &[][..] };
        let mid = entry
            .and_then(|entry| entry.facts.as_ref())
            .map(|facts| facts.mid.clone());
        let mut leave_out = Vec::new();
        for (at, block) in message.content.iter().enumerate() {
            if !is_reasoning(block) {
                continue;
            }
            if marks.contains(&(at as u32)) {
                if own_in_turn {
                    leave_out.push(at);
                }
            } else {
                own_in_turn = true;
            }
        }
        // Without the entry's id the request couldn't declare what it left out.
        let Some(mid) = mid else { continue };
        if leave_out.is_empty() || leave_out.len() == message.content.len() {
            continue;
        }
        if let Some(prefix) = message.cache_prefix_blocks.as_mut() {
            let before = leave_out
                .iter()
                .filter(|at| **at < *prefix as usize)
                .count();
            *prefix -= before as u32;
        }
        let mut at = 0;
        message.content.retain(|_| {
            let keep = !leave_out.contains(&at);
            at += 1;
            keep
        });
        removed.extend(leave_out.into_iter().map(|part| RemovedReasoning {
            mid: mid.clone(),
            part: part as u32,
        }));
    }
    removed
}

#[cfg(test)]
#[path = "return_path_tests.rs"]
mod tests;
