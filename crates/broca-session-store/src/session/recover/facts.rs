//! The facts of kept messages whose `EntryFacts` records the damage took.
//!
//! Messages placed together are written ahead of all their facts, so a power cut can take the
//! facts and leave the messages. A message without facts can't be served. In a session on the
//! compaction contract (`Operations::on_contract`) each message's parts are numbered on from the
//! message before it, whose facts hold its number, so none can follow one without facts. The
//! repair gives each such message its facts: the stored ones when they are still there, else new
//! ones from what the kept records say.

use super::*;
use crate::fold::operations::Operations;
use crate::placement::tag_high_before;
use crate::record::{marks_kept_notice, marks_name_speaker};

/// What the damaged log kept, beside the messages themselves.
pub(super) struct Evidence<'a> {
    /// The transcript the new log holds, each record with its seq and its batch's first seq.
    pub transcript: &'a [(u64, u64, Record)],
    /// Transcript records the new log leaves out because one before them may be missing.
    pub dropped: &'a [Record],
    pub ledger: &'a [(u64, Record)],
    pub sealed: &'a Operations,
}

/// The facts records to write for the messages of `conversation`, which holds the kept
/// transcript, that have none, in the order of their messages. They are folded into
/// `conversation` and `numbered`, so what follows is numbered after them. `mint` names a message
/// by the place of its facts in the answer, for one that no kept record names.
///
/// Only messages of the last kept batch are looked at: every message has its facts in the batch
/// that places it, so an earlier one without facts is of a session that never recorded any.
pub(super) fn restore(
    evidence: &Evidence<'_>,
    conversation: &mut Conversation,
    numbered: &mut Operations,
    mint: impl Fn(usize) -> String,
) -> Result<Vec<Record>, SessionError> {
    let on_contract = numbered.on_contract();
    let mut restored = Vec::new();
    for (ordinal, placed_by) in without_facts(evidence, conversation) {
        let kept =
            evidence.dropped.iter().rev().find(
                |record| matches!(record, Record::EntryFacts(facts) if facts.ordinal == ordinal),
            );
        let facts = match kept {
            Some(facts) => facts.clone(),
            None => {
                let tag_base = if conversation.session.archive || on_contract {
                    tag_high_before(conversation, numbered, ordinal).map_err(SessionError::Fold)?
                } else {
                    0
                };
                let mid = announced(evidence, placed_by).unwrap_or_else(|| mint(restored.len()));
                let facts = rebuilt(
                    evidence,
                    conversation,
                    placed_by,
                    ordinal,
                    mid,
                    tag_base,
                    on_contract,
                );
                Record::EntryFacts(facts.into())
            }
        };
        conversation.apply_at(None, &facts).map_err(fold_error)?;
        raise_tag_high(conversation, numbered, &facts);
        restored.push(facts);
    }
    Ok(restored)
}

/// The messages of the last kept batch without facts: each one's ordinal, and the record that
/// placed it or, for an assistant message still waiting for results, reserved its place.
fn without_facts<'a>(
    evidence: &Evidence<'a>,
    conversation: &Conversation,
) -> Vec<(u64, &'a Record)> {
    let Some((_, last_batch, _)) = evidence.transcript.last() else {
        return Vec::new();
    };
    let in_last_batch = |seq: u64| {
        evidence
            .transcript
            .iter()
            .find(|(at, batch, _)| *at == seq && batch == last_batch)
            .map(|(_, _, record)| record)
    };
    let mut found = Vec::new();
    let window = conversation.messages.iter().zip(&conversation.entries);
    for (ordinal, (message, entry)) in (conversation.window_start()..).zip(window) {
        if entry.facts.is_some() {
            continue;
        }
        // A tool turn's two messages name the same records: the assistant's, then its replies.
        // The last reply placed the results.
        let sources = message.sources();
        let placed_by = if message.role() == Role::Tool && sources.len() > 1 {
            sources.iter().rev().find_map(|seq| {
                in_last_batch(*seq).filter(|record| matches!(record, Record::ToolReply(_)))
            })
        } else {
            sources.first().and_then(|seq| in_last_batch(*seq))
        };
        found.extend(placed_by.map(|record| (ordinal, record)));
    }
    if let Some((ordinal, _, entry)) = conversation.open_entry() {
        let assistant = evidence
            .transcript
            .iter()
            .rev()
            .find(|(_, _, record)| matches!(record, Record::Assistant(_)))
            .and_then(|(seq, ..)| in_last_batch(*seq));
        if entry.facts.is_none() {
            found.extend(assistant.map(|record| (ordinal, record)));
        }
    }
    found
}

/// The id a kept record already names the message `placed_by` places by: a step's or a batch's
/// start, which subscribers may have seen, or for a sent message the record its receipt reads.
fn announced(evidence: &Evidence<'_>, placed_by: &Record) -> Option<String> {
    match placed_by {
        Record::Input(input) => receipt_mid(evidence, input),
        Record::Assistant(assistant) => evidence
            .ledger
            .iter()
            .rev()
            .find_map(|(_, record)| match record {
                Record::StepStart(start)
                    if start.run_id == assistant.run_id && start.step_id == assistant.step_id =>
                {
                    Some(start.mid.clone())
                }
                _ => None,
            })
            .unwrap_or_else(|| {
                let run = evidence.sealed.run.as_ref();
                run.filter(|run| {
                    run.run_id == assistant.run_id && run.completed_steps + 1 == assistant.step_id
                })
                .and_then(|run| run.step_mid.clone())
            }),
        Record::ToolReply(reply) => {
            results_mid(reply, evidence.ledger, evidence.sealed).map(str::to_owned)
        }
        _ => None,
    }
}

/// The id the receipt of the send that brought `input` names, when that send joined a running turn
/// and `input` is the first message it became. The receipt names no other message of the send.
fn receipt_mid(evidence: &Evidence<'_>, input: &Input) -> Option<String> {
    let accepted = input.receipt_seq?;
    let first = evidence.transcript.iter().find_map(|(_, _, record)| {
        let Record::Input(placed) = record else {
            return None;
        };
        (placed.run_id == input.run_id && placed.receipt_seq == Some(accepted)).then_some(placed)
    })?;
    if !std::ptr::eq(first, input) {
        return None;
    }
    evidence
        .ledger
        .iter()
        .find_map(|(seq, record)| match record {
            Record::Delivery(delivery) if *seq == accepted => {
                delivery.message.as_ref()?.mid.clone()
            }
            // A start that left the steer waiting lists it without an id.
            Record::StepStart(start) if start.run_id == input.run_id => {
                let mut steers = start.steers.iter();
                steers.find(|steer| steer.seq == accepted)?.mid.clone()
            }
            _ => None,
        })
}

/// New facts for the message `placed_by` places: its place and number, and what the kept records
/// say of who sent it. What only the lost record said stays absent.
fn rebuilt(
    evidence: &Evidence<'_>,
    conversation: &Conversation,
    placed_by: &Record,
    ordinal: u64,
    mid: String,
    tag_base: u64,
    on_contract: bool,
) -> crate::record::EntryFacts {
    let (run_id, own_time) = match placed_by {
        // An imported message belongs to no run.
        Record::Input(input) if input.placement == Placement::Imported => {
            (None, input.written_at_ms)
        }
        Record::Input(input) => (Some(&input.run_id), input.written_at_ms),
        Record::Assistant(assistant) => (Some(&assistant.run_id), assistant.written_at_ms),
        Record::ToolReply(reply) => (Some(&reply.run_id), reply.finished_at_ms),
        _ => unreachable!("only these records place a message"),
    };
    let run_id = run_id.filter(|run_id| !run_id.is_empty());
    // On the compaction contract a message is never older than the one before it, and always has
    // a time (`EntryFacts::written_at_ms`).
    let written_at_ms = if on_contract {
        own_time.max(newest_time_before(conversation, ordinal))
    } else {
        own_time
    };
    let render_tags =
        on_contract && run_id.is_some_and(|run_id| renders_tags(conversation, run_id));
    let mut facts = entry_facts(
        placed_by,
        ordinal,
        mid,
        written_at_ms,
        tag_base,
        render_tags,
    );
    facts.run_id = run_id.map(|run_id| run_id.as_str().into());
    facts.clean_reply = render_tags && matches!(placed_by, Record::Assistant(_));
    if let Record::Input(input) = placed_by {
        facts.notice = match input.placement {
            Placement::BudgetNudge | Placement::DamageNotice => Some(runner_notice()),
            _ => input.notice.clone(),
        }
        .filter(|_| on_contract)
        .map(Into::into);
        let (marks, send_id) = sent_as(evidence, input);
        facts.named_speaker = marks_name_speaker(marks);
        facts.kept_notice = marks_kept_notice(marks);
        facts.marks = marks.cloned().map(Into::into);
        facts.send_id = send_id;
    }
    facts
}

fn newest_time_before(conversation: &Conversation, ordinal: u64) -> Option<u64> {
    let before = ordinal.saturating_sub(conversation.window_start()) as usize;
    conversation
        .entries
        .iter()
        .take(before)
        .rev()
        .find_map(|entry| entry.facts.as_ref()?.written_at_ms)
}

/// The display marks of the send that brought `input`, and its id where a kept record has it.
fn sent_as<'a>(
    evidence: &Evidence<'a>,
    input: &Input,
) -> (Option<&'a serde_json::Value>, Option<String>) {
    let kept = |seq: u64| {
        let found = evidence.ledger.iter().find(|(at, _)| *at == seq);
        found.map(|(_, record)| record)
    };
    if input.placement == Placement::RunInput {
        let start = evidence
            .ledger
            .iter()
            .rev()
            .find_map(|(_, record)| match record {
                Record::RunStart(start) if start.run_id == input.run_id => Some(&**start),
                _ => None,
            })
            .or_else(|| {
                let run = evidence.sealed.run.as_ref();
                run.filter(|run| run.run_id == input.run_id)?.start.as_ref()
            });
        return start.map_or((None, None), |start| {
            (start.message_marks.as_ref(), start.send_id.clone())
        });
    }
    // A steer waited in the state the log started from, or its own record is kept.
    if let Some(waiting) = evidence.sealed.run.as_ref().and_then(|run| {
        run.pending_steers
            .iter()
            .find(|waiting| waiting.seq.is_some() && waiting.seq == input.receipt_seq)
    }) {
        return (waiting.message_marks.as_ref(), waiting.send_id.clone());
    }
    match input.receipt_seq.and_then(kept) {
        Some(Record::Steer(steer)) => {
            let receipt = steer.receipt.as_ref().map(|receipt| receipt.parse());
            let send_id = receipt.as_ref().and_then(|receipt| {
                let id = receipt.get("send_id")?.as_str()?;
                Some(id.to_owned())
            });
            (steer.message_marks.as_ref(), send_id)
        }
        Some(Record::Delivery(delivery)) => {
            let mut queued = evidence.sealed.queue.iter();
            let waiting = queued.find(|waiting| waiting.submission_id == delivery.submission_id);
            if let Some(waiting) = waiting {
                return (waiting.message_marks.as_ref(), waiting.send_id.clone());
            }
            evidence
                .ledger
                .iter()
                .find_map(|(_, record)| match record {
                    Record::QueuedSend(send) if send.submission_id == delivery.submission_id => {
                        // The caller of a send without an id of its own knows it by this one.
                        let send_id = send.send_id.as_ref().unwrap_or(&send.submission_id);
                        Some((send.message_marks.as_ref(), Some(send_id.clone())))
                    }
                    _ => None,
                })
                .unwrap_or_default()
        }
        _ => (None, None),
    }
}
