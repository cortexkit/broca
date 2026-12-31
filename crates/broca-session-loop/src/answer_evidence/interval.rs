use std::collections::{BTreeMap, HashMap};

use broca_protocol::{ContentBlock, ToolCallId};
use broca_session_store::idindex::IdKind;
use broca_session_store::interned::{Interned, SharedJson};
use broca_session_store::record::{Placement, Record, ViewRef};
use broca_session_store::session::SessionError;

use super::{Evidence, Query, ReadError, Reason};

const PAGE: u64 = 128;

#[derive(Debug, PartialEq)]
pub(super) struct Facts {
    pub mid: String,
    pub sender: Option<Interned<str>>,
    pub marks: Option<SharedJson>,
    pub native: bool,
    pub generated_under: Option<Interned<ViewRef>>,
}

#[derive(Debug, PartialEq)]
pub(super) struct PlacementEvidence {
    pub ordinal: u64,
    pub facts: Option<Facts>,
}

// The sequence key is the Input, the Assistant (even while reserved), or the ToolReply
// that placed the results message. Only the first facts after that record can attest it.
type Ordinals = BTreeMap<u64, PlacementEvidence>;

pub(super) fn select_start(records: Vec<(u64, Record)>) -> Result<u64, ReadError> {
    records
        .into_iter()
        .find_map(|(seq, record)| matches!(record, Record::RunStart(_)).then_some(seq))
        .ok_or(ReadError::MissingRunStart)
}

/// Visits records only during the ordinal projection pass. The visitor borrows one record at a
/// time so any other evidence can be collected in stored order without saving pages or reading
/// the interval again. If the ordinal base is inconsistent, discard the projection.
pub(super) async fn read(
    session: &impl Evidence,
    run_id: &str,
    mut visit: impl FnMut(u64, &Record, Option<u64>),
) -> Result<Result<Ordinals, Reason>, ReadError> {
    let end = session.next_seq().saturating_sub(1);
    if session
        .operations()
        .run
        .as_ref()
        .map(|run| run.run_id.as_str())
        != Some(run_id)
    {
        return Err(ReadError::WrongRun);
    }
    let start = select_start(
        session
            .read(Query::Indexed {
                kind: IdKind::RunId,
                id: run_id.into(),
            })
            .await?
            .records(),
    )?;
    let conversation = session.conversation();
    let episode = conversation
        .episodes
        .iter()
        .chain(&conversation.sealed_episodes)
        .find(|episode| episode.run_id == run_id);
    let base = match episode {
        Some(episode) => episode.start.checked_sub(1),
        None => {
            let mut count = PlacementCount::default();
            walk(session, start, end, |_, record| {
                count.apply(record);
            })
            .await?;
            conversation.placed.checked_sub(count.placed)
        }
    };
    let Some(base) = base else {
        return Ok(Err(Reason::OrdinalBase));
    };

    let mut count = PlacementCount::default();
    let mut ordinals = Ordinals::new();
    let mut awaiting_facts = HashMap::new();
    walk(session, start, end, |seq, record| {
        let ordinal = count
            .apply(record)
            .and_then(|offset| base.checked_add(offset));
        if let Some(ordinal) = ordinal {
            ordinals.insert(
                seq,
                PlacementEvidence {
                    ordinal,
                    facts: None,
                },
            );
            awaiting_facts.insert(ordinal, seq);
        }
        if let Record::EntryFacts(facts) = record {
            // Consume even a mis-stamped first copy; a restatement cannot repair it.
            if let Some(placement) = awaiting_facts
                .remove(&facts.ordinal)
                .filter(|_| facts.run_id.as_deref() == Some(run_id))
            {
                let placement = ordinals.get_mut(&placement).expect("tracked placement");
                placement.facts = Some(Facts {
                    mid: facts.mid.clone(),
                    sender: facts.sender.clone(),
                    marks: facts.marks.clone(),
                    native: facts.native,
                    generated_under: facts.generated_under.clone(),
                });
            }
        }
        visit(seq, record, ordinal);
    })
    .await?;

    Ok(
        if base.checked_add(count.placed) == Some(conversation.placed) {
            Ok(ordinals)
        } else {
            Err(Reason::OrdinalBase)
        },
    )
}

async fn walk(
    session: &impl Evidence,
    start: u64,
    end: u64,
    mut visit: impl FnMut(u64, &Record),
) -> Result<(), SessionError> {
    let mut first = start;
    while first <= end {
        let last = first.saturating_add(PAGE - 1).min(end);
        for (seq, record) in session.read(Query::Page { first, last }).await?.records() {
            visit(seq, &record);
        }
        if last == end {
            break;
        }
        first = last + 1;
    }
    Ok(())
}

#[derive(Default)]
struct PlacementCount {
    placed: u64,
    pending: HashMap<ToolCallId, usize>,
}

impl PlacementCount {
    fn apply(&mut self, record: &Record) -> Option<u64> {
        match record {
            Record::Input(input) => {
                if input.placement == Placement::RunInput {
                    // The conversation can abandon an open turn when a run starts again.
                    self.pending.clear();
                }
                self.placed += 1;
                Some(self.placed)
            }
            Record::Assistant(assistant) => {
                if assistant.budget_finalize != Some(true) {
                    for block in &assistant.message.content {
                        if let ContentBlock::ToolCall(call) = block {
                            *self.pending.entry(call.tool_call_id.clone()).or_default() += 1;
                        }
                    }
                }
                // With calls, this ordinal is reserved until the last reply places the assistant
                // and tool-results messages together.
                let ordinal = self.placed + 1;
                if self.pending.is_empty() {
                    self.placed = ordinal;
                }
                Some(ordinal)
            }
            Record::ToolReply(reply) => {
                let id = &reply.result.tool_call_id;
                let left = self.pending.get_mut(id)?;
                *left -= 1;
                if *left == 0 {
                    self.pending.remove(id);
                }
                if !self.pending.is_empty() {
                    return None;
                }
                self.placed += 2;
                Some(self.placed)
            }
            _ => None,
        }
    }
}
