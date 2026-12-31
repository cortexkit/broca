use broca_session_store::session::SessionError;
use cortexkit_role_llm_runner::delivery_order::PlanSender;

use placements::{Entries, QueueOccurrences};
use replies::Replies;
use rides::Rides;

pub use replies::Candidate;
pub use rides::RideSource;

mod interval;
mod placements;
mod read;
mod replies;
mod rides;
#[cfg(test)]
mod tests;
mod visibility;

pub use read::{Evidence, Query, Row};

#[derive(Debug)]
pub enum ReadError {
    WrongRun,
    MissingRunStart,
    Store(SessionError),
}

impl From<SessionError> for ReadError {
    fn from(error: SessionError) -> Self {
        Self::Store(error)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reason {
    OrdinalBase,
    PlacementFacts,
    QueueOccurrence,
    Marks,
    Identity,
    RideJoin,
    CallEvidence,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    Entry { mid: String, ordinal: u64 },
    Ride(RideSource),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    NoPerson,
    Proven {
        source: Source,
        candidates: Vec<Candidate>,
    },
    Unproven {
        reason: Reason,
    },
}

/// Finds the newest attested person placement and later successful replies in the named run.
/// Pass the decoded senders of the plan applied at the end of the run. The caller must separately
/// check whether each request could see the source.
pub async fn candidates(
    session: &impl Evidence,
    run_id: &str,
    tool: &str,
    plan: &[PlanSender],
) -> Result<Outcome, ReadError> {
    read_candidates(session, run_id, tool, plan, None).await
}

pub(crate) enum Checked {
    NoPerson,
    Unproven(Reason),
    Answered,
    Unknown,
    Unanswered,
}

pub(crate) async fn checked(
    session: &impl Evidence,
    run_id: &str,
    tool: &str,
    plan: &[PlanSender],
) -> Result<Checked, ReadError> {
    use visibility::Shown;

    let mut views = visibility::Views::default();
    let (source, candidates) =
        match read_candidates(session, run_id, tool, plan, Some(&mut views)).await? {
            Outcome::NoPerson => return Ok(Checked::NoPerson),
            Outcome::Unproven { reason } => return Ok(Checked::Unproven(reason)),
            Outcome::Proven { source, candidates } => (source, candidates),
        };
    let mut unknown = false;
    for candidate in candidates.iter().rev() {
        match views.shown(session, &source, candidate).await? {
            Shown::Yes => return Ok(Checked::Answered),
            Shown::No => {}
            Shown::Unknown => unknown = true,
        }
    }
    Ok(if unknown {
        Checked::Unknown
    } else {
        Checked::Unanswered
    })
}

async fn read_candidates(
    session: &impl Evidence,
    run_id: &str,
    tool: &str,
    plan: &[PlanSender],
    mut views: Option<&mut visibility::Views>,
) -> Result<Outcome, ReadError> {
    let mut entries = Entries::default();
    let mut replies = Replies::new(run_id, tool);
    let mut rides = Rides::new(
        run_id,
        session.conversation().appends_in_conversation,
        session.conversation().joined_through,
    );
    let ordinals = match interval::read(session, run_id, |seq, record, ordinal| {
        entries.observe(run_id, seq, record);
        replies.visit(seq, record);
        rides.visit(seq, record, ordinal);
        if let Some(views) = views.as_deref_mut() {
            views.visit(seq, record);
        }
    })
    .await?
    {
        Ok(ordinals) => ordinals,
        Err(reason) => return Ok(Outcome::Unproven { reason }),
    };

    let mut queue = QueueOccurrences::default();
    let entries = entries
        .resolve_people(session, &ordinals, &mut queue, plan)
        .await?;
    let rides = rides
        .resolve_people(session, &ordinals, &mut queue, &replies, plan)
        .await?;
    let placements = entries
        .into_iter()
        .map(|(seq, row)| {
            (
                seq,
                row.map(|entry| {
                    entry.map(|entry| Source::Entry {
                        mid: entry.mid,
                        ordinal: entry.ordinal,
                    })
                }),
            )
        })
        .chain(
            rides
                .into_iter()
                .map(|(seq, row)| (seq, row.map(|ride| ride.map(Source::Ride)))),
        );

    let mut newest = None;
    let mut doubts = Vec::new();
    for (seq, row) in placements {
        match row {
            Ok(Some(source)) if newest.as_ref().is_none_or(|(latest, _)| seq > *latest) => {
                newest = Some((seq, source));
            }
            Err(reason) => doubts.push((seq, reason)),
            _ => {}
        }
    }
    let mut candidates = Vec::new();
    if let Some((seq, source)) = &newest {
        if let Some(views) = views {
            views.source_seq = match source {
                Source::Entry { .. } => Some(*seq),
                // Edits name the assistant entry that issued the tool call. That entry can
                // predate the text delivered with its result, so check from its placement.
                Source::Ride(ride) => ordinals.iter().find_map(|(&seq, placement)| {
                    (placement.ordinal == ride.ordinal
                        && placement
                            .facts
                            .as_ref()
                            .is_some_and(|facts| facts.mid == ride.mid))
                    .then_some(seq)
                }),
            };
        }
        for (seq, row) in replies.after(*seq, &ordinals) {
            match row {
                Ok(candidate) => candidates.push(candidate),
                Err(reason) => doubts.push((seq, reason)),
            }
        }
    }
    if let Some(reason) = Reason::first_surviving(doubts, newest.as_ref().map(|(seq, _)| *seq)) {
        return Ok(Outcome::Unproven { reason });
    }
    Ok(match newest {
        Some((_, source)) => Outcome::Proven { source, candidates },
        None => Outcome::NoPerson,
    })
}

impl Reason {
    fn first_surviving(
        doubts: impl IntoIterator<Item = (u64, Self)>,
        newest_person: Option<u64>,
    ) -> Option<Self> {
        doubts
            .into_iter()
            .filter(|&(seq, reason)| {
                reason == Self::OrdinalBase || newest_person.is_none_or(|person| seq >= person)
            })
            .min_by_key(|&(seq, reason)| (reason != Self::OrdinalBase, seq, reason))
            .map(|(_, reason)| reason)
    }
}
