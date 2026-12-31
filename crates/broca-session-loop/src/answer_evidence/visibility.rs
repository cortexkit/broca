use std::collections::{BTreeMap, HashMap};

use broca_core::compaction_v2::conditions::{check_plan_version, ViewPlanVersion};
use broca_records::record::StoredViewEdit;
use broca_session_store::record::{Record, ViewRef};
use broca_session_store::session::SessionError;
use cortexkit_compaction_view::render::{self, PlanItem};
use cortexkit_role_compaction::part::{Part, PartBody};
use cortexkit_role_compaction::read::{Entry, Role};
use cortexkit_role_compaction::view::{Edit, EditOp, View};

use super::{Candidate, Evidence, Query, Source};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Shown {
    Yes,
    No,
    Unknown,
}

#[derive(Default)]
pub(super) struct Views {
    accepted: BTreeMap<u64, (u64, String)>,
    applied: HashMap<u64, String>,
    pub(super) source_seq: Option<u64>,
}

impl Views {
    pub(super) fn visit(&mut self, seq: u64, record: &Record) {
        match record {
            // Sealing can copy a view at a later sequence. Its first record determines when it
            // could have affected the transcript and which view its deltas refer to.
            Record::View(view) => {
                self.accepted
                    .entry(view.version)
                    .or_insert_with(|| (seq, view.checksum.clone()));
            }
            Record::ViewApplied(view) => {
                self.applied
                    .entry(view.version)
                    .or_insert_with(|| view.checksum.clone());
            }
            _ => {}
        }
    }

    /// Checks the native entry or the particular ride, not text in a summary or another ride.
    pub(super) async fn shown(
        &self,
        session: &impl Evidence,
        source: &Source,
        candidate: &Candidate,
    ) -> Result<Shown, SessionError> {
        let Some(reference) = candidate.generated_under.as_deref() else {
            return Ok(Shown::Yes);
        };
        let Some(source_seq) = self.source_seq else {
            return Ok(Shown::Unknown);
        };
        if self
            .applied
            .get(&reference.version)
            .is_some_and(|checksum| *checksum != reference.checksum)
        {
            return Ok(Shown::Unknown);
        }
        let Some((seq, checksum)) = self.accepted.get(&reference.version) else {
            return self.inherited(session, source_seq, reference).await;
        };
        if *checksum != reference.checksum {
            return Ok(Shown::Unknown);
        }
        // A view's cut ends at a named entry, and its drops and replacements name existing
        // entries. A view accepted before the source entry existed couldn't hide it, nor can
        // a delta copy such an edit from that base.
        if *seq < source_seq {
            return Ok(Shown::Yes);
        }
        let Some(edits) = self
            .source_edits(session, reference.version, source_seq)
            .await?
        else {
            return Ok(Shown::Unknown);
        };
        plan_source(session, source, candidate.ordinal, edits).await
    }

    async fn inherited(
        &self,
        session: &impl Evidence,
        source_seq: u64,
        reference: &ViewRef,
    ) -> Result<Shown, SessionError> {
        // Accepted versions increase. A native reply naming an older version than this run's
        // first new view inherited it. A hole between recorded versions is not inheritance.
        if let Some((&first, _)) = self.accepted.first_key_value() {
            return Ok(if reference.version < first {
                Shown::Yes
            } else {
                Shown::Unknown
            });
        }
        // With no new view to bound its version, require the store's exact applied-view record.
        let Some(at) = session.read(Query::AppliedViewSeq).await?.number() else {
            return Ok(Shown::Unknown);
        };
        if at < source_seq
            && matches!(session.read(Query::Ledger(at)).await?.record(), Some(Record::View(view))
                if view.version == reference.version && view.checksum == reference.checksum)
        {
            return Ok(Shown::Yes);
        }
        Ok(Shown::Unknown)
    }

    async fn source_edits(
        &self,
        session: &impl Evidence,
        version: u64,
        source_seq: u64,
    ) -> Result<Option<Vec<Edit>>, SessionError> {
        let last = self.accepted[&version].0;
        let mut target = None;
        let mut resolved = Vec::new();
        let mut pending = Vec::new();
        // Walk only as far back as the named view's unresolved edit references. Slots still
        // unresolved at the source's placement inherit edits that could not affect it.
        for (&version, &(seq, ref checksum)) in self.accepted.range(..=version).rev() {
            if seq < source_seq || seq > last {
                continue;
            }
            let Some(Record::View(view)) = session.read(Query::Ledger(seq)).await?.record() else {
                return Ok(None);
            };
            if view.version != version || view.checksum != *checksum {
                return Ok(None);
            }
            let Ok(edits) = serde_json::from_value::<Vec<StoredViewEdit>>(view.edits.parse())
            else {
                return Ok(None);
            };
            if target.is_none() {
                target = Some((version, checksum, view.built_through, view.new_signed));
                pending.extend((0..edits.len()).map(|index| (index, index)));
                resolved.resize_with(edits.len(), || None);
            }
            let mut earlier = Vec::new();
            for (slot, index) in pending {
                match edits.get(index) {
                    Some(StoredViewEdit::Full { edit }) => match serde_json::from_str(edit.get()) {
                        Ok(edit) => resolved[slot] = Some(edit),
                        Err(_) => return Ok(None),
                    },
                    Some(StoredViewEdit::Previous { index }) => {
                        earlier.push((slot, *index as usize))
                    }
                    None => return Ok(None),
                }
            }
            pending = earlier;
            if pending.is_empty() {
                break;
            }
        }
        let Some((version, checksum, built_through, new_signed)) = target else {
            return Ok(None);
        };
        let edits = resolved.into_iter().flatten().collect();
        if pending.is_empty() {
            let rebuilt = View::seal_with_policy(version, edits, built_through, new_signed);
            return Ok((rebuilt.checksum == *checksum).then_some(rebuilt.edits));
        }
        Ok(Some(edits))
    }
}

async fn plan_source(
    session: &impl Evidence,
    source: &Source,
    reply_ordinal: u64,
    edits: Vec<Edit>,
) -> Result<Shown, SessionError> {
    let (mid, ordinal) = match source {
        Source::Entry { mid, ordinal } => (mid, *ordinal),
        Source::Ride(ride) => (&ride.mid, ride.ordinal),
    };
    let Some(stored) = session.read(Query::Entry(ordinal)).await?.entry() else {
        return Ok(Shown::Unknown);
    };
    let Ok(entry) = crate::entries::project(&stored) else {
        return Ok(Shown::Unknown);
    };
    if entry.ordinal != ordinal || entry.mid != *mid || ordinal >= reply_ordinal {
        return Ok(Shown::Unknown);
    }
    let ride_part = if let Source::Ride(ride) = source {
        let delivery = stored
            .state
            .delivered
            .iter()
            .filter(|delivery| delivery.part == ride.part)
            .nth(ride.index as usize);
        if delivery
            .and_then(|delivery| delivery.ride.as_ref())
            .is_none_or(|envelope| envelope.call_key != ride.call_key)
        {
            return Ok(Shown::Unknown);
        }
        Some((ride.part.to_string(), ride.index))
    } else {
        None
    };
    let mut entries = vec![entry];
    let mut relevant = Vec::new();
    for edit in edits {
        match &edit.op {
            EditOp::Drop { mid: target, .. } | EditOp::Replace { mid: target, .. } => {
                if target == mid {
                    relevant.push(edit);
                }
            }
            EditOp::Cut { through } => {
                if through != mid {
                    let Some(anchor) = session
                        .read(Query::Ordinal(through.clone()))
                        .await?
                        .number()
                    else {
                        return Ok(Shown::Unknown);
                    };
                    if anchor >= reply_ordinal {
                        return Ok(Shown::Unknown);
                    }
                    // The cut only needs the anchor's position. No part from another entry is
                    // used in the decision, and its payload may already have been released.
                    entries.push(Entry::new(anchor, through, Role::User, 0, Vec::new()));
                }
                relevant.push(edit);
            }
            EditOp::Insert { .. } => {}
            _ => return Ok(Shown::Unknown),
        }
    }
    let recorded = session
        .operations()
        .run
        .as_ref()
        .and_then(|run| run.start.as_ref())
        .and_then(|start| start.compaction_plan_version);
    let Some(recorded) = recorded.filter(|v| check_plan_version(*v).is_ok()) else {
        return Ok(Shown::Unknown);
    };
    // The full view already passed final-turn validation when accepted and applied. Represent
    // the omitted tail by a visible final turn so that check doesn't mistake this projection's
    // last entry for the request's last entry. Signed-reasoning policy does not edit inputs or
    // deliveries; use the versioned edit planner for this slice of the accepted view.
    entries.sort_unstable_by_key(|entry| entry.ordinal);
    entries.push(Entry::new(
        reply_ordinal,
        format!("{mid}:answer-check-final-turn"),
        Role::User,
        0,
        vec![Part::new(
            "0",
            PartBody::Text {
                text: "final turn".into(),
            },
        )],
    ));
    let version = ViewPlanVersion::of_run(Some(recorded));
    let Some(Ok(plan)) = render::plan_at(version.get(), &entries, &relevant) else {
        return Ok(Shown::Unknown);
    };
    let shown = plan.items.iter().any(|item| match item {
        PlanItem::Entry {
            mid: kept,
            ordinal: at,
            parts,
            ..
        } if kept == mid && *at == ordinal => ride_part.as_ref().is_none_or(|(id, index)| {
            parts
                .iter()
                .any(|part| part.id == *id && part.rides.iter().any(|ride| ride.index == *index))
        }),
        _ => false,
    });
    Ok(if shown { Shown::Yes } else { Shown::No })
}
