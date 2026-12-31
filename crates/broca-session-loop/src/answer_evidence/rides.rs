use std::collections::{BTreeMap, HashMap};

use broca_protocol::{ContentBlock, ToolCallId};
use broca_session_store::record::{DeliveredMessage, Placement, Record};
use broca_session_store::session::SessionError;
use cortexkit_role_llm_runner::delivery_order::PlanSender;
use serde_json::Value;

use super::interval::PlacementEvidence;
use super::placements::QueueOccurrences;
use super::placements::{decode_marks, marked_nonperson, person_sender, recorded_module, Queued};
use super::replies::Replies;
use super::{Evidence, Reason};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RideSource {
    pub mid: String,
    pub ordinal: u64,
    pub part: u32,
    pub index: u64,
    pub call_key: String,
    pub submission_id: String,
}

pub(super) type RideDecision = (u64, Result<Option<RideSource>, Reason>);

pub(super) struct Rides<'a> {
    run: &'a str,
    appends_in_conversation: bool,
    joined_through: Option<u64>,
    last_results_ordinal: Option<u64>,
    pending: Option<Pending>,
    carriers: HashMap<ToolCallId, Carrier>,
    preceding: Option<Envelope>,
    deliveries: Vec<(u64, Ride)>,
    orphans: Vec<u64>,
}

struct Pending {
    assistant_seq: u64,
    parts: HashMap<ToolCallId, u32>,
}

#[derive(Clone, Copy)]
struct Carrier {
    assistant_seq: u64,
    results_seq: u64,
    part: u32,
    next_index: u64,
}

struct Envelope {
    seq: u64,
    id: ToolCallId,
    call_key: String,
    sender: String,
    send_id: Option<String>,
    speaks_for: Option<Value>,
    carrier: Option<Carrier>,
}

struct Ride {
    submission: String,
    id: Option<ToolCallId>,
    message: Option<DeliveredMessage>,
    envelope: Option<Envelope>,
}

impl<'a> Rides<'a> {
    pub(super) fn new(
        run: &'a str,
        appends_in_conversation: bool,
        joined_through: Option<u64>,
    ) -> Self {
        Self {
            run,
            appends_in_conversation,
            joined_through,
            last_results_ordinal: None,
            pending: None,
            carriers: HashMap::new(),
            preceding: None,
            deliveries: Vec::new(),
            orphans: Vec::new(),
        }
    }

    pub(super) fn visit(&mut self, seq: u64, record: &Record, ordinal: Option<u64>) {
        match record {
            Record::Input(input) if input.placement == Placement::RunInput => {
                self.pending = None;
            }
            Record::Assistant(assistant) if assistant.run_id == self.run => {
                let mut parts = HashMap::new();
                if assistant.budget_finalize != Some(true) {
                    for (part, block) in assistant.message.content.iter().enumerate() {
                        if let ContentBlock::ToolCall(call) = block {
                            parts
                                .entry(call.tool_call_id.clone())
                                .or_insert(part as u32);
                        }
                    }
                }
                self.pending = (!parts.is_empty()).then_some(Pending {
                    assistant_seq: seq,
                    parts,
                });
            }
            // The interval reader emits a results ordinal only on the reply that places the turn.
            Record::ToolReply(_) if ordinal.is_some() => {
                self.last_results_ordinal = ordinal;
                if let Some(pending) = self.pending.take() {
                    for (id, part) in pending.parts {
                        self.carriers.insert(
                            id,
                            Carrier {
                                assistant_seq: pending.assistant_seq,
                                results_seq: seq,
                                part,
                                next_index: 0,
                            },
                        );
                    }
                }
            }
            Record::ResultAppend(append) if append.run_id == self.run => {
                if let Some(orphan) = self.preceding.take() {
                    self.orphans.push(orphan.seq);
                }
                // Joined text does not occupy a delivered slot. If a legacy session enrolled in
                // the compaction contract, only results through `joined_through` can join text.
                let joins_text = self.appends_in_conversation
                    && self.joined_through.is_none_or(|through| {
                        self.last_results_ordinal
                            .is_some_and(|ordinal| ordinal <= through)
                    });
                let carrier = if append.ride.is_some() || !joins_text {
                    self.carriers.get_mut(&append.tool_call_id).map(|carrier| {
                        let at = *carrier;
                        carrier.next_index += 1;
                        at
                    })
                } else {
                    None
                };
                self.preceding = append.ride.as_ref().map(|ride| Envelope {
                    seq,
                    id: append.tool_call_id.clone(),
                    call_key: ride.call_key.clone(),
                    sender: ride.sender.clone(),
                    send_id: append.send_id.clone(),
                    speaks_for: ride.speaks_for.clone(),
                    carrier,
                });
            }
            Record::Delivery(delivery)
                if delivery.run_id == self.run && delivery.mode == "tool_result" =>
            {
                self.deliveries.push((
                    seq,
                    Ride {
                        submission: delivery.submission_id.clone(),
                        id: delivery.tool_call_id.clone(),
                        message: delivery.message.clone(),
                        envelope: self.preceding.take(),
                    },
                ));
            }
            _ => {}
        }
    }

    pub(super) async fn resolve_people(
        &self,
        session: &impl Evidence,
        ordinals: &BTreeMap<u64, PlacementEvidence>,
        queue: &mut QueueOccurrences,
        replies: &Replies<'_>,
        plan: &[PlanSender],
    ) -> Result<Vec<RideDecision>, SessionError> {
        let mut decisions = Vec::new();
        for (seq, ride) in &self.deliveries {
            let queued = queue.before(session, &ride.submission, *seq).await?;
            decisions.push((*seq, ride.attest(queued, ordinals, replies, plan)));
        }
        decisions.extend(
            self.orphans
                .iter()
                .copied()
                .chain(self.preceding.iter().map(|envelope| envelope.seq))
                .map(|seq| (seq, Err(Reason::RideJoin))),
        );
        decisions.sort_unstable_by_key(|(seq, _)| *seq);
        Ok(decisions)
    }
}

impl Ride {
    fn attest(
        &self,
        queued: Option<&Queued>,
        ordinals: &BTreeMap<u64, PlacementEvidence>,
        replies: &Replies<'_>,
        plan: &[PlanSender],
    ) -> Result<Option<RideSource>, Reason> {
        let carrier_envelope = self.envelope.as_ref().filter(|envelope| {
            self.id.as_ref() == Some(&envelope.id)
                && queued.is_none_or(|queued| {
                    envelope.send_id.as_deref()
                        == Some(queued.send_id.as_deref().unwrap_or(&self.submission))
                })
        });
        let mid = self
            .message
            .as_ref()
            .and_then(|message| message.mid.as_deref());
        let placement = carrier_envelope
            .and_then(|envelope| envelope.carrier)
            .map(|carrier| {
                let assistant = ordinals
                    .get(&carrier.assistant_seq)
                    .ok_or(Reason::PlacementFacts)?;
                let facts = assistant.facts.as_ref().ok_or(Reason::PlacementFacts)?;
                let results_mid = mid
                    .map(|_| {
                        ordinals
                            .get(&carrier.results_seq)
                            .and_then(|results| results.facts.as_ref())
                            .map(|facts| facts.mid.as_str())
                            .ok_or(Reason::PlacementFacts)
                    })
                    .transpose()?;
                Ok((assistant.ordinal, &facts.mid, results_mid))
            })
            .transpose()?;

        let queued = queued.ok_or(Reason::QueueOccurrence)?;
        let order = queued.order.as_ref().ok_or(Reason::QueueOccurrence)?;
        let marks = decode_marks(queued.marks.as_ref())?;
        // A bad principal cannot establish ownership of the envelope. Defer that failure
        // until after checking whether the occurrence's own marks exclude the ride.
        let sender = recorded_module(
            queued
                .receipt_sent_by
                .as_ref()
                .or(order.sent_by.as_ref())
                .or(queued.receipt_principal.as_ref()),
        );
        let own_envelope = carrier_envelope.filter(|envelope| {
            sender
                .as_ref()
                .is_ok_and(|sender| sender.as_deref().unwrap_or("broca") == envelope.sender)
                && self
                    .message
                    .as_ref()
                    .and_then(|message| message.call_key.as_deref())
                    .is_none_or(|key| key == envelope.call_key)
                && envelope.carrier.is_some_and(|carrier| {
                    replies.has_call_key(
                        carrier.assistant_seq,
                        envelope.seq,
                        &envelope.id,
                        &envelope.call_key,
                    )
                })
        });
        if own_envelope.is_some_and(|envelope| {
            queued
                .marks
                .as_ref()
                .and_then(|marks| marks.get("speaks_for"))
                != envelope.speaks_for.as_ref()
        }) {
            return Err(Reason::Marks);
        }
        if marks.as_ref().is_some_and(marked_nonperson) {
            return Ok(None);
        }

        let sender = sender?;
        let envelope = own_envelope.ok_or(Reason::RideJoin)?;
        let carrier = envelope.carrier.ok_or(Reason::RideJoin)?;
        let (ordinal, assistant_mid, results_mid) = placement.ok_or(Reason::RideJoin)?;
        if mid != results_mid {
            return Err(Reason::RideJoin);
        }
        Ok(sender
            .filter(|sender| person_sender(sender, plan))
            .map(|_| RideSource {
                mid: assistant_mid.clone(),
                ordinal,
                part: carrier.part,
                index: carrier.next_index,
                call_key: envelope.call_key.clone(),
                submission_id: self.submission.clone(),
            }))
    }
}
