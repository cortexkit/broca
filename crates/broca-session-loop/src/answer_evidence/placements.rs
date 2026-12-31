use std::collections::{hash_map::Entry, BTreeMap, HashMap, HashSet};

use broca_protocol::{same_module, BindPrincipal, MessageMarks, Role};
use broca_session_store::idindex::IdKind;
use broca_session_store::record::{Input, Placement, Record};
use broca_session_store::session::SessionError;
use cortexkit_role_llm_runner::delivery_order::PlanSender;
use serde_json::Value;

use super::{
    interval::{Facts, PlacementEvidence},
    Evidence, Query, Reason,
};

#[derive(Debug, PartialEq, Eq)]
pub(super) struct AttestedEntry {
    pub mid: String,
    pub ordinal: u64,
    pub sender: String,
}

pub(super) type EntryDecision = (u64, Result<Option<AttestedEntry>, Reason>);

#[derive(Default)]
pub(super) struct Entries {
    opening: Option<Opening>,
    receipts: HashMap<u64, Receipt>,
    first_input: HashMap<u64, u64>,
    steer_mids: Vec<(u64, String)>,
    inputs: Vec<(u64, PlacedInput)>,
}

struct Opening {
    seq: u64,
    submission: Option<String>,
    fresh: bool,
    principal: Option<Value>,
    marks: Option<Value>,
}

enum Receipt {
    Steer {
        principal: Option<Value>,
        marks: Option<Value>,
    },
    Delivery {
        submission: String,
        mode: EntryMode,
        mid: Option<String>,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EntryMode {
    Steer,
    TurnSystem,
}

enum PlacedInput {
    Opening,
    Steer(Option<u64>),
    Delivery {
        receipt: Option<u64>,
        submission: Option<String>,
        mode: EntryMode,
    },
}

impl PlacedInput {
    fn new(input: &Input) -> Option<Self> {
        if input.message.role != Role::User && input.placement != Placement::DeliveredTurnSystem {
            return None;
        }
        match input.placement {
            Placement::RunInput => Some(Self::Opening),
            Placement::Steer => Some(Self::Steer(input.receipt_seq)),
            Placement::Delivered | Placement::DeliveredTurnSystem => Some(Self::Delivery {
                receipt: input.receipt_seq,
                submission: input.submission_id.clone(),
                mode: if input.placement == Placement::Delivered {
                    EntryMode::Steer
                } else {
                    EntryMode::TurnSystem
                },
            }),
            Placement::Imported
            | Placement::BudgetNudge
            | Placement::DamageNotice
            | Placement::AnswerCheck => None,
        }
    }
}

impl Entries {
    /// Projects only receipt evidence and input positions; no message bodies are kept.
    pub(super) fn observe(&mut self, run: &str, seq: u64, record: &Record) {
        match record {
            Record::RunStart(start) if start.run_id == run && self.opening.is_none() => {
                let fresh = start
                    .origin
                    .as_ref()
                    .and_then(|origin| origin.get("kind"))
                    .and_then(Value::as_str)
                    == Some("fresh");
                self.opening = Some(Opening {
                    seq,
                    submission: start.submission_id.clone(),
                    fresh,
                    principal: start
                        .run_choices
                        .as_ref()
                        .and_then(|choices| choices.pointer("/record/sent_by"))
                        .or(start.principal.as_ref())
                        .cloned(),
                    marks: start.message_marks.clone(),
                });
            }
            Record::Steer(steer) => {
                self.receipts.insert(
                    seq,
                    Receipt::Steer {
                        principal: steer
                            .receipt
                            .as_ref()
                            .and_then(|receipt| receipt.parse().get("sent_by").cloned()),
                        marks: steer.message_marks.clone(),
                    },
                );
            }
            Record::Delivery(delivery) if delivery.run_id == run => {
                let mode = match delivery.mode.as_str() {
                    "steer" => EntryMode::Steer,
                    "turn_system" => EntryMode::TurnSystem,
                    _ => return,
                };
                self.receipts.insert(
                    seq,
                    Receipt::Delivery {
                        submission: delivery.submission_id.clone(),
                        mode,
                        mid: delivery
                            .message
                            .as_ref()
                            .and_then(|message| message.mid.clone()),
                    },
                );
            }
            Record::StepStart(step) if step.run_id == run => {
                self.steer_mids.extend(
                    step.steers
                        .iter()
                        .filter_map(|steer| Some((steer.seq, steer.mid.clone()?))),
                );
            }
            Record::Input(input) => {
                if let Some(receipt) = input.receipt_seq {
                    self.first_input.entry(receipt).or_insert(seq);
                }
                if let Some(input) = PlacedInput::new(input) {
                    self.inputs.push((seq, input));
                }
            }
            _ => {}
        }
    }

    pub(super) async fn resolve(
        &self,
        session: &impl Evidence,
        ordinals: &BTreeMap<u64, PlacementEvidence>,
        queue: &mut QueueOccurrences,
    ) -> Result<Vec<EntryDecision>, SessionError> {
        let first_mid = |receipt: u64| {
            let first = self.first_input.get(&receipt)?;
            Some(ordinals.get(first)?.facts.as_ref()?.mid.as_str())
        };
        // A receipt names its first Input, not every copy it placed. A missing first fact
        // leaves nothing to compare; a known mismatch damages all copies of that receipt.
        let bad_steers: HashSet<_> = self
            .steer_mids
            .iter()
            .filter_map(|(receipt, mid)| {
                first_mid(*receipt)
                    .filter(|first| *first != mid)
                    .map(|_| *receipt)
            })
            .collect();
        let mut decisions = Vec::new();
        let receipt_before = |receipt: Option<u64>, input: u64| {
            let receipt = receipt.filter(|receipt| *receipt < input)?;
            Some((receipt, self.receipts.get(&receipt)?))
        };
        for &(seq, ref input) in &self.inputs {
            let Some((ordinal, facts)) = ordinals
                .get(&seq)
                .and_then(|placed| Some((placed.ordinal, placed.facts.as_ref()?)))
            else {
                decisions.push((seq, Err(Reason::PlacementFacts)));
                continue;
            };
            let acceptance = match input {
                PlacedInput::Opening => match &self.opening {
                    Some(opening) => opening.acceptance(session, queue).await?,
                    None => Err(Reason::PlacementFacts),
                },
                PlacedInput::Steer(receipt) => match receipt_before(*receipt, seq) {
                    Some((receipt, Receipt::Steer { principal, marks }))
                        if !bad_steers.contains(&receipt) =>
                    {
                        Ok(Acceptance {
                            marks: marks.as_ref(),
                            module: recorded_module(principal.as_ref()),
                        })
                    }
                    _ => Err(Reason::PlacementFacts),
                },
                PlacedInput::Delivery {
                    receipt,
                    submission,
                    mode,
                } => match receipt_before(*receipt, seq) {
                    Some((
                        receipt,
                        Receipt::Delivery {
                            submission: accepted,
                            mode: accepted_mode,
                            mid,
                        },
                    )) if mode == accepted_mode
                        && submission.as_ref().is_none_or(|id| id == accepted)
                        && mid
                            .as_deref()
                            .zip(first_mid(receipt))
                            .is_none_or(|(named, first)| named == first) =>
                    {
                        queue
                            .before(session, accepted, receipt)
                            .await?
                            .map(|send| Acceptance {
                                marks: send.marks.as_ref(),
                                module: recorded_module(send.entry_principal()),
                            })
                            .ok_or(Reason::QueueOccurrence)
                    }
                    _ => Err(Reason::PlacementFacts),
                },
            };
            decisions.push((
                seq,
                acceptance.and_then(|acceptance| acceptance.attest(ordinal, facts)),
            ));
        }
        Ok(decisions)
    }

    pub(super) async fn resolve_people(
        &self,
        session: &impl Evidence,
        ordinals: &BTreeMap<u64, PlacementEvidence>,
        queue: &mut QueueOccurrences,
        plan: &[PlanSender],
    ) -> Result<Vec<EntryDecision>, SessionError> {
        let mut decisions = self.resolve(session, ordinals, queue).await?;
        for (_, decision) in &mut decisions {
            if matches!(decision, Ok(Some(entry)) if !person_sender(&entry.sender, plan)) {
                *decision = Ok(None);
            }
        }
        Ok(decisions)
    }
}

struct Acceptance<'a> {
    marks: Option<&'a Value>,
    module: Result<Option<String>, Reason>,
}

impl Acceptance<'_> {
    fn attest(self, ordinal: u64, facts: &Facts) -> Result<Option<AttestedEntry>, Reason> {
        if self.marks != facts.marks.as_deref() {
            return Err(Reason::Marks);
        }
        if decode_marks(self.marks)?
            .as_ref()
            .is_some_and(marked_nonperson)
        {
            return Ok(None);
        }
        match (self.module?, facts.sender.as_deref()) {
            (None, None) => Ok(None),
            (Some(module), Some(sender)) if same_module(&module, sender) => {
                Ok(Some(AttestedEntry {
                    mid: facts.mid.clone(),
                    ordinal,
                    sender: sender.to_owned(),
                }))
            }
            _ => Err(Reason::Identity),
        }
    }
}

impl Opening {
    async fn acceptance<'q>(
        &'q self,
        session: &impl Evidence,
        queue: &'q mut QueueOccurrences,
    ) -> Result<Result<Acceptance<'q>, Reason>, SessionError> {
        let queued = match self.submission.as_deref() {
            Some(id) => match queue.before(session, id, self.seq).await? {
                Some(queued) => Some(queued),
                None => return Ok(Err(Reason::QueueOccurrence)),
            },
            None => None,
        };
        if !self.fresh {
            return Ok(Ok(Acceptance {
                marks: None,
                module: Ok(None),
            }));
        }
        let queued_module = recorded_module(queued.and_then(Queued::entry_principal));
        let module = queued_module.and_then(|module| match module {
            Some(_) => Ok(module),
            None => recorded_module(self.principal.as_ref()),
        });
        Ok(Ok(Acceptance {
            marks: self
                .marks
                .as_ref()
                .or_else(|| queued.and_then(|send| send.marks.as_ref())),
            module,
        }))
    }
}

pub(super) fn decode_marks(marks: Option<&Value>) -> Result<Option<MessageMarks>, Reason> {
    marks
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .map_err(|_| Reason::Marks)
}

pub(super) fn marked_nonperson(marks: &MessageMarks) -> bool {
    marks.notice || marks.speaks_for.is_some()
}

/// Match an attested module to a person in the end plan, across at most one succession link.
pub(super) fn person_sender(sender: &str, plan: &[PlanSender]) -> bool {
    let is_sender = |module: &str| same_module(sender, module);
    plan.iter().filter(|person| person.person).any(|person| {
        is_sender(&person.module) || person.succeeds.as_deref().is_some_and(is_sender)
    }) || plan
        .iter()
        .filter(|entry| is_sender(&entry.module))
        .filter_map(|entry| entry.succeeds.as_deref())
        .any(|predecessor| {
            plan.iter()
                .any(|person| person.person && same_module(predecessor, &person.module))
        })
}

pub(super) fn recorded_module(principal: Option<&Value>) -> Result<Option<String>, Reason> {
    match principal
        .cloned()
        .map(serde_json::from_value::<BindPrincipal>)
        .transpose()
    {
        Ok(Some(BindPrincipal::Reserved { module_id })) => Ok(Some(module_id)),
        Ok(None | Some(BindPrincipal::Direct | BindPrincipal::Unverified)) => Ok(None),
        // Unknown principal shapes are preserved by the store decoder for forward compatibility,
        // but cannot attest who placed a message.
        Ok(Some(BindPrincipal::Unknown(_))) | Err(_) => Err(Reason::Identity),
    }
}

#[derive(Default)]
pub(super) struct QueueOccurrences {
    // At most one index lookup per submission. Keep only the evidence at consuming positions.
    by_id: HashMap<String, HashMap<u64, Queued>>,
}

pub(super) struct Queued {
    pub send_id: Option<String>,
    pub receipt_sent_by: Option<Value>,
    pub receipt_principal: Option<Value>,
    pub marks: Option<Value>,
    pub order: Option<QueueOrder>,
}

pub(super) struct QueueOrder {
    pub sent_by: Option<Value>,
}

impl Queued {
    fn entry_principal(&self) -> Option<&Value> {
        self.receipt_sent_by
            .as_ref()
            .or(self.receipt_principal.as_ref())
    }
}

impl QueueOccurrences {
    pub(super) async fn before(
        &mut self,
        session: &impl Evidence,
        submission: &str,
        consumer: u64,
    ) -> Result<Option<&Queued>, SessionError> {
        let by_consumer = match self.by_id.entry(submission.into()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let indexed = session
                    .read(Query::Indexed {
                        kind: IdKind::SubmissionId,
                        id: submission.into(),
                    })
                    .await?
                    .records();
                let mut by_consumer = HashMap::new();
                let mut live = None;
                let mut ambiguous = false;
                let mut preceding_order: Option<(u64, QueueOrder)> = None;
                for (seq, record) in indexed {
                    // The index omits records of other ids and kinds. Check sequence adjacency,
                    // not adjacency in the lookup results, to bind the order to this occurrence.
                    let order = preceding_order
                        .take()
                        .filter(|(order_seq, _)| order_seq.checked_add(1) == Some(seq))
                        .map(|(_, order)| order);
                    match record {
                        Record::DeliveryOrdered(ordered) => {
                            preceding_order = Some((
                                seq,
                                QueueOrder {
                                    sent_by: ordered.sent_by,
                                },
                            ));
                        }
                        Record::QueuedSend(send) => {
                            ambiguous |= live.is_some();
                            let receipt =
                                send.receipt.as_ref().map(broca_protocol::json::Json::parse);
                            live = Some(Queued {
                                send_id: send.send_id,
                                receipt_sent_by: receipt
                                    .as_ref()
                                    .and_then(|receipt| receipt.get("sent_by").cloned()),
                                receipt_principal: receipt
                                    .as_ref()
                                    .and_then(|receipt| receipt.get("principal").cloned()),
                                marks: send.message_marks,
                                order,
                            });
                        }
                        Record::Delivery(_) | Record::RunStart(_) => {
                            if let Some(send) = live.take().filter(|_| !ambiguous) {
                                by_consumer.insert(seq, send);
                            }
                            ambiguous = false;
                        }
                        Record::Retraction(_) | Record::SendEnded(_) => {
                            live = None;
                            ambiguous = false;
                        }
                        _ => {}
                    }
                }
                entry.insert(by_consumer)
            }
        };
        Ok(by_consumer.get(&consumer))
    }
}
