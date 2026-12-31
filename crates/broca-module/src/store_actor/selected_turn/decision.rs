use std::collections::{BTreeMap, BTreeSet};

use broca_core::admission::{selected_turn_identity_digest, SelectedTurnIdentityDigest};
use broca_protocol::{BindPrincipal, RunId, SubmissionId};
use broca_session_loop::queue::receipt_field;
use broca_session_loop::writer::Writer as _;
use broca_session_store::record::RunStart;
use cortexkit_role_llm_runner::head_selection::PlanModel;
use cortexkit_role_llm_runner::selected_turn::{selection_matches, Request};
use cortexkit_role_llm_runner::sender_succession::predecessor;
use serde_json::Value;

use super::{IdKind, QueuedSend, Record, SendOutcome, SessionBackend, StoreActor};
use crate::actor::run_id_of_queued;
use crate::store_status::replacement::{replacement_proven, same_sender, submission_sender};
use crate::store_status::{Reader, StatusError};

#[derive(Debug)]
pub(in crate::store_actor) enum Decision {
    Fresh(SelectedTurnIdentityDigest),
    Repeat(SendOutcome),
    Refused(Refusal),
    ContradictoryEvidence,
    ReadFault(ReadFault),
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::store_actor) enum Refusal {
    SendIdReuse(Reuse),
    ReplacedSendUnproven { send_id: String },
    SelectionChanged,
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::store_actor) enum Reuse {
    Delivery,
    Predecessor,
    RequestDiffers,
}

#[derive(Debug)]
pub(in crate::store_actor) enum ReadFault {
    Status(StatusError),
    SenderSuccession(String),
    Selection(String),
}

impl From<StatusError> for ReadFault {
    fn from(error: StatusError) -> Self {
        Self::Status(error)
    }
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// The caller checks access and permission to start an idle session, and syncs any pending
    /// writes before calling this read-only decision.
    /// Fresh is not a reservation: the writer must recheck immediately before acceptance, without
    /// letting another actor command change the session between the check and the write.
    pub(in crate::store_actor) async fn decide_selected_turn(
        &self,
        request: &Request,
        sender: &BindPrincipal,
    ) -> Decision {
        debug_assert!(!self.session.unsynced());
        self.read_selected_turn(request, sender)
            .await
            .unwrap_or_else(Decision::ReadFault)
    }

    /// Read the accepted choice for admission or immediately before starting a queued turn.
    pub(in crate::store_actor) fn check_selected_turn_choice(
        &self,
        model: &PlanModel,
    ) -> Result<bool, ReadFault> {
        let current = self.session_choice(None).map_err(ReadFault::Selection)?;
        Ok(selection_matches(model, current.as_ref()))
    }

    async fn read_selected_turn(
        &self,
        request: &Request,
        sender: &BindPrincipal,
    ) -> Result<Decision, ReadFault> {
        let digest = selected_turn_identity_digest(request);
        if let Some(decision) = self.check_new_selected_id(request, sender, &digest).await? {
            return Ok(decision);
        }
        let old_id = &request.replaces().send_id;
        if !replacement_proven(&self.session, sender, old_id, request.send_id()).await? {
            return Ok(Decision::Refused(Refusal::ReplacedSendUnproven {
                send_id: old_id.clone(),
            }));
        }
        if !self.check_selected_turn_choice(request.model())? {
            return Ok(Decision::Refused(Refusal::SelectionChanged));
        }
        Ok(Decision::Fresh(digest))
    }

    fn previous_selected_sender(
        &self,
        sender: &BindPrincipal,
    ) -> Result<Option<BindPrincipal>, ReadFault> {
        let BindPrincipal::Reserved { module_id } = sender else {
            return Ok(None);
        };
        let senders = broca_session_loop::plan::senders(self.session.operations(), &self.parts)
            .map_err(ReadFault::SenderSuccession)?;
        Ok(
            predecessor(&senders, module_id).map(|name| BindPrincipal::Reserved {
                module_id: name.into(),
            }),
        )
    }

    async fn check_new_selected_id(
        &self,
        request: &Request,
        sender: &BindPrincipal,
        digest: &SelectedTurnIdentityDigest,
    ) -> Result<Option<Decision>, ReadFault> {
        let previous = self.previous_selected_sender(sender)?;
        let send_id = request.send_id();
        let indexed = self
            .session
            .find_id(IdKind::SendId, send_id)
            .await
            .map_err(StatusError::from)?;
        let Some(evidence) = self.selected_id_evidence(send_id, &indexed).await? else {
            return Ok(Some(Decision::ContradictoryEvidence));
        };
        for namespace in previous.iter().chain(std::iter::once(sender)) {
            match evidence.in_namespace(namespace, request, digest) {
                Namespace::Unused => {}
                Namespace::Decided(decision) => return Ok(Some(decision)),
                Namespace::Exact(run) => {
                    let reader = Reader {
                        labels: Default::default(),
                        parts: &self.parts,
                        live: true,
                        settled: None,
                        session_name: &self.key.session,
                        live_step: None,
                    };
                    let outcome = reader
                        .recorded_send_outcome(&self.session, &run, send_id, false)
                        .await?;
                    return Ok(Some(match outcome {
                        None | Some(SendOutcome::Error(_)) => Decision::ContradictoryEvidence,
                        Some(receipt) => Decision::Repeat(receipt),
                    }));
                }
            }
        }
        Ok(None)
    }

    /// Resolve every keyed occurrence before assigning any to a namespace. A queue marker
    /// can identify records to check but cannot establish a selected use by itself.
    async fn selected_id_evidence<'a>(
        &self,
        send_id: &str,
        indexed: &'a [(u64, Record)],
    ) -> Result<Option<Evidence<'a>>, StatusError> {
        let mut ids: BTreeSet<_> = indexed
            .iter()
            .filter_map(|(_, record)| match record {
                Record::QueuedSend(send) => Some(send.submission_id.as_str()),
                Record::RunStart(start) if start.seeded != Some(true) => {
                    start.submission_id.as_deref()
                }
                _ => None,
            })
            .collect();
        let marked: Vec<_> = self
            .session
            .operations()
            .queue
            .iter()
            .filter(|p| {
                p.selected_turn == Some(true)
                    && (p.send_id.as_deref() == Some(send_id)
                        || ids.contains(p.submission_id.as_str()))
            })
            .collect();
        ids.extend(marked.iter().map(|p| p.submission_id.as_str()));
        let mut histories = BTreeMap::new();
        for id in ids {
            histories.insert(id, self.session.find_id(IdKind::SubmissionId, id).await?);
        }

        let mut evidence = Evidence::default();
        for (seq, record) in indexed {
            if let Record::QueuedSend(send) = record {
                let Some(occurrence) = queued_occurrence::<B>(
                    *seq,
                    send,
                    send_id,
                    &histories[send.submission_id.as_str()],
                )?
                else {
                    return Ok(None);
                };
                evidence.queued.push(occurrence);
            }
        }
        if marked.iter().any(|marker| {
            !evidence
                .queued
                .iter()
                .any(|q| q.send.submission_id == marker.submission_id && q.send.is_selected_turn())
        }) {
            return Ok(None);
        }

        for (seq, record) in indexed {
            match record {
                Record::RunStart(start) if start.seeded != Some(true) => {
                    if start.send_id.as_deref() != Some(send_id)
                        || !evidence.resolve_start(*seq, start, &histories)
                    {
                        return Ok(None);
                    }
                }
                Record::Steer(steer) => {
                    let receipt = steer
                        .receipt
                        .as_ref()
                        .map(broca_protocol::json::Json::parse);
                    let sender = receipt
                        .as_ref()
                        .and_then(|receipt| receipt.get("sent_by"))
                        .and_then(recorded_sender);
                    evidence.ordinary.push(sender);
                }
                _ => {}
            }
        }
        Ok(Some(evidence))
    }
}

struct QueuedOccurrence<'a> {
    seq: u64,
    send: &'a QueuedSend,
    sender: BindPrincipal,
    run: RunId,
    unique_submission: bool,
}

#[derive(Default)]
struct Evidence<'a> {
    queued: Vec<QueuedOccurrence<'a>>,
    // None means a Record::Steer had no recognized sent_by and conflicts in every namespace.
    ordinary: Vec<Option<BindPrincipal>>,
}

enum Namespace {
    Unused,
    Decided(Decision),
    Exact(RunId),
}

impl Evidence<'_> {
    fn resolve_start(
        &mut self,
        seq: u64,
        start: &RunStart,
        histories: &BTreeMap<&str, Vec<(u64, Record)>>,
    ) -> bool {
        let submission = start.submission_id.as_deref();
        let explicit = start
            .run_choices
            .as_ref()
            .and_then(|choices| choices.pointer("/record/sent_by"))
            .or(start.principal.as_ref());
        let mut links = self.queued.iter().filter(|q| {
            q.run.0 == start.run_id || submission == Some(q.send.submission_id.as_str())
        });
        if let Some(q) = links.next() {
            // A start may omit attribution only when its own keyed queue record supplies it.
            return links.next().is_none()
                && q.unique_submission
                && q.seq < seq
                && q.run.0 == start.run_id
                && submission == Some(q.send.submission_id.as_str())
                && q.send.send_id == start.send_id
                && explicit.is_none_or(|value| {
                    recorded_sender(value).is_some_and(|sender| same_sender(&sender, &q.sender))
                });
        }
        // A start that consumes a different keyed submission cannot stand for this key.
        if submission.is_some_and(|id| {
            histories[id].iter().any(
                |(_, record)| matches!(record, Record::QueuedSend(send) if send.submission_id == id),
            )
        }) {
            return false;
        }
        let Some(sender) = explicit.and_then(recorded_sender) else {
            return false;
        };
        self.ordinary.push(Some(sender));
        true
    }

    fn in_namespace(
        &self,
        sender: &BindPrincipal,
        request: &Request,
        digest: &SelectedTurnIdentityDigest,
    ) -> Namespace {
        let belongs = |recorded: &BindPrincipal| same_sender(recorded, sender);
        let reuse = |reason| Namespace::Decided(Decision::Refused(Refusal::SendIdReuse(reason)));
        if self.ordinary.iter().any(|s| s.as_ref().is_none_or(belongs))
            || self
                .queued
                .iter()
                .any(|q| !q.send.is_selected_turn() && belongs(&q.sender))
        {
            return reuse(Reuse::Delivery);
        }
        let mut selected = self
            .queued
            .iter()
            .filter(|q| q.send.is_selected_turn() && belongs(&q.sender));
        let Some(queued) = selected.next() else {
            return Namespace::Unused;
        };
        let contradictory = Namespace::Decided(Decision::ContradictoryEvidence);
        if selected.next().is_some() || !queued.unique_submission {
            return contradictory;
        }
        let stored = receipt_field(queued.send, "request_identity_digest");
        let Some(stored) = stored
            .as_ref()
            .and_then(Value::as_str)
            .filter(|stored| SelectedTurnIdentityDigest::is_valid(stored))
        else {
            return contradictory;
        };
        if queued.send.replaces_send_id.as_deref() != Some(&request.replaces().send_id) {
            return reuse(Reuse::Predecessor);
        }
        if stored != digest.as_str() {
            return reuse(Reuse::RequestDiffers);
        }
        Namespace::Exact(queued.run.clone())
    }
}

fn recorded_sender(value: &Value) -> Option<BindPrincipal> {
    let sender = serde_json::from_value(value.clone()).ok()?;
    matches!(
        sender,
        BindPrincipal::Direct | BindPrincipal::Reserved { .. }
    )
    .then_some(sender)
}

fn queued_occurrence<'a, B: SessionBackend>(
    seq: u64,
    send: &'a QueuedSend,
    send_id: &str,
    history: &[(u64, Record)],
) -> Result<Option<QueuedOccurrence<'a>>, StatusError> {
    let id = send.submission_id.as_str();
    let queued = history
        .iter()
        .filter(|(_, record)| matches!(record, Record::QueuedSend(q) if q.submission_id == id));
    if send.send_id.as_deref() != Some(send_id)
        || !queued.clone().any(|(at, record)| {
            *at == seq && matches!(record, Record::QueuedSend(q) if q.send_id == send.send_id)
        })
    {
        return Ok(None);
    }
    let unique_submission = queued.take(2).count() == 1;
    let scoped;
    let records = if unique_submission {
        history
    } else {
        // Attribute each occurrence separately so a resolved ordinary use still conflicts
        // before duplicate submissions are considered for a selected repeat.
        scoped = history
            .iter()
            .filter(|(at, record)| {
                *at == seq
                    || matches!(record, Record::DeliveryOrdered(order) if order.submission_id == id)
            })
            .cloned()
            .collect::<Vec<_>>();
        &scoped
    };
    let Some(sender) = submission_sender::<B>(id, records)? else {
        return Ok(None);
    };
    Ok(Some(QueuedOccurrence {
        seq,
        send,
        sender,
        run: run_id_of_queued(&SubmissionId(id.into())),
        unique_submission,
    }))
}
