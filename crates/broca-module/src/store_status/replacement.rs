//! Proof that a sender's earlier queued message ended without being delivered.

use std::collections::BTreeSet;

use broca_protocol::{json::Json, BindPrincipal, RunId, SubmissionId};
use broca_records::record::{QueuedAdmissionFailure, SendEndReason};
use broca_session_store::record::Retraction;

use super::{
    decode, end_reason, principal_of, IdKind, Record, SendLookup, Session, SessionBackend,
    StatusError, StatusSource, Value,
};

#[cfg(test)]
mod decision_tests;
#[cfg(test)]
mod session_tests;

/// Read from the actor's current session, including history already sealed into segments.
pub(crate) async fn replacement_proven<B: SessionBackend>(
    session: &Session<B>,
    sender: &broca_protocol::BindPrincipal,
    old_id: &str,
    new_id: &str,
) -> Result<bool, StatusError> {
    if old_id.is_empty() || new_id.is_empty() || old_id == new_id {
        return Ok(false);
    }
    let source = StatusSource::session(session);
    let send_records = source.find_id(IdKind::SendId, old_id).await?;
    let mut submissions = Vec::new();
    for id in queued_ids(&send_records, old_id) {
        let records = source.find_id(IdKind::SubmissionId, id).await?;
        let mut submission = Submission::new::<B>(id, records)?;
        // A different sender's run cannot settle this send, even when they share the send id.
        if submission.belongs_to(sender) {
            submission.run_records = source.find_id(IdKind::RunId, &submission.run.0).await?;
            submission.bound = source.operations().bound_send(id).is_some();
        }
        submissions.push(submission);
    }
    decide(sender, old_id, &send_records, &submissions)
}

fn queued_ids<'a>(send_records: &'a [(u64, Record)], old_id: &str) -> BTreeSet<&'a str> {
    send_records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::QueuedSend(queued) if queued.send_id.as_deref() == Some(old_id) => {
                Some(queued.submission_id.as_str())
            }
            _ => None,
        })
        .collect()
}

struct Submission<'a> {
    id: &'a str,
    records: Vec<(u64, Record)>,
    sender: Option<BindPrincipal>,
    run: RunId,
    run_records: Vec<(u64, Record)>,
    bound: bool,
}

impl<'a> Submission<'a> {
    fn new<B: SessionBackend>(
        id: &'a str,
        records: Vec<(u64, Record)>,
    ) -> Result<Self, StatusError> {
        let sender = submission_sender::<B>(id, &records)?;
        Ok(Self {
            id,
            records,
            sender,
            run: crate::actor::run_id_of_queued(&SubmissionId(id.to_owned())),
            run_records: Vec::new(),
            bound: false,
        })
    }

    fn belongs_to(&self, sender: &BindPrincipal) -> bool {
        self.sender
            .as_ref()
            .is_some_and(|recorded| same_sender(recorded, sender))
    }
}

pub(crate) fn submission_sender<B: SessionBackend>(
    id: &str,
    records: &[(u64, Record)],
) -> Result<Option<BindPrincipal>, StatusError> {
    let Some(sender) = known_sender(SendLookup::<B>::submission_sender(records, id))? else {
        return Ok(None);
    };
    for (_, record) in records {
        // Writers omit sent_by when absent. An explicit but unrecognizable value must not be
        // replaced by the running principal or by the other record's sender attribution.
        let sent_by = match record {
            Record::QueuedSend(send) if send.submission_id == id => send
                .receipt
                .as_ref()
                .map(Json::parse)
                .and_then(|receipt| receipt.get("sent_by").cloned()),
            Record::DeliveryOrdered(order) if order.submission_id == id => order.sent_by.clone(),
            _ => continue,
        };
        if let Some(sent_by) = sent_by {
            let recorded = known_sender(principal_of(Some(&sent_by)))?;
            if recorded.as_ref().is_none_or(|p| !same_sender(p, &sender)) {
                return Ok(None);
            }
        }
    }
    Ok(Some(sender))
}

fn decide(
    sender: &BindPrincipal,
    old_id: &str,
    send_records: &[(u64, Record)],
    submissions: &[Submission<'_>],
) -> Result<bool, StatusError> {
    let mut matching = None;
    for submission in submissions {
        if submission.sender.is_none()
            || (submission.belongs_to(sender) && matching.replace(submission).is_some())
        {
            return Ok(false);
        }
    }
    let Some(submission) = matching else {
        return Ok(false);
    };
    if submission.run.0.is_empty()
        || submission.bound
        || submission.run_records.iter().any(|(_, record)| {
            matches!(record, Record::RunStart(start) if start.run_id == submission.run.0)
        })
    {
        return Ok(false);
    }

    let mut queued_seq = None;
    for (seq, record) in send_records {
        match record {
            Record::QueuedSend(send) if send.submission_id == submission.id => {
                if send.send_id.as_deref() != Some(old_id) || queued_seq.replace(*seq).is_some() {
                    return Ok(false);
                }
            }
            Record::RunStart(start)
                if start.send_id.as_deref() == Some(old_id) && start.seeded != Some(true) =>
            {
                let sent_by = start
                    .run_choices
                    .as_ref()
                    .and_then(|choices| choices.pointer("/record/sent_by"));
                let recorded = known_sender(principal_of(sent_by.or(start.principal.as_ref())))?;
                if recorded.as_ref().is_none_or(|p| same_sender(p, sender)) {
                    return Ok(false);
                }
            }
            Record::Steer(steer) => {
                // Unlike a queued receipt, a steer needs an explicit sent_by to rule it out.
                let receipt = steer.receipt.as_ref().map(Json::parse);
                let recorded = known_sender(principal_of(
                    receipt.as_ref().and_then(|value| value.get("sent_by")),
                ))?;
                if receipt.as_ref().and_then(|v| v["send_id"].as_str()) != Some(old_id)
                    || recorded.as_ref().is_none_or(|p| same_sender(p, sender))
                {
                    return Ok(false);
                }
            }
            _ => {}
        }
    }

    let mut queued = false;
    let mut terminal_seq = None;
    for (seq, record) in &submission.records {
        let refusal = match record {
            Record::QueuedSend(send) if send.submission_id == submission.id => {
                // The two index reads must name the same queued record, and it must have a receipt.
                if queued
                    || Some(*seq) != queued_seq
                    || send.send_id.as_deref() != Some(old_id)
                    || !send.receipt.as_ref().is_some_and(Json::is_object)
                {
                    return Ok(false);
                }
                queued = true;
                continue;
            }
            Record::RunStart(start)
                if start.run_id == submission.run.0
                    || start.submission_id.as_deref() == Some(submission.id) =>
            {
                return Ok(false);
            }
            Record::Delivery(delivery) if delivery.submission_id == submission.id => {
                return Ok(false);
            }
            Record::Retraction(retraction) if retraction.submission_id == submission.id => {
                retraction_refuses(retraction, &submission.run)?
            }
            Record::SendEnded(ended) if ended.submission_id == submission.id => {
                reason_refuses(ended.reason.as_ref())?
            }
            _ => continue,
        };
        if terminal_seq.replace(*seq).is_some() || !refusal {
            return Ok(false);
        }
    }
    Ok(queued
        && matches!((queued_seq, terminal_seq), (Some(queued), Some(ended)) if queued < ended))
}

fn retraction_refuses(retraction: &Retraction, run: &RunId) -> Result<bool, StatusError> {
    if let Some(failure) = &retraction.failure {
        let failure = decoded(decode::<QueuedAdmissionFailure>(
            failure,
            "a queued admission failure",
        ))?;
        if failure.is_none_or(|failure| &failure.run_id != run) {
            return Ok(false);
        }
    }
    match &retraction.ended {
        Some(ended) => reason_refuses(Some(&ended.reason)),
        None => Ok(retraction.failure.is_some()),
    }
}

fn reason_refuses(reason: Option<&Value>) -> Result<bool, StatusError> {
    let Some(reason) = reason else {
        return Ok(false);
    };
    Ok(match decoded(end_reason(reason))? {
        Some(
            SendEndReason::CatalogWithdrawn
            | SendEndReason::RoutingRefused
            | SendEndReason::StartRefused
            | SendEndReason::SpendLimitReached
            | SendEndReason::CredentialVaultUnavailable
            | SendEndReason::SelectionChanged,
        ) => true,
        Some(
            SendEndReason::Expired
            | SendEndReason::Superseded { .. }
            | SendEndReason::DeliveryUnknown,
        )
        | None => false,
    })
}

fn decoded<T>(read: Result<T, StatusError>) -> Result<Option<T>, StatusError> {
    match read {
        Ok(value) => Ok(Some(value)),
        Err(StatusError::Damaged(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

fn known_sender(
    read: Result<Option<BindPrincipal>, StatusError>,
) -> Result<Option<BindPrincipal>, StatusError> {
    // Unknown and unverified values are not identities, even when both sides record the same value.
    Ok(decoded(read)?.flatten().filter(|sender| {
        matches!(
            sender,
            BindPrincipal::Reserved { .. } | BindPrincipal::Direct
        )
    }))
}

pub(crate) fn same_sender(a: &BindPrincipal, b: &BindPrincipal) -> bool {
    // BindPrincipal's usual equality treats both names of a renamed module as the same caller.
    match (a, b) {
        (BindPrincipal::Reserved { module_id: a }, BindPrincipal::Reserved { module_id: b }) => {
            a == b
        }
        (BindPrincipal::Direct, BindPrincipal::Direct) => true,
        _ => false,
    }
}
