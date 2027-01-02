//! Keyed retries of sends on a session in the session store: one that started a run is answered
//! from that run's records, and one that never started a run of its own (a steer, and a queued
//! send since withdrawn, ended undelivered, delivered into a running run, or refused when it
//! drained) from its own records, through the reads `send.status` serves
//! (`crate::store_status`).

use broca_protocol::{DeliveryOrder, RunId, SubmissionRequest};
use broca_session_loop::parts::PartReadError;
use broca_session_loop::writer::Writer as _;
use broca_session_store::backend::SessionBackend;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::Record;
use cortexkit_role_llm_runner::delivery_order::PlanSender;

use super::{
    finished, read_failed, turn_receipt, warn_refusal, Keyed, StoreActor, READ_SEND_FAILED,
    SEND_RECORD,
};
use crate::actor::{SendKey, SendOutcome};

/// Compare against what the creating send supplied, not what the session selects today.
/// The `session.send` handler filled an omitted model from this plan before hashing the first request.
pub(super) fn creating_plan(
    request: &mut SubmissionRequest,
    original: Option<&broca_records::record::PlanManifest>,
    sent: &crate::actor::SendPlan,
) -> Result<(), SendOutcome> {
    if let Err(drift) = broca_fetch_plan::check_later_plan(
        original.map(|plan| plan.plan_identity.as_str()),
        &sent.identity,
    ) {
        // Only a different plan needs a field-by-field comparison. A change to the
        // tools or system text remains plan drift, even under the same send ID.
        let text = sent
            .model_check
            .as_ref()
            .map(|plan| plan.text.as_str())
            .or_else(|| sent.manifest.as_ref().map(|plan| plan.plan.as_json_text()));
        if let (Some(original), Some(text)) = (original, text) {
            if only_model_changed(original.plan.as_json_text(), text) {
                return Err(SendOutcome::SendIdReuse {
                    differing: "plan.model",
                });
            }
        }
        return Err(SendOutcome::PlanRefused(drift));
    }
    if super::session_model::leaves_model(request) {
        if let Some(choice) = original.and_then(broca_core::head::manifest_selection) {
            request.model = broca_protocol::ModelHandle::new(&choice.provider, &choice.model);
            request.variant = choice.variant;
        }
    }
    Ok(())
}

fn only_model_changed(original: &str, sent: &str) -> bool {
    let parse = |text| serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(text);
    let (Ok(mut original), Ok(mut sent)) = (parse(original), parse(sent)) else {
        return false;
    };
    original.remove("model") != sent.remove("model") && original == sent
}

/// What a keyed send's retry is compared on.
#[derive(Clone, Copy)]
pub(super) struct KeyedSend<'a> {
    /// The run id the send's key names.
    pub run_id: &'a RunId,
    pub key: &'a SendKey,
    pub request: &'a SubmissionRequest,
    pub delivery: broca_protocol::Delivery,
    pub conversation_key: Option<&'a str>,
    pub order: Option<&'a DeliveryOrder>,
    /// Whether a steer the session's owner sent under the same `send_id` answers for the key:
    /// not for a module the session's plan names as a sender.
    pub legacy_steers: bool,
}

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    /// Resolve the sender's run ID before calling this: two senders may use the same key.
    /// A chat opened by `session.adopt` already had its plan before the first send.
    /// A file import only seeded the history; its first owner send chose the plan.
    pub(super) fn retries_admission(&self, key: &SendKey, run_id: &RunId) -> bool {
        let Some(id) = key.send_id() else {
            return false;
        };
        let owner = &self.session.operations().owner;
        owner.opened_plan.is_none()
            && owner.first_start.as_ref().is_some_and(|start| {
                start.seeded != Some(true)
                    && start.run_id == run_id.0
                    && start.send_id.as_deref() == Some(id)
            })
    }

    /// A keyed send is looked up by the run id its key names: a run started under the key answers
    /// the retry from that run's records when the payload is the same, and is refused naming
    /// what differs when it is not. A send that never started, a steer, or one queued and since
    /// settled is answered from its records too (`unstarted_retry`). A key that has not been used
    /// starts a run.
    pub(super) async fn keyed(&mut self, send: KeyedSend<'_>) -> Result<Keyed, PartReadError> {
        let KeyedSend {
            run_id,
            key,
            request,
            delivery,
            conversation_key,
            order,
            legacy_steers: _,
        } = send;
        let digest = broca_core::send_identity_digest_with_conversation_key(
            request,
            delivery,
            conversation_key,
        );
        let session = &self.session;
        let find = |kind, id: String| async move {
            session
                .find_id(kind, &id)
                .await
                .map_err(|error| PartReadError::session(&error))
        };
        let queued_id = format!("sub-{}", run_id.0);
        let submission = find(IdKind::SubmissionId, queued_id.clone()).await?;
        let exact = session.operations().pending_queued_records(
            &submission,
            &queued_id,
            self.reads_selected_turns(),
        );
        let current = exact.unwrap_or(&submission);
        // A template uses the queued text a module may already have changed. The delivery order
        // that both sends are compared on names the template and its values.
        let recorded = current.iter().find_map(|(_, record)| match record {
            Record::QueuedSend(send) => {
                broca_session_loop::queue::receipt_field(send, "request_identity_digest")
            }
            _ => None,
        });
        let digest = order
            .and_then(|order| order.template.as_ref())
            .and(recorded.as_ref().and_then(serde_json::Value::as_str))
            .and_then(|stored| broca_core::admission::digest_with_input_of(&digest, stored))
            .unwrap_or(digest);
        if exact.is_some() {
            // Records admitting or ending an earlier occurrence cannot answer for a queued send.
            // Let the queue compare the current request and order.
            return if current
                .iter()
                .any(|(_, record)| matches!(record, Record::QueuedSend(_)))
            {
                Ok(Keyed::Fresh(digest))
            } else {
                Err(super::queued::missing_queued_record(&queued_id))
            };
        }
        let by_run = find(IdKind::RunId, run_id.0.clone()).await?;
        let Some(start) = by_run.iter().find_map(|(_, record)| match record {
            Record::RunStart(start) => Some(start),
            _ => None,
        }) else {
            let mut holders = submission;
            if let Some(send_id) = key.send_id() {
                holders.extend(find(IdKind::SendId, send_id.to_owned()).await?);
            }
            // A key whose send is still queued is answered by the queue (`queue`).
            let still_queued = !holders.is_empty()
                && holders.iter().all(|(_, record)| {
                    // A promotion leaves the send queued, or finds that it no longer is. A
                    // recorded wait says only what holds the queued send back.
                    match record {
                        Record::QueuedSend(_)
                        | Record::DeliveryOrdered(_)
                        | Record::SendPromoted(_)
                        | Record::SendWaiting(_)
                        | Record::AccountWait(_) => true,
                        Record::QueuedAdmission(_)
                        | Record::QueuedSpendRetry(_)
                        | Record::StepSpendQuestion(_)
                        | Record::KeySearch(_)
                        | Record::ModelChange(_) => false,
                        _ => false,
                    }
                })
                && self
                    .session
                    .operations()
                    .queue
                    .iter()
                    .any(|pending| pending.submission_id == queued_id);
            if holders.is_empty() || still_queued {
                return Ok(Keyed::Fresh(digest));
            }
            return self.unstarted_retry(send, &holders, digest).await;
        };
        // The delivery order is part of a keyed send's identity: a run an ordered send started
        // is answered only to a retry asking for the same order, and a run a plain send started
        // only to a plain retry.
        let earlier = submission.iter().find_map(|(_, record)| match record {
            Record::DeliveryOrdered(ordered) => Some(&ordered.order),
            _ => None,
        });
        let same_order = match (earlier, order) {
            (None, None) => true,
            (Some(earlier), Some(retry)) => {
                serde_json::from_value::<broca_protocol::DeliveryOrder>(earlier.clone())
                    .map_err(recorded_order_damaged)
                    .map(|earlier| crate::actor::same_order(retry, &earlier))?
            }
            _ => false,
        };
        if !same_order {
            return Ok(Keyed::Answered(SendOutcome::SendIdReuse {
                differing: "delivery",
            }));
        }
        let Some(stored) = start.request_identity_digest.as_deref() else {
            // Nothing can prove the payload is the same send, so the retry neither runs again nor
            // passes as the same one.
            return Ok(Keyed::Answered(SendOutcome::SendIdReuse {
                differing: "request identity because the run's start recorded no digest",
            }));
        };
        let matches = stored == digest
            || (!request.inherit_frozen.is_empty()
                && self.retries_admission(key, run_id)
                && broca_core::admission::matches_creating_send(stored, &digest));
        if !matches {
            let differing = broca_core::admission::send_identity_difference_with_conversation_key(
                stored,
                request,
                delivery,
                conversation_key,
            )
            .unwrap_or("request identity");
            return Ok(Keyed::Answered(SendOutcome::SendIdReuse { differing }));
        }
        let outcome = match self
            .session
            .operations()
            .run
            .as_ref()
            .filter(|run| run.run_id == run_id.0)
        {
            Some(run) => match (run.finished, run.paused) {
                (Some(reason), _) => finished(run_id, reason),
                _ if self.run.is_some() => SendOutcome::Active {
                    run_id: run_id.clone(),
                    delivered: Some(turn_receipt(run_id)),
                },
                // A run paused for sign-in is resumed by its retry; whether the
                // credential is ready now is the executor's to decide. Runner-owned pauses are
                // reported.
                (None, Some(broca_protocol::PauseReason::AuthRequired)) => {
                    return Ok(Keyed::Resume)
                }
                (
                    None,
                    Some(
                        reason @ (broca_protocol::PauseReason::Restart
                        | broca_protocol::PauseReason::AccountLimit
                        | broca_protocol::PauseReason::SpendLimit
                        | broca_protocol::PauseReason::SpendCheck
                        | broca_protocol::PauseReason::SpendingUnsettled
                        | broca_protocol::PauseReason::ToolHeld),
                    ),
                ) => SendOutcome::Paused {
                    run_id: run_id.clone(),
                    reason,
                    delivered: Some(turn_receipt(run_id)),
                },
                // An unfinished run that opening the session did not recover is not driven here:
                // a retry is answered from the run's records, which read it as active.
                (None, None) => SendOutcome::Active {
                    run_id: run_id.clone(),
                    delivered: Some(turn_receipt(run_id)),
                },
            },
            // An earlier run: a later run started only after this one ended.
            None => match by_run.iter().find_map(|(_, record)| match record {
                Record::RunEnd(end) => Some(end.reason),
                _ => None,
            }) {
                Some(reason) => finished(run_id, reason),
                None => {
                    warn_refusal(
                        &self.key,
                        Some(&run_id.0),
                        "look up an earlier run's result",
                        "the run has no end, yet a later run started",
                    );
                    SendOutcome::Error(READ_SEND_FAILED.into())
                }
            },
        };
        Ok(Keyed::Answered(outcome))
    }

    /// Resolve the unqualified run ID now that the session's head and receipts are available.
    pub(super) async fn send_run_id(
        &self,
        assigned: Option<&RunId>,
        key: &SendKey,
        phases: &mut super::send_preview::SendPhases,
    ) -> Result<RunId, SendOutcome> {
        if let Some(run_id) = assigned {
            return Ok(run_id.clone());
        }
        let Some(send_id) = key.send_id() else {
            return Err(SendOutcome::Error("the send has no run identity".into()));
        };
        #[cfg(test)]
        super::harness_freeze::SEND_ID_LOOKUPS.with(|count| count.set(count.get() + 1));
        send_phase!(
            phases,
            SenderLookup,
            crate::store_status::base_send_run_id(
                &self.session,
                send_id,
                self.deletion_generation,
                self.forgotten_generation
            )
            .await
        )
        .map_err(|error| {
            warn_refusal(&self.key, None, "resolve the send's run id", &error);
            read_failed(&error, SEND_RECORD)
        })
    }

    /// Resolve the module's own receipt or the receipt of the sender it succeeds in the plan.
    /// Keep the list used for the lookup so that a later miss can use the same declaration.
    /// Other sends use the unqualified run ID already resolved by admission.
    pub(super) async fn sender_run_id(
        &self,
        assigned: Option<&RunId>,
        base: &RunId,
        key: &SendKey,
        sender: Option<&broca_protocol::BindPrincipal>,
    ) -> Result<(RunId, Option<Vec<PlanSender>>), PartReadError> {
        match (sender, key.send_id()) {
            (Some(sender @ broca_protocol::BindPrincipal::Reserved { .. }), Some(send_id)) => {
                #[cfg(test)]
                super::harness_freeze::SEND_ID_LOOKUPS.with(|count| count.set(count.get() + 1));
                crate::store_status::sender_send_run_id(
                    &self.session,
                    &self.parts,
                    assigned,
                    send_id,
                    sender,
                    self.deletion_generation,
                    self.forgotten_generation,
                )
                .await
            }
            _ => Ok((base.clone(), None)),
        }
    }

    /// A keyed send that did not start a run, whose key the session's records already hold
    /// (`holders`) and whose send no longer waits in the queue, is answered in this order:
    /// - a send whose earlier order differs (a plain send retried as an ordered one, the reverse,
    ///   or another list) is refused naming `delivery`;
    /// - a steer under the key is answered by the run it joined, once the retry's payload is the
    ///   steer's, and refused naming what differs otherwise;
    /// - a previously queued send is answered with what became of it only after its original
    ///   payload matches; delivery or withdrawal does not release the key for reuse.
    ///
    /// A key whose records name no such send starts a run.
    pub(super) async fn unstarted_retry(
        &mut self,
        send: KeyedSend<'_>,
        holders: &[(u64, Record)],
        digest: String,
    ) -> Result<Keyed, PartReadError> {
        let submission_id = format!("sub-{}", send.run_id.0);
        let queued = holders.iter().find_map(|(_, record)| match record {
            Record::QueuedSend(queued) if queued.submission_id == submission_id => Some(queued),
            _ => None,
        });
        let earlier = holders.iter().find_map(|(_, record)| match record {
            Record::DeliveryOrdered(ordered) if ordered.submission_id == submission_id => {
                Some(&ordered.order)
            }
            _ => None,
        });
        let same_order = match (earlier, send.order) {
            (None, None) => true,
            (Some(earlier), Some(retry)) => {
                let earlier = serde_json::from_value::<DeliveryOrder>(earlier.clone())
                    .map_err(recorded_order_damaged)?;
                crate::actor::same_order(retry, &earlier)
            }
            _ => false,
        };
        if (queued.is_some() || earlier.is_some()) && !same_order {
            return Ok(Keyed::Answered(SendOutcome::SendIdReuse {
                differing: "delivery",
            }));
        }
        let send_id = send.key.send_id().unwrap_or_default();
        if let Some(steer) = holders
            .iter()
            .filter(|_| send.legacy_steers && !send_id.is_empty())
            .find_map(|(_, record)| match record {
                Record::Steer(steer)
                    if receipt_str(
                        steer
                            .receipt
                            .as_ref()
                            .map(broca_protocol::json::Json::parse)
                            .as_ref(),
                        "send_id",
                    ) == Some(send_id) =>
                {
                    Some(steer)
                }
                _ => None,
            })
        {
            let receipt = steer
                .receipt
                .as_ref()
                .map(broca_protocol::json::Json::parse);
            let Some(stored) = receipt_str(receipt.as_ref(), "request_identity_digest") else {
                return Ok(Keyed::Answered(SendOutcome::SendIdReuse {
                    differing: "request identity because the steer record has no digest",
                }));
            };
            if stored != digest {
                return Ok(Keyed::Answered(SendOutcome::SendIdReuse {
                    differing:
                        broca_core::admission::send_identity_difference_with_conversation_key(
                            stored,
                            send.request,
                            send.delivery,
                            send.conversation_key,
                        )
                        .unwrap_or("request identity"),
                }));
            }
            return Ok(Keyed::Answered(
                self.recorded_outcome(send.run_id, send_id, true)
                    .await?
                    .unwrap_or_else(|| {
                        warn_refusal(
                            &self.key,
                            Some(&send.run_id.0),
                            "read an earlier steer",
                            "the recorded steer disappeared from the session",
                        );
                        SendOutcome::Error(READ_SEND_FAILED.into())
                    }),
            ));
        }
        if let Some(queued) = queued {
            let stored =
                broca_session_loop::queue::receipt_field(queued, "request_identity_digest");
            let Some(stored) = stored.as_ref().and_then(serde_json::Value::as_str) else {
                return Ok(Keyed::Answered(SendOutcome::SendIdReuse {
                    differing: "request identity because the queued send has no digest",
                }));
            };
            if stored != digest {
                let differing =
                    broca_core::admission::send_identity_difference_with_conversation_key(
                        stored,
                        send.request,
                        send.delivery,
                        send.conversation_key,
                    )
                    .unwrap_or("request identity");
                return Ok(Keyed::Answered(SendOutcome::SendIdReuse { differing }));
            }
        }
        Ok(
            match self.recorded_outcome(send.run_id, send_id, false).await? {
                Some(outcome) => Keyed::Answered(outcome),
                None => Keyed::Fresh(digest),
            },
        )
    }

    /// What became of the send `send_id` whose own run id is `own_run`, as `send.status` reads
    /// it from the session's records (`store_status::Reader::recorded_send_outcome`). The
    /// records are made durable first, so a crash can't then take back a step the answer
    /// counted.
    async fn recorded_outcome(
        &mut self,
        own_run: &RunId,
        send_id: &str,
        legacy_steers: bool,
    ) -> Result<Option<SendOutcome>, PartReadError> {
        if self.session.unsynced() {
            self.session
                .sync()
                .await
                .map_err(|error| PartReadError::session(&error))?;
        }
        let addr = broca_core::session_addr(&self.key);
        let reader = crate::store_status::Reader {
            labels: Default::default(),
            parts: &self.parts,
            live: true,
            settled: self
                .settled
                .as_deref()
                .map(|settled| (settled, addr.as_str())),
            session_name: &self.key.session,
            live_step: None,
        };
        Ok(reader
            .recorded_send_outcome(&self.session, own_run, send_id, legacy_steers)
            .await?)
    }
}

fn recorded_order_damaged(error: serde_json::Error) -> PartReadError {
    PartReadError::Damaged(format!("the send's recorded order: {error}"))
}

/// The string field `name` of a record's receipt.
fn receipt_str<'a>(receipt: Option<&'a serde_json::Value>, name: &str) -> Option<&'a str> {
    receipt?.get(name)?.as_str()
}
