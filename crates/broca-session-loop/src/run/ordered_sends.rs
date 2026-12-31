//! Reading the queue's sends that carry a delivery order or were promoted into the running run,
//! which a running run delivers at its step boundaries and batch closes, and ending one whose
//! records can't be found.

use super::*;
use crate::inert::{guarded_or_missing, guarded_send};
use crate::parts::PartReadError;
use crate::writer::{QueueBoundary, QueueBoundaryState};
use broca_core::delivery_order::{appended_text, choose_mode, Boundary};
use broca_records::record::Hooks;
use broca_session_store::fold::operations::Pending;
use broca_session_store::record::SendEnded;
use serde::Deserialize;
use std::collections::BTreeMap;

mod boundary;
pub use boundary::guarded_step_steers;
pub(super) use boundary::{step_deliveries, StepSend};

enum UnreadableSend {
    MissingRecords,
    InvalidInputHooks,
}

/// A queued send with a delivery order, its own or a promoted send's, as a boundary delivers it.
#[derive(Clone)]
pub(super) struct OrderedSend {
    pub(super) order: DeliveryOrder,
    /// Whether it was read as promoted into this run, so `order` and `tier_matches` are a steer's.
    promoted: bool,
    bound: bool,
    /// False leaves the send waiting for another run, but it can still expire here.
    pub(super) tier_matches: bool,
    /// The user messages a `steer` or `turn_system` delivery places: the input after the send's
    /// `pre_user` hooks, without system messages.
    pub(super) input: Vec<Message>,
    pub(super) written_at_ms: Option<u64>,
    /// The send's id as a ride names it: the caller's `send_id`, else its submission id.
    pub(super) send_id: String,
    /// Who a ride names as its sender: the module that sent it, else `broca`.
    pub(super) ride_sender: String,
    /// What a ride's text is shown as having come from: its sender and the plan template it was
    /// rendered from.
    pub(super) notice: Notice,
    /// Where the queued record stored the bytes of each medium the send's messages carry, by
    /// digest: a delivered copy of a message points at the same objects.
    pub(super) media: std::collections::HashMap<String, broca_session_store::record::MediaObject>,
}

impl OrderedSend {
    /// Where each medium of `message`, a message this send delivers, is stored. Matched by
    /// digest, since the send's `pre_user` transforms may have rewritten the messages its
    /// queued record kept.
    pub(super) fn media_of(
        &self,
        message: &Message,
    ) -> Vec<broca_session_store::record::InputMedia> {
        broca_session_store::session::message_media(message)
            .into_iter()
            .filter_map(|(block, part, reference)| {
                self.media.get(&reference.sha256).map(|object| {
                    broca_session_store::record::InputMedia {
                        block,
                        part,
                        log: object.log,
                        generation: object.generation,
                        seq: object.seq,
                    }
                })
            })
            .collect()
    }

    /// This send as its queue entry `pending` stands now. It may have been promoted since it was
    /// read: then its own list, expiry and service tier no longer count.
    fn as_queued(self: &Arc<Self>, pending: &Pending, run_id: &str) -> Arc<Self> {
        if self.promoted || !pending.joins_run(run_id) {
            return Arc::clone(self);
        }
        Arc::new(Self {
            order: broca_core::delivery_order::promoted_order(),
            promoted: true,
            tier_matches: true,
            ..Self::clone(self)
        })
    }
}

/// The queue's sends that the run `run_id` looks at in a boundary's batch, in queue order, from
/// what was read of them before the batch (`ordered`). The actor may have promoted one since, so
/// the queue the batch is built from decides how each is delivered. One queued after the read
/// waits for the next boundary.
fn sends_at_boundary<'a>(
    operations: &'a Operations,
    ordered: &BTreeMap<String, Arc<OrderedSend>>,
    evidence: &BoundaryEvidence<'_>,
    run_id: &str,
) -> Vec<(usize, &'a Pending, Arc<OrderedSend>)> {
    operations
        .queue
        .iter()
        .enumerate()
        .filter(|(_, pending)| pending.meets_boundaries_of(run_id))
        .filter_map(|(index, pending)| {
            if !evidence.allows_action(pending) {
                return None;
            }
            let send = ordered.get(&pending.submission_id)?;
            (send.bound == pending.spend_retry.is_some())
                .then(|| (index, pending, send.as_queued(pending, run_id)))
        })
        .collect()
}

/// The module a principal names, or `broca` if there is none.
fn module_or_broca(principal: Option<&broca_protocol::BindPrincipal>) -> String {
    match principal {
        Some(broca_protocol::BindPrincipal::Reserved { module_id }) => module_id.clone(),
        _ => "broca".into(),
    }
}

/// What a run has read of each ordered send waiting in the queue, by submission id, with the
/// queue entry it was read for. Each ordinary send is decoded once while it waits, unless its
/// entry changes (for example by promotion) or a new enqueue could have replaced it with
/// identical queue fields but a different order or input.
pub(super) struct OrderedSendsRead {
    tier: Box<str>,
    entries: std::collections::HashMap<String, CachedOrderedSend>,
    queue_occurrences: u64,
}

struct CachedOrderedSend {
    pending: Pending,
    send: Arc<OrderedSend>,
    exact_occurrence: bool,
    checked_refusal_mode: bool,
}

impl OrderedSendsRead {
    pub(super) fn for_run(admission: &Admission) -> Self {
        Self {
            tier: broca_protocol::frozen_service_tier(&admission.render_config).into(),
            entries: Default::default(),
            queue_occurrences: 0,
        }
    }

    pub(super) fn forget_if_selected(&mut self, writer: &impl Writer) {
        if writer.names_selected_turn() || writer.names_refusal_mode() {
            self.entries.clear();
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SelectedRead {
    Ordinary,
    Transient,
    Held,
}

#[derive(Default)]
pub(super) struct BoundarySends {
    sends: BTreeMap<String, Arc<OrderedSend>>,
    selected_reads: BTreeMap<String, SelectedRead>,
    occurrence_reads: std::collections::BTreeSet<String>,
    watch: Option<QueueBoundary>,
}

struct BoundaryEvidence<'a> {
    state: Option<std::sync::MutexGuard<'a, QueueBoundaryState>>,
    selected_reads: &'a BTreeMap<String, SelectedRead>,
    occurrence_reads: &'a std::collections::BTreeSet<String>,
}

impl BoundarySends {
    pub(super) fn watch(writer: &impl Writer, ids: &[&str]) -> Self {
        Self {
            watch: Some(writer.watch_queue_boundary(ids)),
            ..Self::default()
        }
    }

    fn evidence(&self) -> BoundaryEvidence<'_> {
        BoundaryEvidence {
            state: self.watch.as_ref().map(QueueBoundary::state),
            selected_reads: &self.selected_reads,
            occurrence_reads: &self.occurrence_reads,
        }
    }

    pub(super) fn any(&self, mut test: impl FnMut(&OrderedSend) -> bool) -> bool {
        let evidence = self.evidence();
        self.sends
            .iter()
            .any(|(id, send)| evidence.allows_id(id) && test(send))
    }
}

impl BoundaryEvidence<'_> {
    fn selected(&self) -> bool {
        self.state.as_ref().is_some_and(|state| state.selected)
    }

    fn refusal_mode(&self) -> bool {
        self.state.as_ref().is_some_and(|state| state.refusal_mode)
    }

    fn read_of(&self, pending: &Pending) -> Option<SelectedRead> {
        if guarded_send(pending) {
            return None;
        }
        self.read_of_id(&pending.submission_id)
    }

    fn read_of_id(&self, id: &str) -> Option<SelectedRead> {
        if !self.state.as_ref()?.live.contains(id) {
            return None;
        }
        self.selected_reads.get(id).copied()
    }

    fn allows_action(&self, pending: &Pending) -> bool {
        !guarded_send(pending) && self.allows_id(&pending.submission_id)
    }

    fn allows_id(&self, id: &str) -> bool {
        if self.selected() || self.refusal_mode() {
            return self.read_of_id(id) == Some(SelectedRead::Ordinary);
        }
        !self.occurrence_reads.contains(id)
            || self
                .state
                .as_ref()
                .is_some_and(|state| state.live.contains(id))
    }
}

fn selected_read_failure(
    error: &broca_session_store::session::SessionError,
) -> Option<SelectedRead> {
    matches!(PartReadError::session(error), PartReadError::Transient(_))
        .then_some(SelectedRead::Transient)
}

/// Read boundary candidates, caching decoded sends only when the head does not require the
/// selected-turn reader. Under that requirement, unreadable orders follow the usual refusal
/// path only when the indexed records after the last removal contain a queued send and none
/// are guarded.
pub(super) async fn ordered_sends<W: Writer>(
    writer: &mut W,
    read: &mut OrderedSendsRead,
) -> Result<BoundarySends, LoopError> {
    collect_ordered_sends(writer, read, false, true).await
}

pub(super) async fn signal_ordered_sends<W: Writer>(
    writer: &mut W,
    read: &mut OrderedSendsRead,
) -> Result<BoundarySends, LoopError> {
    collect_ordered_sends(writer, read, true, true).await
}

/// Previews the same deliveries as an ordinary boundary, without retracting unreadable sends.
pub(super) async fn inspect_ordered_sends<W: Writer>(
    writer: &mut W,
    read: &mut OrderedSendsRead,
) -> Result<BoundarySends, LoopError> {
    collect_ordered_sends(writer, read, false, false).await
}

async fn collect_ordered_sends<W: Writer>(
    writer: &mut W,
    read: &mut OrderedSendsRead,
    signal_only: bool,
    retract_unreadable: bool,
) -> Result<BoundarySends, LoopError> {
    // The session's actor queues sends while the run waits on its model or its tools, so the
    // run's copy of the queue may lag. Without catching up, a send queued while a tool ran
    // would miss that tool's results and wait for a later boundary.
    writer.caught_up().await?;
    let queue_occurrences = writer.operations().queue_occurrences;
    if read.queue_occurrences != queue_occurrences {
        // An identical queue entry can have new input and media after removal and requeue.
        read.entries.clear();
        read.queue_occurrences = queue_occurrences;
    }
    let mut names_selected_turn = writer.names_selected_turn();
    let mut names_refusal_mode = writer.names_refusal_mode();
    let run = writer.operations().run.as_ref();
    let run_id = run.map(|run| run.run_id.clone()).unwrap_or_default();
    // In queue order, so the records ending any unreadable ones are written in that order.
    let waiting: Vec<_> = writer
        .operations()
        .queue
        .iter()
        .filter(|pending| pending.meets_boundaries_of(&run_id))
        .map(|pending| {
            let bound = pending.spend_retry.is_some();
            (
                pending.submission_id.clone(),
                pending.joins_run(&run_id),
                bound,
                guarded_send(pending),
                (!names_selected_turn && !bound).then(|| pending.clone()),
            )
        })
        .collect();
    let mut ordered = BoundarySends::watch(
        writer,
        &waiting
            .iter()
            .map(|(id, ..)| id.as_str())
            .collect::<Vec<_>>(),
    );
    if names_selected_turn {
        read.entries.clear();
    } else {
        read.entries.retain(|_, kept| {
            waiting
                .iter()
                .any(|(_, _, _, _, pending)| pending.as_ref() == Some(&kept.pending))
        });
    }
    let mut unreadable = Vec::new();
    for (id, promoted, bound, marked, legacy_entry) in waiting {
        if marked {
            continue;
        }
        if let Some(cached) = read
            .entries
            .get(&id)
            .filter(|cached| !names_refusal_mode || (cached.checked_refusal_mode && !signal_only))
        {
            if cached.exact_occurrence {
                ordered.occurrence_reads.insert(id.clone());
            }
            if cached.checked_refusal_mode {
                ordered
                    .selected_reads
                    .insert(id.clone(), SelectedRead::Ordinary);
            }
            ordered.sends.insert(id, Arc::clone(&cached.send));
            continue;
        }
        let answer = match writer.send_records(&id).await {
            Ok(answer) => answer,
            Err(_) if signal_only && writer.names_refusal_mode() => continue,
            Err(_) if bound && !writer.names_selected_turn() => continue,
            Err(error) => return Err(error.into()),
        };
        if (answer.names_selected_turn && !names_selected_turn)
            || (answer.names_refusal_mode && !names_refusal_mode)
        {
            // Reads taken before the session head required the guard cannot authorize delivery,
            // expiration or retraction at this boundary.
            names_selected_turn |= answer.names_selected_turn;
            names_refusal_mode |= answer.names_refusal_mode;
            read.entries.clear();
            ordered.sends.clear();
            ordered.selected_reads.clear();
            ordered.occurrence_reads.clear();
            unreadable.clear();
        }
        let records = match answer.records {
            Ok(records) => records,
            Err(_) if signal_only && names_refusal_mode => {
                ordered.selected_reads.insert(id, SelectedRead::Held);
                continue;
            }
            Err(error) if names_selected_turn => {
                if let Some(status) = selected_read_failure(&error) {
                    ordered.selected_reads.insert(id, status);
                }
                continue;
            }
            Err(_) if bound => continue,
            Err(error) => return Err(error.into()),
        };
        let exact_occurrence = Record::queued_records_have_mode(&records, &id);
        if exact_occurrence {
            ordered.occurrence_reads.insert(id.clone());
        }
        if names_selected_turn || names_refusal_mode {
            let watch = ordered
                .watch
                .as_ref()
                .expect("boundary collects before reading");
            let first = Record::current_queued_offset(records.iter(), &id);
            if !watch.state().live.contains(&id) || guarded_or_missing(&records[first..]) {
                ordered.selected_reads.insert(id, SelectedRead::Held);
                continue;
            }
            ordered
                .selected_reads
                .insert(id.clone(), SelectedRead::Ordinary);
        }
        let result = ordered_send(&id, promoted, bound, &records, &read.tier);
        let decoded = match result {
            Ok(Ok(send)) => send,
            _ if signal_only && names_refusal_mode => {
                ordered.selected_reads.insert(id, SelectedRead::Held);
                continue;
            }
            _ if bound => continue,
            Ok(Err(reason)) => {
                unreadable.push((id, reason));
                continue;
            }
            Err(error) => return Err(error),
        };
        let send = Arc::new(decoded);
        if let Some(pending) = legacy_entry.filter(|_| !names_selected_turn) {
            // Bound ids can have a different entry under the same id, and an unreadable
            // order is never a lasting answer. Always read the current evidence next time.
            read.entries.insert(
                id.clone(),
                CachedOrderedSend {
                    pending,
                    send: Arc::clone(&send),
                    exact_occurrence,
                    checked_refusal_mode: names_refusal_mode,
                },
            );
        }
        ordered.sends.insert(id, send);
    }
    if retract_unreadable && !unreadable.is_empty() {
        end_unreadable_sends(writer, &unreadable, &ordered).await?;
        read.forget_if_selected(writer);
    }
    Ok(ordered)
}

/// Retracts each unreadable send before the run goes on, with a durable failure so the sender's
/// status distinguishes the refusal from a withdrawal.
async fn end_unreadable_sends<W: Writer>(
    writer: &mut W,
    unreadable: &[(String, UnreadableSend)],
    ordered: &BoundarySends,
) -> Result<(), LoopError> {
    let run_id = writer
        .operations()
        .run
        .as_ref()
        .map(|run| run.run_id.clone())
        .unwrap_or_default();
    let mut records = Vec::with_capacity(unreadable.len());
    for (id, reason) in unreadable {
        // Serde errors can include the stored input or invalid field values.
        let reason = match reason {
            UnreadableSend::MissingRecords => "is missing its order or its request",
            UnreadableSend::InvalidInputHooks => "has invalid recorded input hooks",
        };
        let message = format!("queued send {id} {reason}");
        let failure = broca_records::record::QueuedAdmissionFailure {
            run_id: broca_protocol::RunId(run_id.clone()),
            error: ProviderError {
                class: broca_protocol::ErrorClass::Permanent,
                message,
                provider_code: Some("runner_error".into()),
                provider_details: None,
                cause: None,
                provider_subcode: None,
                refusal: None,
                status: None,
                retry_after_secs: None,
                resets_at_ms: None,
                resets_at_source: None,
                limit_window: None,
                account_ref: None,
                credential_id: None,
                affordable_max_tokens: None,
                account_continue: None,
                media_failure: None,
                pool_reset: None,
            },
        };
        records.push((
            reason,
            Record::Retraction(broca_session_store::record::Retraction {
                submission_id: id.clone(),
                failure: Some(
                    serde_json::to_value(failure).map_err(|e| LoopError::Parts(e.to_string()))?,
                ),
                ended: None,
            }),
        ));
    }
    writer
        .append_with(
            &mut |_, operations, _| {
                let evidence = ordered.evidence();
                records
                    .iter()
                    .filter_map(|(reason, record)| {
                        let Record::Retraction(retraction) = record else {
                            return None;
                        };
                        let id = &retraction.submission_id;
                        if operations.bound_send(id).is_some()
                            || !evidence.allows_id(id)
                            || operations
                                .queue
                                .iter()
                                .any(|p| &p.submission_id == id && guarded_send(p))
                        {
                            return None;
                        }
                        tracing::warn!(
                            target: "session.send",
                            submission_id = %id,
                            run_id = %run_id,
                            reason = reason,
                            "the queued send is unreadable; the send is ended undelivered",
                        );
                        Some(record.clone())
                    })
                    .collect()
            },
            true,
        )
        .await?;
    Ok(())
}

/// Decodes the ordered send. One that was `promoted` into this run takes a steer's order in place
/// of its own, and joins the run whatever service tier it was sent with: it then runs at the
/// turn's. The inner error refuses only this send, for missing records or unreadable hook edits;
/// the outer error is a run-loop failure.
fn ordered_send(
    id: &str,
    promoted: bool,
    bound: bool,
    records: &[Record],
    run_tier: &str,
) -> Result<Result<OrderedSend, UnreadableSend>, LoopError> {
    let id = id.to_owned();
    let records = if bound || Record::queued_records_have_mode(records, &id) {
        let first = Record::current_queued_offset(records.iter(), &id);
        &records[first..]
    } else {
        records
    };
    let order = if promoted {
        Some(broca_core::delivery_order::promoted_order())
    } else {
        records
            .iter()
            .find_map(|record| match record {
                Record::DeliveryOrdered(ordered) => Some(ordered.order.clone()),
                _ => None,
            })
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| LoopError::Parts(e.to_string()))?
    };
    let queued = records.iter().find_map(|record| match record {
        Record::QueuedSend(queued) => Some(queued),
        _ => None,
    });
    let (Some(order), Some(queued)) = (order, queued) else {
        return Ok(Err(UnreadableSend::MissingRecords));
    };
    let receipt_value = queued
        .receipt
        .as_ref()
        .map(broca_protocol::json::Json::parse);
    let receipt = |name: &str| receipt_value.as_ref().and_then(|receipt| receipt.get(name));
    // Hooks retains a present JSON null. Only an absent final allows the original input.
    let final_input = receipt("hooks")
        .map(Hooks::deserialize)
        .transpose()
        .and_then(|hooks| {
            hooks
                .and_then(|hooks| hooks.final_value)
                .map(serde_json::from_value::<Vec<Message>>)
                .transpose()
        });
    let Ok(final_input) = final_input else {
        return Ok(Err(UnreadableSend::InvalidInputHooks));
    };
    let principal = |value: Option<&Value>| -> Result<_, LoopError> {
        value
            .map(|value| serde_json::from_value::<broca_protocol::BindPrincipal>(value.clone()))
            .transpose()
            .map_err(|e| LoopError::Parts(format!("queued send {id}'s sender: {e}")))
    };
    let ordered_by = principal(records.iter().find_map(|record| match record {
        Record::DeliveryOrdered(ordered) => ordered.sent_by.as_ref(),
        _ => None,
    }))?;
    let queued_by = principal(receipt("sent_by"))?;
    let queued_as = principal(receipt("principal"))?;
    // A ride names the module its queued record says sent it; the notice names the one its
    // order says.
    let ride_sender = module_or_broca(
        queued_by
            .as_ref()
            .or(ordered_by.as_ref())
            .or(queued_as.as_ref()),
    );
    let notice_sender = broca_core::compaction_v2::entries::delivery_sender(
        ordered_by
            .as_ref()
            .or(queued_by.as_ref())
            .or(queued_as.as_ref()),
        DeliveryMode::ToolResult,
    )
    .unwrap_or_else(|| "broca".into());
    let notice = Notice {
        sender: notice_sender,
        template: order.template.as_ref().map(|template| template.id.clone()),
        answer_check: None,
    };
    let input = final_input
        .unwrap_or_else(|| queued.input.clone())
        .into_iter()
        .filter(|message| message.role != Role::System)
        .collect();
    let send_id = queued.send_id.clone().unwrap_or_else(|| id.clone());
    let media = broca_session_store::session::stored_media(&Record::QueuedSend(queued.clone()))
        .into_iter()
        .collect();
    Ok(Ok(OrderedSend {
        order,
        promoted,
        bound,
        tier_matches: promoted
            || crate::queue::service_tier_level(queued)
                .map_err(LoopError::Parts)?
                .is_none_or(|level| level == run_tier),
        input,
        written_at_ms: queued.written_at_ms,
        send_id,
        ride_sender,
        notice,
        media,
    }))
}

/// The records that deliver queued sends at the close of a tool batch: an expired send ends, and
/// one whose first possible mode here is `tool_result` rides on the batch's carrier result
/// (`ResultAppend` with its envelope, then `Delivery`), in queue order. Every other send waits for
/// the next boundary. `batch` is the closing batch so far, whose replies place the turn's results
/// unless an earlier batch placed them; `system_after_results` is whether the run's route would
/// take a turn-scoped system message right after them, which a send listing `turn_system` first
/// waits for. On the compaction contract the carrier is the batch's last result, whatever it
/// holds; off it, the last text or error result.
#[allow(clippy::too_many_arguments)]
pub(super) fn tool_batch_deliveries(
    conversation: &broca_session_store::fold::conversation::Conversation,
    operations: &Operations,
    batch: &[Record],
    ordered: &BoundarySends,
    run_id: &str,
    contract: bool,
    system_after_results: bool,
    now: u64,
) -> Vec<Record> {
    use broca_session_store::record::{RideEnvelope, RideForm};
    let evidence = ordered.evidence();
    let mut waiting = sends_at_boundary(operations, &ordered.sends, &evidence, run_id);
    let bound_queue = operations.has_spend_retries();
    let mut records = if bound_queue {
        boundary::expire_before_boundary(operations, &waiting, &evidence, now)
            .into_iter()
            .map(Record::SendEnded)
            .collect()
    } else {
        Vec::new()
    };
    if waiting.is_empty() {
        return records;
    }
    // The batch's results in planned order: the results message its replies place, or the one an
    // earlier batch placed when every reply was already durable.
    // A record the fold refuses here is refused again when the batch is appended, which
    // reports it; until then it places nothing.
    let mut placing = conversation.without_window();
    for record in batch
        .iter()
        .filter(|record| record.stream() == broca_session_store::record::Stream::Transcript)
    {
        let _ = placing.apply(record);
    }
    let results: Vec<&ToolResult> = placing
        .newest()
        .or(conversation.newest())
        .filter(|message| message.role == Role::Tool)
        .map(|message| {
            message
                .content
                .iter()
                .filter_map(|block| match block {
                    broca_protocol::content::ContentBlock::ToolResult(result) => Some(result),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default();
    let carrier = if contract {
        broca_core::delivery_order::carrier_mode3(results.iter().copied())
    } else {
        broca_core::delivery_order::carrier(results.iter().copied())
    }
    .cloned();
    let boundary = Boundary {
        turn_system: system_after_results,
        ..Boundary::tool_batch(carrier.is_some())
    };
    if bound_queue {
        let unreadable =
            boundary::first_unreadable_bound(operations, &waiting, &evidence, run_id, now);
        waiting.retain(|(index, pending, send)| {
            *index < unreadable && !boundary::expired(pending, Some(send), now)
        });
        if let Some(first) = waiting.iter().position(|(_, pending, send)| {
            pending.spend_retry.is_some()
                && send.tier_matches
                && carrier.is_some()
                && appended_text(&send.input).is_some()
                && choose_mode(&send.order, boundary, true) == Some(DeliveryMode::ToolResult)
        }) {
            waiting.truncate(first);
        }
    }
    for (_, pending, send) in waiting {
        if !bound_queue && send.order.expired_at(now) {
            records.push(Record::SendEnded(SendEnded {
                submission_id: pending.submission_id.clone(),
                reason: Some(json!({"kind": "expired"})),
            }));
            continue;
        }
        if !send.tier_matches {
            continue;
        }
        let text = appended_text(&send.input);
        let (Some(DeliveryMode::ToolResult), Some(carrier), Some(text)) = (
            choose_mode(&send.order, boundary, text.is_some()),
            &carrier,
            text,
        ) else {
            continue;
        };
        records.push(Record::ResultAppend(ResultAppend {
            run_id: run_id.into(),
            tool_call_id: carrier.clone(),
            text: text.clone(),
            // Who the text came from is an entry fact of the compaction contract; outside the
            // contract, the envelope alone names the sender.
            notice: contract.then(|| send.notice.clone()),
            written_at_ms: send.written_at_ms,
            send_id: Some(send.send_id.clone()),
            ride: Some(RideEnvelope {
                // The carrier's key is known once the batch's records are placed: the entry
                // facts writer fills it in from the call's intent, or from its outcome.
                call_key: String::new(),
                sender: send.ride_sender.clone(),
                forms: send
                    .order
                    .modes
                    .iter()
                    .filter_map(|mode| match mode {
                        DeliveryMode::ToolResult => Some("tool_result".to_owned()),
                        DeliveryMode::TurnSystem => Some("turn_system".to_owned()),
                        _ => None,
                    })
                    .collect(),
                form: RideForm::Append,
                // The agent its module spoke for, according to the queued send's marks.
                speaks_for: pending
                    .message_marks
                    .as_ref()
                    .and_then(|marks| marks.get("speaks_for"))
                    .cloned(),
                named_speaker: broca_session_store::record::marks_name_speaker(
                    pending.message_marks.as_ref(),
                ),
            }),
        }));
        records.push(Record::Delivery(Delivery {
            submission_id: pending.submission_id.clone(),
            run_id: run_id.into(),
            mode: "tool_result".into(),
            input: Vec::new(),
            tool_call_id: Some(carrier.clone()),
            appended_text: Some(text),
            written_at_ms: send.written_at_ms,
            tags_v1: None,
            input_listed: None,
            message: None,
        }));
    }
    records
}

/// The messages a `turn_system` delivery of `send` places: its text as turn-scoped system text
/// (`broca_core::delivery_order::system_messages`).
fn turn_system_input(send: &OrderedSend, submission_id: &str) -> Vec<Message> {
    broca_core::delivery_order::system_messages(&broca_core::delivery_order::OrderedSend {
        admitted_at_ms: send.written_at_ms,
        submission_id: broca_protocol::SubmissionId(submission_id.into()),
        order: send.order.clone(),
        principal: None,
        input: send.input.clone(),
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use broca_core::provider::StubProvider;
    use broca_core::stub_plane::StubToolPlane;
    use broca_protocol::content::{AssistantMessage, ContentBlock, FinishReason};
    use broca_protocol::{BindIdentity, MessageId, RunId, SubmissionRequest};
    use broca_session_store::backend::{MemoryBackend, SessionAddr};
    use broca_session_store::head::SessionTriple;
    use broca_session_store::keys::DeploymentKey;
    use broca_session_store::record::{DeliveryOrdered, PromoteOutcome, QueuedSend, SendPromoted};
    use broca_session_store::session::Session;

    use super::*;
    use crate::parts::MemoryParts;
    use crate::shared::{ActorWriter, Request};

    const NOW: u64 = 1_800_000_000_000;

    pub(super) fn answer(
        content: ContentBlock,
        finish_reason: FinishReason,
    ) -> Vec<NormalizedEvent> {
        vec![
            NormalizedEvent::Control(ProviderControl::AssistantMessage {
                message: AssistantMessage {
                    message_id: MessageId("m".into()),
                    content: vec![content],
                },
            }),
            NormalizedEvent::Control(ProviderControl::Finished {
                usage: Usage::default(),
                finish_reason,
                retries_used: 0,
            }),
        ]
    }

    /// A send that waits with the list `order`, sent with the service tier `tier`.
    fn waiting(order: Value, tier: Option<&str>) -> Vec<Record> {
        vec![
            Record::DeliveryOrdered(DeliveryOrdered {
                submission_id: "sub-1".into(),
                order,
                sent_by: None,
            }),
            Record::QueuedSend(QueuedSend {
                wait_for_account: None,
                replaces_send_id: None,
                refuse_spend_limit: None,
                submission_id: "sub-1".into(),
                send_id: Some("send-1".into()),
                input: vec![Message::new(
                    Role::User,
                    vec![ContentBlock::Text {
                        text: "look at this".into(),
                    }],
                )],
                setup: Vec::new(),
                written_at_ms: Some(1),
                ts_ms: None,
                request: tier.map(|tier| json!({"service_tier_level": tier}).into()),
                receipt: None,
                delivery: None,
                media: Vec::new(),
                message_marks: None,
                named_speaker: None,
                kept_notice: None,
            }),
        ]
    }

    /// Runs a turn of two steps with one tool call between them. A send with the list `order`
    /// arrives before the run reads the queue for its boundary number `at`, and is promoted after
    /// that read and before the boundary's batch is built: 1 is the first step's start, 2 the
    /// close of the tool batch. The clock passes `NOW + 1_000` as the run reads the queue there.
    /// Gives the session's records and what the model was asked last.
    async fn promoted_at(at: usize, order: Value, tier: Option<&str>) -> (Vec<Record>, String) {
        let triple = SessionTriple {
            project_root: "/project".into(),
            harness: "test".into(),
            session: "s".into(),
        };
        let mut session = Session::create(
            MemoryBackend::default(),
            SessionAddr("0123456789abcdef".into()),
            triple,
            &DeploymentKey::new(1, &[7; 32]),
            false,
        )
        .await
        .unwrap();

        let call = ContentBlock::ToolCall(ToolCall {
            thought_signature: None,
            provider_state: None,
            tool_call_id: ToolCallId("call".into()),
            tool_name: "read".into(),
            input: json!({}).into(),
        });
        let done = ContentBlock::Text {
            text: "done".into(),
        };
        let config = broca_provider::families::openai_chat_frozen_config("m");
        let provider = StubProvider::new(vec![
            answer(call, FinishReason::ToolCalls),
            answer(done, FinishReason::Stop),
        ])
        .with_render_config(serde_json::to_value(config).unwrap());
        let tools = StubToolPlane::new().with_canned_text("read", "fn main() {}");
        let bind = BindIdentity::new("/project", "test", "s");
        let clock = AtomicU64::new(NOW);
        let now = || clock.load(Ordering::SeqCst);
        let seams = Seams {
            ordered: None,
            steer_yields: None,
            provider: &provider,
            tools: &tools,
            bind: bind.clone(),
            out: None,
            cancel: Default::default(),
            stop: Default::default(),
            held: None,
            approval: &broca_core::capability::AllowAll,
            hook_plane: None,
            now_ms: &now,
            session_address: None,
            compaction_plane: None,
            compaction_session: None,
            compaction_changes: false,
            keep_warm: None,
            account_reports: None,
            max_same_account_wait: Default::default(),
            auth_selection: None,
            step_progress: None,
            accepting_drain: None,
            model_call_ready: None,
            shutdown_seal: None,
            pause_for_auth_at_start: None,
            account_continue: None,
        };
        let request: SubmissionRequest = serde_json::from_value(json!({
            "model": {"provider_module_id": "stub", "model_id": "m"},
            "input": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}],
            "tools": [{"name": "read", "description": "", "input_schema": {"type": "object"}}],
            "policy_allowed": ["read"],
            "stop_when": [{"type": "step_count", "n": 50}],
        }))
        .unwrap();
        let mut request = broca_core::RunRequest::from_submission(
            request,
            RunId("r1".into()),
            bind,
            broca_protocol::SubmissionId(String::new()),
        );
        let control = broca_core::RunControl {
            cancel: Some(Default::default()),
            ..Default::default()
        };
        let operations = Writer::operations(&session);
        let admission =
            crate::admit::admission(&mut request, &control, &provider, operations, Some(1))
                .unwrap();

        let mut parts = MemoryParts::default();
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let actor = async {
            let mut reads = 0;
            let sent = waiting(order, tier);
            let mut promotion = Some(Record::SendPromoted(SendPromoted {
                request_id: "ask-1".into(),
                caller: "reserved:chat".into(),
                send_id: "send-1".into(),
                submission_id: Some("sub-1".into()),
                outcome: PromoteOutcome::Promoted,
                reason: None,
                run_id: Some("r1".into()),
                at_ms: NOW,
            }));
            while let Some(request) = link.next().await {
                match &request {
                    Request::CaughtUp { .. } => {
                        reads += 1;
                        if reads == at {
                            let first = session.append(&sent, true).await.unwrap();
                            link.note_own(first, &sent);
                            clock.store(NOW + 2_000, Ordering::SeqCst);
                        }
                    }
                    Request::Hold { .. } if reads == at => {
                        if let Some(promotion) = promotion.take() {
                            let records = [promotion];
                            let first = session.append(&records, true).await.unwrap();
                            link.note_own(first, &records);
                        }
                    }
                    _ => {}
                }
                link.serve(&mut session, request).await;
            }
            unreachable!("the run holds its writer");
        };
        let finished = tokio::select! {
            biased;
            finished = run(&mut writer, &mut parts, admission, &seams) => finished.unwrap(),
            () = actor => unreachable!(),
        };
        assert_eq!(finished.reason, RunFinishReason::Completed);
        assert!(session.operations.queue.is_empty());
        let records = session.open_log_records().await.unwrap();
        let asked = provider.calls().last().unwrap().prompt.clone();
        (
            records.into_iter().map(|(_, record)| record).collect(),
            serde_json::to_string(&asked).unwrap(),
        )
    }

    /// A send that is promoted while the run is about to build a boundary's batch, after the run
    /// read the send as it was queued, joins the turn once as a steer: at this step's start, or at
    /// the next one when a tool batch closes. It doesn't end as expired, doesn't wait for a run of
    /// its own service tier, and doesn't ride on a tool result.
    #[tokio::test]
    async fn a_send_promoted_after_the_queue_was_read_still_joins_as_a_steer() {
        for (at, order, tier) in [
            (1, json!({"modes": ["steer"], "expires_at_ms": NOW}), None),
            (1, json!({"modes": ["steer"]}), Some("fast")),
            (
                2,
                json!({"modes": ["tool_result"], "expires_at_ms": NOW + 1_000}),
                None,
            ),
            (2, json!({"modes": ["tool_result", "steer"]}), None),
        ] {
            let what = format!("{at} {order} {tier:?}");
            let (records, asked) = promoted_at(at, order, tier).await;
            let mut steps = 0_usize;
            let mut joined = Vec::new();
            for record in &records {
                match record {
                    Record::StepStart(_) => steps += 1,
                    Record::Delivery(delivery) => {
                        joined.push((steps, delivery.mode.as_str()));
                    }
                    Record::SendEnded(_) | Record::ResultAppend(_) => {
                        panic!("{what}: {record:?}")
                    }
                    _ => {}
                }
            }
            assert_eq!(joined, [(at - 1, "steer")], "{what}");
            assert_eq!(asked.matches("look at this").count(), 1, "{what}: {asked}");
        }
    }
}
