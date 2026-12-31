use super::*;

#[cfg(test)]
mod tests;

type Waiting<'a> = (usize, &'a Pending, Arc<OrderedSend>);

pub(super) fn expired(pending: &Pending, send: Option<&OrderedSend>, now: u64) -> bool {
    if guarded_send(pending) {
        return false;
    }
    if pending.spend_retry.is_some() && pending.expires_at_ms.is_some() {
        pending.expired_at(now)
    } else {
        send.is_some_and(|send| send.order.expired_at(now))
    }
}

fn expired_record(pending: &Pending) -> SendEnded {
    SendEnded {
        submission_id: pending.submission_id.clone(),
        reason: Some(json!({"kind": "expired"})),
    }
}

pub(super) fn expire_before_boundary(
    operations: &Operations,
    waiting: &[Waiting<'_>],
    evidence: &BoundaryEvidence<'_>,
    now: u64,
) -> Vec<SendEnded> {
    let mut waiting = waiting.iter().peekable();
    operations
        .queue
        .iter()
        .enumerate()
        .filter_map(|(index, pending)| {
            let send = waiting
                .next_if(|(at, _, _)| *at == index)
                .map(|(_, _, send)| send.as_ref());
            (evidence.allows_action(pending) && expired(pending, send, now))
                .then(|| expired_record(pending))
        })
        .collect()
}

pub(super) fn first_unreadable_bound(
    operations: &Operations,
    waiting: &[Waiting<'_>],
    evidence: &BoundaryEvidence<'_>,
    run_id: &str,
    now: u64,
) -> usize {
    let mut waiting = waiting.iter().peekable();
    operations
        .queue
        .iter()
        .enumerate()
        .find_map(|(index, pending)| {
            let readable = waiting.next_if(|(at, _, _)| *at == index).is_some();
            if readable
                || pending.spend_retry.is_none()
                || !crate::inert::meets_boundary(pending, run_id)
            {
                return None;
            }
            let holds = if evidence.selected() {
                match evidence.read_of(pending) {
                    // A retry whose lookup failed momentarily keeps its place even when an
                    // expiry would otherwise let followers past it.
                    Some(SelectedRead::Transient) => true,
                    Some(SelectedRead::Ordinary) => !expired(pending, None, now),
                    Some(SelectedRead::Held) | None => false,
                }
            } else if evidence.read_of(pending) == Some(SelectedRead::Held) {
                false
            } else {
                !expired(pending, None, now)
            };
            holds.then_some(index)
        })
        .unwrap_or(operations.queue.len())
}

pub(in crate::run) struct StepDelivery<'a> {
    index: usize,
    pub pending: &'a Pending,
    pub send: Arc<OrderedSend>,
    pub mode: DeliveryMode,
    pub input: Vec<Message>,
}

/// Choose modes against the same prefix that will be delivered. A steer in the suffix cannot
/// count as the user message after a system template in the surviving prefix.
fn choose_step<'a>(
    waiting: &[Waiting<'a>],
    newest: Option<&Message>,
    now: u64,
    system_possible: &impl Fn(Option<&Message>, bool) -> bool,
) -> Vec<StepDelivery<'a>> {
    let last_user = waiting.iter().rposition(|(_, pending, send)| {
        send.tier_matches
            && !expired(pending, Some(send), now)
            && send.order.modes.contains(&DeliveryMode::Steer)
    });
    let mut preceding = newest.map(std::borrow::Cow::Borrowed);
    let mut deliveries = Vec::new();
    for (position, (index, pending, send)) in waiting.iter().enumerate() {
        if !send.tier_matches || expired(pending, Some(send), now) {
            continue;
        }
        let boundary = Boundary {
            turn_system: system_possible(
                preceding.as_deref(),
                last_user.is_some_and(|last| last > position),
            ),
            ..Boundary::STEP
        };
        let (mode, input) =
            match choose_mode(&send.order, boundary, appended_text(&send.input).is_some()) {
                Some(DeliveryMode::Steer) => (DeliveryMode::Steer, send.input.clone()),
                Some(DeliveryMode::TurnSystem) => (
                    DeliveryMode::TurnSystem,
                    turn_system_input(send, &pending.submission_id),
                ),
                _ => continue,
            };
        if let Some(last) = input.last() {
            preceding = Some(std::borrow::Cow::Owned(last.clone()));
        }
        deliveries.push(StepDelivery {
            index: *index,
            pending,
            send: Arc::clone(send),
            mode,
            input,
        });
    }
    deliveries
}

pub(in crate::run) enum StepSend<'a> {
    End(SendEnded),
    Deliver(StepDelivery<'a>),
}

pub(in crate::run) fn step_deliveries<'a>(
    operations: &'a Operations,
    conversation: &broca_session_store::fold::conversation::Conversation,
    ordered: &BoundarySends,
    run_id: &str,
    now: u64,
    system_possible: impl Fn(Option<&Message>, bool) -> bool,
) -> (usize, Vec<StepSend<'a>>) {
    let evidence = ordered.evidence();
    let waiting = sends_at_boundary(operations, &ordered.sends, &evidence, run_id);
    let newest = operations
        .run
        .as_ref()
        .and_then(|run| {
            run.pending_steers
                .iter()
                .rev()
                .find_map(|pending| pending.messages.last())
        })
        .or(conversation.newest().map(|message| &**message));
    if !operations.has_spend_retries() {
        // Keep the relative order and sequence numbers of legacy expiry and delivery records.
        let mut deliveries = choose_step(&waiting, newest, now, &system_possible)
            .into_iter()
            .peekable();
        let actions = waiting
            .iter()
            .filter_map(|(index, pending, send)| {
                if expired(pending, Some(send), now) {
                    Some(StepSend::End(expired_record(pending)))
                } else {
                    deliveries
                        .next_if(|delivery| delivery.index == *index)
                        .map(StepSend::Deliver)
                }
            })
            .collect();
        return (operations.queue.len(), actions);
    }

    let mut ends: Vec<_> = expire_before_boundary(operations, &waiting, &evidence, now)
        .into_iter()
        .map(StepSend::End)
        .collect();
    let unreadable = first_unreadable_bound(operations, &waiting, &evidence, run_id, now);
    let mut cut = operations.queue.len();
    loop {
        let prefix = waiting.partition_point(|(index, _, _)| *index < cut);
        let deliveries = choose_step(&waiting[..prefix], newest, now, &system_possible);
        let next_cut = deliveries
            .iter()
            .find(|delivery| delivery.pending.spend_retry.is_some())
            .map_or(unreadable, |delivery| delivery.index.min(unreadable));
        if next_cut >= cut {
            ends.extend(deliveries.into_iter().map(StepSend::Deliver));
            return (cut, ends);
        }
        cut = next_cut;
    }
}

/// A read-only preview for deciding whether a queued steer can ask a waiting call to hand back.
/// An unknown frozen route must agree under all of the live provider's placement policies.
pub async fn guarded_step_steers<B: broca_session_store::backend::SessionBackend>(
    session: &broca_session_store::session::Session<B>,
    frozen: Option<&broca_provider::wire::FrozenRenderConfig>,
    run_tier: Option<&str>,
    now: u64,
) -> std::collections::HashSet<String> {
    use broca_session_store::idindex::IdKind;

    let operations = &session.operations;
    let Some(run) = &operations.run else {
        return Default::default();
    };
    let selected = Writer::names_selected_turn(session);
    let refusal_mode = Writer::names_refusal_mode(session);
    let waiting = operations
        .queue
        .iter()
        .filter(|pending| pending.meets_boundaries_of(&run.run_id));
    let mut ordered = BoundarySends {
        watch: (selected || refusal_mode).then(|| {
            QueueBoundary::new(
                selected,
                refusal_mode,
                &waiting
                    .clone()
                    .map(|pending| pending.submission_id.as_str())
                    .collect::<Vec<_>>(),
            )
        }),
        ..BoundarySends::default()
    };
    for pending in waiting {
        if guarded_send(pending) {
            continue;
        }
        let id = &pending.submission_id;
        let bound = pending.spend_retry.is_some();
        let result = match session.find_id(IdKind::SubmissionId, id).await {
            Ok(mut records) => {
                if refusal_mode
                    && guarded_or_missing(
                        Record::current_queued_records(&records, id)
                            .iter()
                            .map(|(_, record)| record),
                    )
                {
                    ordered
                        .selected_reads
                        .insert(id.clone(), SelectedRead::Held);
                    continue;
                }
                if selected || operations.exact_queued_records(&records, id).is_some() {
                    let len = Record::current_queued_records(&records, id).len();
                    records.drain(..records.len() - len);
                }
                if selected || refusal_mode {
                    if selected && guarded_or_missing(records.iter().map(|(_, record)| record)) {
                        continue;
                    }
                    ordered
                        .selected_reads
                        .insert(id.clone(), SelectedRead::Ordinary);
                }
                if run_tier.is_none()
                    && !pending.joins_run(&run.run_id)
                    && records.iter().any(|(_, record)| match record {
                        Record::QueuedSend(send) => {
                            !matches!(crate::queue::service_tier_level(send), Ok(None))
                        }
                        _ => false,
                    })
                {
                    return Default::default();
                }
                let records: Vec<_> = records.into_iter().map(|(_, record)| record).collect();
                ordered_send(
                    id,
                    pending.joins_run(&run.run_id),
                    bound,
                    &records,
                    run_tier.unwrap_or_default(),
                )
            }
            Err(_) if refusal_mode => {
                ordered
                    .selected_reads
                    .insert(id.clone(), SelectedRead::Held);
                continue;
            }
            Err(error) if selected => {
                if let Some(status) = selected_read_failure(&error) {
                    ordered.selected_reads.insert(id.clone(), status);
                }
                continue;
            }
            Err(error) => Err(error.into()),
        };
        match result {
            Ok(Ok(send)) => {
                ordered.sends.insert(id.clone(), Arc::new(send));
            }
            _ if refusal_mode => {
                ordered
                    .selected_reads
                    .insert(id.clone(), SelectedRead::Held);
            }
            Ok(Err(_)) => {}
            Err(_) if bound => {}
            Err(_) => return Default::default(),
        }
    }
    step_steers_under_route(
        operations,
        &session.conversation,
        &ordered,
        &run.run_id,
        now,
        frozen,
    )
}

fn step_steers_under_route(
    operations: &Operations,
    conversation: &broca_session_store::fold::conversation::Conversation,
    ordered: &BoundarySends,
    run_id: &str,
    now: u64,
    frozen: Option<&broca_provider::wire::FrozenRenderConfig>,
) -> std::collections::HashSet<String> {
    let choose =
        |possible: &dyn Fn(Option<&Message>, bool) -> bool| -> std::collections::HashSet<String> {
            step_deliveries(operations, conversation, ordered, run_id, now, possible)
                .1
                .into_iter()
                .filter_map(|send| match send {
                    StepSend::Deliver(delivery) if delivery.mode == DeliveryMode::Steer => {
                        Some(delivery.pending.submission_id.clone())
                    }
                    _ => None,
                })
                .collect()
        };
    if let Some(frozen) = frozen {
        return choose(&|preceding, followed| {
            broca_provider::turn_system::possible_after(frozen, preceding, followed)
        });
    }

    let always = choose(&|_, _| true);
    let never = choose(&|_, _| false);
    let last = choose(&|preceding, followed| {
        !followed
            && preceding.is_some_and(|message| {
                !message.turn_system && matches!(message.role, Role::User | Role::Tool)
            })
    });
    always
        .into_iter()
        .filter(|id| never.contains(id) && last.contains(id))
        .collect()
}
