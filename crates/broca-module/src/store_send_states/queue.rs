//! The facts about queued sends needed to compare notices, not a second delivery queue.

use std::collections::{BTreeMap, BTreeSet};

use super::{queued_send, IdKind, Record, Sent, Session, SessionBackend};
use crate::store_send_waits::{joins_a_run, recorded_order_can_join, PendingWaits, WaitContext};
use broca_records::floor::PREPAID_REFUSAL_FEATURE;
use broca_session_store::fold::operations::{
    AccountWaitState, Operations, Pending, ServiceWaits, SessionHoldState,
};
use broca_session_store::record::{
    AccountWait, PromoteOutcome, QueuedSend, RetentionEvent, SessionHold,
};
use cortexkit_role_llm_runner::awaits::RunAwaits;

#[derive(Default)]
pub(super) struct WaitQueue {
    entries: BTreeMap<String, Submission>,
    candidates: RunCandidates,
    hold: Option<SessionHoldState>,
    released: bool,
    run: Option<String>,
    going: bool,
    next_order: Option<(String, Order)>,
}

// By the run a send can join (None for any run), and whether it has an account wait.
// Run transitions need not visit unrelated sends or any sends when these buckets are empty.
type RunScope = (Option<String>, bool);
type EntryKey = (String, usize);

#[derive(Default)]
struct RunCandidates(BTreeMap<RunScope, BTreeSet<EntryKey>>);

impl RunCandidates {
    fn insert(&mut self, scope: RunScope, id: &str, index: usize) {
        self.0.entry(scope).or_default().insert((id.into(), index));
    }

    fn remove(&mut self, scope: &RunScope, id: &str, index: usize) {
        if let Some(keys) = self.0.get_mut(scope) {
            keys.remove(&(id.into(), index));
            if keys.is_empty() {
                self.0.remove(scope);
            }
        }
    }

    fn joining(&self, run: Option<&str>, held: bool) -> impl Iterator<Item = &EntryKey> {
        let run = run.map(str::to_owned);
        self.0
            .get(&(run.clone(), true))
            .into_iter()
            .chain(held.then(|| self.0.get(&(run, false))).flatten())
            .flatten()
    }
}

#[derive(Default)]
struct Submission {
    entries: Vec<Entry>,
    first: usize,
}

impl Submission {
    fn ranks(&self, interrupt: bool) -> impl Iterator<Item = &Entry> {
        self.entries
            .iter()
            .filter(move |entry| entry.interrupt == interrupt)
    }

    fn push(&mut self, interrupt: bool, noticed: Option<Noticed>) {
        // Operations queues interruptions ahead of plain sends, in arrival order within each group.
        if interrupt
            && self
                .entries
                .get(self.first)
                .is_some_and(|first| !first.interrupt)
        {
            self.first = self.entries.len();
        }
        self.entries.push(Entry { interrupt, noticed });
    }
}

struct Entry {
    interrupt: bool,
    // Even a send that cannot receive a notice can be the first entry addressed by a record.
    noticed: Option<Noticed>,
}

#[derive(Clone, Copy, Default)]
struct Order {
    ordered: bool,
    waits_for_run: bool,
    // Unknown if the delivery order could not be read or was not needed for this entry.
    can_join: Option<bool>,
}

struct Noticed {
    sent: Sent,
    order: Order,
    opted_in: bool,
    account: Option<Box<AccountWaitState>>,
    services: ServiceWaits,
    unsettled: Option<(u64, u64)>,
    promoted_into: Option<String>,
}

impl Noticed {
    fn new(sent: Sent, order: Order, opted_in: bool) -> Self {
        Self {
            sent,
            order,
            opted_in,
            account: None,
            services: ServiceWaits::default(),
            unsettled: None,
            promoted_into: None,
        }
    }

    fn restored(sent: Sent, pending: &Pending, can_join: Option<bool>) -> Self {
        Self {
            sent,
            order: Order {
                ordered: pending.ordered,
                waits_for_run: pending.waits_for_run == Some(true),
                can_join,
            },
            opted_in: pending.wait_for_account == Some(true),
            account: pending.account_wait.clone(),
            services: ServiceWaits::from(pending),
            unsettled: pending
                .spend_retry
                .as_ref()
                .map(|retry| (retry.first_wait_ms(), retry.deadline_ms())),
            promoted_into: pending.promoted_into.clone(),
        }
    }

    fn facts(&self) -> PendingWaits<'_> {
        PendingWaits {
            ordered: self.order.ordered,
            waits_for_run: self.order.waits_for_run,
            promoted_into: self.promoted_into.as_deref(),
            services: self.services,
            account_wait: self.account.as_deref(),
            unsettled: self.unsettled,
        }
    }

    fn awaits(&self, context: &WaitContext<'_>, now: u64) -> Option<RunAwaits> {
        // A restart and no wait compare alike here. A service wait replaces either one.
        context
            .active_wait(&self.facts(), self.order.can_join.unwrap_or(false), None)
            .map(|wait| wait.into_awaits(now))
    }

    fn needs_order(&self) -> bool {
        needs_order(
            self.order.ordered,
            self.promoted_into.is_some(),
            self.order.waits_for_run,
        )
    }

    fn run_scope(&self) -> Option<RunScope> {
        let run = match &self.promoted_into {
            Some(run) => Some(run.clone()),
            None if self
                .facts()
                .unpromoted_order_can_join(self.order.can_join.unwrap_or(false)) =>
            {
                None
            }
            None => return None,
        };
        Some((run, self.account.is_some()))
    }

    fn matches(&self, pending: &Pending) -> bool {
        pending.sender.as_ref() == Some(&self.sent.sender)
            && pending.send_id.as_ref() == Some(&self.sent.send_id)
            && self.opted_in == (pending.wait_for_account == Some(true))
            && self.order.ordered == pending.ordered
    }

    fn record_account(&mut self, wait: &AccountWait) {
        if !self.opted_in {
            return;
        }
        AccountWaitState::record(&mut self.account, wait);
    }
}

impl WaitQueue {
    pub(super) async fn restore<B: SessionBackend>(session: &Session<B>) -> Self {
        let operations = &session.operations;
        let mut queue = Self::from_context(operations);
        for pending in &operations.queue {
            let rank = queue.rank(pending);
            let noticed = restore_pending(session, pending, rank).await;
            queue.remember(&pending.submission_id, pending.interrupt, noticed);
        }
        queue
    }

    pub(super) fn replaced(&mut self, operations: &Operations) {
        let mut queue = Self::from_context(operations);
        for pending in &operations.queue {
            let id = &pending.submission_id;
            let rank = queue.rank(pending);
            let known = self
                .entries
                .get(id)
                .and_then(|submission| submission.ranks(pending.interrupt).nth(rank))
                .and_then(|entry| entry.noticed.as_ref())
                .filter(|known| known.matches(pending));
            let sent = known.map(|known| known.sent.clone()).or_else(|| {
                let key = pending.send_id.as_ref().filter(|key| *key != id)?;
                Some(Sent {
                    send_id: key.clone(),
                    sender: pending.sender.clone()?,
                })
            });
            let can_join = known
                .filter(|old| old.needs_order() && pending_needs_order(pending))
                .and_then(|old| old.order.can_join);
            let noticed = sent.map(|sent| Noticed::restored(sent, pending, can_join));
            queue.remember(id, pending.interrupt, noticed);
        }
        *self = queue;
    }

    fn from_context(operations: &Operations) -> Self {
        Self {
            hold: operations.session_hold().cloned(),
            released: operations.released_at_ms.is_some(),
            run: operations.run.as_ref().map(|run| run.run_id.clone()),
            going: operations.run_going,
            next_order: operations.ordered_next.as_ref().map(|id| {
                (
                    id.clone(),
                    Order {
                        ordered: true,
                        waits_for_run: operations.ordered_next_waits_for_run == Some(true),
                        can_join: None,
                    },
                )
            }),
            ..Self::default()
        }
    }

    fn rank(&self, pending: &Pending) -> usize {
        self.entries
            .get(&pending.submission_id)
            .map_or(0, |submission| submission.ranks(pending.interrupt).count())
    }

    fn remember(&mut self, id: &str, interrupt: bool, noticed: Option<Noticed>) {
        let submission = self.entries.entry(id.to_owned()).or_default();
        if let Some(scope) = noticed.as_ref().and_then(Noticed::run_scope) {
            self.candidates.insert(scope, id, submission.entries.len());
        }
        submission.push(interrupt, noticed);
    }

    pub(super) fn push(&mut self, send: &QueuedSend) -> Option<Sent> {
        let order = self
            .next_order
            .take()
            .filter(|(id, _)| id == &send.submission_id);
        let sent = queued_send(send);
        let noticed = sent.clone().map(|sent| {
            Noticed::new(
                sent,
                order.map_or_else(Order::default, |(_, order)| order),
                send.wait_for_account == Some(true),
            )
        });
        self.remember(
            &send.submission_id,
            send.delivery.as_deref() == Some("interrupt"),
            noticed,
        );
        sent
    }

    pub(super) fn remember_repaired(&mut self, id: &str, sent: Sent) {
        self.remember(id, false, Some(Noticed::new(sent, Order::default(), false)));
    }

    pub(super) fn remove(&mut self, id: &str) -> Option<Sent> {
        // A terminal record removes all entries with this id. Keep the existing lifecycle
        // recipient: the last keyed sender remembered for it.
        let mut last = None;
        for (index, entry) in self.entries.remove(id)?.entries.into_iter().enumerate() {
            if let Some(noticed) = entry.noticed {
                if let Some(scope) = noticed.run_scope() {
                    self.candidates.remove(&scope, id, index);
                }
                last = Some(noticed.sent);
            }
        }
        last
    }

    pub(super) fn update_context(&mut self, record: &Record) -> Vec<Sent> {
        match record {
            Record::DeliveryOrdered(ordered) => {
                let waits_for_run = !ordered
                    .order
                    .get("modes")
                    .and_then(serde_json::Value::as_array)
                    .is_some_and(|modes| modes.iter().any(|mode| mode == "idle_start"));
                let can_join = serde_json::from_value(ordered.order.clone())
                    .ok()
                    .map(|order| joins_a_run(&order));
                self.next_order = Some((
                    ordered.submission_id.clone(),
                    Order {
                        ordered: true,
                        waits_for_run,
                        can_join,
                    },
                ));
            }
            Record::RunStart(start) => return self.change_run(Some(&start.run_id), true),
            Record::Resumed(_) => return self.change_run(None, true),
            Record::Pause(_) | Record::RunEnd(_) => return self.change_run(None, false),
            Record::SessionHold(hold)
                if !self.released && hold.rev > self.hold.as_ref().map_or(0, |old| old.rev) =>
            {
                return self.change_hold(Some(hold));
            }
            Record::Retention(fact) if fact.event == RetentionEvent::Released => {
                self.released = true;
                return self.change_hold(None);
            }
            _ => {}
        }
        Vec::new()
    }

    fn change_hold(&mut self, change: Option<&SessionHold>) -> Vec<Sent> {
        let next = change.map(|hold| SessionHoldState {
            on: hold.on,
            rev: hold.rev,
            reason: hold.reason.clone(),
            changed_at_ms: hold.at_ms,
            since_ms: hold.on.then(|| {
                self.hold
                    .as_ref()
                    .and_then(|old| old.since_ms)
                    .unwrap_or(hold.at_ms)
            }),
            // Pause credit has no effect on a pending send's hold wait.
            credit_ms: 0,
            credit_since_ms: None,
        });
        let old = self.hold.as_ref();
        let going_run = self.going_run();
        let mut changed = Vec::new();
        if hold_wait(old) != hold_wait(next.as_ref()) {
            let before = WaitContext {
                hold: old,
                going_run,
            };
            let after = WaitContext {
                hold: next.as_ref(),
                going_run,
            };
            let now = crate::store_awaits::now_ms();
            changed.extend(
                self.entries
                    .values()
                    .flat_map(|submission| &submission.entries)
                    .filter_map(|entry| entry.noticed.as_ref())
                    // An unreadable order cannot safely answer a hold or run transition.
                    .filter(|noticed| !noticed.needs_order() || noticed.order.can_join.is_some())
                    .filter(|noticed| noticed.awaits(&before, now) != noticed.awaits(&after, now))
                    .map(|noticed| noticed.sent.clone()),
            );
        }
        self.hold = next;
        changed
    }

    fn going_run(&self) -> Option<&str> {
        self.run.as_deref().filter(|_| self.going)
    }

    fn change_run(&mut self, start: Option<&str>, going: bool) -> Vec<Sent> {
        let before = self.going_run();
        let after = start.or(self.run.as_deref()).filter(|_| going);
        let changed = if before == after {
            Vec::new()
        } else {
            self.changed_run_waits(before, after)
        };
        if let Some(run) = start {
            self.run = Some(run.to_owned());
        }
        self.going = going;
        changed
    }

    fn changed_run_waits(&self, before: Option<&str>, after: Option<&str>) -> Vec<Sent> {
        let held = self.hold.as_ref().is_some_and(|hold| hold.on);
        let mut keys = [
            before.map(Some),
            after.map(Some),
            // An unpromoted order joins any going run, so switching runs cannot affect it.
            (before.is_some() != after.is_some()).then_some(None),
        ]
        .into_iter()
        .flatten()
        .flat_map(|run| self.candidates.joining(run, held));
        let Some(first) = keys.next() else {
            return Vec::new();
        };
        let before = WaitContext {
            hold: self.hold.as_ref(),
            going_run: before,
        };
        let after = WaitContext {
            hold: self.hold.as_ref(),
            going_run: after,
        };
        let now = crate::store_awaits::now_ms();
        std::iter::once(first)
            .chain(keys)
            .filter_map(|(id, index)| self.entries[id].entries[*index].noticed.as_ref())
            .filter(|noticed| noticed.awaits(&before, now) != noticed.awaits(&after, now))
            .map(|noticed| noticed.sent.clone())
            .collect()
    }

    pub(super) fn update_wait(&mut self, record: &Record, now: u64) -> Option<Sent> {
        match record {
            Record::AccountWait(wait) => self.change_wait(&wait.submission_id, now, |noticed| {
                noticed.record_account(wait);
            }),
            Record::QueuedSpendRetry(retry) => {
                self.change_wait(retry.submission_id(), now, |noticed| {
                    noticed.services.clear_active();
                    noticed.unsettled = Some((retry.first_wait_ms(), retry.deadline_ms()));
                })
            }
            Record::StepSpendQuestion(_) | Record::ModelChange(_) | Record::KeySearch(_) => None,
            Record::SendWaiting(wait) => {
                let spending =
                    wait.reason == broca_session_store::record::SendWaitReason::SpendCheck;
                if spending && self.entries.get(&wait.submission_id)?.entries.len() != 1 {
                    return None;
                }
                self.change_wait(&wait.submission_id, now, |noticed| {
                    if !spending || !wait.waiting || noticed.account.is_none() {
                        noticed.services.apply(wait);
                    }
                })
            }
            Record::SendPromoted(promotion) if promotion.outcome == PromoteOutcome::Promoted => {
                self.change_wait(promotion.submission_id.as_deref()?, now, |noticed| {
                    noticed.promoted_into = Some(promotion.run_id.clone().unwrap_or_default());
                    noticed.order.waits_for_run = false;
                    noticed.services.clear_active();
                })
            }
            _ => None,
        }
    }

    fn change_wait(
        &mut self,
        id: &str,
        now: u64,
        change: impl FnOnce(&mut Noticed),
    ) -> Option<Sent> {
        let submission = self.entries.get_mut(id)?;
        let noticed = submission.entries[submission.first].noticed.as_mut()?;
        let context = WaitContext {
            hold: self.hold.as_ref(),
            going_run: self.run.as_deref().filter(|_| self.going),
        };
        let before = noticed.awaits(&context, now);
        let scope = noticed.run_scope();
        change(noticed);
        let next = noticed.run_scope();
        if scope != next {
            if let Some(scope) = scope {
                self.candidates.remove(&scope, id, submission.first);
            }
            if let Some(scope) = next {
                self.candidates.insert(scope, id, submission.first);
            }
        }
        (before != noticed.awaits(&context, now)).then(|| noticed.sent.clone())
    }
}

fn hold_wait(hold: Option<&SessionHoldState>) -> Option<(u64, Option<&str>)> {
    let hold = hold.filter(|hold| hold.on)?;
    Some((hold.since_ms?, hold.reason.as_deref()))
}

fn needs_order(ordered: bool, promoted: bool, waits_for_run: bool) -> bool {
    ordered && !promoted && !waits_for_run
}

fn pending_needs_order(pending: &Pending) -> bool {
    needs_order(
        pending.ordered,
        pending.was_promoted(),
        pending.waits_for_run == Some(true),
    )
}

async fn restore_pending<B: SessionBackend>(
    session: &Session<B>,
    pending: &Pending,
    rank: usize,
) -> Option<Noticed> {
    let sender = pending.sender.as_ref()?;
    let key = pending.send_id.as_ref()?;
    let id = pending.submission_id.as_str();
    let ambiguous = key == id;
    let needs_order = pending_needs_order(pending);
    let check_mode = pending.refuse_spend_limit.is_some()
        || session
            .head()
            .features
            .iter()
            .any(|name| name == PREPAID_REFUSAL_FEATURE);
    let records = if ambiguous || needs_order || check_mode {
        session.find_id(IdKind::SubmissionId, id).await.ok()
    } else {
        None
    };
    let original = records
        .as_deref()
        .and_then(|records| queued_as(records, id, pending.interrupt, rank));
    if check_mode && original?.0.refuse_spend_limit != pending.refuse_spend_limit {
        return None;
    }
    let sent = if ambiguous {
        // Pending::send_id also uses the submission id for a send with no caller key.
        let (send, _) = original?;
        let sent = queued_send(send)?;
        if sent.send_id != *key || sent.sender != *sender {
            return None;
        }
        sent
    } else {
        Sent {
            send_id: key.clone(),
            sender: sender.clone(),
        }
    };
    let can_join = if needs_order {
        original.and_then(|(_, order)| recorded_order_can_join(order, id).ok())
    } else {
        None
    };
    Some(Noticed::restored(sent, pending, can_join))
}

/// A terminal record removes all entries with this id. Since the last such record, match the
/// entry's position among sends of the same interrupt priority, including sends without a key.
/// Its delivery order is the one written for that entry, not an earlier entry with the same id.
fn queued_as<'a>(
    records: &'a [(u64, Record)],
    id: &str,
    interrupt: bool,
    mut rank: usize,
) -> Option<(&'a QueuedSend, &'a [(u64, Record)])> {
    let records = Record::current_queued_records(records, id);
    let mut order = &records[..0];
    for (index, (_, record)) in records.iter().enumerate() {
        match record {
            Record::DeliveryOrdered(_) => order = &records[index..=index],
            Record::QueuedSend(send) => {
                if (send.delivery.as_deref() == Some("interrupt")) == interrupt {
                    if rank == 0 {
                        return Some((send, order));
                    }
                    rank -= 1;
                }
                order = &records[..0];
            }
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod spend_mode_tests {
    use super::*;
    use broca_session_store::backend::{MemoryBackend, SessionAddr};
    use broca_session_store::codec::Message as _;
    use broca_session_store::head::SessionTriple;
    use broca_session_store::keys::{Cipher, DeploymentKey};
    use broca_session_store::record::Retraction;

    #[tokio::test]
    async fn spend_mode_exact_queued_recovery_checks_the_current_occurrence() {
        for (old, current) in [(None, Some(true)), (Some(true), None)] {
            let store = MemoryBackend::default();
            let key = DeploymentKey::new(1, &[5; 32]).creating(Cipher::None);
            let addr = SessionAddr("0123456789abcdef".into());
            let triple = SessionTriple {
                project_root: "/synthetic".into(),
                harness: "broca".into(),
                session: "mode".into(),
            };
            let mut session = Session::create(&store, addr.clone(), triple.clone(), &key, false)
                .await
                .unwrap();
            let mut send = QueuedSend::decode(b"\x12\x01s").unwrap();
            send.send_id = Some("sender-key".into());
            send.receipt = Some(
                serde_json::json!({"principal": serde_json::to_value(
                broca_protocol::BindPrincipal::Reserved { module_id: "synthetic".into() }
            ).unwrap()})
                .into(),
            );
            send.refuse_spend_limit = old;
            session
                .append(
                    &[
                        Record::QueuedSend(send.clone()),
                        Record::Retraction(Retraction {
                            submission_id: "s".into(),
                            ended: None,
                            failure: None,
                        }),
                    ],
                    true,
                )
                .await
                .unwrap();
            session.seal(None, 42).await.unwrap();
            send.refuse_spend_limit = current;
            session
                .append(&[Record::QueuedSend(send)], true)
                .await
                .unwrap();
            session.close().await.unwrap();

            let session = Session::load(&store, addr, &triple, &key).await.unwrap();
            let mut pending = session.operations.queue[0].clone();
            let noticed = restore_pending(&session, &pending, 0).await.unwrap();
            assert_eq!(noticed.sent.send_id, "sender-key");
            pending.refuse_spend_limit = old;
            assert!(restore_pending(&session, &pending, 0).await.is_none());
        }
    }
}
