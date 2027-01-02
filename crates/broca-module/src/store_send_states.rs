//! Send state notices (`event.broca.send_state.v1.{sender}`) of the sessions kept in the new
//! storage: each change of a keyed send's state, for the module that sent it.
//!
//! Occipital follows the sends its apps queue and AFT the notices it sends; both re-read
//! `session.send_status` when a notice arrives instead of polling every send they wait on.
//! Like run events, each notice is derived from one of the session's records once a barrier has
//! made that record durable, so no notice names a change a crash could take back.
//!
//! Which records change a send, and the state each moves it to:
//! - `QueuedSend`: queued, `pending`; a status re-read can see a restart wait in the receipt;
//! - `SendWaiting`, `AccountWait`, `SendPromoted`: still `pending`, if the wait a status re-read
//!   names changes;
//! - a hold revision, release, or going/paused run boundary: still `pending` for each queued
//!   send whose wait changes, all at the position of that record;
//! - `RunStart` naming the send, or a `Delivery` of it into a running run: `active`;
//! - `SendEnded`: `superseded` or `expired`, `finished` when a damaged log leaves unknown whether
//!   the send was delivered (`not_delivered` for a reason this build can't read);
//! - `Retraction`: `retracted`, or `finished` when admitting the send failed, or `not_delivered`
//!   when it names how the send ended undelivered;
//! - the `Pause` and `RunEnd` of the run a send started or was delivered into: `paused`,
//!   `finished`.
//!
//! Only a send that a module made (a reserved principal: a module the daemon launched, whose
//! module id ends the subject) and that carries the caller's own key (`send_id`) has notices: an
//! unkeyed send can't be re-read, and only a module has a durable bus consumer (one that keeps
//! its place across restarts) to read them. A seeded run (from an import or a fork) has none, as
//! it has no run events.

use std::collections::HashMap;
use std::sync::Arc;

use broca_protocol::send_states::SendStateNotice;
use broca_protocol::{BindIdentity, BindPrincipal};
use broca_session_store::backend::SessionBackend;
use broca_session_store::fold::operations::Operations;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::Record;
use broca_session_store::session::{AppendWait, AppendWaits, Appended, Session, SessionError};

mod queue;
use queue::WaitQueue;

/// One notice and the module it is for.
#[derive(Debug, Clone, PartialEq)]
pub struct SendStateChange {
    pub sender: String,
    pub notice: SendStateNotice,
}

/// Where the send state notices of a store session go once their records are durable.
pub trait SendStateSink: Send + Sync {
    /// The notices of records a barrier just made durable, in seq order. Notices of separate
    /// sends changed by one record have the same seq. Called on the
    /// session's writer, on a thread that other sessions share, so it writes nothing itself. It
    /// returns what the append waits for before it returns: the end of the write, but never the
    /// bus.
    fn durable(&self, session: &BindIdentity, changes: Vec<SendStateChange>) -> Option<AppendWait>;
}

/// A keyed send a module sent: its key and the module.
#[derive(Debug, Clone, PartialEq)]
struct Sent {
    send_id: String,
    sender: String,
}

/// The most sends one run carries notices for: the send that started it and the sends
/// delivered into it. Past it, later deliveries still have their `active` notice, but not the
/// run's pause and end, which their readers then learn on their next read.
const SENDS_PER_RUN: usize = 64;

/// Projects `session`'s appends into send state notices for `sink`, from its next append on.
/// The sends already queued and those of the run already open are remembered first, so a change
/// after the session reopens still names its send. None of them is told again what it was told
/// before.
pub async fn observe<B: SessionBackend>(
    session: &mut Session<B>,
    key: &BindIdentity,
    sink: Arc<dyn SendStateSink>,
) {
    let mut projector = Projector::new(key.clone(), sink);
    projector.waits = session.append_waits();
    projector.queued = WaitQueue::restore(session).await;
    let operations = &session.operations;
    if let Some(run) = operations.run.as_ref().filter(|run| run.finished.is_none()) {
        if let Some(start) = run
            .start
            .as_ref()
            .filter(|start| start.seeded != Some(true))
        {
            let mut sends = Vec::from_iter(run_start_send(start));
            if let Err(error) = restore_joined(session, &run.run_id, &mut sends).await {
                // Their senders still learn it on their next read.
                tracing::warn!(
                    session = ?key,
                    run_id = %run.run_id,
                    ?error,
                    "could not read which messages joined the open run; they get no notice of its end",
                );
            }
            projector.runs.insert(run.run_id.clone(), sends);
        }
    }
    session.add_folded_append_observer(Box::new(move |appended, _, operations| {
        projector.appended(appended, operations);
    }));
}

/// Adds to `sends` the keyed sends delivered into the session's open run `run_id`, in the order
/// they joined it and up to [`SENDS_PER_RUN`]. A joined send has left the queue, so only the
/// session's records still name it.
async fn restore_joined<B: SessionBackend>(
    session: &Session<B>,
    run_id: &str,
    sends: &mut Vec<Sent>,
) -> Result<(), SessionError> {
    let joined =
        |record: &Record| matches!(record, Record::Delivery(delivery) if delivery.run_id == run_id);
    let records = match session.kept_run_any(run_id, joined) {
        Some(false) => return Ok(()),
        Some(true) => session.kept_run_tail(run_id, 0),
        // The session was sealed since the run started.
        None => {
            let start = session
                .find_id(IdKind::RunId, run_id)
                .await?
                .into_iter()
                .find_map(|(seq, record)| matches!(record, Record::RunStart(_)).then_some(seq));
            match start {
                Some(start) => session.ledger_records_from(start).await?,
                None => return Ok(()),
            }
        }
    };
    for (_, record) in records.iter().filter(|(_, record)| joined(record)) {
        if sends.len() >= SENDS_PER_RUN {
            break;
        }
        let Record::Delivery(delivery) = record else {
            continue;
        };
        sends.extend(read_sent(session, &delivery.submission_id).await?);
    }
    Ok(())
}

/// The keyed send that was queued as `submission_id` and the module that sent it, if both are
/// known.
async fn read_sent<B: SessionBackend>(
    session: &Session<B>,
    submission_id: &str,
) -> Result<Option<Sent>, SessionError> {
    let named = session.find_id(IdKind::SubmissionId, submission_id).await?;
    Ok(named.iter().find_map(|(_, record)| match record {
        Record::QueuedSend(send) => queued_send(send),
        _ => None,
    }))
}

/// Tells `sink` of the sends that a repair of `session`'s damaged log ended, each queued or in a
/// run. `ended` holds the ends the repair wrote, which are durable. No actor is there while a
/// log is repaired, and one that opens the session later finds nothing queued or running, so
/// nobody else would tell the senders.
pub(crate) async fn tell_repaired<B: SessionBackend>(
    session: &Session<B>,
    key: &BindIdentity,
    sink: Arc<dyn SendStateSink>,
    ended: &[(u64, Record)],
) -> Result<(), SessionError> {
    let mut projector = Projector::new(key.clone(), sink);
    for (seq, record) in ended {
        match record {
            Record::SendEnded(send) => {
                if let Some(sent) = read_sent(session, &send.submission_id).await? {
                    projector
                        .queued
                        .remember_repaired(&send.submission_id, sent);
                }
            }
            Record::RunEnd(end) => {
                let named = session.find_id(IdKind::RunId, &end.run_id).await?;
                let start = named.iter().find_map(|(_, record)| match record {
                    Record::RunStart(start) if start.seeded != Some(true) => Some(start),
                    _ => None,
                });
                let Some(start) = start else {
                    continue;
                };
                let queued = match &start.submission_id {
                    Some(submission_id) => read_sent(session, submission_id).await?,
                    None => None,
                };
                let mut sends = Vec::from_iter(queued.or_else(|| run_start_send(start)));
                restore_joined(session, &end.run_id, &mut sends).await?;
                projector.runs.insert(end.run_id.clone(), sends);
            }
            _ => continue,
        }
        projector.project(*seq, record);
    }
    projector.release();
    Ok(())
}

/// The `send_id` of a queued send and the module that sent it, if both are known.
fn queued_send(send: &broca_session_store::record::QueuedSend) -> Option<Sent> {
    let receipt = send.receipt.as_ref()?.parse();
    let sender = receipt
        .get("sent_by")
        .or(receipt.get("principal"))
        .and_then(module_of)?;
    Some(Sent {
        send_id: send.send_id.clone()?,
        sender,
    })
}

/// The keyed send a run start names and the module that sent it, if both are known.
fn run_start_send(start: &broca_session_store::record::RunStart) -> Option<Sent> {
    let sender = start
        .run_choices
        .as_ref()
        .and_then(|choices| choices.pointer("/record/sent_by"))
        .and_then(module_of)?;
    Some(Sent {
        send_id: start.send_id.clone()?,
        sender,
    })
}

/// The module id of a recorded principal, when it names a module.
fn module_of(principal: &serde_json::Value) -> Option<String> {
    match serde_json::from_value(principal.clone()).ok()? {
        BindPrincipal::Reserved { module_id } => Some(module_id),
        _ => None,
    }
}

/// The state a send that ended undelivered moved to, from the end reason its record stores.
fn end_state(reason: Option<&serde_json::Value>) -> &'static str {
    reason
        .and_then(|reason| broca_records::record::SendEndReason::from_stored(reason).ok())
        .map_or("not_delivered", |reason| reason.as_str())
}

struct Projector {
    session: BindIdentity,
    session_ref: String,
    sink: Arc<dyn SendStateSink>,
    /// Where the append finds what the sink gave it to wait for.
    waits: AppendWaits,
    /// Notices of records appended without a barrier, released when a barrier makes them
    /// durable.
    unsynced: Vec<SendStateChange>,
    queued: WaitQueue,
    /// The keyed sends each open run started with or took delivery of, by run id.
    runs: HashMap<String, Vec<Sent>>,
}

impl Projector {
    fn new(session: BindIdentity, sink: Arc<dyn SendStateSink>) -> Self {
        Self {
            session_ref: broca_core::session_refs::agent_session_ref(&session),
            session,
            sink,
            waits: AppendWaits::default(),
            unsynced: Vec::new(),
            queued: WaitQueue::default(),
            runs: HashMap::new(),
        }
    }

    fn appended(&mut self, appended: Appended<'_>, operations: &Operations) {
        match appended {
            Appended::Records {
                first,
                records,
                durable,
            } => {
                for (offset, record) in records.iter().enumerate() {
                    self.project(first + offset as u64, record);
                }
                if durable {
                    self.release();
                }
            }
            Appended::Synced => self.release(),
            // Discard notices that haven't been released. Rebuild the wait projection from
            // the replacement's queue, which is what later status reads see.
            Appended::Replaced => {
                self.unsynced.clear();
                self.queued.replaced(operations);
                self.runs.clear();
            }
        }
    }

    fn release(&mut self) {
        if self.unsynced.is_empty() {
            return;
        }
        let changes = std::mem::take(&mut self.unsynced);
        if let Some(recorded) = self.sink.durable(&self.session, changes) {
            self.waits.push(recorded);
        }
    }

    fn notice(&mut self, sent: &Sent, seq: u64, state: &'static str) {
        self.unsynced.push(SendStateChange {
            sender: sent.sender.clone(),
            notice: SendStateNotice {
                v: 1,
                session_ref: self.session_ref.clone(),
                send_id: sent.send_id.clone(),
                seq,
                state,
            },
        });
    }

    fn joins_run(&mut self, run_id: &str, sent: Sent) {
        let sends = self.runs.entry(run_id.to_owned()).or_default();
        if sends.len() < SENDS_PER_RUN {
            sends.push(sent);
        }
    }

    fn project(&mut self, seq: u64, record: &Record) {
        match record {
            Record::QueuedSend(send) => {
                if let Some(sent) = self.queued.push(send) {
                    self.notice(&sent, seq, "pending");
                }
            }
            Record::AccountWait(_)
            | Record::SendWaiting(_)
            | Record::SendPromoted(_)
            | Record::QueuedSpendRetry(_) => {
                let now = crate::store_awaits::now_ms();
                if let Some(sent) = self.queued.update_wait(record, now) {
                    self.notice(&sent, seq, "pending");
                }
            }
            Record::StepSpendQuestion(_) | Record::ModelChange(_) | Record::KeySearch(_) => {}
            Record::RunStart(start) => {
                let queued = start
                    .submission_id
                    .as_ref()
                    .and_then(|submission| self.queued.remove(submission));
                if start.seeded != Some(true) {
                    if let Some(sent) = queued.or_else(|| run_start_send(start)) {
                        self.notice(&sent, seq, "active");
                        self.joins_run(&start.run_id, sent);
                    }
                }
            }
            Record::Delivery(delivery) => {
                if let Some(sent) = self.queued.remove(&delivery.submission_id) {
                    self.notice(&sent, seq, "active");
                    self.joins_run(&delivery.run_id, sent);
                }
            }
            Record::SendEnded(ended) => {
                if let Some(sent) = self.queued.remove(&ended.submission_id) {
                    self.notice(&sent, seq, end_state(ended.reason.as_ref()));
                }
            }
            Record::Retraction(retraction) => {
                if let Some(sent) = self.queued.remove(&retraction.submission_id) {
                    let state = match (&retraction.ended, &retraction.failure) {
                        (Some(ended), _) => end_state(Some(&ended.reason)),
                        (None, Some(_)) => "finished",
                        (None, None) => "retracted",
                    };
                    self.notice(&sent, seq, state);
                }
            }
            Record::Pause(pause) => {
                for sent in self.runs.get(&pause.run_id).cloned().unwrap_or_default() {
                    self.notice(&sent, seq, "paused");
                }
            }
            Record::RunEnd(end) => {
                for sent in self.runs.remove(&end.run_id).unwrap_or_default() {
                    self.notice(&sent, seq, "finished");
                }
            }
            _ => {}
        }
        // A run start has already taken its own send out of the queue, so that send gets the
        // active notice but no pending hint at the same position.
        for sent in self.queued.update_context(record) {
            self.notice(&sent, seq, "pending");
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    mod waits;

    use std::sync::Mutex;

    use broca_protocol::{PauseReason, RunFinishReason};
    use broca_session_store::record::{
        Delivery, Pause, QueuedSend, Retraction, RunEnd, RunStart, SendEnded,
    };
    use serde_json::json;

    use super::*;

    #[derive(Default)]
    struct Recorded(Mutex<Vec<Vec<SendStateChange>>>);

    impl SendStateSink for Recorded {
        fn durable(&self, _: &BindIdentity, changes: Vec<SendStateChange>) -> Option<AppendWait> {
            self.0.lock().unwrap().push(changes);
            None
        }
    }

    fn projector(sink: Arc<Recorded>) -> Projector {
        Projector::new(BindIdentity::new("/project", "broca", "s1"), sink)
    }

    fn module(id: &str) -> serde_json::Value {
        json!({"kind": "reserved", "module_id": id})
    }

    fn queued(submission: &str, send_id: Option<&str>, sent_by: serde_json::Value) -> Record {
        Record::QueuedSend(QueuedSend {
            wait_for_account: None,
            replaces_send_id: None,
            refuse_spend_limit: None,
            named_speaker: None,
            kept_notice: None,
            media: Vec::new(),
            submission_id: submission.into(),
            send_id: send_id.map(str::to_owned),
            input: Vec::new(),
            setup: Vec::new(),
            written_at_ms: None,
            ts_ms: None,
            request: None,
            receipt: Some(broca_protocol::json::Json::from_value(
                &json!({ "sent_by": sent_by }),
            )),
            delivery: None,
            message_marks: None,
        })
    }

    pub(crate) fn run_start(
        run: &str,
        submission: Option<&str>,
        send: Option<(&str, &str)>,
    ) -> Record {
        Record::RunStart(Box::new(RunStart {
            imported_ids: None,
            render_identity: None,
            model_follow: None,
            refuse_spend_limit: None,
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
            run_id: run.into(),
            model: serde_json::from_value(json!({"provider_module_id": "p", "model_id": "m"}))
                .unwrap(),
            setup: Vec::new(),
            renderer_version: 1,
            submission_id: submission.map(str::to_owned),
            send_id: send.map(|(id, _)| id.to_owned()),
            request_identity_digest: None,
            ts_ms: Some(1),
            written_at_ms: Some(1),
            session_class: None,
            retention_secs: None,
            title: None,
            context_limit: None,
            service_tier: None,
            route_decision_id: None,
            compaction_plan_version: None,
            auth_selection: None,
            run_choices: send.map(|(_, sender)| json!({"record": {"sent_by": module(sender)}})),
            origin: None,
            principal: None,
            scope: None,
            hooks: None,
            keep_warm: None,
            on_restart: None,
            seeded: None,
            refusal_schedule: None,
        }))
    }

    fn delivered(submission: &str, run: &str) -> Record {
        Record::Delivery(Delivery {
            submission_id: submission.into(),
            run_id: run.into(),
            mode: "steer".into(),
            input: Vec::new(),
            tool_call_id: None,
            appended_text: None,
            written_at_ms: None,
            tags_v1: None,
            input_listed: None,
            message: None,
        })
    }

    fn pause(run: &str) -> Record {
        Record::Pause(Pause {
            run_id: run.into(),
            reason: PauseReason::AuthRequired,
            ts_ms: None,
            error: None,
            account_limit: None,
            spend_limit: None,
            unsettled: None,
            routing_admission: None,
        })
    }

    fn end(run: &str) -> Record {
        Record::RunEnd(RunEnd {
            run_id: run.into(),
            reason: RunFinishReason::Completed,
            usage: None,
            ts_ms: None,
            retries_used: 0,
            interrupt_reason: None,
            error: None,
        })
    }

    /// Feeds `records` from seq 1, one durable batch each, and returns each notice as
    /// `(sender, send_id, seq, state)`.
    fn project(records: Vec<Record>) -> Vec<(String, String, u64, &'static str)> {
        let sink = Arc::new(Recorded::default());
        let mut projector = projector(Arc::clone(&sink));
        let operations = Operations::default();
        for (index, record) in records.into_iter().enumerate() {
            projector.appended(
                Appended::Records {
                    first: index as u64 + 1,
                    records: &[record],
                    durable: true,
                },
                &operations,
            );
        }
        let batches = std::mem::take(&mut *sink.0.lock().unwrap());
        batches
            .into_iter()
            .flatten()
            .map(|change| {
                (
                    change.sender,
                    change.notice.send_id,
                    change.notice.seq,
                    change.notice.state,
                )
            })
            .collect()
    }

    fn row(
        sender: &str,
        send: &str,
        seq: u64,
        state: &'static str,
    ) -> (String, String, u64, &'static str) {
        (sender.into(), send.into(), seq, state)
    }

    /// A queued send that starts its own run is pending, then active, then finished with the
    /// run; one delivered into that run is active from its delivery and follows the run's
    /// pause and end too. Each notice names the record's seq and the module that sent it.
    #[test]
    fn a_keyed_send_moves_from_pending_through_its_run() {
        let Record::QueuedSend(mut deferred) = queued("sub-1", Some("send-1"), module("occipital"))
        else {
            unreachable!("queued builds a queue record");
        };
        let mut receipt = deferred.receipt.as_ref().unwrap().parse();
        receipt["send_awaits"] = json!({
            "party": "runner", "reason": "runner_restart", "since_ms": 100, "deadline_ms": 90_100
        });
        deferred.receipt = Some(receipt.into());
        let notices = project(vec![
            Record::QueuedSend(deferred),
            run_start("run-1", Some("sub-1"), None),
            queued("sub-2", Some("steer-1"), module("aft")),
            delivered("sub-2", "run-1"),
            pause("run-1"),
            end("run-1"),
        ]);
        assert_eq!(
            notices,
            [
                row("occipital", "send-1", 1, "pending"),
                row("occipital", "send-1", 2, "active"),
                row("aft", "steer-1", 3, "pending"),
                row("aft", "steer-1", 4, "active"),
                row("occipital", "send-1", 5, "paused"),
                row("aft", "steer-1", 5, "paused"),
                row("occipital", "send-1", 6, "finished"),
                row("aft", "steer-1", 6, "finished"),
            ]
        );
    }

    /// The notices of the run `run-1`'s pause and end when the session, which holds `records`, was
    /// closed and opened again before both, sealed in between when `sealed`.
    async fn after_reopening(records: &[Record], sealed: bool) -> Vec<SendStateChange> {
        use broca_session_store::backend::{MemoryBackend, SessionAddr};
        use broca_session_store::head::SessionTriple;
        use broca_session_store::keys::DeploymentKey;

        let backend = MemoryBackend::default();
        let addr = SessionAddr("0123456789abcdef".into());
        let deployment = DeploymentKey::new(1, &[5; 32]);
        let triple = SessionTriple {
            project_root: "/project".into(),
            harness: "broca".into(),
            session: "s1".into(),
        };
        let mut session =
            Session::create(&backend, addr.clone(), triple.clone(), &deployment, false)
                .await
                .unwrap();
        session.append(records, true).await.unwrap();
        if sealed {
            session.seal(None, 1).await.unwrap();
        }
        session.close().await.unwrap();

        let mut session = Session::load(&backend, addr, &triple, &deployment)
            .await
            .unwrap();
        let sink = Arc::new(Recorded::default());
        let key = BindIdentity::new("/project", "broca", "s1");
        observe(
            &mut session,
            &key,
            Arc::clone(&sink) as Arc<dyn SendStateSink>,
        )
        .await;
        session.append(&[pause("run-1")], true).await.unwrap();
        session.append(&[end("run-1")], true).await.unwrap();
        let told = std::mem::take(&mut *sink.0.lock().unwrap());
        told.into_iter().flatten().collect()
    }

    /// A send that joined another sender's run hears of the run's pause and end after the session
    /// was closed and opened again, as the send that started the run does, and hears nothing twice.
    #[tokio::test]
    async fn a_joined_send_hears_the_runs_end_after_a_reopen() {
        let records = [
            queued("sub-2", Some("steer-1"), module("aft")),
            queued("sub-3", None, module("aft")),
            run_start("run-1", None, Some(("send-1", "occipital"))),
            queued("sub-4", Some("steer-2"), module("mc")),
            delivered("sub-2", "run-1"),
            delivered("sub-3", "run-1"),
            delivered("sub-4", "run-1"),
        ];
        for sealed in [false, true] {
            let told = after_reopening(&records, sealed).await;
            let mut said = Vec::new();
            for change in &told {
                let notice = &change.notice;
                said.push((
                    change.sender.as_str(),
                    notice.send_id.as_str(),
                    notice.state,
                ));
            }
            assert_eq!(
                said,
                [
                    ("occipital", "send-1", "paused"),
                    ("aft", "steer-1", "paused"),
                    ("mc", "steer-2", "paused"),
                    ("occipital", "send-1", "finished"),
                    ("aft", "steer-1", "finished"),
                    ("mc", "steer-2", "finished"),
                ],
                "sealed: {sealed}"
            );
            for state in ["paused", "finished"] {
                let of_state = told.iter().filter(|change| change.notice.state == state);
                let seqs: Vec<_> = of_state.map(|change| change.notice.seq).collect();
                assert_eq!(seqs, [seqs[0]; 3], "one record moved all three");
            }
        }
    }

    /// A run that more sends joined than one run carries notices for keeps to that many after a
    /// reopen, the ones that joined it first.
    #[tokio::test]
    async fn a_reopened_run_keeps_its_first_sends_only() {
        let mut records = vec![run_start("run-1", None, Some(("send-0", "aft")))];
        for index in 1..=SENDS_PER_RUN {
            let submission = format!("sub-{index}");
            let send_id = format!("send-{index}");
            records.push(queued(&submission, Some(&send_id), module("aft")));
            records.push(delivered(&submission, "run-1"));
        }
        let told = after_reopening(&records, false).await;
        let finished = told
            .iter()
            .filter(|change| change.notice.state == "finished")
            .map(|change| change.notice.send_id.clone());
        let first = (0..SENDS_PER_RUN).map(|index| format!("send-{index}"));
        assert!(finished.eq(first), "{told:?}");
    }

    /// A send that starts a run at once has no queued record: its run start names it and its
    /// sender. A replaced, expired, retracted, refused or undelivered send ends with its own
    /// notice, and so does one that a damaged log leaves of unknown delivery.
    #[test]
    fn a_direct_start_and_each_way_a_queued_send_ends_have_notices() {
        // The reasons as the queue writes them (`store_actor::ordered`).
        let superseded = serde_json::to_value(broca_records::record::SendEndReason::Superseded {
            by: broca_protocol::SubmissionId("sub-9".into()),
        })
        .unwrap();
        let expired = serde_json::to_value(broca_records::record::SendEndReason::Expired).unwrap();
        let ended = |submission: &str, reason: serde_json::Value| {
            Record::SendEnded(SendEnded {
                submission_id: submission.into(),
                reason: Some(reason),
            })
        };
        let notices = project(vec![
            run_start("run-1", Some("sub-0"), Some(("direct", "prefrontal-core"))),
            queued("sub-1", Some("a"), module("aft")),
            ended("sub-1", superseded),
            queued("sub-2", Some("b"), module("aft")),
            ended("sub-2", expired),
            queued("sub-3", Some("c"), module("aft")),
            Record::Retraction(Retraction {
                submission_id: "sub-3".into(),
                failure: None,
                ended: None,
            }),
            queued("sub-4", Some("d"), module("aft")),
            Record::Retraction(Retraction {
                submission_id: "sub-4".into(),
                failure: Some(json!({"class": "permanent"})),
                ended: None,
            }),
            queued("sub-5", Some("e"), module("aft")),
            Record::Retraction(Retraction {
                submission_id: "sub-5".into(),
                failure: Some(json!({"class": "transient"})),
                ended: Some(broca_session_store::record::QueueEnd {
                    reason: json!({"kind": "catalog_withdrawn"}),
                    at_ms: 7,
                }),
            }),
            queued("sub-6", Some("f"), module("aft")),
            // As the repair of a damaged log writes it (`Session::recover`).
            ended(
                "sub-6",
                json!({"code": "delivery_unknown", "cause": "storage_damage"}),
            ),
        ]);
        assert_eq!(
            notices,
            [
                row("prefrontal-core", "direct", 1, "active"),
                row("aft", "a", 2, "pending"),
                row("aft", "a", 3, "superseded"),
                row("aft", "b", 4, "pending"),
                row("aft", "b", 5, "expired"),
                row("aft", "c", 6, "pending"),
                row("aft", "c", 7, "retracted"),
                row("aft", "d", 8, "pending"),
                row("aft", "d", 9, "finished"),
                row("aft", "e", 10, "pending"),
                row("aft", "e", 11, "not_delivered"),
                row("aft", "f", 12, "pending"),
                row("aft", "f", 13, "finished"),
            ]
        );
    }

    /// A send that begins or stops waiting for the credential vault answers a status read
    /// differently, so its sender hears of it.
    #[test]
    fn a_send_that_waits_for_the_vault_has_a_notice_at_each_change() {
        use broca_session_store::record::{SendWaitReason, SendWaiting};
        let waits = |submission: &str, waiting| {
            Record::SendWaiting(SendWaiting {
                submission_id: submission.into(),
                reason: SendWaitReason::CredentialVaultUnavailable,
                first_refused_ms: 1,
                waiting,
                at_ms: 1,
            })
        };
        let notices = project(vec![
            queued("sub-1", Some("a"), module("aft")),
            waits("sub-1", true),
            waits("sub-9", true),
            waits("sub-1", false),
            run_start("run-1", Some("sub-1"), None),
        ]);
        assert_eq!(
            notices,
            [
                row("aft", "a", 1, "pending"),
                row("aft", "a", 2, "pending"),
                row("aft", "a", 4, "pending"),
                row("aft", "a", 5, "active"),
            ]
        );
    }

    /// Only a send that a module made and that carries the caller's `send_id` has notices: an
    /// unkeyed send can't be re-read, and a person's direct route has no durable bus consumer to
    /// read them.
    #[test]
    fn unkeyed_sends_and_sends_from_no_module_have_none() {
        let notices = project(vec![
            queued("sub-1", None, module("aft")),
            run_start("run-1", Some("sub-1"), None),
            queued("sub-2", Some("x"), json!({"kind": "direct"})),
            delivered("sub-2", "run-1"),
            end("run-1"),
        ]);
        assert!(notices.is_empty(), "{notices:?}");
    }

    /// A notice is released only once a barrier makes its record durable, and a revert takes
    /// back the notices of records not yet durable.
    #[test]
    fn notices_wait_for_their_barrier_and_go_with_a_revert() {
        let sink = Arc::new(Recorded::default());
        let mut projector = projector(Arc::clone(&sink));
        let operations = Operations::default();
        projector.appended(
            Appended::Records {
                first: 1,
                records: &[queued("sub-1", Some("a"), module("aft"))],
                durable: false,
            },
            &operations,
        );
        assert!(sink.0.lock().unwrap().is_empty());
        projector.appended(Appended::Synced, &operations);
        assert_eq!(sink.0.lock().unwrap().len(), 1);
        projector.appended(
            Appended::Records {
                first: 2,
                records: &[queued("sub-2", Some("b"), module("aft"))],
                durable: false,
            },
            &operations,
        );
        projector.appended(Appended::Replaced, &operations);
        projector.appended(Appended::Synced, &operations);
        assert_eq!(
            sink.0.lock().unwrap().len(),
            1,
            "the reverted notice is never released"
        );
    }
}
