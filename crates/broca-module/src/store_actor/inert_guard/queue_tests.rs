use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use broca_protocol::{Delivery, DeliveryOrder, PauseReason, RunFinishReason, SubmissionId};
use broca_session_loop::parts::MemoryParts;
use broca_session_loop::queue;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::keys::Cipher;
use broca_session_store::record::{
    DeliveryOrdered, Pause, PromoteOutcome, Retention, RetentionEvent, RunEnd, RunStart,
    SendPromoted, SendWaitReason, SendWaiting,
};
use cortexkit_role_llm_runner::sealed::FreezeRequest;
use serde_json::{json, Value};

use super::super::tests::{
    bind, deployment, executor, text_step, triple, untooled, LoopExecutor, ADDR,
};
use super::*;

mod commands;
mod endings;
mod interrupts;
mod mixed;
mod queue_changes;
mod recovery_matrix;

type Actor = StoreActor<&'static MemoryBackend>;
const MARKED: &str = "sub-marked";
const CIPHERS: [Cipher; 2] = [Cipher::None, Cipher::XChaCha20Poly1305];

struct Rig {
    backend: &'static MemoryBackend,
    parts: SharedParts,
    executor: Arc<LoopExecutor>,
}

impl Rig {
    async fn new(cipher: Cipher) -> (Self, Actor) {
        Self::with_parts(cipher, SharedParts::new(Box::new(MemoryParts::default()))).await
    }

    async fn with_parts(cipher: Cipher, parts: SharedParts) -> (Self, Actor) {
        let rig = Self {
            backend: Box::leak(Box::default()),
            parts,
            executor: Arc::new(executor(
                (0..5)
                    .map(|id| text_step(&format!("a{id}"), "answer"))
                    .collect(),
                None,
            )),
        };
        let session = Session::create(
            rig.backend,
            SessionAddr(ADDR.into()),
            triple(),
            &deployment().creating(cipher),
            false,
        )
        .await
        .unwrap();
        let actor = rig.actor(session);
        (rig, actor)
    }

    fn actor(&self, session: Session<&'static MemoryBackend>) -> Actor {
        Actor::new(
            bind(),
            session,
            self.executor.clone(),
            Box::new(self.parts.clone()),
        )
    }

    async fn reopen(&self, actor: Actor) -> Actor {
        actor.session.close().await.unwrap();
        self.actor(
            Session::load(
                self.backend,
                SessionAddr(ADDR.into()),
                &triple(),
                &deployment(),
            )
            .await
            .unwrap(),
        )
    }

    fn calls(&self) -> usize {
        self.executor.provider.inner.calls().len()
    }
}

fn queued(actor: &mut Actor, id: &str, marked: bool, order: Option<Value>) -> Vec<Record> {
    let send = queue::queued_send(
        id,
        id.strip_prefix("sub-"),
        &untooled(id),
        &queue::Receipt::default(),
        queue::Queued::default(),
        None,
        &mut actor.parts,
    )
    .unwrap();
    let mut records = Vec::new();
    if let Some(order) = order {
        records.push(Record::DeliveryOrdered(DeliveryOrdered {
            submission_id: id.into(),
            order,
            sent_by: None,
        }));
    }
    let mut send = send;
    send.refuse_spend_limit = marked.then_some(true);
    records.push(Record::QueuedSend(send));
    records
}

async fn append(actor: &mut Actor, records: &[Record]) {
    actor
        .append_own_batch_with_media(records, &[])
        .await
        .unwrap();
}

fn vault_wait(id: &str) -> Record {
    Record::SendWaiting(SendWaiting {
        submission_id: id.into(),
        reason: SendWaitReason::CredentialVaultUnavailable,
        first_refused_ms: 1,
        at_ms: 1,
        waiting: true,
    })
}

fn queue_ids(actor: &Actor) -> Vec<&str> {
    actor
        .session
        .operations()
        .queue
        .iter()
        .map(|pending| pending.submission_id.as_str())
        .collect()
}

fn assert_no_automatic_end(records: &[(u64, Record)], id: &str) {
    assert!(
        !records.iter().any(|(_, record)| match record {
            Record::SendEnded(end) => end.submission_id == id,
            Record::Retraction(end) => end.submission_id == id,
            Record::RunStart(start) => start.submission_id.as_deref() == Some(id),
            _ => false,
        }),
        "a held send was consumed or ended: {id}"
    );
}

#[derive(Clone, Copy, Debug)]
enum Obstacle {
    Expired,
    VaultWait,
    RefusedList,
    UnreadableStart,
    UnpreparableStart,
    NoIdleStart,
}

struct RefusedList(Arc<AtomicUsize>);

#[async_trait::async_trait]
impl crate::executor::SendListCheck for RefusedList {
    fn permitted_for(&self) -> Option<Duration> {
        None
    }

    fn list_id(&self) -> Option<String> {
        None
    }

    async fn may_admit(&self, _: Duration) -> Result<(), broca_core::RunError> {
        Err(broca_core::RunError::Config(
            "the synthetic list was refused".into(),
        ))
    }
}

#[async_trait::async_trait]
impl RunExecutor for RefusedList {
    fn send_list_check(&self) -> Option<Arc<dyn crate::executor::SendListCheck>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Some(Arc::new(Self(self.0.clone())))
    }

    async fn execute_on_store(
        &self,
        _: StoreRunJob,
        _: mpsc::Sender<broca_core::OutputEvent>,
    ) -> StoreRunEnd {
        panic!("a run was started despite the refused model list");
    }
}

#[tokio::test]
async fn marked_queue_survives_each_drain_and_freeze_obstacle() {
    for cipher in CIPHERS {
        for obstacle in [
            Obstacle::Expired,
            Obstacle::VaultWait,
            Obstacle::RefusedList,
            Obstacle::UnreadableStart,
            Obstacle::UnpreparableStart,
            Obstacle::NoIdleStart,
        ] {
            for freeze in [false, true] {
                let (rig, mut actor) = Rig::new(cipher).await;
                let order = match obstacle {
                    Obstacle::Expired => Some(json!({"modes":["idle_start"], "expires_at_ms": 1})),
                    Obstacle::NoIdleStart => Some(json!({"modes":["tool_result"]})),
                    _ => None,
                };
                let mut records = queued(&mut actor, MARKED, true, order);
                let Some(Record::QueuedSend(send)) = records.last_mut() else {
                    unreachable!()
                };
                match obstacle {
                    Obstacle::VaultWait => records.push(vault_wait(MARKED)),
                    Obstacle::UnreadableStart => send.request = None,
                    Obstacle::UnpreparableStart => {
                        send.receipt = Some(json!({"session_class":"not-a-storage-class"}).into());
                    }
                    _ => {}
                }
                records.extend(queued(&mut actor, "sub-behind", false, None));
                append(&mut actor, &records).await;
                let mut actor = rig.reopen(actor).await;
                let checks = Arc::new(AtomicUsize::new(0));
                if matches!(obstacle, Obstacle::RefusedList) {
                    actor.executor = Arc::new(RefusedList(checks.clone()));
                }
                let starts_behind = matches!(obstacle, Obstacle::NoIdleStart);
                assert!(actor.vault_wait_deadline().is_none(), "{obstacle:?}");
                if freeze {
                    let request = FreezeRequest::new("move-one", "freeze-one");
                    let frozen = actor.freeze_for_move(request.clone()).await.unwrap();
                    assert!(!frozen.idle, "{obstacle:?}");
                    assert_eq!(actor.run.is_some(), starts_behind, "{obstacle:?}");
                    actor.run_to_end().await;
                    assert_eq!(
                        actor.freeze_for_move(request).await.unwrap().idle,
                        starts_behind,
                        "{obstacle:?}"
                    );
                } else {
                    actor.recover().await;
                    assert_eq!(actor.run.is_some(), starts_behind, "{obstacle:?}");
                    actor.run_to_end().await;
                }
                assert_eq!(checks.load(Ordering::SeqCst), 0);
                assert_eq!(rig.calls(), usize::from(starts_behind));
                assert_eq!(
                    queue_ids(&actor),
                    if starts_behind {
                        vec![MARKED]
                    } else {
                        vec![MARKED, "sub-behind"]
                    }
                );
                assert_no_automatic_end(&actor.session.open_log_records().await.unwrap(), MARKED);
                actor.session.close().await.unwrap();
            }
        }
    }
}

async fn live(
    actor: &mut StoreActor<impl SessionBackend + Send + Sync + 'static>,
    id: &str,
    delivery: Delivery,
    order: Option<Value>,
) -> SendOutcome {
    live_request(actor, id, delivery, order, untooled(id)).await
}

async fn live_request(
    actor: &mut StoreActor<impl SessionBackend + Send + Sync + 'static>,
    id: &str,
    delivery: Delivery,
    order: Option<Value>,
    mut request: broca_protocol::request::SubmissionRequest,
) -> SendOutcome {
    let order: Option<DeliveryOrder> = order.map(|value| serde_json::from_value(value).unwrap());
    if delivery == Delivery::Steer {
        request
            .inherit_frozen
            .insert(broca_protocol::request::InheritedParam::Model);
    }
    let (reply, mut answer) = oneshot::channel();
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        assert!(
            !actor
                .handle(LineageCmd::Send {
                    send: crate::session_cmd::ActorSend {
                        opening_agent_id: None,
                        list_wait: Default::default(),
                        session_class: None,
                        retention: None,
                        stop_sequences_named: false,
                        conversation_key: None,
                        title: None,
                        run_id: Some(RunId(id.into())),
                        request: Box::new(request),
                        kind: crate::executor::RunKind::FreshOrResume,
                        key: crate::actor::SendKey::SendId(id.into()),
                        skip_materialization: false,
                        delivery,
                        plan: None,
                        order: order.map(Box::new),
                    },
                    reply,
                })
                .await
        );
        match answer.try_recv() {
            Ok(outcome) => outcome,
            Err(oneshot::error::TryRecvError::Empty) => {
                assert!(actor.run.is_some(), "an unanswered send has no task");
                // A fresh run's reply waits for its task's durable start. Drive the task's
                // writer requests because there is no separate actor command loop in this rig.
                actor.run_to_end().await;
                answer.await.unwrap()
            }
            Err(error) => panic!("the send reply was dropped: {error}"),
        }
    })
    .await
    .expect("the actor answers the send")
}

fn assert_pending(outcome: SendOutcome, id: &str) {
    assert!(
        matches!(&outcome, SendOutcome::Pending { submission_id, .. } if submission_id.0 == format!("sub-{id}")),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn marked_queue_preserves_order_on_open_and_for_live_sends_until_retracted() {
    for cipher in CIPHERS {
        let (rig, mut actor) = Rig::new(cipher).await;
        let mut records = queued(&mut actor, "sub-ahead", false, None);
        records.extend(queued(&mut actor, MARKED, true, None));
        records.extend(queued(&mut actor, "sub-behind", false, None));
        append(&mut actor, &records).await;
        let mut actor = rig.reopen(actor).await;
        actor.recover().await;
        actor.run_to_end().await;
        assert_eq!(rig.calls(), 1);
        assert_eq!(queue_ids(&actor), [MARKED, "sub-behind"]);

        assert_pending(
            live(&mut actor, "live", Delivery::Queue, None).await,
            "live",
        );
        assert_eq!(rig.calls(), 1);
        assert_pending(
            live(&mut actor, "interrupt", Delivery::Interrupt, None).await,
            "interrupt",
        );
        actor.run_to_end().await;
        assert_eq!(rig.calls(), 2);
        assert_eq!(
            actor.session.operations().run.as_ref().unwrap().run_id,
            "interrupt"
        );
        assert_eq!(queue_ids(&actor), [MARKED, "sub-behind", "sub-live"]);

        let mut actor = rig.reopen(actor).await;
        actor.recover().await;
        assert_eq!(rig.calls(), 2);
        assert_no_automatic_end(&actor.session.open_log_records().await.unwrap(), MARKED);
        assert_eq!(
            actor.retract(SubmissionId(MARKED.into())).await,
            RetractOutcome::Retracted
        );
        actor.run_to_end().await;
        assert_eq!(rig.calls(), 4);
        assert!(queue_ids(&actor).is_empty());
        assert_eq!(
            actor.retract(SubmissionId(MARKED.into())).await,
            RetractOutcome::NotPending
        );
        actor.session.close().await.unwrap();
    }
}

#[tokio::test]
async fn marked_queue_releases_the_next_starter_when_replaced_after_reopen() {
    for cipher in CIPHERS {
        let (rig, mut actor) = Rig::new(cipher).await;
        let mut records = queued(
            &mut actor,
            MARKED,
            true,
            Some(json!({"modes":["idle_start"], "dedupe_key":"replace-me"})),
        );
        records.extend(queued(&mut actor, "sub-behind", false, None));
        append(&mut actor, &records).await;
        let mut actor = rig.reopen(actor).await;
        actor.recover().await;
        assert_eq!(rig.calls(), 0);
        // The replacement cannot start a run; it's the removal of the held send that releases the drain.
        let replacement = json!({"modes":["tool_result"], "dedupe_key":"replace-me"});
        assert_pending(
            live(
                &mut actor,
                "replacement",
                Delivery::Queue,
                Some(replacement),
            )
            .await,
            "replacement",
        );
        actor.run_to_end().await;
        assert_eq!(rig.calls(), 1);
        assert_eq!(queue_ids(&actor), ["sub-replacement"]);
        assert!(actor.session.open_log_records().await.unwrap().iter().any(|(_, record)| matches!(record,
            Record::SendEnded(end) if end.submission_id == MARKED && end.reason == Some(json!({"kind":"superseded", "by":"sub-replacement"}))
        )));
        actor.session.close().await.unwrap();
    }
}

#[tokio::test]
async fn marked_queue_does_not_hold_back_ordinary_expiry_or_vault_wait() {
    for cipher in CIPHERS {
        let (rig, mut actor) = Rig::new(cipher).await;
        let mut records = queued(
            &mut actor,
            "sub-expired-ahead",
            false,
            Some(json!({"modes":["idle_start"], "expires_at_ms": 1})),
        );
        records.extend(queued(&mut actor, MARKED, true, None));
        records.extend(queued(
            &mut actor,
            "sub-expired-behind",
            false,
            Some(json!({"modes":["idle_start"], "expires_at_ms": 1})),
        ));
        records.extend(queued(&mut actor, "sub-vault-behind", false, None));
        records.push(vault_wait("sub-vault-behind"));
        append(&mut actor, &records).await;
        let mut actor = rig.reopen(actor).await;
        actor.recover().await;
        assert_eq!(rig.calls(), 0);
        assert_eq!(queue_ids(&actor), [MARKED]);
        let records = actor.session.open_log_records().await.unwrap();
        let expired: Vec<_> = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::SendEnded(end) if end.reason == Some(json!({"kind":"expired"})) => {
                    Some(end.submission_id.as_str())
                }
                _ => None,
            })
            .collect();
        assert_eq!(expired, ["sub-expired-ahead", "sub-expired-behind"]);
        assert!(records.iter().any(|(_, record)| matches!(record,
            Record::Retraction(end) if end.submission_id == "sub-vault-behind" && end.ended.is_some()
        )));
        assert_no_automatic_end(&records, MARKED);
        actor.session.close().await.unwrap();
    }
}

#[tokio::test]
async fn marked_queue_survives_automatic_retraction_in_a_released_session() {
    for cipher in CIPHERS {
        let (rig, mut actor) = Rig::new(cipher).await;
        let order = json!({"modes":["tool_result"]});
        let mut records = queued(&mut actor, MARKED, true, Some(order.clone()));
        records.extend(queued(&mut actor, "sub-ordinary", false, Some(order)));
        records.push(Record::Retention(Retention {
            event: RetentionEvent::Released,
            at_ms: 1,
            policy: None,
        }));
        append(&mut actor, &records).await;
        let mut actor = rig.reopen(actor).await;
        actor.recover().await;
        assert_eq!(rig.calls(), 0);
        assert_eq!(queue_ids(&actor), [MARKED]);
        let records = actor.session.open_log_records().await.unwrap();
        assert!(records.iter().any(|(_, record)| matches!(record,
            Record::Retraction(end) if end.submission_id == "sub-ordinary"
        )));
        assert_no_automatic_end(&records, MARKED);
        actor.session.close().await.unwrap();
    }
}

fn promotion(id: &str) -> Record {
    Record::SendPromoted(SendPromoted {
        request_id: format!("promote-{id}"),
        caller: "caller".into(),
        send_id: id.strip_prefix("sub-").unwrap().into(),
        submission_id: Some(id.into()),
        outcome: PromoteOutcome::Promoted,
        reason: None,
        run_id: Some("first".into()),
        at_ms: 1,
    })
}

#[tokio::test]
async fn marked_queue_skips_ordered_and_promoted_sends_at_real_boundaries() {
    for cipher in CIPHERS {
        let (rig, mut actor) = Rig::new(cipher).await;
        let mut records = queued(&mut actor, "sub-first", false, None);
        for (id, marked) in [("sub-marked-promoted", true), ("sub-promoted", false)] {
            records.extend(queued(&mut actor, id, marked, None));
            records.push(promotion(id));
        }
        for (id, marked) in [("sub-marked-ordered", true), ("sub-ordered", false)] {
            records.extend(queued(
                &mut actor,
                id,
                marked,
                Some(json!({"modes":["steer"]})),
            ));
        }
        append(&mut actor, &records).await;
        let mut actor = rig.reopen(actor).await;
        actor.recover().await;
        actor.run_to_end().await;
        assert_eq!(rig.calls(), 1);
        assert_eq!(
            queue_ids(&actor),
            ["sub-marked-promoted", "sub-marked-ordered"]
        );
        let records = actor.session.open_log_records().await.unwrap();
        let delivered: Vec<_> = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::Delivery(delivery) => {
                    Some((delivery.run_id.as_str(), delivery.submission_id.as_str()))
                }
                _ => None,
            })
            .collect();
        assert_eq!(
            delivered,
            [("first", "sub-promoted"), ("first", "sub-ordered")]
        );
        assert_no_automatic_end(&records, "sub-marked-promoted");
        assert_no_automatic_end(&records, "sub-marked-ordered");
        actor.session.close().await.unwrap();
    }
}

async fn marked_start(cipher: Cipher) -> (Rig, Actor, Box<RunStart>) {
    let (rig, actor, mut start) = ordinary_start(cipher).await;
    start.refuse_spend_limit = Some(true);
    (rig, actor, start)
}

async fn ordinary_start(cipher: Cipher) -> (Rig, Actor, Box<RunStart>) {
    let (parts, start, _) = recorded_start(cipher, untooled("original")).await;
    let (target, actor) = Rig::with_parts(cipher, parts).await;
    (target, actor, start)
}

async fn recorded_start(
    cipher: Cipher,
    request: broca_protocol::request::SubmissionRequest,
) -> (SharedParts, Box<RunStart>, Vec<Record>) {
    let (rig, mut producer) = Rig::new(cipher).await;
    let outcome = live_request(&mut producer, "original", Delivery::Queue, None, request).await;
    assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
    let mut start = None;
    let mut input = Vec::new();
    for (_, record) in producer.session.open_log_records().await.unwrap() {
        match record {
            Record::RunStart(record) => start = Some(record),
            Record::Input(_) => input.push(record),
            _ => {}
        }
    }
    producer.session.close().await.unwrap();
    (rig.parts, start.unwrap(), input)
}

#[tokio::test]
async fn marked_queue_parks_a_live_steer_to_a_restart_paused_run() {
    for cipher in CIPHERS {
        let (rig, mut actor, start) = marked_start(cipher).await;
        append(
            &mut actor,
            &[
                Record::RunStart(start),
                Record::Pause(Pause {
                    run_id: "original".into(),
                    reason: PauseReason::Restart,
                    ts_ms: Some(1),
                    error: None,
                    account_limit: None,
                    spend_limit: None,
                    routing_admission: None,
                }),
            ],
        )
        .await;
        let mut actor = rig.reopen(actor).await;
        let before = actor.session.next_seq();
        actor.recover().await;
        assert_pending(
            live(&mut actor, "steer", Delivery::Steer, None).await,
            "steer",
        );
        assert_eq!(rig.calls(), 0);
        assert_eq!(queue_ids(&actor), ["sub-steer"]);
        let run = actor.unfinished_run().unwrap();
        assert_eq!(run.paused, Some(PauseReason::Restart));
        assert!(run.pending_steers.is_empty());
        let added: Vec<_> = actor
            .session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(seq, record)| (seq >= before).then_some(record))
            .collect();
        assert!(
            added
                .iter()
                .all(|record| matches!(record, Record::WriterOpened(_) | Record::QueuedSend(_))),
            "{added:?}"
        );
        actor.session.close().await.unwrap();
    }
}

#[tokio::test]
async fn marked_queue_does_not_keep_a_finished_run_marked() {
    for cipher in CIPHERS {
        for reason in [
            RunFinishReason::Completed,
            RunFinishReason::Error,
            RunFinishReason::Cancelled,
        ] {
            for checkpoint in [false, true] {
                for drain in [false, true] {
                    let (rig, mut actor, start) = marked_start(cipher).await;
                    let mut records = vec![
                        Record::RunStart(start),
                        Record::RunEnd(RunEnd {
                            run_id: "original".into(),
                            reason,
                            usage: None,
                            ts_ms: Some(1),
                            retries_used: 0,
                            interrupt_reason: None,
                            error: None,
                        }),
                    ];
                    if drain {
                        records.extend(queued(&mut actor, "sub-next", false, None));
                    }
                    append(&mut actor, &records).await;
                    if checkpoint {
                        actor.session.seal(None, 42).await.unwrap();
                        actor = rig.reopen(actor).await;
                        assert!(!actor.session.open_log_records().await.unwrap().iter().any(
                            |(_, record)| matches!(
                                record,
                                Record::RunStart(_) | Record::RunEnd(_) | Record::QueuedSend(_)
                            )
                        ));
                    }
                    let run = actor.session.operations().run.as_ref().unwrap();
                    assert_eq!(run.finished, Some(reason));
                    assert_eq!(run.start.as_ref().unwrap().refuse_spend_limit, Some(true));
                    if drain {
                        actor.recover().await;
                        assert!(actor.run.is_some());
                    } else {
                        let outcome = live(&mut actor, "next", Delivery::Queue, None).await;
                        assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
                    }
                    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, actor.run_to_end())
                        .await
                        .expect("the ordinary run ends");
                    assert_eq!(rig.calls(), 1);
                    assert_eq!(
                        actor.session.operations().run.as_ref().unwrap().run_id,
                        "next"
                    );
                    assert!(queue_ids(&actor).is_empty());
                    actor.session.close().await.unwrap();
                }
            }
        }
    }
}
