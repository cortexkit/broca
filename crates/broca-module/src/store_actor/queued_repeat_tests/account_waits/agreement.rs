use super::*;
use crate::serve::ServeHandler;
use crate::store_open::{
    tests::{paused_closed_read_fixture, FIXTURE_NOW_MS},
    triple,
};
use broca_records::session_storage::StorageClass;
use broca_session_loop::queue;
use broca_session_store::backend::{LocalBackend, SessionBackend};
use broca_session_store::session::SessionHoldRefusal;
use cortexkit_role_llm_runner::awaits::RunAwaits;
use std::sync::atomic::{AtomicU64, Ordering};

const FIRST_WAIT_MS: u64 = 1_500_000_000_000;
const NEXT_MS: u64 = 1_900_000_300_000;

#[tokio::test]
async fn repeating_either_message_cannot_wake_the_account_wait_in_front() {
    check_idle_repeats(Delivery::Queue).await;
}

#[tokio::test]
async fn spending_check_receipt_keeps_its_deadline_on_repeat_and_after_a_seal() {
    use broca_session_store::record::{SendWaitReason, SendWaiting};
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let addr = SessionAddr(tests::ADDR.into());
    let session = Session::create(
        backend,
        addr.clone(),
        tests::triple(),
        &tests::deployment(),
        false,
    )
    .await
    .unwrap();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let provider = Arc::new(executor(
        vec![text_step("first", "One"), text_step("second", "Two")],
        None,
    ));
    let make = |session| {
        StoreActor::new(
            tests::bind(),
            session,
            provider.clone(),
            Box::new(parts.clone()),
        )
        .with_clock(Arc::new(|| FIRST_WAIT_MS + 59_999))
    };
    let mut actor = make(session);
    let restart = RunAwaits::runner_restart(1, 2);
    let wait = |first, waiting| {
        Record::SendWaiting(SendWaiting {
            submission_id: submission_id("first"),
            reason: SendWaitReason::SpendCheck,
            first_refused_ms: first,
            waiting,
            at_ms: FIRST_WAIT_MS + 10,
        })
    };
    let queue = [
        Record::QueuedSend(queued(&mut actor, "first", false, Some(restart.clone()))),
        wait(FIRST_WAIT_MS, true),
        Record::QueuedSend(queued(&mut actor, "second", false, None)),
    ];
    actor.session.append(&queue, true).await.unwrap();
    for sealed in [false, true] {
        if sealed {
            actor.session.seal(None, FIRST_WAIT_MS + 20).await.unwrap();
            actor.session.close().await.unwrap();
            actor = make(
                Session::load(
                    backend,
                    addr.clone(),
                    &tests::triple(),
                    &tests::deployment(),
                )
                .await
                .unwrap(),
            );
            actor
                .session
                .append(&[wait(FIRST_WAIT_MS + 500, true)], true)
                .await
                .unwrap();
        }
        let before = actor.session.position();
        let read = status(&mut actor, "first").await;
        assert_eq!(
            contract(&read)["send_awaits"],
            json!({"party":"runner","reason":"spend_check","since_ms":FIRST_WAIT_MS,"deadline_ms":FIRST_WAIT_MS+60_000})
        );
        assert_eq!(builder(&actor, "first", Some(&restart)).await, read);
        for name in ["second", "first"] {
            let expected = status(&mut actor, name).await;
            assert_eq!(wire(repeat(&mut actor, name, None).await, name), expected);
            assert_eq!(actor.session.position(), before);
            assert!(actor.run.is_none());
            assert!(provider.provider.inner.calls().is_empty());
        }
    }
    actor
        .session
        .append(&[wait(FIRST_WAIT_MS, false)], true)
        .await
        .unwrap();
    assert!(contract(&status(&mut actor, "first").await)
        .get("send_awaits")
        .is_none());
    actor.drain().await;
    actor.run_current_to_end().await;
    if actor.run.is_some() {
        actor.run_current_to_end().await;
    }
    assert_eq!(provider.provider.inner.calls().len(), 2);
    actor.session.close().await.unwrap();
}

#[tokio::test]
async fn repeating_an_interrupt_after_its_target_ended_keeps_the_account_wait() {
    check_idle_repeats(Delivery::Interrupt).await;
}

/// A simulated account choice. The actor must receive the grant on the
/// actual start write, not consume it when it stores the question.
struct Permitted(Arc<tests::LoopExecutor>);

#[async_trait::async_trait]
impl crate::executor::RunExecutor for Permitted {
    async fn execute_on_store(
        &self,
        mut job: crate::executor::StoreRunJob,
        out: tokio::sync::mpsc::Sender<broca_core::OutputEvent>,
    ) -> crate::executor::StoreRunEnd {
        use crate::store_media::tests::{account_question, Grant};
        let id = submission_id("first");
        if job.req.submission_id.as_ref().is_some_and(|s| s.0 == id) {
            job.writer
                .guard_queued_start(Arc::new(Grant(u64::MAX)))
                .unwrap();
            job.writer
                .append(&[account_question(&id)], true)
                .await
                .unwrap();
        }
        self.0.execute_on_store(job, out).await
    }
}

async fn check_idle_repeats(first: Delivery) {
    let now = Arc::new(AtomicU64::new(FIRST_WAIT_MS));
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let addr = SessionAddr(tests::ADDR.into());
    let session = Session::create(
        backend,
        addr.clone(),
        tests::triple(),
        &tests::deployment(),
        false,
    )
    .await
    .unwrap();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let provider = Arc::new(executor(
        vec![text_step("first", "One"), text_step("second", "Two")],
        None,
    ));
    let make = |session| {
        let clock = now.clone();
        let mut actor = StoreActor::new(
            tests::bind(),
            session,
            provider.clone(),
            Box::new(parts.clone()),
        )
        .with_clock(Arc::new(move || clock.load(Ordering::SeqCst)));
        // The replay guard must not be what prevents the repeated submissions from starting a run.
        crate::store_actor::queue_identity::tests::enable_replay(
            &mut actor,
            Arc::new(Permitted(provider.clone())),
        );
        actor
    };
    let mut actor = make(session);
    let wait = AccountWait {
        submission_id: submission_id("first"),
        since_ms: FIRST_WAIT_MS,
        cause_since_ms: FIRST_WAIT_MS,
        reason: AccountWaitReason::AccountFree,
        next_ms: None,
        pool_reset: None,
    };
    let records = [
        Record::QueuedSend(queued_mode(&mut actor, "first", true, None, first)),
        Record::AccountWait(wait),
        Record::QueuedSend(queued(&mut actor, "second", false, None)),
    ];
    actor.session.append(&records, true).await.unwrap();
    for reopened in [false, true] {
        if reopened {
            actor.session.seal(None, FIRST_WAIT_MS + 1).await.unwrap();
            actor.session.close().await.unwrap();
            actor = make(
                Session::load(
                    backend,
                    addr.clone(),
                    &tests::triple(),
                    &tests::deployment(),
                )
                .await
                .unwrap(),
            );
        }
        let before = actor.session.position();
        for (name, mode) in [("first", first), ("second", Delivery::Queue)] {
            let expected = status(&mut actor, name).await;
            assert_eq!(contract(&expected)["state"], "pending");
            assert_eq!(
                wire(repeat_mode(&mut actor, name, None, mode).await, name),
                expected
            );
            assert!(actor.run.is_none(), "repeat of {name} started admission");
            assert_eq!(actor.session.position(), before);
            assert!(provider.provider.inner.calls().is_empty());
        }
    }
    // Reopening reconstructs the alarm. Neither an ordinary drain nor an early wake
    // may bypass it, and both messages must still be deliverable when it fires.
    actor.drain().await;
    let due = actor
        .queued_send_deadline()
        .expect("restored account alarm");
    assert_eq!(due, FIRST_WAIT_MS + 2_000);
    now.store(due - 1, Ordering::SeqCst);
    actor.wake_queued_send().await;
    assert!(actor.run.is_none());
    assert!(provider.provider.inner.calls().is_empty());
    now.store(due, Ordering::SeqCst);
    actor.wake_queued_send().await;
    assert!(actor.run.is_some());
    actor.run_current_to_end().await;
    let receipt = contract(&status(&mut actor, "first").await);
    assert_eq!(receipt["delivered"]["ref"], run_id("first").0, "{receipt}");
    if actor.run.is_some() {
        actor.run_current_to_end().await;
    }
    assert_eq!(
        contract(&status(&mut actor, "second").await)["delivered"]["ref"],
        run_id("second").0
    );
    assert_eq!(provider.provider.inner.calls().len(), 2);
    actor.session.close().await.unwrap();
}

#[tokio::test]
async fn account_wait_envelopes_agree_between_first_reply_repeat_and_parked_reads() {
    use AccountWaitReason::*;
    let (root, runtime, registry, key) =
        paused_closed_read_fixture("closed-send-account-waits").await;
    let class = StorageClass::Ordinary;
    let addr = SessionAddr(broca_core::session_addr(&key));
    let backend = || runtime.backend(class);
    let vectors: Value = serde_json::from_str(include_str!(
        "../../../../../broca-module-serve/tests/fixtures/llm-runner-v1/wait-for-account.json"
    ))
    .unwrap();
    let cases = [
        (
            "account_limit",
            AccountLimit,
            1_900_000_000_000,
            Some(NEXT_MS),
        ),
        ("account_free", AccountFree, 1_900_000_001_000, None),
        (
            "concurrency_full",
            ConcurrencyFull,
            1_900_000_002_000,
            Some(1_900_000_005_000),
        ),
        ("auth_required", AuthRequired, 1_900_000_003_000, None),
        (
            "routing_hold",
            RoutingHold,
            1_900_000_004_000,
            Some(1_900_000_005_000),
        ),
        (
            "routing_hold_due",
            RoutingHold,
            1_600_000_000_000,
            Some(1_600_000_005_000),
        ),
    ];
    let writer = Session::load(backend(), addr.clone(), &triple(&key), runtime.deployment())
        .await
        .unwrap();
    let parts = runtime.parts_for(class, writer.head().cipher()).clone();
    let clock = Arc::new(AtomicU64::new(FIXTURE_NOW_MS));
    let mut actor = StoreActor::new(
        key.clone(),
        writer,
        runtime.executor().clone(),
        Box::new(parts),
    )
    .with_clock(Arc::new({
        let clock = clock.clone();
        move || clock.load(Ordering::Relaxed)
    }));
    for (index, (name, reason, cause_since_ms, next_ms)) in cases.iter().enumerate() {
        let submission_id = submission_id(name);
        let first = AccountWait {
            submission_id: submission_id.clone(),
            since_ms: FIRST_WAIT_MS + index as u64,
            cause_since_ms: FIRST_WAIT_MS + index as u64,
            reason: if *reason == AccountFree {
                AccountLimit
            } else {
                AccountFree
            },
            next_ms: None,
            pool_reset: None,
        };
        let queued = queued(&mut actor, name, true, None);
        actor
            .session
            .append(
                &[
                    Record::QueuedSend(queued),
                    Record::AccountWait(first.clone()),
                    Record::AccountWait(AccountWait {
                        since_ms: *cause_since_ms,
                        cause_since_ms: *cause_since_ms,
                        reason: *reason,
                        next_ms: *next_ms,
                        pool_reset: None,
                        submission_id,
                    }),
                ],
                true,
            )
            .await
            .unwrap();
    }
    let queued = queued(&mut actor, "ordinary", false, None);
    actor
        .session
        .append(&[Record::QueuedSend(queued)], true)
        .await
        .unwrap();
    let mut expected = Vec::new();
    let before = actor.session.position();
    for (index, (name, reason, cause_since_ms, next_ms)) in cases.iter().enumerate() {
        let pending = &actor.session.operations.queue[index];
        assert_eq!(pending.send_id.as_deref(), Some(send_id(name).as_str()));
        assert_eq!(pending.submission_id, submission_id(name));
        assert_eq!(pending.wait_for_account, Some(true));
        let wait = pending.account_wait.as_ref().unwrap();
        assert_eq!(wait.since_ms, FIRST_WAIT_MS + index as u64);
        assert_eq!(wait.cause_since_ms, *cause_since_ms);
        assert_eq!(wait.next_ms, *next_ms);
        assert_eq!(wait.reason, *reason);

        let mut sample = if *reason == RoutingHold {
            let mut runner = json!({"state":"pending", "send_awaits":{
                "party":"runner", "reason":"routing_hold", "since_ms":cause_since_ms
            }});
            if *name == "routing_hold" {
                runner["send_awaits"]["next_ms"] = json!(1_900_000_005_000_u64);
            }
            runner
        } else {
            vectors["pending"][name].clone()
        };
        sample["submission_id"] = json!(submission_id(name));
        if *reason == AuthRequired {
            assert!(sample["send_awaits"]["person"]
                .as_object_mut()
                .unwrap()
                .remove("on")
                .is_some());
        }
        let bytes = actor_answers(&mut actor, name, None).await;
        assert_eq!(contract(&bytes), sample, "{name}");
        expected.push((*name, bytes));
    }
    let ordinary = actor_answers(&mut actor, "ordinary", None).await;
    assert_eq!(
        ordinary,
        br#"{"state":"pending","submission_id":"sub-run-ordinary"}"#
    );
    expected.push(("ordinary", ordinary));
    let mut limit = contract(&expected[0].1);
    let at = actor.session.operations.queue[0].account_wait.clone();
    for now in [NEXT_MS - 1, NEXT_MS, NEXT_MS + 1] {
        clock.store(now, Ordering::Relaxed);
        if now == NEXT_MS {
            limit["send_awaits"]
                .as_object_mut()
                .unwrap()
                .remove("next_ms")
                .unwrap();
        }
        assert_eq!(
            contract(&builder(&actor, "account_limit", None).await),
            limit
        );
        assert_eq!(actor.session.operations.queue[0].account_wait, at);
    }
    assert_eq!(
        actor.session.position(),
        before,
        "a read or repeat appended a record"
    );
    actor.session.close().await.unwrap();

    for sealed in [false, true] {
        if sealed {
            let mut writer =
                Session::load(backend(), addr.clone(), &triple(&key), runtime.deployment())
                    .await
                    .unwrap();
            writer.seal(None, FIXTURE_NOW_MS).await.unwrap();
            writer.close().await.unwrap();
        }
        let at = Session::stored_position(&backend(), &addr, runtime.deployment())
            .await
            .unwrap();
        let loads = || runtime.views().memory(|_| 0).loads;
        let before = loads();
        for (name, bytes) in &expected {
            for _ in 0..2 {
                let reply = registry
                    .send_status(&key, &send_id(name), None)
                    .await
                    .unwrap();
                assert_eq!(
                    &serde_json::to_vec(&reply).unwrap(),
                    bytes,
                    "sealed {sealed}, {name}"
                );
            }
        }
        assert_eq!(loads(), before, "a whole window was loaded");
        assert!(registry.slot_state(&key).is_none(), "an actor was opened");
        assert_eq!(
            Session::stored_position(&backend(), &addr, runtime.deployment())
                .await
                .unwrap(),
            at
        );
    }
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}

pub(super) fn send_id(name: &str) -> String {
    format!("key-{name}")
}

pub(super) fn run_id(name: &str) -> RunId {
    RunId(format!("run-{name}"))
}

pub(super) fn submission_id(name: &str) -> String {
    format!("sub-{}", run_id(name).0)
}

fn ask() -> SubmissionRequest {
    untooled("synthetic queued request")
}

pub(super) fn queued<B: SessionBackend>(
    actor: &mut StoreActor<B>,
    name: &str,
    opt_in: bool,
    restart: Option<RunAwaits>,
) -> broca_session_store::record::QueuedSend {
    queued_mode(actor, name, opt_in, restart, Delivery::Queue)
}

fn queued_mode<B: SessionBackend>(
    actor: &mut StoreActor<B>,
    name: &str,
    opt_in: bool,
    restart: Option<RunAwaits>,
    delivery: Delivery,
) -> broca_session_store::record::QueuedSend {
    let request = ask();
    let receipt = queue::Receipt {
        request_identity_digest: Some(broca_core::send_identity_digest_with_conversation_key(
            &request, delivery, None,
        )),
        send_awaits: restart,
        ..Default::default()
    };
    let mut queued = queue::queued_send(
        &submission_id(name),
        Some(&send_id(name)),
        &request,
        &receipt,
        queue::Queued {
            delivery: (delivery != Delivery::Queue).then_some(delivery),
            ..Default::default()
        },
        None,
        &mut actor.parts,
    )
    .unwrap();
    queued.wait_for_account = opt_in.then_some(true);
    queued
}

pub(super) fn contract(bytes: &[u8]) -> Value {
    let value: Value = serde_json::from_slice(bytes).unwrap();
    let contract: SendReply = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(serde_json::to_value(contract).unwrap(), value);
    value
}

pub(super) async fn builder<B: SessionBackend + Send + Sync + 'static>(
    actor: &StoreActor<B>,
    name: &str,
    restart: Option<&RunAwaits>,
) -> Vec<u8> {
    let outcome = actor
        .pending_reply(SubmissionId(submission_id(name)), restart, None)
        .await;
    wire(outcome, name)
}

fn wire(outcome: SendOutcome, name: &str) -> Vec<u8> {
    let reply = crate::serve::send_status_reply(outcome, &run_id(name), || Ok(None)).unwrap();
    serde_json::to_vec(&reply).unwrap()
}

pub(super) async fn repeat<B: SessionBackend + Send + Sync + 'static>(
    actor: &mut StoreActor<B>,
    name: &str,
    order: Option<broca_protocol::DeliveryOrder>,
) -> SendOutcome {
    repeat_mode(actor, name, order, Delivery::Queue).await
}

async fn repeat_mode<B: SessionBackend + Send + Sync + 'static>(
    actor: &mut StoreActor<B>,
    name: &str,
    order: Option<broca_protocol::DeliveryOrder>,
    delivery: Delivery,
) -> SendOutcome {
    let (reply, answer) = oneshot::channel();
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
                    run_id: Some(run_id(name)),
                    request: Box::new(ask()),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::SendId(send_id(name)),
                    skip_materialization: false,
                    delivery,
                    plan: None,
                    order: order.map(Box::new),
                },
                reply,
            })
            .await
    );
    answer.await.unwrap()
}

pub(super) async fn status<B: SessionBackend + Send + Sync + 'static>(
    actor: &mut StoreActor<B>,
    name: &str,
) -> Vec<u8> {
    serde_json::to_vec(&status_result(actor, name).await.unwrap()).unwrap()
}

pub(super) async fn status_result<B: SessionBackend + Send + Sync + 'static>(
    actor: &mut StoreActor<B>,
    name: &str,
) -> Result<broca_wire::SendReplyWire, crate::serve::ServeError> {
    let read = StoreReadRequest::SendStatus {
        include_replaced: false,
        recheck_access: false,
        assigned: Some(run_id(name)),
        send_id: send_id(name),
        principal: None,
    };
    let StoreReadOutcome::Served(reply) = actor.store_read(&read).await else {
        panic!("actor did not serve {name}")
    };
    let StoreReadReply::SendStatus(status) = *reply else {
        panic!("expected a send status for {name}")
    };
    status
}

async fn actor_answers(
    actor: &mut StoreActor<LocalBackend>,
    name: &str,
    restart: Option<&RunAwaits>,
) -> Vec<u8> {
    let fresh = builder(actor, name, restart).await;
    assert_eq!(
        wire(repeat(actor, name, None).await, name),
        fresh,
        "repeat: {name}"
    );
    assert_eq!(status(actor, name).await, fresh, "actor status: {name}");
    fresh
}

#[tokio::test]
async fn holds_do_not_change_legacy_pending_bytes_except_for_the_wait() {
    let (root, runtime, registry, key) = paused_closed_read_fixture("legacy-send-wait-bytes").await;
    let class = StorageClass::Ordinary;
    let addr = SessionAddr(broca_core::session_addr(&key));
    let session = Session::load(
        runtime.backend(class),
        addr,
        &triple(&key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    let parts = runtime.parts_for(class, session.head().cipher()).clone();
    let mut actor = StoreActor::new(key, session, runtime.executor().clone(), Box::new(parts));
    let restart = RunAwaits::runner_restart(100, 90_100);
    let plain = queued(&mut actor, "plain", false, None);
    let waiting = queued(&mut actor, "legacy", false, Some(restart.clone()));
    actor
        .session
        .append(
            &[Record::QueuedSend(plain), Record::QueuedSend(waiting)],
            true,
        )
        .await
        .unwrap();
    let vault = SendWaiting {
        submission_id: submission_id("legacy"),
        reason: SendWaitReason::CredentialVaultUnavailable,
        first_refused_ms: 5_000,
        waiting: true,
        at_ms: 5_000,
    };
    let empty = br#"{"state":"pending","submission_id":"sub-run-legacy"}"#;
    let restarted: &[u8] = br#"{"state":"pending","submission_id":"sub-run-legacy","send_awaits":{"party":"runner","reason":"runner_restart","since_ms":100,"deadline_ms":90100}}"#;
    let in_vault: &[u8] = br#"{"state":"pending","submission_id":"sub-run-legacy","send_awaits":{"party":"runner","reason":"credential_vault_unavailable","since_ms":5000,"deadline_ms":305000}}"#;
    let held = json!({"party":"person", "reason":"auth_required", "since_ms":6000});
    let head_bytes = |head: crate::store_head::StoreHead| {
        assert!(head.reply.waiting_send.is_none());
        serde_json::to_vec(&head.reply).unwrap()
    };
    let baseline = head_bytes(
        crate::store_head::build(&actor.session, &actor.parts, false)
            .await
            .unwrap(),
    );

    for (records, expected) in [
        (vec![], Some(restarted)),
        (vec![Record::SendWaiting(vault.clone())], Some(in_vault)),
        (vec![hold(true, 2, 6_000)], None),
        (vec![hold(false, 1, 7_000)], None),
        (vec![hold(true, 3, 8_000)], None),
        (vec![hold(false, 4, 9_000)], Some(in_vault)),
        (
            vec![Record::SendWaiting(SendWaiting {
                waiting: false,
                at_ms: 10_000,
                ..vault
            })],
            Some(empty.as_slice()),
        ),
    ] {
        if matches!(
            records.as_slice(),
            [Record::SessionHold(SessionHold { rev: 1, .. })]
        ) {
            let pos = actor.session.position();
            assert!(matches!(
                actor.session.append(&records, true).await,
                Err(SessionError::SessionHoldRefused(
                    SessionHoldRefusal::StaleRevision { current: 2 }
                ))
            ));
            assert_eq!(
                actor.session.position(),
                pos,
                "the stale lift changed the log"
            );
        } else if !records.is_empty() {
            actor.session.append(&records, true).await.unwrap();
        }
        let pos = actor.session.position();
        let answer = actor_answers(&mut actor, "legacy", Some(&restart)).await;
        let ordinary = actor_answers(&mut actor, "plain", None).await;
        let head = crate::store_head::build(&actor.session, &actor.parts, false)
            .await
            .unwrap();
        assert_eq!(
            head_bytes(head),
            baseline,
            "a send wait changed the head without an account wait"
        );
        if let Some(expected) = expected {
            assert_eq!(answer, expected);
            assert_eq!(
                ordinary,
                br#"{"state":"pending","submission_id":"sub-run-plain"}"#
            );
            contract(&answer);
        } else {
            for (name, answer) in [("plain", ordinary), ("legacy", answer)] {
                assert_eq!(
                    contract(&answer),
                    json!({
                        "state":"pending", "submission_id":submission_id(name), "send_awaits":held,
                    })
                );
            }
        }
        assert_eq!(
            actor.session.position(),
            pos,
            "a read or repeat appended a record"
        );
    }
    actor.session.close().await.unwrap();
    drop(registry);
    drop(runtime);
    std::fs::remove_dir_all(root).unwrap();
}
