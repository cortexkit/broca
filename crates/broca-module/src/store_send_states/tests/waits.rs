use super::*;

mod identity;
mod spend_retry;
mod transitions;
use broca_protocol::Delivery as SendDelivery;
use broca_session_loop::{parts::MemoryParts, queue};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::{
    AccountWait, AccountWaitReason, DeliveryOrdered, PromoteOutcome, SendPromoted, SendWaitReason,
    SendWaiting, SessionHold,
};

const RUN: &str = "fixture-run";
const IDS: (&str, &str, &str) = ("test-submission", "test-key", "occipital");
const FUTURE: u64 = 4_102_444_800_000;

struct Rig {
    backend: MemoryBackend,
    addr: SessionAddr,
    deployment: DeploymentKey,
    triple: SessionTriple,
    key: BindIdentity,
}

impl Rig {
    fn new() -> Self {
        Self {
            backend: MemoryBackend::default(),
            addr: SessionAddr("0123456789abcdef".into()),
            deployment: DeploymentKey::new(1, &[5; 32]),
            triple: SessionTriple {
                project_root: "/project".into(),
                harness: "broca".into(),
                session: "s1".into(),
            },
            key: BindIdentity::new("/project", "broca", "s1"),
        }
    }

    async fn create(&self) -> Session<&MemoryBackend> {
        Session::create(
            &self.backend,
            self.addr.clone(),
            self.triple.clone(),
            &self.deployment,
            false,
        )
        .await
        .unwrap()
    }

    async fn load(&self) -> Session<&MemoryBackend> {
        Session::load(
            &self.backend,
            self.addr.clone(),
            &self.triple,
            &self.deployment,
        )
        .await
        .unwrap()
    }

    async fn observe(&self, session: &mut Session<&MemoryBackend>) -> Arc<Recorded> {
        let sink = Arc::new(Recorded::default());
        observe(session, &self.key, sink.clone()).await;
        sink
    }

    fn expect(&self, sink: &Recorded, expected: &[(&str, &str, u64, &str)]) {
        let batches = std::mem::take(&mut *sink.0.lock().unwrap());
        if expected.is_empty() {
            assert!(batches.is_empty(), "unexpected batches: {batches:?}");
            return;
        }
        assert_eq!(
            batches.len(),
            1,
            "one barrier releases one batch: {batches:?}"
        );
        let batch = &batches[0];
        assert_eq!(batch.len(), expected.len(), "{batch:?}");
        for (change, &(sender, key, seq, state)) in batch.iter().zip(expected) {
            assert_eq!(change.sender, sender);
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&change.notice.to_bytes().unwrap())
                    .unwrap(),
                json!({
                    "v": 1,
                    "session_ref": broca_core::session_refs::agent_session_ref(&self.key),
                    "send_id": key,
                    "seq": seq,
                    "state": state,
                })
            );
        }
    }
}

fn send(
    id: &str,
    key: Option<&str>,
    principal: serde_json::Value,
    opted_in: bool,
    interrupt: bool,
) -> Record {
    let request = serde_json::from_value(json!({
        "model": {"provider_module_id": "stub", "model_id": "fixture"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "synthetic message"}]}],
    }))
    .unwrap();
    let mut queued = queue::queued_send(
        id,
        key,
        &request,
        &queue::Receipt {
            sent_by: Some(serde_json::from_value(principal).unwrap()),
            ..Default::default()
        },
        queue::Queued {
            delivery: interrupt.then_some(SendDelivery::Interrupt),
            ..Default::default()
        },
        None,
        &mut MemoryParts::default(),
    )
    .unwrap();
    queued.wait_for_account = opted_in.then_some(true);
    assert!(!queued.input.is_empty());
    Record::QueuedSend(queued)
}

fn account(id: &str, reason: AccountWaitReason, next_ms: Option<u64>) -> Record {
    Record::AccountWait(AccountWait {
        submission_id: id.into(),
        since_ms: 10,
        cause_since_ms: 20,
        reason,
        next_ms,
        pool_reset: None,
    })
}

fn vault(id: &str, waiting: bool) -> Record {
    Record::SendWaiting(SendWaiting {
        submission_id: id.into(),
        reason: SendWaitReason::CredentialVaultUnavailable,
        first_refused_ms: 30,
        waiting,
        at_ms: 30,
    })
}

fn hold(on: bool, rev: u64) -> Record {
    Record::SessionHold(SessionHold {
        on,
        rev,
        reason: None,
        at_ms: 40,
    })
}

fn ordered(id: &str, modes: &[&str]) -> Record {
    Record::DeliveryOrdered(DeliveryOrdered {
        submission_id: id.into(),
        order: json!({"modes": modes}),
        sent_by: None,
    })
}

fn promoted(id: &str, key: &str) -> Record {
    Record::SendPromoted(SendPromoted {
        request_id: format!("promote-{key}"),
        caller: "fixture-owner".into(),
        send_id: key.into(),
        submission_id: Some(id.into()),
        outcome: PromoteOutcome::Promoted,
        reason: None,
        run_id: Some(RUN.into()),
        at_ms: 40,
    })
}

#[test]
fn pool_reset_replacements_notify_even_without_a_new_retry_deadline() {
    let mut queue = WaitQueue::default();
    let (id, key, sender) = IDS;
    let Record::QueuedSend(send) = send(id, Some(key), module(sender), true, false) else {
        unreachable!();
    };
    queue.push(&send).unwrap();
    let dated = json!({"accounts":2,"resets_at_ms":100,"limit_window":"monthly"});
    for (hint, changed) in [
        (None, true),
        (Some(dated.clone()), true),
        (Some(dated), false),
        (Some(json!({"accounts":2})), true),
        (None, true),
        (Some(json!({"accounts":0})), false),
    ] {
        let mut record = account(id, AccountWaitReason::AccountFree, Some(FUTURE));
        let Record::AccountWait(wait) = &mut record else {
            unreachable!()
        };
        wait.pool_reset = hint.map(Into::into);
        assert_eq!(queue.update_wait(&record, 50).is_some(), changed);
    }
}

#[test]
fn wait_notices_ignore_a_next_time_merely_passing() {
    let mut queue = WaitQueue::default();
    let (id, key, sender) = IDS;
    let Record::QueuedSend(send) = send(id, Some(key), module(sender), true, false) else {
        unreachable!("send builds a queued record");
    };
    queue.push(&send).unwrap();
    let wait = account(id, AccountWaitReason::AccountLimit, Some(FUTURE));
    assert!(queue.update_wait(&wait, FUTURE - 1).is_some());
    assert!(queue.update_wait(&wait, FUTURE).is_none());
    let later = account(id, AccountWaitReason::AccountLimit, Some(FUTURE + 1));
    assert!(queue.update_wait(&later, FUTURE).is_some());
}

#[tokio::test]
async fn wait_notices_report_each_visible_change_after_the_barrier() {
    use AccountWaitReason::*;
    let rig = Rig::new();
    let mut session = rig.create().await;
    let sink = rig.observe(&mut session).await;
    let (id, key, sender) = IDS;
    let first = session.next_seq();
    let limit = account(id, AccountLimit, Some(FUTURE));
    session
        .append(
            &[
                send(id, Some(key), module(sender), true, false),
                limit.clone(),
                limit,
                account(id, AccountLimit, Some(FUTURE + 1)),
                account(id, AuthRequired, None),
                vault(id, true),
                vault(id, true),
                account(id, AccountFree, None),
                vault(id, false),
                account(id, AccountFree, Some(1)), // Past next times do not alter the reply.
                Record::SendEnded(SendEnded {
                    submission_id: id.into(),
                    reason: None,
                }),
            ],
            false,
        )
        .await
        .unwrap();
    assert!(session.unsynced());
    rig.expect(&sink, &[]);
    session.sync().await.unwrap();
    rig.expect(
        &sink,
        &[
            (sender, key, first, "pending"),
            (sender, key, first + 1, "pending"),
            (sender, key, first + 3, "pending"),
            (sender, key, first + 4, "pending"),
            (sender, key, first + 5, "pending"),
            (sender, key, first + 8, "pending"),
            (sender, key, first + 10, "not_delivered"),
        ],
    );
    session.append(&[vault(id, true)], true).await.unwrap();
    rig.expect(&sink, &[]);
}

#[tokio::test]
async fn spending_check_notices_follow_the_active_clock_after_reopen() {
    let (id, key, sender) = IDS;
    let spend = |waiting| {
        Record::SendWaiting(SendWaiting {
            submission_id: id.into(),
            reason: SendWaitReason::SpendCheck,
            first_refused_ms: 20,
            at_ms: 40,
            waiting,
        })
    };
    let rig = Rig::new();
    let mut session = rig.create().await;
    session
        .append(
            &[
                send(id, Some(key), module(sender), true, false),
                spend(true),
            ],
            true,
        )
        .await
        .unwrap();
    session.seal(None, 50).await.unwrap();
    session.close().await.unwrap();
    let mut session = rig.load().await;
    let sink = rig.observe(&mut session).await;
    let first = session.next_seq();
    session
        .append(
            &[
                spend(true),
                vault(id, false),
                vault(id, true),
                spend(false),
                spend(true),
                account(id, AccountWaitReason::AccountLimit, None),
                spend(false),
            ],
            false,
        )
        .await
        .unwrap();
    rig.expect(&sink, &[]);
    session.sync().await.unwrap();
    rig.expect(
        &sink,
        &[
            (sender, key, first + 2, "pending"),
            (sender, key, first + 4, "pending"),
            (sender, key, first + 5, "pending"),
        ],
    );
}

#[tokio::test]
async fn wait_notices_restore_real_keys_orders_and_masks_after_reopening() {
    use AccountWaitReason::*;
    let (id, _, sender) = IDS;
    let mixed = "join-or-start";
    let idle = "start-only";
    let unkeyed = "unkeyed-submission";
    for sealed in [false, true] {
        let rig = Rig::new();
        let mut session = rig.create().await;
        session
            .append(
                &[
                    run_start(RUN, None, None),
                    send(id, Some(id), module(sender), true, false),
                    account(id, AccountLimit, Some(FUTURE)),
                    send(unkeyed, None, module("aft"), false, false),
                    ordered(mixed, &["steer", "idle_start"]),
                    send(mixed, Some("mixed-key"), module("aft"), true, false),
                    ordered(idle, &["idle_start"]),
                    send(idle, Some("idle-key"), module("aft"), true, false),
                    account(idle, AccountLimit, None),
                ],
                true,
            )
            .await
            .unwrap();
        if sealed {
            session.seal(None, 100).await.unwrap();
        }
        session.close().await.unwrap();

        let mut session = rig.load().await;
        let sink = rig.observe(&mut session).await;
        rig.expect(&sink, &[]);
        let first = session.next_seq();
        session
            .append(
                &[
                    account(id, AccountLimit, Some(FUTURE)),
                    account(id, AccountLimit, Some(FUTURE + 1)),
                    account(mixed, AuthRequired, None),
                    account(idle, AuthRequired, None),
                    vault(unkeyed, true),
                    promoted(idle, "idle-key"),
                    account(idle, AccountFree, None),
                    vault(mixed, true),
                ],
                false,
            )
            .await
            .unwrap();
        rig.expect(&sink, &[]);
        session.sync().await.unwrap();
        rig.expect(
            &sink,
            &[
                (sender, id, first + 1, "pending"),
                ("aft", "idle-key", first + 3, "pending"),
                ("aft", "idle-key", first + 5, "pending"),
                ("aft", "mixed-key", first + 7, "pending"),
            ],
        );
    }
}

#[tokio::test]
async fn wait_notices_keep_hidden_account_changes_in_record_order() {
    use AccountWaitReason::*;
    let rig = Rig::new();
    let mut session = rig.create().await;
    let sink = rig.observe(&mut session).await;
    let (id, key, sender) = IDS;
    let first = session.next_seq();
    // The hold already masks the first account record, even when both share one append.
    session
        .append(
            &[
                hold(true, 1),
                send(id, Some(key), module(sender), true, false),
                account(id, AuthRequired, None),
                account(id, AccountLimit, Some(FUTURE)),
            ],
            true,
        )
        .await
        .unwrap();
    rig.expect(&sink, &[(sender, key, first + 1, "pending")]);
    session.close().await.unwrap();
    let mut session = rig.load().await;
    let sink = rig.observe(&mut session).await;
    session
        .append(&[account(id, AccountFree, Some(FUTURE + 1))], true)
        .await
        .unwrap();
    rig.expect(&sink, &[]);
    let lift = session.next_seq();
    session.append(&[hold(false, 2)], true).await.unwrap();
    rig.expect(&sink, &[(sender, key, lift, "pending")]);
    let first = session.next_seq();
    session
        .append(
            &[
                account(id, AccountFree, Some(FUTURE + 1)),
                account(id, AccountFree, Some(FUTURE + 2)),
            ],
            true,
        )
        .await
        .unwrap();
    rig.expect(&sink, &[(sender, key, first + 1, "pending")]);
}

#[tokio::test]
async fn wait_notices_never_skip_the_first_submission_entry() {
    use AccountWaitReason::*;
    let rig = Rig::new();
    let mut session = rig.create().await;
    let sink = rig.observe(&mut session).await;
    let (id, key, sender) = IDS;
    let blocked = "blocked-submission";
    let first = session.next_seq();
    session
        .append(
            &[
                run_start(RUN, None, None),
                send(id, Some(key), module(sender), false, false),
                send(id, Some(id), module("aft"), true, true),
                send(blocked, Some("blocked-key"), module(sender), true, false),
                account(blocked, AuthRequired, None),
                send(blocked, None, module("aft"), false, true),
                vault(blocked, true),
                promoted(blocked, "blocked-key"),
                account(id, AccountLimit, None),
                send(
                    "direct",
                    Some("person-key"),
                    json!({"kind":"direct"}),
                    true,
                    false,
                ),
                account("direct", AuthRequired, None),
                send(
                    "app",
                    Some("app-key"),
                    json!({"kind":"app","app_id":"fixture"}),
                    true,
                    false,
                ),
                account("app", AuthRequired, None),
            ],
            true,
        )
        .await
        .unwrap();
    rig.expect(
        &sink,
        &[
            (sender, key, first + 1, "pending"),
            ("aft", id, first + 2, "pending"),
            (sender, "blocked-key", first + 3, "pending"),
            (sender, "blocked-key", first + 4, "pending"),
            ("aft", id, first + 8, "pending"),
        ],
    );
    session.close().await.unwrap();
    let mut session = rig.load().await;
    let sink = rig.observe(&mut session).await;
    let first = session.next_seq();
    session
        .append(
            &[vault(blocked, true), account(id, AuthRequired, None)],
            true,
        )
        .await
        .unwrap();
    rig.expect(&sink, &[("aft", id, first + 1, "pending")]);
}
