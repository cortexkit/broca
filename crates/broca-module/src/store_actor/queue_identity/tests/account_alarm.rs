use std::time::Duration;

use broca_session_store::record::{HarnessFrozen, SessionHold};
use tokio::sync::Notify;

use super::*;

mod early_checks;
pub(super) mod expiry;

const FIRST: &str = "sub-first";
const FIVE_MIN: u64 = 300_000;
const FAR: u64 = START + 3_600_000;

fn listen(
    fixture: &Fixture,
    inner: Arc<Routed>,
    actor: &mut Actor,
) -> crate::registry::LineageRegistry {
    let opener = crate::opener::DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(fixture.root.join("leases"))),
        inner,
        Arc::new(crate::store_open::StoreSlot::awaiting_key(
            &fixture.root,
            None,
        )),
    );
    let registry = crate::registry::LineageRegistry::new(Arc::new(opener));
    actor.registry = Some(registry.handle());
    registry
}

#[tokio::test]
async fn routing_hint_advances_only_the_current_account_alarm() {
    let fixture = Fixture::new("routing-hint");
    let (inner, mut actor) = fixture.actor(vec![], &["answer"], None, false).await;
    let replay = enable_replay(&mut actor, inner.clone());
    let registry = listen(&fixture, inner.clone(), &mut actor);
    let sign_ins = registry.handle().sign_in_waits().changes();
    registry.routing_changed();
    waiting(&mut actor, Some(FAR)).await;
    let serving = serve(&fixture, inner, actor);
    serving.stays_asked(0).await;
    assert_eq!(serving.send_status("first").await["state"], "pending");
    fixture.time(START + 800);
    serving.stays_asked(0).await;
    assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
    registry.routing_changed();
    registry.routing_changed();
    serving.until_asked(1).await;
    assert_eq!(serving.asked(), [("first".into(), START + 800)]);
    assert!(!sign_ins.has_changed().unwrap());
    fixture.time(FAR);
    serving.stays_asked(1).await;
    let session = serving.close().await;
    assert_eq!(started_and_ended(&session).await.0, ["first"]);
    assert!(session.operations().queue.is_empty());
    assert_eq!(
        *replay.submissions.lock().unwrap(),
        [SubmissionId(FIRST.into())]
    );
}

#[tokio::test]
async fn sign_in_and_routing_changes_during_the_same_attempt_prompt_one_recheck() {
    let fixture = Fixture::new("account-joint-signals");
    let reset = START + 40_000;
    let refused = saved_reset_wait_tests::refused("account_hold", json!({"reset_at_ms":reset}));
    let (inner, mut actor) = fixture
        .actor(
            vec![Some(refused.clone()), Some(refused)],
            &["answer"],
            None,
            false,
        )
        .await;
    let replay = enable_replay(&mut actor, inner.clone());
    let registry = listen(&fixture, inner.clone(), &mut actor);
    let hold = Arc::new(Notify::new());
    *inner.hold.lock().unwrap() = Some(hold.clone());
    waiting(&mut actor, Some(START)).await;
    let serving = serve(&fixture, inner.clone(), actor);
    dispatches(&replay, &[FIRST]).await;
    fixture.time(START + 500);
    registry.routing_changed();
    registry.handle().sign_in_waits().tell();
    *inner.hold.lock().unwrap() = None;
    hold.notify_one();
    serving.until_asked(2).await;
    serving.stays_asked(2).await;
    fixture.time(reset);
    serving.until_asked(3).await;
    assert_eq!(
        serving.asked(),
        [
            ("first".into(), START),
            ("first".into(), START + 500),
            ("first".into(), reset)
        ]
    );
    assert_eq!(started_and_ended(&serving.close().await).await.0, ["first"]);
}

#[tokio::test]
async fn routing_change_during_the_first_attempt_counts_only_for_that_send() {
    for refused in [true, false] {
        let fixture = Fixture::new("account-first-signal");
        let replies = if refused {
            vec![Some(saved_reset_wait_tests::refused(
                "account_hold",
                json!({"reset_at_ms":FAR}),
            ))]
        } else {
            vec![]
        };
        let (inner, mut actor) = fixture
            .actor(replies, &["first", "second"], None, false)
            .await;
        let replay = enable_replay(&mut actor, inner.clone());
        let registry = listen(&fixture, inner.clone(), &mut actor);
        let hold = Arc::new(Notify::new());
        *inner.hold.lock().unwrap() = Some(hold.clone());
        enqueue(&mut actor, FIRST, true, None, false).await;
        enqueue(&mut actor, "sub-second", true, None, false).await;
        let Record::AccountWait(mut wait) = account_wait("sub-second") else {
            unreachable!()
        };
        wait.next_ms = Some(FAR);
        actor.append_own(Record::AccountWait(wait)).await.unwrap();
        let serving = serve(&fixture, inner.clone(), actor);
        dispatches(&replay, &[FIRST]).await;
        registry.routing_changed();
        *inner.hold.lock().unwrap() = None;
        hold.notify_one();
        let checks = if refused { 2 } else { 1 };
        serving.until_asked(checks).await;
        serving.stays_asked(checks).await;
        assert_eq!(serving.asked_runs(), vec!["first"; checks]);
        fixture.time(START + FIVE_MIN);
        serving.until_asked(checks + 1).await;
        assert_eq!(
            serving.asked().last(),
            Some(&("second".into(), START + FIVE_MIN))
        );
        assert_eq!(
            started_and_ended(&serving.close().await).await.0,
            ["first", "second"]
        );
    }
}

#[tokio::test]
async fn routing_hints_during_admission_buy_one_recheck_then_the_timer_still_works() {
    let fixture = Fixture::new("routing-hint-inflight");
    let reset = START + 40_000;
    let refused = saved_reset_wait_tests::refused("account_hold", json!({"reset_at_ms":reset}));
    let (inner, mut actor) = fixture
        .actor(
            vec![Some(refused.clone()), Some(refused)],
            &["answer"],
            None,
            false,
        )
        .await;
    let replay = enable_replay(&mut actor, inner.clone());
    let registry = listen(&fixture, inner.clone(), &mut actor);
    let hold = Arc::new(Notify::new());
    *inner.hold.lock().unwrap() = Some(hold.clone());
    waiting(&mut actor, Some(START + 1_000)).await;
    let serving = serve(&fixture, inner.clone(), actor);
    serving.stays_asked(0).await;
    fixture.time(START + 1_000);
    dispatches(&replay, &[FIRST]).await;
    fixture.time(START + 1_200);
    for _ in 0..4 {
        registry.routing_changed();
        tokio::task::yield_now().await;
    }
    assert_eq!(serving.asked_runs(), ["first"]);
    *inner.hold.lock().unwrap() = None;
    hold.notify_one();
    serving.until_asked(2).await;
    assert_eq!(
        serving.asked(),
        [
            ("first".into(), START + 1_000),
            ("first".into(), START + 1_200)
        ]
    );
    fixture.time(reset - 1);
    serving.stays_asked(2).await;
    fixture.time(reset);
    serving.until_asked(3).await;
    assert_eq!(serving.asked()[2], ("first".into(), reset));
    let session = serving.close().await;
    assert_eq!(started_and_ended(&session).await.0, ["first"]);
    assert!(session.operations().queue.is_empty());
}

async fn waiting(actor: &mut Actor, next_ms: Option<u64>) {
    enqueue(actor, FIRST, true, None, false).await;
    let Record::AccountWait(mut wait) = account_wait(FIRST) else {
        unreachable!();
    };
    wait.next_ms = next_ms;
    if next_ms.is_none() {
        wait.reason = AccountWaitReason::AuthRequired;
    }
    actor.append_own(Record::AccountWait(wait)).await.unwrap();
}

pub(super) async fn dispatches(replay: &ReplayExecutor<Routed>, expected: &[&str]) {
    broca_test_support::wait_until("the queued admissions are dispatched", || async {
        let submissions = replay.submissions.lock().unwrap();
        submissions
            .iter()
            .map(|submission| submission.0.as_str())
            .eq(expected.iter().copied())
            .then_some(())
            .ok_or_else(|| format!("{submissions:?}"))
    })
    .await;
}

#[tokio::test]
async fn account_alarm_reconstructs_named_due_and_missing_times() {
    for (saved, alarm) in [
        (Some(START + 7_000), START + 7_000),
        (Some(FAR), START + FIVE_MIN),
        (Some(START - 10), START),
        (Some(START), START),
        (None, START + 2_000),
    ] {
        let fixture = Fixture::new("account-alarm-table");
        let (inner, mut actor) = fixture.actor(vec![], &[], None, false).await;
        let replay = enable_replay(&mut actor, inner);
        waiting(&mut actor, saved).await;

        actor.drain().await;
        actor.drain().await;
        assert_eq!(actor.queued_send_deadline(), Some(alarm));
        assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
        assert!(actor.idle_holds().contains(&"queued_send_wait"));
    }
}

#[tokio::test]
async fn account_alarm_reopen_restarts_only_the_cap() {
    for plain in [false, true] {
        let fixture = Fixture::new("account-alarm-reopen");
        if plain {
            Session::create(
                fixture.backend,
                SessionAddr(actor_tests::ADDR.into()),
                actor_tests::triple(),
                &DeploymentKey::unloaded(None),
                false,
            )
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        }
        let (inner, mut actor) = fixture.actor(vec![], &[], None, plain).await;
        enable_replay(&mut actor, inner);
        waiting(&mut actor, Some(FAR)).await;
        actor.drain().await;
        assert_eq!(actor.queued_send_deadline(), Some(START + FIVE_MIN));
        fixture.time(START + 240_000);
        assert_eq!(actor.queued_send_deadline(), Some(START + FIVE_MIN));
        actor.session.close().await.unwrap();

        let (inner, mut reopened) = fixture.actor(vec![], &["answer"], None, true).await;
        let replay = enable_replay(&mut reopened, inner.clone());
        let serving = serve(&fixture, inner, reopened);
        serving.stays_asked(0).await;
        fixture.time(START + 540_000 - 1);
        serving.stays_asked(0).await;
        assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
        fixture.time(START + 540_000);
        serving.until_asked(1).await;
        assert_eq!(serving.asked(), [("first".into(), START + 540_000)]);
        let session = serving.close().await;
        assert_eq!(started_and_ended(&session).await.0, ["first"]);
    }
}

#[tokio::test]
async fn account_alarm_clamps_once_on_clock_rollback() {
    let fixture = Fixture::new("account-alarm-rollback");
    let (inner, mut actor) = fixture.actor(vec![], &["answer"], None, false).await;
    let replay = enable_replay(&mut actor, inner);
    fixture.time(START + 60_000);
    waiting(&mut actor, Some(FAR)).await;
    actor.drain().await;
    assert_eq!(actor.queued_send_deadline(), Some(START + 360_000));
    fixture.time(START);
    assert_eq!(actor.queued_send_deadline(), Some(START + FIVE_MIN));
    fixture.time(START + 1);
    actor.drain().await;
    actor.settle_queued_send_wait().await;
    assert_eq!(actor.queued_send_deadline(), Some(START + FIVE_MIN));
    assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn account_alarm_holds_an_idle_actor_then_dispatches_once_without_a_command() {
    let fixture = Fixture::new("account-alarm-idle");
    let (inner, mut actor) = fixture.actor(vec![], &["answer"], None, false).await;
    let replay = enable_replay(&mut actor, inner);
    waiting(&mut actor, Some(FAR)).await;
    let (_sender, receiver) = mpsc::unbounded_channel();
    let served = tokio::spawn(actor.serve_idle(receiver, Duration::from_secs(2)));
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(3)).await;
    tokio::task::yield_now().await;
    assert!(!served.is_finished());
    fixture.time(START + FIVE_MIN - 1);
    for _ in 0..5 {
        tokio::task::yield_now().await;
    }
    assert_eq!(replay.lists.load(Ordering::SeqCst), 0);

    fixture.time(START + FIVE_MIN);
    dispatches(&replay, &[FIRST]).await;
    let session = broca_test_support::wait_for(
        "the spent account wait frees the idle actor",
        served,
        || "the actor should close after the queued run ends".into(),
    )
    .await
    .unwrap();
    assert_eq!(started_and_ended(&session).await.0, ["first"]);
    assert!(session.operations().queue.is_empty());
}

#[tokio::test]
async fn account_alarm_yields_to_a_current_vault_wait_on_reopen() {
    let fixture = Fixture::new("account-alarm-vault");
    let (_, mut closed) = fixture.actor(vec![], &[], None, false).await;
    waiting(&mut closed, Some(FAR)).await;
    closed.append_own(vault_wait(FIRST, START)).await.unwrap();
    closed.session.close().await.unwrap();

    fixture.time(START + 1_000);
    let (inner, mut actor) = fixture.actor(vec![], &["answer"], None, true).await;
    let replay = enable_replay(&mut actor, inner.clone());
    let serving = serve(&fixture, inner, actor);
    serving.until_asked(1).await;
    assert_eq!(serving.asked(), [("first".into(), START + 1_000)]);
    dispatches(&replay, &[FIRST]).await;
    let session = serving.close().await;
    let (started, retractions) = started_and_ended(&session).await;
    assert_eq!(started, ["first"]);
    assert!(retractions.is_empty());
}

#[tokio::test]
async fn account_alarm_release_ends_the_hold_and_drains_an_ordinary_follower() {
    let fixture = Fixture::new("account-alarm-release");
    let (inner, mut actor) = fixture.actor(vec![], &["answer"], None, false).await;
    let replay = enable_replay(&mut actor, inner);
    waiting(&mut actor, Some(FAR)).await;
    enqueue(&mut actor, "sub-follower", false, None, false).await;
    actor.drain().await;
    assert!(actor.queued_send_alarm_holds_open());

    actor
        .release(None, &Default::default(), None)
        .await
        .unwrap();
    assert_eq!(actor.queued_send_deadline(), None);
    assert!(!actor.queued_send_alarm_holds_open());
    actor.settle_queued_send_wait().await;
    actor.run_to_end().await;
    assert_eq!(
        *replay.submissions.lock().unwrap(),
        [SubmissionId("sub-follower".into())]
    );
    assert_no_wait(&mut actor);
    let (started, retractions) = started_and_ended(&actor.session).await;
    assert_eq!(started, ["follower"]);
    assert_eq!(retractions.len(), 1);
    assert_eq!(retractions[0].submission_id, FIRST);
}

#[tokio::test]
async fn account_alarm_freeze_gates_admission_but_not_another_sends_vault_end() {
    use crate::harness_move::{AbortRequest, MoveAnswer, MoveCaller, MoveRequest};

    let fixture = Fixture::new("account-alarm-freeze");
    let (inner, mut actor) = fixture.actor(vec![], &["answer"], None, false).await;
    let replay = enable_replay(&mut actor, inner.clone());
    waiting(&mut actor, Some(START + 1_000)).await;
    enqueue(&mut actor, "sub-vault", false, None, false).await;
    actor
        .append_own(vault_wait("sub-vault", START))
        .await
        .unwrap();
    actor
        .append_own(Record::HarnessFrozen(HarnessFrozen {
            move_id: "synthetic-move".into(),
            request_key: "synthetic-freeze".into(),
        }))
        .await
        .unwrap();
    actor.drain().await;
    assert_eq!(actor.queued_send_deadline(), None);
    assert!(actor.queued_send_alarm_holds_open());
    let vault_due = actor.vault_wait_deadline().unwrap();

    let serving = serve(&fixture, inner, actor);
    serving.stays_asked(0).await;
    fixture.time(vault_due);
    serving.stays_asked(0).await;
    assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
    let (reply, answer) = oneshot::channel();
    serving
        .commands
        .send(LineageCmd::HarnessMove {
            caller: MoveCaller {
                principal: None,
                scope: broca_protocol::SendScope::Unstamped,
            },
            request: Box::new(MoveRequest::Abort(AbortRequest {
                move_id: "synthetic-move".into(),
                request_key: "synthetic-thaw".into(),
            })),
            reply,
        })
        .unwrap();
    assert_eq!(answer.await.unwrap().unwrap().unwrap(), MoveAnswer::Aborted);
    serving.until_asked(1).await;
    let session = serving.close().await;
    let records = session.open_log_records().await.unwrap();
    let vault_end = records
        .iter()
        .position(|(_, record)| {
            matches!(record,
                Record::Retraction(end) if end.submission_id == "sub-vault" && end.ended.is_some()
            )
        })
        .unwrap();
    let thaw = records
        .iter()
        .position(|(_, record)| matches!(record, Record::HarnessThawed(_)))
        .unwrap();
    assert!(vault_end < thaw);
    assert_eq!(started_and_ended(&session).await.0, ["first"]);
}

#[tokio::test]
async fn account_alarm_stop_everything_lift_checks_an_opt_in_with_or_without_a_wait() {
    for saved in [false, true] {
        let fixture = Fixture::new("account-alarm-stop-all");
        let (inner, mut actor) = fixture.actor(vec![], &["answer"], None, false).await;
        let replay = enable_replay(&mut actor, inner.clone());
        if saved {
            waiting(&mut actor, Some(START)).await;
        } else {
            enqueue(&mut actor, FIRST, true, None, false).await;
        }
        let hold = actor.stop_alls.hold_for_test();
        let serving = serve(&fixture, inner, actor);
        serving.stays_asked(0).await;
        assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
        drop(hold);
        serving.until_asked(1).await;
        assert_eq!(started_and_ended(&serving.close().await).await.0, ["first"]);
    }
}

#[tokio::test]
async fn account_alarm_obeys_the_last_durable_hold_revision_on_open() {
    for saved in [false, true] {
        let fixture = Fixture::new("account-alarm-hold");
        let (inner, mut actor) = fixture.actor(vec![], &[], None, false).await;
        let replay = enable_replay(&mut actor, inner.clone());
        if saved {
            waiting(&mut actor, Some(START + 1_000)).await;
        } else {
            enqueue(&mut actor, FIRST, true, None, false).await;
        }
        actor
            .append_own(Record::SessionHold(SessionHold {
                on: true,
                rev: 1,
                reason: None,
                at_ms: START,
            }))
            .await
            .unwrap();
        let serving = serve(&fixture, inner, actor);
        fixture.time(START + 1_000);
        serving.stays_asked(0).await;
        assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
        let mut session = serving.close().await;
        assert!(session.operations().session_hold().unwrap().on);
        session
            .append(
                &[Record::SessionHold(SessionHold {
                    on: false,
                    rev: 2,
                    reason: None,
                    at_ms: START + 1_000,
                })],
                true,
            )
            .await
            .unwrap();
        session.close().await.unwrap();

        let (inner, mut actor) = fixture.actor(vec![], &["answer"], None, true).await;
        enable_replay(&mut actor, inner.clone());
        let serving = serve(&fixture, inner, actor);
        serving.until_asked(1).await;
        let session = serving.close().await;
        assert!(!session.operations().session_hold().unwrap().on);
        assert_eq!(started_and_ended(&session).await.0, ["first"]);
    }
}

#[tokio::test]
async fn account_alarm_does_not_dispatch_in_an_accepting_drain_or_shutdown() {
    for shutdown in [false, true] {
        let fixture = Fixture::new("account-alarm-draining");
        let (inner, mut actor) = fixture.actor(vec![], &[], None, false).await;
        let replay = enable_replay(&mut actor, inner.clone());
        waiting(&mut actor, Some(START)).await;
        let opener = crate::opener::DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(fixture.root.join("leases"))),
            inner.clone(),
            Arc::new(crate::store_open::StoreSlot::awaiting_key(
                std::path::Path::new("/nonexistent-broca-test-store"),
                1,
            )),
        );
        let registry = crate::registry::LineageRegistry::new(Arc::new(opener));
        actor.registry = Some(registry.handle());
        if shutdown {
            actor.seal.cancel();
        } else {
            registry.begin_accepting_drain(u64::MAX);
        }
        actor.drain().await;
        assert_eq!(actor.queued_send_deadline(), None);
        assert!(actor.queued_send_alarm_holds_open());
        fixture.time(START + FIVE_MIN);
        actor.wake_queued_send().await;
        assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
        assert!(actor.is_queued(FIRST));
        assert!(started_and_ended(&actor.session).await.0.is_empty());
    }
}

#[tokio::test]
async fn account_alarm_receipts_and_repeated_sends_keep_the_original_time() {
    let fixture = Fixture::new("account-alarm-repeat");
    let (inner, mut actor) = fixture.actor(vec![], &["one", "two"], None, false).await;
    let replay = enable_replay(&mut actor, inner.clone());
    waiting(&mut actor, Some(FAR)).await;
    enqueue(&mut actor, "sub-later", false, None, false).await;
    let serving = serve(&fixture, inner, actor);
    serving.stays_asked(0).await;
    fixture.time(START + 240_000);

    for (run_id, id) in [("first", FIRST), ("later", "sub-later")] {
        assert_eq!(serving.send_status(run_id).await["state"], "pending");
        let repeated = actor_tests::send_as(
            &serving.commands,
            run_id,
            untooled(id),
            crate::session_cmd::SendKey::SendId(format!("key-{run_id}")),
            Delivery::Queue,
        )
        .await;
        is_pending(&repeated, run_id);
    }
    let list_calls = replay.lists.load(Ordering::SeqCst);
    fixture.time(START + FIVE_MIN - 1);
    serving.stays_asked(0).await;
    assert_eq!(replay.lists.load(Ordering::SeqCst), list_calls);
    fixture.time(START + FIVE_MIN);
    serving.until_asked(2).await;
    assert_eq!(
        serving.asked(),
        [
            ("first".into(), START + FIVE_MIN),
            ("later".into(), START + FIVE_MIN)
        ]
    );
    assert_eq!(
        started_and_ended(&serving.close().await).await.0,
        ["first", "later"]
    );
}

#[tokio::test]
async fn account_alarm_rebuilds_after_an_interrupt_but_not_past_the_named_time() {
    let fixture = Fixture::new("account-alarm-interrupt");
    let reset = START + 360_000;
    let (inner, mut actor) = fixture
        .actor(vec![], &["interrupt", "answer"], None, false)
        .await;
    enable_replay(&mut actor, inner.clone());
    waiting(&mut actor, Some(reset)).await;
    let serving = serve(&fixture, inner.clone(), actor);
    serving.stays_asked(0).await;
    let hold = Arc::new(Notify::new());
    *inner.hold.lock().unwrap() = Some(hold.clone());
    fixture.time(START + 240_000);
    let interrupt = actor_tests::send_as(
        &serving.commands,
        "interrupt",
        actor_tests::request("interrupt"),
        crate::session_cmd::SendKey::Minted,
        Delivery::Interrupt,
    )
    .await;
    is_pending(&interrupt, "interrupt");
    super::super::super::vault_wait_tests::until_out(&serving, 1).await;

    fixture.time(START + FIVE_MIN);
    assert_eq!(serving.asked_runs(), ["interrupt"]);
    *inner.hold.lock().unwrap() = None;
    hold.notify_one();
    serving.until_asked(1).await;
    fixture.time(reset - 1);
    serving.stays_asked(1).await;
    fixture.time(reset);
    serving.until_asked(2).await;
    assert_eq!(
        serving.asked(),
        [
            ("interrupt".into(), START + 240_000),
            ("first".into(), reset)
        ]
    );
    assert_eq!(
        started_and_ended(&serving.close().await).await.0,
        ["interrupt", "first"]
    );
}

#[derive(Default)]
struct HeldList {
    checks: AtomicUsize,
    ready: std::sync::atomic::AtomicBool,
    grant: Notify,
}

#[async_trait::async_trait]
impl crate::executor::SendListCheck for HeldList {
    fn permitted_for(&self) -> Option<Duration> {
        self.ready
            .load(Ordering::SeqCst)
            .then_some(Duration::from_secs(60))
    }

    fn list_id(&self) -> Option<String> {
        None
    }

    async fn may_admit(&self, _: Duration) -> Result<(), broca_core::RunError> {
        self.checks.fetch_add(1, Ordering::SeqCst);
        self.grant.notified().await;
        self.ready.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn account_alarm_waits_for_the_inflight_list_and_executor() {
    let fixture = Fixture::new("account-alarm-inflight");
    let (inner, mut actor) = fixture
        .actor(vec![], &["answer", "follower"], None, false)
        .await;
    let replay = enable_replay(&mut actor, inner.clone());
    let list = Arc::new(HeldList::default());
    *inner.list.lock().unwrap() = Some(list.clone());
    let hold = Arc::new(Notify::new());
    *inner.hold.lock().unwrap() = Some(hold.clone());
    waiting(&mut actor, Some(START + 1_000)).await;
    enqueue(&mut actor, "sub-follower", false, None, false).await;
    let serving = serve(&fixture, inner.clone(), actor);
    serving.stays_asked(0).await;
    assert_eq!(list.checks.load(Ordering::SeqCst), 0);

    fixture.time(START + 1_000);
    broca_test_support::wait_until("the account timer checks the list", || async {
        (list.checks.load(Ordering::SeqCst) == 1)
            .then_some(())
            .ok_or_else(|| "the list check has not started".into())
    })
    .await;
    fixture.time(START + 2_000);
    serving.stays_asked(0).await;
    assert_eq!(list.checks.load(Ordering::SeqCst), 1);
    assert!(replay.submissions.lock().unwrap().is_empty());

    list.grant.notify_one();
    dispatches(&replay, &[FIRST]).await;
    fixture.time(START + FIVE_MIN);
    serving.stays_asked(1).await;
    assert_eq!(list.checks.load(Ordering::SeqCst), 1);

    *inner.hold.lock().unwrap() = None;
    hold.notify_one();
    serving.until_asked(2).await;
    assert_eq!(
        started_and_ended(&serving.close().await).await.0,
        ["first", "follower"]
    );
}
