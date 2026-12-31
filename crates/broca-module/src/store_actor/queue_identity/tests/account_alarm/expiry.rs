use super::*;
use broca_records::record::RunCancelAt;
use broca_session_store::record::{
    ChangeAborted, ChangeIntent, ChangeKind, PromoteOutcome, SendPromoted,
};
use std::sync::atomic::AtomicU64;

pub(in crate::store_actor::queue_identity::tests) const EXPIRES: u64 = START + 10_000;
pub(in crate::store_actor::queue_identity::tests) const FOLLOWER: &str = "sub-follower";

pub(in crate::store_actor::queue_identity::tests) async fn expiring(
    actor: &mut Actor,
    next_ms: Option<u64>,
) {
    enqueue(
        actor,
        FIRST,
        true,
        Some(json!({"modes": ["idle_start"], "expires_at_ms": EXPIRES})),
        false,
    )
    .await;
    if let Some(next_ms) = next_ms {
        let Record::AccountWait(mut wait) = account_wait(FIRST) else {
            unreachable!();
        };
        wait.next_ms = Some(next_ms);
        actor.append_own(Record::AccountWait(wait)).await.unwrap();
    }
    enqueue(actor, FOLLOWER, false, None, false).await;
}

pub(in crate::store_actor::queue_identity::tests) async fn only_follower_started(
    session: &Session<&'static MemoryBackend>,
) {
    let (starts, retractions) = started_and_ended(session).await;
    assert_eq!(starts, ["follower"]);
    assert!(retractions.is_empty());
    let records = session.open_log_records().await.unwrap();
    let ends: Vec<_> = records
        .iter()
        .filter_map(|(seq, record)| match record {
            Record::SendEnded(end) if end.submission_id == FIRST => {
                Some((*seq, end.reason.clone()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].1, Some(json!({"kind": "expired"})));
    assert!(records.iter().all(|(seq, record)| match record {
        Record::RunStart(_) => *seq > ends[0].0,
        Record::Input(input) => input.run_id != "first",
        Record::StepStart(step) => step.run_id != "first",
        _ => true,
    }));
    assert!(session.operations().queue.is_empty());
}

async fn serve_until_idle(fixture: &Fixture, inner: Arc<Routed>, mut actor: Actor) -> Serving {
    let (sender, receiver) = mpsc::unbounded_channel();
    let in_flight = Arc::new(AtomicU64::new(u64::MAX));
    let gauge = Arc::clone(&in_flight);
    let served = tokio::spawn(async move {
        let mut commands = crate::store_actor::Commands::from(receiver);
        let exit = actor
            .serve_until_exit(&mut commands, None, None, Some(&gauge), None)
            .await;
        assert!(matches!(exit, Exit::Closed));
        actor.session
    });
    broca_test_support::wait_until("the actor has reached its idle loop", || async {
        let running = in_flight.load(Ordering::SeqCst);
        (running == 0)
            .then_some(())
            .ok_or_else(|| format!("run gauge: {running}"))
    })
    .await;
    Serving {
        executor: inner,
        commands: Commands::over(sender, fixture.backend),
        served,
    }
}

#[tokio::test]
async fn account_expiry_wakes_before_the_alarm_and_wins_a_tie_without_commands() {
    for next_ms in [FAR, EXPIRES] {
        let fixture = Fixture::new("account-expiry-autonomous");
        let (inner, mut actor) = fixture.actor(vec![], &["follower"], None, false).await;
        let replay = enable_replay(&mut actor, inner.clone());
        expiring(&mut actor, Some(next_ms)).await;
        let serving = serve_until_idle(&fixture, inner, actor).await;
        fixture.time(EXPIRES - 1);
        tokio::task::yield_now().await;
        assert_eq!(replay.lists.load(Ordering::SeqCst), 0);

        fixture.time(EXPIRES);
        dispatches(&replay, &[FOLLOWER]).await;
        assert_eq!(serving.asked(), [("follower".into(), EXPIRES)]);
        assert_eq!(replay.lists.load(Ordering::SeqCst), 1);
        only_follower_started(&serving.close().await).await;
    }
}

#[tokio::test]
async fn routing_hint_at_expiry_only_dispatches_the_follower() {
    let fixture = Fixture::new("account-expiry-hint");
    let (inner, mut actor) = fixture.actor(vec![], &["follower"], None, false).await;
    let replay = enable_replay(&mut actor, inner.clone());
    let registry = listen(&fixture, inner.clone(), &mut actor);
    expiring(&mut actor, Some(FAR)).await;
    let serving = serve_until_idle(&fixture, inner, actor).await;
    serving.stays_asked(0).await;
    // Both events are ready on the next poll of the single-threaded executor.
    registry.routing_changed();
    fixture.time(EXPIRES);
    dispatches(&replay, &[FOLLOWER]).await;
    assert_eq!(serving.asked(), [("follower".into(), EXPIRES)]);
    assert_eq!(replay.lists.load(Ordering::SeqCst), 1);
    only_follower_started(&serving.close().await).await;
}

#[tokio::test]
async fn account_expiry_ends_the_send_while_its_list_is_still_out() {
    let fixture = Fixture::new("account-expiry-list");
    let (inner, mut actor) = fixture.actor(vec![], &["follower"], None, false).await;
    let replay = enable_replay(&mut actor, inner.clone());
    let list = Arc::new(HeldList::default());
    *inner.list.lock().unwrap() = Some(list.clone());
    expiring(&mut actor, Some(START + 1_000)).await;
    let serving = serve(&fixture, inner.clone(), actor);
    fixture.time(START + 1_000);
    broca_test_support::wait_until("the account list check is out", || async {
        (list.checks.load(Ordering::SeqCst) == 1)
            .then_some(())
            .ok_or_else(|| "the account list check has not started".into())
    })
    .await;
    *inner.list.lock().unwrap() = None;
    fixture.time(EXPIRES);
    dispatches(&replay, &[FOLLOWER]).await;
    list.grant.notify_one();
    assert_eq!(list.checks.load(Ordering::SeqCst), 1);
    assert_eq!(serving.asked(), [("follower".into(), EXPIRES)]);
    only_follower_started(&serving.close().await).await;
}

#[tokio::test]
async fn account_expiry_unreadable_at_the_tie_retries_without_an_attempt_or_hot_wake() {
    let fixture = Fixture::new("account-expiry-unreadable");
    let (inner, mut actor) = fixture.actor(vec![], &["follower"], None, false).await;
    let replay = enable_replay(&mut actor, inner.clone());
    expiring(&mut actor, Some(EXPIRES)).await;
    actor.drain().await;
    assert_eq!(actor.queued_expiry_deadline(), Some(EXPIRES));
    let serving = serve_until_idle(&fixture, inner, actor).await;
    ORDER_READ_ERROR.with(|fault| {
        *fault.borrow_mut() = Some((
            FIRST.into(),
            PartReadError::Transient("synthetic read failure".into()),
        ));
    });
    let before = ORDER_READS.with(|reads| reads.get());
    fixture.time(EXPIRES);
    broca_test_support::wait_until("expiry attempts to read the order", || async {
        (ORDER_READS.with(|reads| reads.get()) > before)
            .then_some(())
            .ok_or_else(|| "the order has not been read".into())
    })
    .await;
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert!(ORDER_READS.with(|reads| reads.get()) <= before + 3);
    assert_eq!(replay.lists.load(Ordering::SeqCst), 0);
    ORDER_READ_ERROR.with(|fault| fault.borrow_mut().take());
    fixture.time(EXPIRES + broca_core::saved_reset_wait::LATEST_MS - 1);
    tokio::task::yield_now().await;
    assert!(replay.submissions.lock().unwrap().is_empty());
    let retry = EXPIRES + broca_core::saved_reset_wait::LATEST_MS;
    fixture.time(retry);
    dispatches(&replay, &[FOLLOWER]).await;
    assert_eq!(serving.asked(), [("follower".into(), retry)]);
    only_follower_started(&serving.close().await).await;
}

#[tokio::test]
async fn account_expiry_retries_a_refused_write_without_advancing_the_account_alarm() {
    let fixture = Fixture::new("account-expiry-write");
    let (inner, mut actor) = fixture.actor(vec![], &["follower"], None, false).await;
    let replay = enable_replay(&mut actor, inner);
    expiring(&mut actor, Some(EXPIRES)).await;
    actor.drain().await;
    let change = broca_session_store::codec::Id128([7; 16]);
    actor
        .append_own(Record::ChangeIntent(ChangeIntent {
            change,
            kind: ChangeKind::LedgerSeal,
            cut: None,
        }))
        .await
        .unwrap();
    let before = actor.session.next_seq();

    fixture.time(EXPIRES);
    actor.wake_queued_expiry().await;
    assert_eq!(actor.session.next_seq(), before);
    assert!(!actor.session.poisoned());
    assert!(actor.is_queued(FIRST));
    let retry = EXPIRES + broca_core::saved_reset_wait::LATEST_MS;
    assert_eq!(actor.queued_expiry_deadline(), Some(retry));
    actor
        .append_own(Record::ChangeAborted(ChangeAborted { change }))
        .await
        .unwrap();

    fixture.time(EXPIRES - 1);
    assert_eq!(actor.queued_send_deadline(), Some(EXPIRES));
    fixture.time(retry - 1);
    actor.wake_queued_expiry().await;
    assert!(actor.run.is_none());
    assert!(actor.is_queued(FIRST));
    fixture.time(retry);
    actor.wake_queued_expiry().await;
    actor.run_to_end().await;
    assert_eq!(
        *replay.submissions.lock().unwrap(),
        [SubmissionId(FOLLOWER.into())]
    );
    only_follower_started(&actor.session).await;
}

#[tokio::test]
async fn account_expiry_retraction_advances_past_an_older_nonstarting_order() {
    let fixture = Fixture::new("account-expiry-retraction");
    let (inner, mut actor) = fixture.actor(vec![], &["follower"], None, false).await;
    let replay = enable_replay(&mut actor, inner.clone());
    enqueue(
        &mut actor,
        "sub-earlier",
        false,
        Some(json!({"modes":["steer"]})),
        false,
    )
    .await;
    expiring(&mut actor, Some(FAR)).await;
    let serving = serve_until_idle(&fixture, inner, actor).await;
    assert_eq!(serving.retract("first").await, RetractOutcome::Retracted);
    dispatches(&replay, &[FOLLOWER]).await;
    let (starts, ends) = started_and_ended(&serving.close().await).await;
    assert_eq!(starts, ["follower"]);
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].submission_id, FIRST);
}

#[tokio::test]
async fn account_expiry_does_not_end_a_promoted_send_or_delay_its_follower() {
    let fixture = Fixture::new("account-expiry-promoted");
    let (inner, mut actor) = fixture
        .actor(vec![], &["first", "follower"], None, false)
        .await;
    let replay = enable_replay(&mut actor, inner.clone());
    expiring(&mut actor, Some(FAR)).await;
    actor.drain().await;
    assert_eq!(actor.queued_expiry_deadline(), Some(EXPIRES));
    actor
        .append_own(Record::SendPromoted(SendPromoted {
            request_id: "synthetic-promotion".into(),
            caller: "fixture-owner".into(),
            send_id: "key-first".into(),
            submission_id: Some(FIRST.into()),
            outcome: PromoteOutcome::Promoted,
            reason: None,
            run_id: Some("older".into()),
            at_ms: START,
        }))
        .await
        .unwrap();
    assert!(actor.queued_opted_in(FIRST).unwrap().was_promoted());
    assert_eq!(actor.queued_expiry_deadline(), None);

    let serving = serve_until_idle(&fixture, inner, actor).await;
    fixture.time(EXPIRES);
    tokio::task::yield_now().await;
    assert!(replay.submissions.lock().unwrap().is_empty());
    fixture.time(START + FIVE_MIN);
    dispatches(&replay, &[FIRST, FOLLOWER]).await;
    let (starts, ends) = started_and_ended(&serving.close().await).await;
    assert_eq!(starts, ["first", "follower"]);
    assert!(ends.is_empty());
}

#[tokio::test]
async fn account_expiry_passed_behind_a_paused_turn_does_not_strand_its_follower() {
    let fixture = Fixture::new("account-expiry-pause");
    let (inner, mut actor) = fixture.actor(vec![], &["follower"], None, false).await;
    actor.executor = Arc::new(actor_tests::executor(
        vec![actor_tests::auth_failure()],
        None,
    ));
    enqueue(&mut actor, "sub-older", false, None, false).await;
    actor.drain().await;
    actor.run_to_end().await;
    assert_eq!(
        actor.unfinished_run().unwrap().paused,
        Some(broca_protocol::PauseReason::AuthRequired)
    );

    let replay = enable_replay(&mut actor, inner);
    expiring(&mut actor, Some(START + 1_000)).await;
    fixture.time(EXPIRES);
    actor.drain().await;
    assert!(replay.submissions.lock().unwrap().is_empty());
    assert!(actor.is_queued(FIRST));

    assert_eq!(
        actor.cancel(&RunId("older".into()), RunCancelAt::Now).await,
        CancelOutcome::Ack
    );
    actor.run_to_end().await;
    assert_eq!(
        *replay.submissions.lock().unwrap(),
        [SubmissionId(FOLLOWER.into())]
    );
    let (starts, ends) = started_and_ended(&actor.session).await;
    assert_eq!(starts, ["older", "follower"]);
    assert!(ends.is_empty());
    let records = actor.session.open_log_records().await.unwrap();
    assert_eq!(records.iter().filter(|(_, record)| matches!(record,
        Record::SendEnded(end) if end.submission_id == FIRST && end.reason == Some(json!({"kind":"expired"}))
    )).count(), 1);
}
