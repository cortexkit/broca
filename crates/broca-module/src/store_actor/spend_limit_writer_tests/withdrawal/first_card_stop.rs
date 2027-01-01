//! An ended spending pause is never checked again. A verdict already in flight can return
//! a hold, but cannot delay syncing the terminal record or resume the run.

use super::*;
use broca_session_loop::spend_limit::CHECK_BOUND;
use broca_session_store::record::CancelPoint;
use broca_test_support::{wait_for, wait_until};
use tokio::{sync::Notify, time::Instant};

const CARD: &str = "example-first-card";
const KNOWN_HOLD: &str = "example-known-hold";
const LATE_HOLD: &str = "example-late-hold";

#[derive(Debug, PartialEq, Eq)]
enum Boundary {
    Card,
    Stop,
    Resumed,
    End(RunFinishReason),
}

use Boundary::{Card, End, Resumed, Stop};
use RunFinishReason::{Cancelled, Completed};

fn card() -> BudgetReply {
    BudgetReply::answer(Verdict::Pending {
        limit: limit(21),
        card_id: CARD.into(),
    })
}

fn grant(hold: &str) -> BudgetReply {
    BudgetReply::answer(Verdict::allow_with_hold(hold, RESET + 600_000))
}

async fn start(name: &str, replies: Vec<BudgetReply>) -> Fixture {
    wait_for(
        "the API run to park on its spending card",
        async {
            let mut f = Fixture::new(name, Lane::Api, replies).await;
            // Only Question::Release can consume this reply. The ordinary verdict queue and
            // the request log alone cannot distinguish a recheck from a cleanup lookup.
            f.executor
                .budget
                .release_lookups
                .lock()
                .unwrap()
                .push_back(BudgetReply::answer(Verdict::allow()));
            f.start().await;
            assert!(f.actor.run.is_none());
            assert!(f.actor.spend_deadline().is_some());
            f
        },
        || name.into(),
    )
    .await
}

async fn assert_synced(f: &Fixture, request_id: &str, expected: &[Boundary]) {
    // Only bytes that survived the fixture backend's sync barriers count here. In particular,
    // an acknowledged Stop can survive this cut without a RunEnd.
    let backend = f.backend.power_loss();
    let saved = Session::load(&backend, SessionAddr(ADDR.into()), &triple(), &deployment())
        .await
        .unwrap();
    let mut boundaries = Vec::new();
    for (_, record) in saved.open_log_records().await.unwrap() {
        match record {
            Record::Pause(pause) if pause.run_id == RUN => {
                assert_eq!(pause.reason, PauseReason::SpendLimit);
                let evidence = pause.spend_limit.as_ref().unwrap();
                assert_eq!(evidence.request_id, request_id);
                assert_eq!(evidence.question, SpendLimitQuestion::BudgetOwner);
                assert_eq!(evidence.detail.card_id.as_deref(), Some(CARD));
                boundaries.push(Card);
            }
            Record::CancelRequest(stop) if stop.run_id == RUN => {
                assert_eq!(stop.at, CancelPoint::Now);
                boundaries.push(Stop);
            }
            Record::Resumed(resumed) if resumed.run_id == RUN => boundaries.push(Resumed),
            Record::RunEnd(end) if end.run_id == RUN => boundaries.push(End(end.reason)),
            Record::ToolIntent(_) | Record::ToolReply(_) | Record::ToolOutcome(_) => {
                panic!("the API fixture must not call a tool")
            }
            _ => {}
        }
    }
    assert_eq!(boundaries, expected);
}

fn assert_verdicts(f: &Fixture, holds: &[Option<&str>]) {
    let budget = &f.executor.budget;
    let requests = budget.requests.lock().unwrap();
    assert_eq!(requests.len(), holds.len(), "verdict calls: {requests:?}");
    for (request, hold) in requests.iter().zip(holds) {
        assert_eq!(request.hold_id.as_deref(), *hold);
        if hold.is_some() {
            assert_eq!(request.request_id, format!("{RUN}:step-1"));
            assert!(request.est_cost_nanos > 0);
        } else {
            assert_eq!(request.request_id, RUN);
            assert_eq!(request.est_cost_nanos, 0);
        }
    }
    assert_eq!(
        budget.release_lookups.lock().unwrap().len(),
        1,
        "cleanup must not consume the Question::Release reply"
    );
}

fn assert_no_cleanup(f: &Fixture) {
    let budget = &f.executor.budget;
    assert!(budget.withdrawals.lock().unwrap().is_empty());
    assert!(budget.released.lock().unwrap().is_empty());
}

fn assert_releases(f: &Fixture, hold: Option<&str>) {
    let released = f.executor.budget.released.lock().unwrap();
    let expected: Vec<(String, String)> = hold
        .into_iter()
        .map(|hold| (RUN.into(), hold.into()))
        .collect();
    assert_eq!(*released, expected);
}

async fn accept_stop(f: &mut Fixture, request_id: &str) {
    wait_for(
        "the actor to acknowledge Stop",
        async {
            let (reply, answer) = oneshot::channel();
            f.actor
                .handle(LineageCmd::Cancel {
                    run_id: RunId(RUN.into()),
                    at: RunCancelAt::Now,
                    reply,
                })
                .await;
            assert_eq!(answer.await.unwrap(), CancelOutcome::Ack);
            assert_synced(f, request_id, &[Card, Stop]).await;
            assert_no_cleanup(f);
        },
        || "the Stop command or its synced cancel request did not finish".into(),
    )
    .await;
}

async fn sync_cancel(f: &mut Fixture, request_id: &str) {
    wait_for(
        "the writer to sync its cancelled end",
        async {
            while f.actor.unfinished_run().is_some() {
                let request = f.actor.run.as_mut().unwrap().link.next().await;
                f.actor
                    .serve_request(request.expect("writer request before RunEnd"))
                    .await;
            }
            assert_synced(f, request_id, &[Card, Stop, End(Cancelled)]).await;
        },
        || "the actor did not receive and sync the writer's terminal batch".into(),
    )
    .await;
    assert_no_cleanup(f);
}

async fn settle(f: &mut Fixture) {
    wait_for(
        "the actor to finish the run and its budget cleanup",
        f.actor.run_to_end(),
        || "the actor did not finish its run task".into(),
    )
    .await;
}

async fn assert_stopped(f: Fixture, request_id: &str, hold: Option<&str>) {
    let withdrawal = withdrawn(&f).await;
    let (_, pause) = f.actor.session.newest_pause(RUN).await.unwrap().unwrap();
    assert_eq!(Some(&withdrawal), pause.spend_limit.as_deref());
    assert_releases(&f, hold);
    assert_synced(&f, request_id, &[Card, Stop, End(Cancelled)]).await;
    assert_eq!(f.count_sends(), 0);
    assert!(f.actor.spend_deadline().is_none());
    clean_up(f);
}

async fn wait_for_release(f: &Fixture) {
    wait_for(
        "the ended run's hold to be returned",
        f.executor.budget.release_answered.notified(),
        || {
            format!(
                "released holds: {:?}",
                f.executor.budget.released.lock().unwrap()
            )
        },
    )
    .await;
}

fn clean_up(f: Fixture) {
    let root = f.root.clone();
    drop(f);
    broca_test_support::remove_rig_dir(root);
}

#[tokio::test]
async fn first_card_stop_withdraws_without_a_new_verdict() {
    let f = start("first-card-stop", vec![card()]).await;
    stop_without_a_hold(f).await;
}

#[tokio::test]
async fn first_card_stop_after_reopen_withdraws_without_a_new_verdict() {
    let f = start("first-card-reopened-stop", vec![card()]).await;
    assert_synced(&f, RUN, &[Card]).await;
    let f = wait_for(
        "the session to reopen on its spending pause",
        f.reopen(),
        || "the previously paused session did not reopen".into(),
    )
    .await;
    stop_without_a_hold(f).await;
}

async fn stop_without_a_hold(mut f: Fixture) {
    assert_synced(&f, RUN, &[Card]).await;
    assert_verdicts(&f, &[None]);
    accept_stop(&mut f, RUN).await;
    sync_cancel(&mut f, RUN).await;
    assert_verdicts(&f, &[None]);
    settle(&mut f).await;
    assert_verdicts(&f, &[None]);
    assert_stopped(f, RUN, None).await;
}

#[tokio::test]
async fn first_card_stop_with_a_known_hold_releases_it_without_a_lookup() {
    let mut f = start("known-hold-stop", vec![grant(KNOWN_HOLD), card()]).await;
    let request_id = format!("{RUN}:step-1");
    assert_synced(&f, &request_id, &[Card]).await;
    assert_verdicts(&f, &[None, Some(KNOWN_HOLD)]);
    accept_stop(&mut f, &request_id).await;
    sync_cancel(&mut f, &request_id).await;
    assert_verdicts(&f, &[None, Some(KNOWN_HOLD)]);
    settle(&mut f).await;
    wait_for_release(&f).await;
    assert_eq!(
        *f.executor.budget.release_dispatch.lock().unwrap(),
        [broca_session_loop::spend_limit::ModelDispatch::NothingSent],
    );
    assert_verdicts(&f, &[None, Some(KNOWN_HOLD)]);
    assert_stopped(f, &request_id, Some(KNOWN_HOLD)).await;
}

async fn start_recheck(name: &str, reopen: bool) -> (Fixture, Arc<Notify>, Instant) {
    let mut f = start(
        name,
        vec![
            card(),
            grant(LATE_HOLD),
            BudgetReply::answer(Verdict::allow()),
        ],
    )
    .await;
    assert_synced(&f, RUN, &[Card]).await;
    assert_verdicts(&f, &[None]);
    if reopen {
        f = f.reopen().await;
    }
    f.set_time(f.actor.spend_deadline().unwrap());
    let gate = Arc::new(Notify::new());
    let budget = f.executor.budget.clone();
    *budget.verdict_gate.lock().unwrap() = Some(gate.clone());
    wait_for(
        "the actor to start the scheduled recheck",
        f.actor.wake_spend_limit(),
        || "the spending pause did not start its recheck".into(),
    )
    .await;
    let entered_verdict = wait_until("the budget owner to take the recheck's gate", || async {
        if budget.verdict_gate.lock().unwrap().is_none() {
            Ok(())
        } else {
            Err("the recheck has not entered Budget::verdict".into())
        }
    });
    f.actor
        .while_serving_run(entered_verdict, None, &mut Default::default())
        .await;
    assert_verdicts(&f, &[None, None]);
    assert_eq!(budget.replies.lock().unwrap().len(), 2);
    (f, gate, Instant::now())
}

async fn end_while_recheck_is_blocked(f: &mut Fixture, started: Instant) {
    // Let some of the verdict's budget elapse before Stop to distinguish the original
    // deadline from a new one starting when the pending verdict is detached.
    tokio::time::sleep_until(started + CHECK_BOUND / 4).await;
    accept_stop(f, RUN).await;
    let before_deadline = started + CHECK_BOUND / 2;
    assert!(Instant::now() < before_deadline);
    // The test's Tokio clock advances only once ready tasks go idle. Keep serving the
    // writer and processing job completion until just before the verdict can time out.
    // Stop taking new requests at that cut, never in the middle of serving one.
    wait_for(
        "the actor to drive the stopped run to the pre-deadline cut",
        async {
            let cut = tokio::time::sleep_until(before_deadline);
            tokio::pin!(cut);
            while let Some(active) = f.actor.run.as_mut() {
                tokio::select! {
                    biased;
                    request = active.link.next(), if !active.writer_gone => match request {
                        Some(request) => f.actor.serve_request(request).await,
                        None => f.actor.run.as_mut().unwrap().writer_gone = true,
                    },
                    end = &mut active.done => f.actor.finish_run(end).await,
                    () = &mut cut => break,
                }
            }
        },
        || "a writer request or run completion blocked the actor".into(),
    )
    .await;
    assert!(Instant::now() < started + CHECK_BOUND);
    assert_synced(f, RUN, &[Card, Stop, End(Cancelled)]).await;
    assert!(
        f.actor.run.is_none(),
        "the stopped run must not hold the actor"
    );
    assert_verdicts(f, &[None, None]);
    assert_eq!(f.executor.budget.replies.lock().unwrap().len(), 2);
    assert_releases(f, None);
    assert_eq!(f.count_sends(), 0);
}

#[tokio::test(start_paused = true)]
async fn first_card_stop_ends_before_the_recheck_then_releases_the_late_hold() {
    for (name, reopen) in [
        ("first-card-stop-in-flight", false),
        ("first-card-stop-after-reopen", true),
    ] {
        check_late_hold_release(name, reopen).await;
    }
}

async fn check_late_hold_release(name: &str, reopen: bool) {
    let (mut f, gate, started) = start_recheck(name, reopen).await;
    end_while_recheck_is_blocked(&mut f, started).await;

    gate.notify_one();
    wait_for_release(&f).await;
    assert_eq!(
        *f.executor.budget.release_dispatch.lock().unwrap(),
        [broca_session_loop::spend_limit::ModelDispatch::NothingSent],
    );
    assert_verdicts(&f, &[None, None]);
    assert_eq!(f.executor.budget.replies.lock().unwrap().len(), 1);
    // Let a duplicate release or another verdict run, without waiting for one to happen.
    tokio::time::sleep_until(started + CHECK_BOUND).await;
    assert_verdicts(&f, &[None, None]);
    assert_stopped(f, RUN, Some(LATE_HOLD)).await;
}

#[tokio::test(start_paused = true)]
async fn first_card_stop_ends_before_the_recheck_times_out_without_an_answer() {
    let (mut f, gate, started) = start_recheck("first-card-stop-in-flight-timeout", false).await;
    end_while_recheck_is_blocked(&mut f, started).await;

    // The verdict owns the other reference to the gate. It must still be waiting at RunEnd
    // and be dropped at the original deadline, not given a fresh timeout after Stop.
    assert_eq!(Arc::strong_count(&gate), 2);
    tokio::time::sleep_until(started + CHECK_BOUND + std::time::Duration::from_millis(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(Arc::strong_count(&gate), 1);
    gate.notify_one();
    assert_verdicts(&f, &[None, None]);
    assert_eq!(f.executor.budget.replies.lock().unwrap().len(), 2);
    assert_stopped(f, RUN, None).await;
}

#[tokio::test(start_paused = true)]
async fn first_card_recheck_without_stop_resumes_the_run_and_releases_the_hold() {
    let (mut f, gate, _) = start_recheck("first-card-no-stop", false).await;
    gate.notify_one();
    settle(&mut f).await;

    assert_synced(&f, RUN, &[Card, Resumed, End(Completed)]).await;
    assert_verdicts(&f, &[None, None, Some(LATE_HOLD)]);
    assert!(f.executor.budget.replies.lock().unwrap().is_empty());
    assert_eq!(f.count_sends(), 1);
    assert_releases(&f, Some(LATE_HOLD));
    assert_eq!(
        *f.executor.budget.release_dispatch.lock().unwrap(),
        [broca_session_loop::spend_limit::ModelDispatch::Sent],
    );
    tokio::task::yield_now().await;
    assert!(f.executor.budget.withdrawals.lock().unwrap().is_empty());
    clean_up(f);
}
