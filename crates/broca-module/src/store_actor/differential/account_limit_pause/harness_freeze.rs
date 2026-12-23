use super::*;
use crate::harness_move::{AbortRequest, MoveAnswer, MoveCaller, MoveRequest};
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::record::{HarnessFrozen, Record};
use cortexkit_role_llm_runner::sealed::{FreezeAnswer, FreezeRequest};

async fn seed(side: &Side, record: Record) {
    let runtime = side.registry.store_runtime().unwrap();
    let class = runtime.class_of(&side.key).unwrap().unwrap();
    let mut session = Session::load(
        LocalBackend::for_state_root(class.store_root(&side.dir), &side.dir),
        SessionAddr(broca_core::session_addr(&side.key)),
        &crate::store_open::triple(&side.key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    session.append(&[record], true).await.unwrap();
    session.close().await.unwrap();
}

async fn ask(side: &Side, request: MoveRequest) -> MoveAnswer {
    let caller = MoveCaller {
        principal: Some(owner()),
        scope: broca_protocol::SendScope::Unstamped,
    };
    let answer = side.registry.route_harness_move(&side.key, caller, request);
    answer.await.unwrap()
}

async fn frozen(side: &Side) -> FreezeAnswer {
    let request = FreezeRequest::new("move-one", "freeze-one");
    match ask(side, MoveRequest::Freeze(request)).await {
        MoveAnswer::Freeze(answer) => answer,
        MoveAnswer::Aborted => panic!("a freeze is answered as one"),
    }
}

/// Asks again, as the coordinator does, until the chat is idle. The run it waits for goes on by
/// itself, so no answer names a pause.
async fn until_idle(side: &Side) {
    broca_test_support::wait_until("the frozen chat is idle", || async {
        let answer = frozen(side).await;
        assert_eq!(answer.paused, None);
        match answer.idle {
            true => Ok(()),
            false => Err(format!("{answer:?}")),
        }
    })
    .await;
}

/// Starts a run that waits for its account until `in_ms` from now, and moves to another one then.
async fn waiting_for(in_ms: u64) -> (Side, u64) {
    let side = Side::new(true).await;
    let reset = ROUTING_NOW + in_ms;
    script_routing(&side, [concurrency_refusal(Some(reset)), RouteReply::Offer]);
    start_routed_run(&side).await;
    let state = side.state("r1").await;
    assert_eq!(state["state"], "paused", "{state}");
    assert_eq!(state["resume_not_before_ms"], reset);
    (side, reset)
}

/// The time the run waits for has come: it asks routing again, moves and ends.
async fn goes_on(side: &Side, reset: u64) {
    side.set_time(reset);
    side.calls(2).await;
    side.executor.provider.release_limit.notify_one();
    side.wait_state("r1", "completed").await;
    assert_eq!(
        side.state("r1").await["auth_selection"],
        "oauth:stub:acct-b"
    );
}

const MINUTE: u64 = 60_000;

/// A run that waits for an account's limit goes on under the freeze when the limit resets, also in
/// a process that found the chat frozen. After its end the chat is idle.
#[tokio::test]
async fn harness_freeze_lets_a_run_go_on_when_its_account_limit_resets() {
    let first = Side::new(true).await;
    first.paused().await;
    first.stop().await;
    seed(
        &first,
        Record::HarnessFrozen(HarnessFrozen {
            move_id: "move-one".into(),
            request_key: "freeze-one".into(),
        }),
    )
    .await;
    let side = Side::open(first.dir.clone(), first.key.clone(), true, 1).await;
    side.registry.actor_for(&side.key).await.unwrap();
    side.idle().await;
    assert_eq!(side.state("r1").await["resume_not_before_ms"], RESET);
    let answer = frozen(&side).await;
    assert_eq!((answer.idle, answer.paused), (false, None));
    assert!(side
        .registry
        .idle_holds(&side.key)
        .contains(&"account_limit_pause"));
    side.set_time(RESET - 1);
    side.idle().await;
    assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 1);
    side.set_time(RESET);
    side.calls(2).await;
    side.executor.provider.release_success.notify_one();
    side.wait_state("r1", "completed").await;
    until_idle(&side).await;
    assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 2);
    side.stop().await;
}

/// The freeze lands while the run waits. A limit that resets within 15 minutes is waited for, and
/// one that is further away is named, so that the coordinator doesn't wait for hours.
#[tokio::test]
async fn harness_freeze_names_an_account_limit_only_beyond_fifteen_minutes() {
    for (minutes, named) in [(14, false), (15, false), (16, true)] {
        let (side, reset) = waiting_for(minutes * MINUTE).await;
        let expected = named.then_some("account_limit");
        for _ in 0..2 {
            let answer = frozen(&side).await;
            assert!(!answer.idle);
            assert_eq!(answer.paused.as_deref(), expected, "{minutes} minutes");
        }
        // Time passes, and the wait that is left is a short one.
        side.set_time(reset - MINUTE);
        assert_eq!(frozen(&side).await.paused, None);
        assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 1);
        goes_on(&side, reset).await;
        until_idle(&side).await;
        side.stop().await;
    }
}

/// Every account is busy, and routing said when to ask for a place again. The run asks at that time
/// under the freeze, moves to the account that has one, and ends.
#[tokio::test]
async fn harness_freeze_lets_a_run_take_an_account_place_that_becomes_free() {
    let (side, free) = waiting_for(MINUTE).await;
    let answer = frozen(&side).await;
    assert_eq!((answer.idle, answer.paused), (false, None));
    goes_on(&side, free).await;
    until_idle(&side).await;
    // Nothing is left that the time could start.
    side.set_time(free + 60 * MINUTE);
    assert!(frozen(&side).await.idle);
    assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 2);
    side.stop().await;
}

/// The coordinator gives the move up while the run still waits for a far reset. The run goes on at
/// that time, as if there had been no freeze.
#[tokio::test]
async fn harness_freeze_and_its_abort_leave_a_far_account_limit_its_timer() {
    let (side, reset) = waiting_for(16 * MINUTE).await;
    assert_eq!(frozen(&side).await.paused.as_deref(), Some("account_limit"));
    let abort = MoveRequest::Abort(AbortRequest {
        move_id: "move-one".into(),
        request_key: "abort-one".into(),
    });
    assert_eq!(ask(&side, abort).await, MoveAnswer::Aborted);
    side.set_time(reset - 1);
    side.idle().await;
    assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 1);
    goes_on(&side, reset).await;
    side.idle().await;
    side.stop().await;
}
