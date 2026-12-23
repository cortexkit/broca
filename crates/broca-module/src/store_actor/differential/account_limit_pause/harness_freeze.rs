use super::*;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::record::{HarnessFrozen, HarnessThawed, Record};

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

#[tokio::test]
async fn harness_freeze_skips_a_due_account_wake_until_thaw() {
    for frozen in [false, true] {
        let side = Side::new(true).await;
        side.paused().await;
        side.stop().await;
        if frozen {
            seed(
                &side,
                Record::HarnessFrozen(HarnessFrozen {
                    move_id: "move-one".into(),
                    request_key: "freeze-one".into(),
                }),
            )
            .await;
            let reopened = Side::open(side.dir.clone(), side.key.clone(), true, 1).await;
            reopened.registry.actor_for(&reopened.key).await.unwrap();
            reopened.idle().await;
            let paused = reopened.state("r1").await;
            assert_eq!(paused["state"], "paused");
            assert_eq!(paused["reason"], "account_limit");
            reopened.set_time(RESET);
            reopened.idle().await;
            assert_eq!(reopened.state("r1").await, paused);
            assert_eq!(reopened.executor.provider.calls.load(Ordering::SeqCst), 1);
            assert!(!reopened
                .registry
                .idle_holds(&reopened.key)
                .contains(&"account_limit_pause"));
            reopened.stop().await;
            seed(
                &reopened,
                Record::HarnessThawed(HarnessThawed {
                    move_id: "move-one".into(),
                    request_key: "abort-one".into(),
                }),
            )
            .await;
            assert_releases_at_reset(&reopened, true).await;
        } else {
            side.set_time(RESET - 1);
            assert_releases_at_reset(&side, false).await;
        }
    }
}

async fn assert_releases_at_reset(prior: &Side, already_due: bool) {
    let opened = Side::open(prior.dir.clone(), prior.key.clone(), true, 1).await;
    opened.registry.actor_for(&opened.key).await.unwrap();
    if !already_due {
        opened.idle().await;
        let status = opened.state("r1").await;
        assert_eq!(status["state"], "paused");
        assert_eq!(status["resume_not_before_ms"], RESET);
        assert_eq!(opened.executor.provider.calls.load(Ordering::SeqCst), 1);
        assert!(opened
            .registry
            .idle_holds(&opened.key)
            .contains(&"account_limit_pause"));
        opened.set_time(RESET);
    }
    opened.calls(2).await;
    opened.executor.provider.release_success.notify_one();
    opened.wait_state("r1", "completed").await;
    opened.idle().await;
    assert_eq!(opened.executor.provider.calls.load(Ordering::SeqCst), 2);
    opened.stop().await;
}

/// The coordinator freezes a chat that waits for an account limit and then gives the move up. The
/// limit passes while the chat is frozen, which starts nothing. After the abort the run goes on.
#[tokio::test]
async fn harness_freeze_holds_an_account_limit_until_its_abort() {
    use crate::harness_move::{AbortRequest, MoveAnswer, MoveCaller, MoveRequest};
    let side = Side::new(true).await;
    side.paused().await;
    let ask = |request| async {
        let caller = MoveCaller {
            principal: Some(owner()),
            scope: broca_protocol::SendScope::Unstamped,
        };
        let answer = side.registry.route_harness_move(&side.key, caller, request);
        answer.await.unwrap()
    };
    let request = cortexkit_role_llm_runner::sealed::FreezeRequest::new("m", "freeze");
    let MoveAnswer::Freeze(answer) = ask(MoveRequest::Freeze(request)).await else {
        panic!("a freeze is answered as one")
    };
    assert_eq!(answer.paused.as_deref(), Some("account_limit"));
    side.set_time(RESET);
    side.idle().await;
    assert_eq!(side.executor.provider.calls.load(Ordering::SeqCst), 1);

    let abort = MoveRequest::Abort(AbortRequest {
        move_id: "m".into(),
        request_key: "abort".into(),
    });
    assert_eq!(ask(abort).await, MoveAnswer::Aborted);
    side.calls(2).await;
    side.executor.provider.release_success.notify_one();
    side.wait_state("r1", "completed").await;
    side.idle().await;
    side.stop().await;
}
