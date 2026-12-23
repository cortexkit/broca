//! The real freeze and abort on a chat whose run waits on held calls or resumes from them.

use super::*;
use crate::store_actor::differential::held::intake::Intake;

/// Asks through the registry, as a route does: a frozen chat holds no actor open, so the one that
/// took the last request may have closed.
async fn ask(side: &Side, request: MoveRequest) -> MoveAnswer {
    let caller = MoveCaller {
        principal: Some(owner()),
        scope: broca_protocol::SendScope::Unstamped,
    };
    let answer = side.registry.route_harness_move(&side.key, caller, request);
    answer.await.unwrap()
}

async fn freeze_as(side: &Side, name: &str) -> FreezeAnswer {
    let request = FreezeRequest::new(format!("move-{name}"), format!("freeze-{name}"));
    match ask(side, MoveRequest::Freeze(request)).await {
        MoveAnswer::Freeze(answer) => answer,
        MoveAnswer::Aborted => panic!("a freeze is answered as one"),
    }
}

async fn abort_first(side: &Side) {
    let request = AbortRequest {
        move_id: "move-one".into(),
        request_key: "abort-one".into(),
    };
    let answer = ask(side, MoveRequest::Abort(request)).await;
    assert_eq!(answer, MoveAnswer::Aborted);
}

async fn view(side: &Side) -> Vec<Record> {
    let runtime = side.registry.store_runtime().unwrap();
    let view = runtime.current_view(&side.key).await.unwrap().unwrap();
    let records = view.records_from(0).await.unwrap();
    // An idle chat closes after a moment, and the next question opens it again. That leaves a
    // record of its own, which says nothing about the run.
    records
        .into_iter()
        .map(|(_, record)| record)
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .collect()
}

async fn parked() -> Side {
    let steps = vec![
        crate::store_actor::tests::read_step("m1"),
        crate::store_actor::tests::text_step("m2", "done"),
    ];
    let side = Side::new(true, Cipher::None, steps).await;
    side.send().await;
    side.idle().await;
    side
}

async fn until_frozen_idle(side: &Side) -> FreezeAnswer {
    broca_test_support::wait_until("the frozen chat is idle", || async {
        let answer = freeze_as(side, "one").await;
        if answer.idle {
            Ok(answer)
        } else {
            Err(format!("{answer:?}"))
        }
    })
    .await
}

fn completed(records: &[Record]) -> usize {
    let ends = |record: &&Record| {
        matches!(record, Record::RunEnd(end)
            if end.reason == broca_protocol::RunFinishReason::Completed)
    };
    records.iter().filter(ends).count()
}

/// A run that waits on a held call never ends by itself under a freeze, so the answer says why it
/// waits. The call's late answer is kept, and after the abort the run takes it and ends.
#[tokio::test]
async fn a_freeze_reports_a_held_call_and_the_abort_lets_its_answer_through() {
    let side = parked().await;
    let answer = freeze_as(&side, "one").await;
    assert_eq!(answer.paused.as_deref(), Some("tool_held"));
    assert!(!answer.idle && answer.queued == 0 && answer.through.is_none());
    let rig = Intake::new(&side).await;
    rig.feed.entries.lock().unwrap().truncate(1);
    rig.tick().await;
    assert_eq!(
        freeze_as(&side, "one").await,
        answer,
        "a saved answer starts nothing"
    );
    assert_eq!(side.executor.provider.inner.calls().len(), 1);

    side.registry.enable_restart_resumes();
    abort_first(&side).await;
    side.idle().await;
    assert_eq!(completed(&view(&side).await), 1);
    assert_eq!(side.executor.provider.inner.calls().len(), 2);
    assert!(side.registry.stop_and_seal().await);
}

/// A freeze can land after a thawed run was started again and before it took its saved answer.
/// The run is a running turn by then: it takes the answer and goes to its end, and the freeze is
/// idle after it.
#[tokio::test]
async fn a_freeze_lets_a_run_that_is_resuming_finish() {
    let side = parked().await;
    freeze_as(&side, "one").await;
    let rig = Intake::new(&side).await;
    rig.feed.entries.lock().unwrap().truncate(1);
    rig.tick().await;

    let cut = RunCut::default();
    *side.executor.before_resume.lock().unwrap() = Some(cut.clone());
    side.registry.enable_restart_resumes();
    abort_first(&side).await;
    cut.wait("the run is resuming").await;
    let answer = freeze_as(&side, "two").await;
    assert!(!answer.idle);
    assert_eq!(answer.paused, None, "the run goes on");
    cut.proceed.notify_one();

    let idle = broca_test_support::wait_until("the resumed run ends", || async {
        let answer = freeze_as(&side, "two").await;
        if answer.idle || answer.paused.is_some() {
            Ok(answer)
        } else {
            Err(format!("{answer:?}"))
        }
    })
    .await;
    assert!(idle.idle, "{idle:?}");
    let records = view(&side).await;
    assert_eq!(completed(&records), 1);
    assert_eq!(
        side.executor.saved_resume_attempts.load(Ordering::SeqCst),
        1
    );
    assert_eq!(side.executor.provider.inner.calls().len(), 2);
    assert!(side.registry.stop_and_seal().await);
}

/// For every reason a run waits on its own, the answer names it, and nothing but the abort or a
/// cancel changes it. A cancelled run ends, and the chat is idle.
#[tokio::test]
async fn a_freeze_names_every_pause_and_a_cancel_ends_it() {
    use broca_protocol::PauseReason;
    for reason in [
        PauseReason::AuthRequired,
        PauseReason::AccountLimit,
        PauseReason::SpendLimit,
        PauseReason::Restart,
    ] {
        let steps = vec![crate::store_actor::tests::auth_failure()];
        let side = Side::new(true, Cipher::None, steps).await;
        *side.executor.pause_as.lock().unwrap() =
            (reason != PauseReason::AuthRequired).then_some(reason);
        side.send().await;
        side.idle().await;
        let answer = freeze_as(&side, "one").await;
        assert_eq!(answer.paused.as_deref(), Some(reason.as_str()));
        assert!(!answer.idle);
        side.registry.enable_restart_resumes();
        let before = view(&side).await.len();
        assert_eq!(freeze_as(&side, "one").await, answer);
        assert_eq!(view(&side).await.len(), before, "{reason:?}");

        side.registry
            .route_cancel(&side.key, RunId("r1".into()))
            .await
            .unwrap();
        until_frozen_idle(&side).await;
        assert!(side.registry.stop_and_seal().await);
    }
}
